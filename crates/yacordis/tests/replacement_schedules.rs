//! Exhaust the order-preserving shuffles of three two-step operations:
//! replace (commit, finish), old guest (seal, sweep), new guest (seal, sweep).
//! The real executor drives apply. A gate controls its completion.

use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::Duration;

use serde_json::Value;
use yacordis::{ComponentOwner, OwnedFiber, prelude::*};

#[derive(Debug, Clone, Copy)]
enum Step {
    Replace,
    Finish,
    Disconnect(usize),
    Sweep(usize),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Outcome {
    Success,
    Failure,
    AbandonWaiter,
}

struct Caller(mpsc::Sender<()>);

impl Wake for Caller {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

struct Gate {
    state: Mutex<(bool, Option<Waker>)>,
    entered: mpsc::Sender<()>,
}

impl Gate {
    fn open(&self) {
        let wake = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            state.1.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }

    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            if state.0 {
                return Poll::Ready(());
            }
            state.1 = Some(cx.waker().clone());
            let _ = self.entered.send(());
            Poll::Pending
        })
        .await
    }
}

struct Guest {
    owner: ComponentOwner,
    gate: Option<Arc<Gate>>,
    fail: bool,
}

impl Component for Guest {
    fn fiber_owner(&self) -> Option<ComponentOwner> {
        Some(self.owner.clone())
    }

    fn provides(&self) -> Vec<String> {
        vec!["version".into()]
    }

    fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
        ctx.set("version", Arc::new(0usize))?;
        Ok(())
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        _: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        let Some(gate) = self.gate.clone() else {
            return MaybeAsync::Ready(self.apply(&ctx, &config));
        };
        let fail = self.fail;
        MaybeAsync::Pending(Box::pin(async move {
            ctx.set("version", Arc::new(1usize))?;
            gate.wait().await;
            if fail {
                return Err(ComponentError::new("new apply failed"));
            }
            Ok(())
        }))
    }
}

fn run(steps: &[Step], outcome: Outcome) {
    let root = Context::new();
    root.on_component_error(|_, _, _| {}).unwrap();
    let owners: [ComponentOwner; 2] = Default::default();
    let (entered, suspended) = mpsc::channel();
    let gate = Arc::new(Gate {
        state: Mutex::default(),
        entered,
    });
    let source = Arc::new(Guest {
        owner: owners[0].clone(),
        gate: None,
        fail: false,
    });
    let target = Arc::new(Guest {
        owner: owners[1].clone(),
        gate: Some(gate.clone()),
        fail: outcome == Outcome::Failure,
    });
    let fiber = root.component_dyn(source.clone(), Value::Null).unwrap();
    let mut caller = Some(Box::pin(root.replace_component_async(source, target)));
    let (wake, wakes) = mpsc::channel();
    let waker = Waker::from(Arc::new(Caller(wake)));
    let mut cx = TaskContext::from_waker(&waker);
    let mut snapshots: [Option<Vec<OwnedFiber>>; 2] = Default::default();
    let mut owner = Some(0usize);
    let mut state = FiberState::Active;
    let timeout = Duration::from_secs(3);

    for step in steps {
        match *step {
            Step::Replace => {
                let progress = caller.as_mut().unwrap().as_mut().poll(&mut cx);
                if owner.is_none() || snapshots[1].is_some() {
                    assert!(matches!(progress, Poll::Ready(Err(_))), "{steps:?}");
                    caller = None;
                } else {
                    assert!(progress.is_pending(), "{steps:?}");
                    // Wait for apply to write its tentative value. It must
                    // stay invisible while the fiber is still loading.
                    suspended
                        .recv_timeout(timeout)
                        .expect("apply did not suspend");
                    owner = Some(1);
                    state = FiberState::Loading;
                    if outcome == Outcome::AbandonWaiter {
                        caller = None;
                    }
                }
            }
            Step::Finish => {
                gate.open();
                if owner == Some(1) {
                    state = if outcome == Outcome::Failure {
                        FiberState::Failed
                    } else {
                        FiberState::Active
                    };
                }
                assert_eq!(fiber.settle(timeout).state, state, "{steps:?}");
                if let Some(mut wait) = caller.take() {
                    // Polling after a blocking settle alone would mask a
                    // missing notification to the asynchronous caller.
                    assert!(wakes.recv_timeout(timeout).is_ok(), "lost wake: {steps:?}");
                    let Poll::Ready(result) = wait.as_mut().poll(&mut cx) else {
                        panic!("caller stalled: {steps:?} {outcome:?}");
                    };
                    assert_eq!(
                        result.is_ok(),
                        state == FiberState::Active,
                        "{steps:?} {outcome:?}"
                    );
                    if let Ok(handles) = result {
                        assert_eq!(handles.len(), 1);
                        assert_eq!(handles[0].id(), fiber.id());
                    }
                }
            }
            Step::Disconnect(i) => {
                owners[i].seal();
                snapshots[i] = Some(owners[i].snapshot());
            }
            Step::Sweep(i) => {
                for old in snapshots[i].as_ref().unwrap() {
                    assert_eq!(old.dispose(), owner == Some(i), "stale sweep: {steps:?}");
                }
                if owner == Some(i) {
                    state = FiberState::Disposed;
                    owner = None;
                    assert_eq!(fiber.settle(timeout).state, state, "{steps:?}");
                }
            }
        }
        assert_eq!(fiber.state(), state, "{steps:?} at {step:?} {outcome:?}");
        for (index, host) in owners.iter().enumerate() {
            assert_eq!(
                host.snapshot().len(),
                usize::from(owner == Some(index)),
                "{steps:?} at {step:?}"
            );
        }
        let published = root.get::<usize>("version").as_deref().copied();
        assert_eq!(
            published,
            owner.filter(|_| state == FiberState::Active),
            "{steps:?} at {step:?}"
        );
    }
    root.quiesce();
    assert!(root.installed_components().is_empty(), "{steps:?}");
    assert!(root.provided_services().is_empty(), "{steps:?}");
}

fn schedules(positions: &mut [usize; 3], trace: &mut Vec<Step>) -> usize {
    let sequences = [
        [Step::Replace, Step::Finish],
        [Step::Disconnect(0), Step::Sweep(0)],
        [Step::Disconnect(1), Step::Sweep(1)],
    ];
    if trace.len() == 6 {
        for outcome in [Outcome::Success, Outcome::Failure, Outcome::AbandonWaiter] {
            run(trace, outcome);
        }
        return 1;
    }
    let mut count = 0;
    for actor in 0..3 {
        if let Some(step) = sequences[actor].get(positions[actor]) {
            positions[actor] += 1;
            trace.push(*step);
            count += schedules(positions, trace);
            trace.pop();
            positions[actor] -= 1;
        }
    }
    count
}

#[test]
fn replacement_interleaved_with_both_disconnects() {
    assert_eq!(schedules(&mut [0; 3], &mut Vec::new()), 90);
}

#[test]
fn admission_races_old_cleanup_and_conditional_target_close() {
    struct Target(ComponentOwner, Arc<Barrier>);

    impl Component for Target {
        fn fiber_owner(&self) -> Option<ComponentOwner> {
            // Release the two competing threads at the last metadata
            // callback, after the registry selected the old binding.
            self.1.wait();
            Some(self.0.clone())
        }

        fn provides(&self) -> Vec<String> {
            vec!["version".into()]
        }

        fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
            ctx.set("version", Arc::new(1usize))?;
            Ok(())
        }
    }

    for _ in 0..32 {
        let root = Context::new();
        let old = ComponentOwner::default();
        let new = ComponentOwner::default();
        let source = Arc::new(Guest {
            owner: old.clone(),
            gate: None,
            fail: false,
        });
        let start = Arc::new(Barrier::new(3));
        let target = Arc::new(Target(new.clone(), start.clone()));
        let fiber = root.component_dyn(source.clone(), Value::Null).unwrap();
        old.seal();
        let snapshot = old.snapshot().pop().unwrap();
        let (replacement, disposed, closed) = std::thread::scope(|scope| {
            let sweep = scope.spawn(|| {
                start.wait();
                snapshot.dispose()
            });
            let close = scope.spawn(|| {
                start.wait();
                new.seal_if_empty()
            });
            let result = root.replace_component_and_wait(source, target);
            (result, sweep.join().unwrap(), close.join().unwrap())
        });
        root.quiesce();
        // Admission wins both races, or the old binding is disposed and
        // the empty target can close. No partial outcome is valid.
        assert_eq!(disposed, closed);
        assert_eq!(new.is_sealed(), closed);
        assert_eq!(replacement.is_err(), disposed, "{replacement:?}");
        assert!(old.snapshot().is_empty());
        if let Ok(handles) = replacement {
            assert_eq!(handles.len(), 1);
            assert_eq!(handles[0].id(), fiber.id());
            assert!(fiber.is_active());
            assert_eq!(root.get::<usize>("version").as_deref(), Some(&1));
            let bindings = new.snapshot();
            assert_eq!(bindings.len(), 1);
            assert_eq!(Some(bindings[0].id()), fiber.id());
            assert!(bindings[0].dispose());
        }
        assert_eq!(fiber.state(), FiberState::Disposed);
        assert!(new.snapshot().is_empty());
        assert!(root.installed_components().is_empty());
        assert!(root.provided_services().is_empty());
    }
}
