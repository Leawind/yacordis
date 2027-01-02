//! Execution-time cancellation signal (upstream cordis #441/#480) and
//! work-registration lifecycle interactions.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);

/// A real executor's waker may own an entire task, including request buffers.
#[derive(Default)]
struct Task(AtomicBool);

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

fn watch_state(
    fiber: &FiberHandle,
    target: FiberState,
) -> impl Fn() -> (bool, Poll<bool>) + 'static {
    let task = Arc::new(Task::default());
    let waker = Waker::from(task.clone());
    let mut wait = fiber.wait_for_async(target);
    assert!(
        wait.as_mut()
            .poll(&mut TaskContext::from_waker(&waker))
            .is_pending()
    );
    let wait = Mutex::new(wait);
    move || {
        let woke = task.0.load(Ordering::Acquire);
        let poll = wait
            .lock()
            .unwrap()
            .as_mut()
            .poll(&mut TaskContext::from_waker(&waker));
        (woke, poll)
    }
}

#[test]
fn load_and_rollback_wake_waiters_before_component_code_runs() {
    let root = Context::new();
    let (tx, rx) = mpsc::channel();
    let consumer = root
        .inject(Inject::required(&["db"]), move |ctx| {
            let unloading = watch_state(&ctx.fiber(), FiberState::Unloading);
            let tx = tx.clone();
            ctx.effect("probe rollback", |_| {
                Ok(Box::new(move || tx.send(unloading()).unwrap()) as Disposer)
            })?;
            Err(ComponentError::new("rollback"))
        })
        .unwrap();
    let loading = watch_state(&consumer, FiberState::Loading);
    let (tx, observed) = mpsc::channel();
    let (status, changes) = mpsc::channel();
    let id = consumer.id();
    root.on("internal/status", move |_, args| {
        if args[0]["id"].as_u64() == id {
            status.send(json!([args[1], args[0]["state"]])).unwrap();
            if args[0]["state"] == "loading" {
                tx.send(loading()).unwrap();
            }
        }
        None
    })
    .unwrap();
    root.provide(&["db"], |_| Ok(())).unwrap();
    assert_eq!(consumer.state(), FiberState::Failed);
    assert_eq!(observed.try_recv().unwrap(), (true, Poll::Ready(true)));
    assert_eq!(rx.try_recv().unwrap(), (true, Poll::Ready(true)));
    assert_eq!(
        changes.try_iter().collect::<Vec<_>>(),
        [
            json!(["pending", "loading"]),
            json!(["loading", "unloading"]),
            json!(["unloading", "failed"]),
        ]
    );
}

#[test]
fn both_update_paths_wake_waiters_before_validation() {
    for asynchronous in [false, true] {
        let root = Context::new();
        let fiber = root.provide(&[], |_| Ok(())).unwrap();
        let updating = watch_state(&fiber, FiberState::Updating);
        let (tx, rx) = mpsc::channel();
        root.middleware("internal/update", move |_, value, next| {
            tx.send(updating()).unwrap();
            next.call(value)
        })
        .unwrap();
        if asynchronous {
            let mut update = fiber.update_async(json!(1));
            assert!(matches!(
                update
                    .as_mut()
                    .poll(&mut TaskContext::from_waker(Waker::noop())),
                Poll::Ready(Ok(()))
            ));
        } else {
            fiber.update(json!(1)).unwrap();
        }
        assert_eq!(
            rx.try_recv().unwrap(),
            (true, Poll::Ready(true)),
            "async={asynchronous}"
        );
    }
}

#[test]
fn abandoning_waits_does_not_retain_tasks_until_the_next_transition() {
    let root = Context::new();
    let owner = root.provide(&[], |_| Ok(())).unwrap();
    let mut tasks = Vec::new();
    for _ in 0..64 {
        let task = Arc::new(Task::default());
        tasks.push(Arc::downgrade(&task));
        let mut wait = owner.wait_for_async(FiberState::Disposed);
        let waker = Waker::from(task);
        assert!(
            wait.as_mut()
                .poll(&mut TaskContext::from_waker(&waker))
                .is_pending()
        );
    }
    assert!(owner.is_active());
    assert_eq!(tasks.iter().filter(|t| t.strong_count() != 0).count(), 0);
}

#[test]
fn repolling_with_a_new_waker_releases_the_old_task_while_still_pending() {
    let root = Context::new();
    let owner = root.provide(&[], |_| Ok(())).unwrap();
    let mut wait = owner.wait_for_async(FiberState::Disposed);
    let old = Arc::new(Task::default());
    let weak = Arc::downgrade(&old);
    let old = Waker::from(old);
    assert!(
        wait.as_mut()
            .poll(&mut TaskContext::from_waker(&old))
            .is_pending()
    );
    drop(old);
    let next = Arc::new(Task::default());
    let waker = Waker::from(next.clone());
    let mut cx = TaskContext::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    assert!(weak.upgrade().is_none());
    assert!(owner.dispose());
    assert!(next.0.load(Ordering::Acquire));
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(true));
}

#[test]
fn moving_and_cancelling_one_waiter_preserves_its_sibling() {
    let root = Context::new();
    let owner = root.provide(&[], |_| Ok(())).unwrap();
    let mut first = owner.wait_for_async(FiberState::Disposed);
    let mut second = owner.wait_for_async(FiberState::Pending);
    let shared = Arc::new(Task::default());
    let waker = Waker::from(shared.clone());
    let mut cx = TaskContext::from_waker(&waker);
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let moved = Arc::new(Task::default());
    let other = Waker::from(moved.clone());
    assert!(
        first
            .as_mut()
            .poll(&mut TaskContext::from_waker(&other))
            .is_pending()
    );
    drop(first);
    drop(other);
    assert_eq!(Arc::strong_count(&moved), 1);
    assert!(owner.dispose());
    assert!(shared.0.load(Ordering::Acquire));
    assert!(!moved.0.load(Ordering::Acquire));
    assert_eq!(second.as_mut().poll(&mut cx), Poll::Ready(false));
}

#[test]
fn state_waiters_release_the_fiber_when_the_runtime_goes_away() {
    let root = Context::new();
    let owner = root.provide(&[], |_| Ok(())).unwrap();
    let token = owner.signal();
    let disposed = watch_state(&owner, FiberState::Disposed);
    let pending = watch_state(&owner, FiberState::Pending);
    let mut snapshot = owner.settled();
    drop(root);
    assert!(token.is_cancelled());
    assert_eq!(disposed(), (true, Poll::Ready(true)));
    assert_eq!(pending(), (true, Poll::Ready(false)));
    let mut cx = TaskContext::from_waker(Waker::noop());
    let Poll::Ready(view) = snapshot.as_mut().poll(&mut cx) else {
        panic!("a dropped runtime cannot make further progress");
    };
    assert_eq!(view.state, FiberState::Disposed);
    assert!(view.is_settled());
    assert!(owner.name().is_none());
    assert!(!owner.dispose());
}

#[test]
fn disposal_ends_impossible_waits_even_when_an_operation_keeps_the_fiber_alive() {
    let root = Context::new();
    let owner = root.provide(&[], |_| Ok(())).unwrap();
    let _unpolled_restart = owner.restart_async();
    let mut wait = owner.wait_for_async(FiberState::Pending);
    assert!(owner.dispose());
    assert!(owner.name().is_some(), "exercise the live allocation path");
    assert!(owner.wait_for(FiberState::Disposed, Duration::ZERO));
    let start = Instant::now();
    assert!(!owner.wait_for(FiberState::Pending, TIMEOUT * 2));
    assert!(start.elapsed() < TIMEOUT, "waited for an unreachable state");
    assert_eq!(
        wait.as_mut()
            .poll(&mut TaskContext::from_waker(Waker::noop())),
        Poll::Ready(false)
    );
}

#[test]
fn root_is_active_and_non_live_fibers_return_cancelled() {
    let ctx = Context::new();
    let root = ctx.fiber().signal();
    assert!(!root.is_cancelled(), "root starts active");

    let pending = ctx
        .inject(Inject::required(&["missing"]), |_: &Context| Ok(()))
        .expect("install pending");
    assert_eq!(pending.state(), FiberState::Pending);
    assert!(pending.signal().is_cancelled());

    let failed = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("boom")) },
            json!(null),
        )
        .expect("install failed");
    assert_eq!(failed.state(), FiberState::Failed);
    assert!(failed.signal().is_cancelled());

    let active = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!(null),
        )
        .expect("install active");
    let signal = active.signal();
    assert!(!signal.is_cancelled());
    active.dispose();
    assert!(
        signal.is_cancelled(),
        "dispose cancels the current execution signal"
    );
    assert!(active.signal().is_cancelled());
}

#[test]
fn each_load_gets_a_fresh_signal() {
    let ctx = Context::new();
    let seen = Arc::new(Mutex::new(Vec::<CancellationToken>::new()));
    let seen_body = seen.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                seen_body.lock().unwrap().push(ctx.fiber().signal());
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let first = seen.lock().unwrap()[0].clone();
    assert!(!first.is_cancelled());
    assert!(!handle.signal().is_cancelled());

    handle.restart().expect("restart");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let second = seen[1].clone();
    assert!(
        first.is_cancelled(),
        "the previous load's token is cancelled"
    );
    assert!(!second.is_cancelled(), "a new load gets a fresh token");
    assert!(!handle.signal().is_cancelled());
    drop(seen);

    handle.dispose();
    assert!(second.is_cancelled());
}

#[test]
fn unload_and_failed_rollback_cancel_before_rollback() {
    let ctx = Context::new();
    let observed = Arc::new(Mutex::new(Vec::<(&'static str, bool)>::new()));
    let token_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let token_body = token_slot.clone();
    let observed_body = observed.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let signal = ctx.fiber().signal();
                *token_body.lock().unwrap() = Some(signal.clone());
                let observed = observed_body.clone();
                ctx.effect("probe", move |_| {
                    let observed = observed.clone();
                    let signal = signal.clone();
                    Ok(Some(Box::new(move || {
                        observed
                            .lock()
                            .unwrap()
                            .push(("dispose", signal.is_cancelled()));
                    }) as Disposer))
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let signal = token_slot.lock().unwrap().clone().expect("signal");
    assert!(!signal.is_cancelled());
    handle.dispose();
    assert!(signal.is_cancelled());
    assert_eq!(*observed.lock().unwrap(), vec![("dispose", true)]);

    let failed_observed = Arc::new(Mutex::new(Vec::<bool>::new()));
    let failed_token = Arc::new(Mutex::new(None::<CancellationToken>));
    let token_body = failed_token.clone();
    let observed_body = failed_observed.clone();
    let failed = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let signal = ctx.fiber().signal();
                *token_body.lock().unwrap() = Some(signal.clone());
                let observed = observed_body.clone();
                ctx.effect("probe", move |_| {
                    let observed = observed.clone();
                    let signal = signal.clone();
                    Ok(Some(Box::new(move || {
                        observed.lock().unwrap().push(signal.is_cancelled());
                    }) as Disposer))
                })?;
                Err(ComponentError::new("boom"))
            },
            json!(null),
        )
        .expect("install failing");
    assert_eq!(failed.state(), FiberState::Failed);
    let signal = failed_token.lock().unwrap().clone().expect("signal");
    assert!(signal.is_cancelled(), "failure rollback cancels first");
    assert_eq!(*failed_observed.lock().unwrap(), vec![true]);
    assert!(failed.signal().is_cancelled());
}

#[test]
fn unload_cancels_signal_before_draining_work() {
    let ctx = Context::new();
    let token_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let token_body = token_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *token_body.lock().unwrap() = Some(ctx.fiber().signal());
                let release_rx = release_rx.clone();
                let started_tx = started_tx.clone();
                ctx.run_blocking(
                    "blocked",
                    move |_| {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work");
                        Ok(json!(null))
                    },
                    |_, _| {},
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work started");
    let signal = token_slot.lock().unwrap().clone().expect("signal");
    assert!(!signal.is_cancelled());

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must cancel the signal");
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        disposed_rx.try_recv().is_err(),
        "unload waits for the in-flight work before rolling back"
    );
    release_tx.send(()).expect("release work");
    assert!(disposed_rx.recv_timeout(TIMEOUT).expect("dispose finished"));
    disposer.join().expect("join disposer");
    assert_eq!(handle.state(), FiberState::Disposed);
}

#[test]
fn manual_work_cancel_is_isolated() {
    let ctx = Context::new();
    let handles: Arc<Mutex<Vec<WorkHandle>>> = Arc::default();
    let (out1_tx, out1_rx) = mpsc::channel::<&'static str>();
    let (out2_tx, out2_rx) = mpsc::channel::<&'static str>();
    let (release2_tx, release2_rx) = mpsc::channel::<()>();
    let release2_rx = Arc::new(Mutex::new(release2_rx));
    let handles_body = handles.clone();
    let fiber = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let out1_tx = out1_tx.clone();
                let h1 = ctx.run_blocking(
                    "one",
                    |token| {
                        while !token.is_cancelled() {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = out1_tx.send(match outcome {
                            WorkOutcome::Cancelled => "cancelled",
                            _ => "other",
                        });
                    },
                )?;
                let release2_rx = release2_rx.clone();
                let out2_tx = out2_tx.clone();
                let h2 = ctx.run_blocking(
                    "two",
                    move |_| {
                        release2_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work two");
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = out2_tx.send(match outcome {
                            WorkOutcome::Done(_) => "done",
                            _ => "other",
                        });
                    },
                )?;
                let mut handles = handles_body.lock().unwrap();
                handles.push(h1);
                handles.push(h2);
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let signal = fiber.signal();
    assert!(!signal.is_cancelled());

    handles.lock().unwrap()[0].cancel();
    assert_eq!(
        out1_rx.recv_timeout(TIMEOUT).expect("work one cancelled"),
        "cancelled"
    );
    assert!(
        !signal.is_cancelled(),
        "cancelling one work must not cancel the fiber signal"
    );
    assert!(out2_rx.try_recv().is_err(), "work two is still running");
    release2_tx.send(()).expect("release work two");
    assert_eq!(
        out2_rx.recv_timeout(TIMEOUT).expect("work two done"),
        "done"
    );
    assert!(!signal.is_cancelled());
    fiber.dispose();
}

#[test]
fn completion_callback_can_dispose_during_unload_without_deadlock() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (cb_tx, cb_rx) = mpsc::channel::<&'static str>();
    let signal_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let slot = signal_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.fiber().signal());
                let release_rx = release_rx.clone();
                let started_tx = started_tx.clone();
                let cb_tx = cb_tx.clone();
                ctx.run_blocking(
                    "blocked",
                    move |_| {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work");
                        Ok(json!(null))
                    },
                    move |ctx, _| {
                        cb_tx.send("callback-start").unwrap();
                        // The cross-thread unload is waiting for this
                        // callback while holding the lifecycle gate; these
                        // calls must not deadlock or nest the drain yield.
                        let _ = ctx.fiber().dispose();
                        let _ = ctx.fiber().dispose();
                        assert!(matches!(
                            ctx.fiber().restart(),
                            Err(CordisError::InactiveContext { .. })
                        ));
                        cb_tx.send("callback-end").unwrap();
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work started");
    let signal = signal_slot.lock().unwrap().clone().expect("signal");

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must start");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).expect("release work");
    assert_eq!(
        cb_rx.recv_timeout(TIMEOUT).expect("callback start"),
        "callback-start"
    );
    assert_eq!(
        cb_rx.recv_timeout(TIMEOUT).expect("callback end"),
        "callback-end"
    );
    assert!(
        disposed_rx
            .recv_timeout(TIMEOUT)
            .expect("dispose completes")
    );
    disposer.join().expect("join disposer");
}

#[test]
fn parallel_completion_callbacks_can_use_lifecycle_during_unload() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (cb_tx, cb_rx) = mpsc::channel::<&'static str>();
    let signal_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let slot = signal_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.fiber().signal());
                for _ in 0..2 {
                    let started_tx = started_tx.clone();
                    let release_rx = release_rx.clone();
                    let cb_tx = cb_tx.clone();
                    ctx.run_blocking(
                        "parallel",
                        move |_| {
                            started_tx.send(()).unwrap();
                            release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(TIMEOUT)
                                .expect("release work");
                            Ok(json!(null))
                        },
                        move |ctx, _| {
                            // Both callbacks race for the yielded lifecycle
                            // gate; a missed wake would hang the unload.
                            let _ = ctx.fiber().dispose();
                            cb_tx.send("callback").unwrap();
                        },
                    )?;
                }
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work 1 started");
    started_rx.recv_timeout(TIMEOUT).expect("work 2 started");
    let signal = signal_slot.lock().unwrap().clone().expect("signal");

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must start");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).expect("release work 1");
    release_tx.send(()).expect("release work 2");
    assert_eq!(cb_rx.recv_timeout(TIMEOUT).expect("callback 1"), "callback");
    assert_eq!(cb_rx.recv_timeout(TIMEOUT).expect("callback 2"), "callback");
    assert!(
        disposed_rx
            .recv_timeout(TIMEOUT)
            .expect("dispose completes")
    );
    disposer.join().expect("join disposer");
}
