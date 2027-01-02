//! Asynchronous component lifecycle, async validation, structured
//! cancellation, `Service` + `caller` attribution, `Schema::merge`, and
//! `#[track_caller]` component stacks.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};
use yacordis::prelude::*;

struct ThreadWaker(thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

#[test]
fn suspended_effect_collects_emitter_middleware_and_error_subscriptions() {
    struct Pipeline;
    impl Cascade for Pipeline {
        const NAME: &'static str = "scope";
        type Value = i32;
    }
    let root = Context::new();
    let emitter = EventEmitter::new(&root);
    let mut owned = Vec::new();
    let gate = Gate::new();
    let ready = gate.clone();
    let hooks = &mut owned;
    let mut setup = Box::pin(root.effect_async("async scope", |ctx| async move {
        ready.wait().await;
        let bound = emitter.bind(&ctx).unwrap();
        hooks.push(ctx.on_component_error(|_, _, _| {})?);
        hooks.push(ctx.middleware_typed::<Pipeline>(|_, value, next| next.call(value))?);
        hooks.push(ctx.events().on("probe", |_, _| None)?);
        hooks.push(ctx.component_events().once("probe", |_, _| None)?);
        hooks.push(EventEmitter::new(&ctx).on("probe", |_, _| None)?);
        hooks.push(bound.on("probe", |_, _| None)?);
        hooks.push(bound.middleware("pipe", |_, value, next| next.call(value))?);
        hooks.push(bound.middleware_typed_prepend::<Pipeline>(|_, value, next| next.call(value))?);
        Ok(())
    }));
    assert!(
        setup
            .as_mut()
            .poll(&mut TaskContext::from_waker(Waker::noop()))
            .is_pending()
    );
    gate.open();
    let handle = block_on(setup).unwrap();
    assert!(owned.iter().all(EffectHandle::is_alive));
    handle.dispose();
    for hook in owned {
        assert!(
            !hook.is_alive(),
            "subscription survived its scope: {}",
            hook.label()
        );
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => thread::park(),
        }
    }
}

#[derive(Clone)]
struct Gate {
    inner: Arc<Mutex<(bool, Vec<Waker>)>>,
}

impl Gate {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new((false, Vec::new()))),
        }
    }

    fn open(&self) {
        let wakers = {
            let mut g = self.inner.lock().unwrap();
            g.0 = true;
            std::mem::take(&mut g.1)
        };
        for w in wakers {
            w.wake();
        }
    }

    fn wait(&self) -> GateFuture {
        GateFuture {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct GateFuture {
    inner: Arc<Mutex<(bool, Vec<Waker>)>>,
}

impl Future for GateFuture {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let mut g = self.inner.lock().unwrap();
        if g.0 {
            Poll::Ready(())
        } else {
            g.1.push(cx.waker().clone());
            Poll::Pending
        }
    }
}

fn poll_once<F: Future + ?Sized>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
    fut.as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()))
}

#[test]
fn a_suspended_setup_cannot_attach_to_a_replacement_or_write_its_services() {
    let root = Context::new();
    let (send, recv) = std::sync::mpsc::channel();
    let source = Arc::new(provider(&["svc"], move |ctx: &Context, _: &Value| {
        send.send(ctx.clone()).unwrap();
        Ok(())
    }));
    let target = Arc::new(provider(&["svc"], |ctx: &Context, _: &Value| {
        ctx.set("svc", Arc::new(json!("replacement")))?;
        Ok(())
    }));
    let fiber = root.component_dyn(source.clone(), Value::Null).unwrap();
    let ctx = recv.recv_timeout(Duration::from_secs(3)).unwrap();
    let gate = Gate::new();
    let resume = gate.clone();
    let (send, recv) = std::sync::mpsc::channel();
    let mut setup = Box::pin(ctx.effect_async("suspended", |inner| async move {
        inner.on("temporary", |_, _| Some(json!(1)))?;
        resume.wait().await;
        let wrote = inner.set("svc", Arc::new(json!("stale"))).is_ok();
        let attached = inner.on("late", |_, _| Some(json!(2))).is_ok();
        Ok(Box::new(move || send.send((wrote, attached)).unwrap()) as Disposer)
    }));
    assert!(poll_once(setup.as_mut()).is_pending());
    assert_eq!(root.bail("temporary", &Value::Null), Some(json!(1)));
    root.replace_component(source, target).unwrap();
    let survived = root.bail("temporary", &Value::Null);
    gate.open();
    let result = block_on(setup);
    assert_eq!(*root.get::<Value>("svc").unwrap(), "replacement");
    assert_eq!(survived, None);
    assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
    assert_eq!(recv.try_recv().unwrap(), (false, false));
    assert_eq!(root.bail("late", &Value::Null), None);
    assert!(fiber.is_active());
    fiber.dispose();
}

#[test]
fn late_async_cleanup_survives_dropping_the_setup_waiter() {
    let root = Context::new();
    let (send, recv) = std::sync::mpsc::channel();
    let owner = root
        .component(
            move |ctx: &Context, _: &Value| {
                send.send(ctx.clone()).unwrap();
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    let view = recv.try_recv().unwrap();
    let paused = Gate::new();
    let finish = Gate::new();
    let ready = paused.clone();
    let release = finish.clone();
    let (send, done) = std::sync::mpsc::channel();
    let mut setup = Box::pin(view.effect_async("pending", |inner| async move {
        inner.provide(&["transient"], |ctx| {
            ctx.set("transient", Arc::new(1))?;
            Ok(())
        })?;
        ready.wait().await;
        let cleanup: yacordis::AsyncDisposer = Box::new(move || {
            Box::pin(async move {
                release.wait().await;
                send.send(()).unwrap();
            })
        });
        Ok(cleanup)
    }));
    assert!(poll_once(setup.as_mut()).is_pending());
    assert!(root.has("transient"));
    owner.dispose();
    assert!(!root.has("transient"));
    paused.open();
    assert!(poll_once(setup.as_mut()).is_pending());
    drop(setup);
    finish.open();
    done.recv_timeout(Duration::from_secs(3)).unwrap();
    block_on(root.quiesce_async());
    assert!(root.installed_components().is_empty());
}

#[test]
fn blocking_replacement_reports_supersession_while_the_successor_is_still_loading() {
    struct Suspended(std::sync::mpsc::Sender<()>);
    impl AsyncComponent for Suspended {
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            let send = self.0.clone();
            Box::pin(async move {
                let _ = send.send(());
                std::future::pending().await
            })
        }
    }
    let root = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let fiber = root.component_dyn(old.clone(), Value::Null).unwrap();
    let (send, entered) = std::sync::mpsc::channel();
    let waiting = Arc::new(AsyncAdapter::new(Suspended(send.clone())));
    let next = Arc::new(AsyncAdapter::new(Suspended(send)));
    let (complete, result) = std::sync::mpsc::channel();
    let timeout = Duration::from_secs(3);
    let observed = thread::scope(|scope| {
        scope.spawn(|| {
            let status = root.replace_component_and_wait(old, waiting.clone());
            let _ = complete.send(status);
        });
        entered.recv_timeout(timeout).unwrap();
        root.replace_component(waiting.clone(), next).unwrap();
        entered.recv_timeout(timeout).unwrap();
        let observed = result.recv_timeout(timeout);
        fiber.dispose();
        observed
    });
    let error = observed.unwrap().unwrap_err();
    assert!(error.to_string().contains("superseded"), "{error}");
}

#[test]
fn pure_rust_disposal_while_awaiting_replace_should_report_supersession() {
    struct Pending;
    impl AsyncComponent for Pending {
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            Box::pin(std::future::pending())
        }
    }
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let fiber = ctx.component_dyn(old.clone(), Value::Null).unwrap();
    let mut op = Box::pin(ctx.replace_component_async(old, Arc::new(AsyncAdapter::new(Pending))));
    assert!(poll_once(op.as_mut()).is_pending());
    assert!(block_on(fiber.dispose_async()));
    let err = block_on(op).expect_err("a disposed target cannot complete replacement");
    assert!(err.to_string().contains("superseded"), "{err}");
    assert_eq!(fiber.state(), FiberState::Disposed);
}

#[test]
fn suspended_batch_cannot_replace_a_later_member_that_changed_away_and_back() {
    struct Delayed(Gate);
    impl AsyncComponent for Delayed {
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            let gate = self.0.clone();
            Box::pin(async move {
                gate.wait().await;
                Ok(())
            })
        }
    }
    let ctx = Context::new();
    let source: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let other: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let first = ctx.component_dyn(source.clone(), json!(1)).unwrap();
    let second = ctx.component_dyn(source.clone(), json!(2)).unwrap();
    let gate = Gate::new();
    let target = Arc::new(AsyncAdapter::new(Delayed(gate.clone())));
    let mut op = Box::pin(ctx.replace_component_async(source.clone(), target));
    assert!(poll_once(op.as_mut()).is_pending());
    let moved = ctx
        .replace_component(source.clone(), other.clone())
        .unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].id(), second.id());
    ctx.replace_component(other.clone(), source.clone())
        .unwrap();
    gate.open();
    assert!(
        block_on(op).is_err(),
        "stale batch replaced a later generation"
    );
    assert!(first.is_active());
    let remaining = ctx.replace_component(source, other).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id(), second.id());
}

#[test]
fn replacing_a_batch_rechecks_members_that_settled_before_the_last_one() {
    struct Delayed(Gate);
    impl AsyncComponent for Delayed {
        fn apply(&self, _: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            let gate = self.0.clone();
            Box::pin(async move {
                if config == json!(2) {
                    gate.wait().await;
                }
                Ok(())
            })
        }
    }
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let first = ctx.component_dyn(old.clone(), json!(1)).unwrap();
    let second = ctx.component_dyn(old.clone(), json!(2)).unwrap();
    let gate = Gate::new();
    let target = Arc::new(AsyncAdapter::new(Delayed(gate.clone())));
    let mut op = Box::pin(ctx.replace_component_async(old, target));
    assert!(poll_once(op.as_mut()).is_pending());
    // A build that schedules even the immediately-ready apply may suspend
    // the first poll before advancing to the second member.
    assert_eq!(
        first.settle(Duration::from_secs(3)).state,
        FiberState::Active
    );
    assert!(poll_once(op.as_mut()).is_pending());
    assert!(block_on(first.dispose_async()));
    gate.open();
    assert!(block_on(op).is_err());
    assert_eq!(second.state(), FiberState::Active);
}

#[test]
fn updating_during_load_never_publishes_stale_config() {
    struct Loader(Gate, Gate);
    impl AsyncComponent for Loader {
        fn provides(&self) -> Vec<String> {
            vec!["partial".into(), "seen".into()]
        }
        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            let (entered, release) = (self.0.clone(), self.1.clone());
            Box::pin(async move {
                ctx.set("partial", Arc::new(config.clone()))?;
                if config == json!(1) {
                    entered.open();
                    release.wait().await;
                }
                ctx.set("seen", Arc::new(config))?;
                Ok(())
            })
        }
    }
    let ctx = Context::new();
    let (entered, release) = (Gate::new(), Gate::new());
    let h = ctx
        .component_async_impl(Loader(entered.clone(), release.clone()), json!(1))
        .unwrap();
    block_on(entered.wait());
    let previous = h.signal();
    h.update(json!(2)).unwrap();
    release.open();
    assert_eq!(h.settle(Duration::from_secs(3)).state, FiberState::Active);
    assert_eq!(h.config(), Some(json!(2)));
    for name in ["partial", "seen"] {
        assert_eq!(*ctx.get::<Value>(name).unwrap(), json!(2));
    }
    assert!(previous.is_cancelled());
    h.dispose();
}

#[test]
fn withdrawing_a_service_aborts_a_suspended_consumer_before_provider_cleanup() {
    struct Waiting(Gate);
    impl AsyncComponent for Waiting {
        fn inject(&self) -> Inject {
            Inject::required(&["db"])
        }
        fn apply(&self, ctx: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            let entered = self.0.clone();
            Box::pin(async move {
                assert!(ctx.get::<Value>("db").is_some());
                entered.open();
                std::future::pending().await
            })
        }
    }
    let ctx = Context::new();
    let provider = ctx
        .provide(&["db"], |c| {
            c.set("db", Arc::new(json!(1)))?;
            Ok(())
        })
        .unwrap();
    let entered = Gate::new();
    let consumer = ctx
        .component_async_impl(Waiting(entered.clone()), Value::Null)
        .unwrap();
    block_on(entered.wait());
    let signal = consumer.signal();
    let mut teardown = provider.dispose_async();
    let result = poll_once(teardown.as_mut());
    assert_eq!(
        provider.settle(Duration::from_secs(3)).state,
        FiberState::Disposed
    );
    if result.is_pending() {
        assert!(block_on(teardown));
    }
    assert!(signal.is_cancelled());
    let view = consumer.settle(Duration::from_secs(3));
    assert_eq!(view.state, FiberState::Pending);
    assert_eq!(view.missing, ["db"]);
    consumer.dispose();
}

#[test]
fn replacement_retires_a_suspended_validator_or_load() {
    struct Waiting(Gate, bool);
    impl AsyncComponent for Waiting {
        fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
            if self.1 {
                self.0.open();
                return MaybeAsync::Pending(Box::pin(std::future::pending()));
            }
            MaybeAsync::Ready(Ok(raw))
        }
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            let entered = self.0.clone();
            Box::pin(async move {
                entered.open();
                std::future::pending().await
            })
        }
    }
    struct Replacement(bool);
    impl AsyncComponent for Replacement {
        fn provides(&self) -> Vec<String> {
            vec!["new".into()]
        }
        fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
            if self.0 {
                MaybeAsync::Pending(Box::pin(async move { Ok(raw) }))
            } else {
                MaybeAsync::Ready(Ok(raw))
            }
        }
        fn apply(&self, ctx: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            Box::pin(async move {
                ctx.set("new", Arc::new(json!(true)))?;
                Ok(())
            })
        }
    }
    for (validating, async_replacement) in [(true, false), (false, true), (false, false)] {
        let ctx = Context::new();
        let entered = Gate::new();
        let old: Arc<dyn Component> =
            Arc::new(AsyncAdapter::new(Waiting(entered.clone(), validating)));
        let h = ctx.component_dyn(old.clone(), json!(1)).unwrap();
        block_on(entered.wait());
        let new = Arc::new(AsyncAdapter::new(Replacement(async_replacement)));
        ctx.replace_component(old, new).unwrap();
        assert_eq!(h.settle(Duration::from_secs(3)).state, FiberState::Active);
        assert!(ctx.get::<Value>("new").is_some());
        h.dispose();
        block_on(ctx.quiesce_async());
    }
}

#[test]
fn rejected_config_restart_async_returns_the_cached_error_without_relocking() {
    struct Reject;
    impl Component for Reject {
        fn schema(&self) -> Option<Schema> {
            Some(Schema::string())
        }
    }
    let ctx = Context::new();
    let h = ctx.component(Reject, Value::Null).unwrap();
    let expected = h.restart().unwrap_err().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        tx.send(block_on(h.restart_async()).unwrap_err().to_string())
            .unwrap();
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), expected);
}

struct PanicOnDrop<F> {
    inner: F,
    trace: std::sync::mpsc::Sender<&'static str>,
}

impl<F: Future + Unpin> Future for PanicOnDrop<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

impl<F> Drop for PanicOnDrop<F> {
    fn drop(&mut self) {
        let _ = self.trace.send("drop");
        panic!("future drop failed");
    }
}

#[test]
fn async_disposer_drop_panic_preserves_rollback_and_dispose_waiters() {
    use std::sync::mpsc;

    let root = Context::new();
    let (report, errors) = mpsc::channel();
    root.on_component_error(move |_, owner, message| {
        report.send((owner.id(), message.to_owned())).unwrap();
    })
    .unwrap();
    let release = Gate::new();
    let finish = Gate::new();
    let (trace, steps) = mpsc::channel();
    let (send, contexts) = mpsc::channel();
    let owner = root
        .inject(Inject::none(), move |ctx| {
            send.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    // Attach after setup so a parent effect cannot catch the escaping panic
    // and mask a stuck fiber transition.
    let ctx = contexts.try_recv().unwrap();
    let ready = release.wait();
    let wait = finish.wait();
    let effect = ctx
        .effect("fragile cleanup", move |_| {
            let log = trace.clone();
            let head: AsyncDisposer = Box::new(move || {
                Box::pin(PanicOnDrop {
                    inner: ready,
                    trace: log,
                })
            });
            let tail: AsyncDisposer = Box::new(move || {
                Box::pin(async move {
                    trace.send("tail started").unwrap();
                    wait.await;
                    trace.send("tail finished").unwrap();
                })
            });
            Ok(EffectOutcome::AsyncMany(vec![tail, head]))
        })
        .unwrap();
    let mut primary = owner.dispose_async();
    assert!(poll_once(primary.as_mut()).is_pending());
    let mut repeat = owner.dispose_async();
    let mut rollback = effect.dispose_async();
    let mut settled = owner.settled();
    assert!(poll_once(repeat.as_mut()).is_pending());
    assert!(poll_once(rollback.as_mut()).is_pending());
    assert!(poll_once(settled.as_mut()).is_pending());
    assert_eq!(owner.state(), FiberState::Unloading);

    release.open();
    let timeout = Duration::from_secs(3);
    assert_eq!(steps.recv_timeout(timeout), Ok("drop"));
    assert_eq!(steps.recv_timeout(timeout), Ok("tail started"));
    assert!(poll_once(primary.as_mut()).is_pending());
    assert!(poll_once(repeat.as_mut()).is_pending());
    assert!(poll_once(rollback.as_mut()).is_pending());
    assert!(poll_once(settled.as_mut()).is_pending());
    assert!(errors.try_recv().is_err());

    finish.open();
    let (send, done) = mpsc::channel();
    thread::spawn(move || {
        let result = (block_on(primary), block_on(repeat));
        block_on(rollback);
        let state = block_on(settled).state;
        block_on(root.quiesce_async());
        send.send((result, state)).unwrap();
    });
    assert_eq!(
        done.recv_timeout(timeout),
        Ok(((true, false), FiberState::Disposed))
    );
    effect.dispose();
    assert_eq!(steps.try_iter().collect::<Vec<_>>(), ["tail finished"]);
    let (id, error) = errors.try_recv().unwrap();
    assert_eq!(id, owner.id());
    assert!(
        error.contains("disposers of effect `fragile cleanup` failed: future drop failed"),
        "{error}"
    );
    assert!(errors.try_recv().is_err());
}

#[test]
fn nested_async_disposer_failures_are_aggregated_in_rollback_order() {
    use std::sync::mpsc;

    let root = Context::new();
    let (report, errors) = mpsc::channel();
    root.on_component_error(move |_, _, message| report.send(message.to_owned()).unwrap())
        .unwrap();
    let (trace, steps) = mpsc::channel();
    let outer = root
        .effect("outer", |ctx| {
            ctx.effect("inner", |ctx| {
                let tail = trace.clone();
                ctx.effect("tail", |_| {
                    Ok(EffectOutcome::from_maybe_async(move || {
                        MaybeAsync::Pending(Box::pin(async move { tail.send("tail").unwrap() }))
                    }))
                })?;
                let log = trace.clone();
                let drop_failure: AsyncDisposer = Box::new(move || {
                    Box::pin(PanicOnDrop {
                        inner: std::future::ready(()),
                        trace: log,
                    })
                });
                let poll_failure: AsyncDisposer = Box::new(move || {
                    Box::pin(PanicOnDrop {
                        inner: std::future::poll_fn(|_| panic!("poll failed")),
                        trace,
                    })
                });
                Ok(EffectOutcome::AsyncMany(vec![drop_failure, poll_failure]))
            })?;
            Ok(())
        })
        .unwrap();

    outer.dispose();
    assert_eq!(
        steps.try_iter().collect::<Vec<_>>(),
        ["drop", "drop", "tail"]
    );
    let error = errors.try_recv().unwrap();
    assert!(
        error.contains(
            "disposers of effect `inner` failed: 2 disposers panicked: poll failed; future drop failed"
        ),
        "{error}"
    );
    assert!(errors.try_recv().is_err());
}

#[test]
fn async_setup_drop_panic_rolls_back_returned_and_registered_cleanup() {
    let root = Context::new();
    let (trace, steps) = std::sync::mpsc::channel();
    let result = block_on(root.effect_async("setup", move |ctx| {
        let log = trace.clone();
        ctx.effect("registered", |_| {
            Ok(Box::new(move || log.send("registered").unwrap()) as Disposer)
        })
        .unwrap();
        let log = trace.clone();
        let returned: AsyncDisposer =
            Box::new(move || Box::pin(async move { log.send("returned").unwrap() }));
        PanicOnDrop {
            inner: std::future::ready(Ok(returned)),
            trace,
        }
    }));
    let error = result.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("async effect panicked: future drop failed"),
        "{error}"
    );
    assert_eq!(
        steps.try_iter().collect::<Vec<_>>(),
        ["drop", "returned", "registered"]
    );
}

#[test]
fn abandoning_an_effect_waiter_does_not_abandon_rollback() {
    let ctx = Context::new();
    let release = Gate::new();
    let gate = release.clone();
    let effect = ctx
        .effect("outer", move |c| {
            c.provide(&["temporary"], |c| {
                c.set("temporary", Arc::new(1u8))?;
                Ok(())
            })?;
            Ok(EffectOutcome::AsyncOne(Box::new(move || {
                Box::pin(async move {
                    gate.wait().await;
                })
            })))
        })
        .unwrap();
    let mut waiter = effect.dispose_async();
    assert!(poll_once(waiter.as_mut()).is_pending());
    drop(waiter);
    assert!(poll_once(std::pin::pin!(ctx.quiesce_async())).is_pending());
    release.open();
    block_on(effect.dispose_async());
    assert!(!ctx.has("temporary"));
    block_on(ctx.quiesce_async());
}

#[test]
fn abandoning_a_teardown_waiter_preserves_the_transition_and_its_accounting() {
    for restart in [true, false] {
        let ctx = Context::new();
        let release = Gate::new();
        let gate = release.clone();
        let count = Arc::new(AtomicUsize::new(0));
        let completed = count.clone();
        let h = ctx
            .component(
                move |c: &Context, _: &Value| -> ComponentResult {
                    let gate = gate.clone();
                    let completed = completed.clone();
                    c.effect("async", move |_| {
                        Ok(EffectOutcome::AsyncOne(Box::new(move || {
                            Box::pin(async move {
                                gate.wait().await;
                                completed.fetch_add(1, Ordering::SeqCst);
                            })
                        })))
                    })?;
                    Ok(())
                },
                Value::Null,
            )
            .unwrap();
        if restart {
            let mut waiter = h.restart_async();
            assert!(poll_once(waiter.as_mut()).is_pending());
        } else {
            let mut waiter = h.dispose_async();
            assert!(poll_once(waiter.as_mut()).is_pending());
        }
        assert_eq!(h.state(), FiberState::Unloading);
        assert!(poll_once(std::pin::pin!(ctx.quiesce_async())).is_pending());
        let mut repeat = (!restart).then(|| h.dispose_async());
        if let Some(waiter) = &mut repeat {
            assert!(poll_once(waiter.as_mut()).is_pending());
        }
        release.open();
        if let Some(waiter) = repeat {
            assert!(!block_on(waiter));
        }
        let snapshot = h.settle(Duration::from_secs(3));
        assert_eq!(
            snapshot.state,
            if restart {
                FiberState::Active
            } else {
                FiberState::Disposed
            }
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
        h.dispose();
        block_on(ctx.quiesce_async());
    }
}

#[test]
fn direct_teardown_is_observable_by_quiesce_while_a_disposer_runs() {
    for restart in [false, true] {
        let ctx = Context::new();
        let (enter, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Arc::new(Mutex::new(Some(wait)));
        let h = ctx
            .component(
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let Some(wait) = wait.lock().unwrap().take() else {
                        return Ok(());
                    };
                    let enter = enter.clone();
                    ctx.effect("pause teardown", move |_| {
                        Ok(EffectOutcome::One(Box::new(move || {
                            enter.send(()).unwrap();
                            wait.recv_timeout(Duration::from_secs(4)).unwrap();
                        })))
                    })?;
                    Ok(())
                },
                Value::Null,
            )
            .unwrap();
        let target = h.clone();
        let operation = thread::spawn(move || {
            if restart {
                target.restart().unwrap()
            } else {
                assert!(target.dispose())
            }
        });
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let pending = poll_once(std::pin::pin!(ctx.quiesce_async())).is_pending();
        release.send(()).unwrap();
        operation.join().unwrap();
        assert!(pending);
        h.dispose();
        block_on(ctx.quiesce_async());
    }
}

#[test]
fn a_provider_never_blocks_its_async_caller_on_consumer_teardown() {
    let ctx = Context::new();
    let provider = ctx
        .provide(&["db"], |c| {
            c.set("db", Arc::new(json!(1)))?;
            Ok(())
        })
        .unwrap();
    let release = Gate::new();
    let gate = release.clone();
    let consumer = ctx
        .inject(Inject::required(&["db"]), move |c: &Context| {
            let gate = gate.clone();
            c.effect("hold the binding", move |_| {
                Ok(EffectOutcome::AsyncOne(Box::new(move || {
                    Box::pin(async move { gate.wait().await })
                })))
            })?;
            Ok(())
        })
        .unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    let mut waiter = provider.dispose_async();
    let worker = thread::spawn(move || {
        let _ = tx.send(poll_once(waiter.as_mut()));
    });
    let poll = rx.recv_timeout(Duration::from_secs(2));
    let states = (provider.state(), consumer.state());
    release.open();
    worker.join().unwrap();
    assert!(poll.unwrap().is_pending());
    assert_eq!(states, (FiberState::Unloading, FiberState::Unloading));
    assert_eq!(
        provider.settle(Duration::from_secs(3)).state,
        FiberState::Disposed
    );
    assert_eq!(
        consumer.settle(Duration::from_secs(3)).state,
        FiberState::Pending
    );
    consumer.dispose();
}

#[test]
fn a_parent_waits_for_child_teardown_without_blocking_the_polling_thread() {
    let ctx = Context::new();
    let release = Gate::new();
    let gate = release.clone();
    let order = Arc::new(Mutex::new(Vec::new()));
    let events = order.clone();
    let parent = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let parent_events = events.clone();
                ctx.effect("parent", move |_| {
                    Ok(EffectOutcome::One(Box::new(move || {
                        parent_events.lock().unwrap().push("parent");
                    })))
                })?;
                let (gate, events) = (gate.clone(), events.clone());
                ctx.component(
                    move |child: &Context, _: &Value| -> ComponentResult {
                        let (gate, events) = (gate.clone(), events.clone());
                        child.effect("child", move |_| {
                            Ok(EffectOutcome::AsyncOne(Box::new(move || {
                                Box::pin(async move {
                                    gate.wait().await;
                                    events.lock().unwrap().push("child");
                                })
                            })))
                        })?;
                        Ok(())
                    },
                    Value::Null,
                )?;
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let mut waiter = parent.dispose_async();
    let worker = thread::spawn(move || {
        let _ = tx.send(poll_once(waiter.as_mut()));
    });
    let poll = rx.recv_timeout(Duration::from_secs(2));
    let waiting = parent.state();
    release.open();
    worker.join().unwrap();
    assert!(poll.unwrap().is_pending());
    assert_eq!(waiting, FiberState::Unloading);
    assert_eq!(
        parent.settle(Duration::from_secs(3)).state,
        FiberState::Disposed
    );
    assert_eq!(*order.lock().unwrap(), ["child", "parent"]);
}

#[test]
fn executor_dispose_drains_another_workers_work_before_rollback() {
    use std::sync::mpsc::channel;
    let ctx = Context::new();
    let (entered, started) = channel();
    let (release, wait) = channel();
    let wait = Mutex::new(Some(wait));
    let (cleaned, result) = channel();
    let (done, requested) = channel();
    let h = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let finished = Arc::new(AtomicBool::new(false));
                let (cleaned, check) = (cleaned.clone(), finished.clone());
                c.effect("resource", move |_| {
                    Ok(EffectOutcome::One(Box::new(move || {
                        cleaned.send(check.load(Ordering::SeqCst)).unwrap();
                    })))
                })?;
                let wait = wait.lock().unwrap().take().unwrap();
                let entered = entered.clone();
                c.run_blocking(
                    "work",
                    move |_| {
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(4)).unwrap();
                        finished.store(true, Ordering::SeqCst);
                        Ok(Value::Null)
                    },
                    |_, _| {},
                )?;
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    started.recv_timeout(Duration::from_secs(2)).unwrap();
    ctx.spawn_future("unload", async { Ok(Value::Null) }, move |_, _| {
        done.send(h.dispose()).unwrap();
    })
    .unwrap();
    assert!(requested.recv_timeout(Duration::from_secs(2)).unwrap());
    release.send(()).unwrap();
    assert!(result.recv_timeout(Duration::from_secs(2)).unwrap());
    block_on(ctx.quiesce_async());
}

#[test]
fn async_component_loading_settled_and_rollback_on_cancel() {
    {
        let ctx = Context::new();
        let gate = Gate::new();
        let started = Gate::new();
        let rolled_back = Arc::new(AtomicUsize::new(0));

        struct SlowLoader {
            started: Gate,
            gate: Gate,
            rolled_back: Arc<AtomicUsize>,
        }

        impl AsyncComponent for SlowLoader {
            fn provides(&self) -> Vec<String> {
                vec!["early-svc".into(), "final-svc".into()]
            }
            fn name(&self) -> Option<&str> {
                Some("slow-loader")
            }

            fn apply(&self, ctx: Context, _config: Value) -> BoxFuture<'static, ComponentResult> {
                let started = self.started.clone();
                let gate = self.gate.clone();
                let rolled_back = Arc::clone(&self.rolled_back);
                Box::pin(async move {
                    ctx.effect("partial-resource", move |_| {
                        let rb = Arc::clone(&rolled_back);
                        Ok(Some(Box::new(move || {
                            rb.fetch_add(1, Ordering::SeqCst);
                        }) as Disposer))
                    })?;
                    ctx.set("early-svc", Arc::new(json!({ "ok": true })))?;
                    started.open();
                    gate.wait().await;
                    ctx.set("final-svc", Arc::new(json!({ "ready": true })))?;
                    Ok(())
                })
            }
        }

        let handle = ctx
            .component_async_impl(
                SlowLoader {
                    started: started.clone(),
                    gate: gate.clone(),
                    rolled_back: Arc::clone(&rolled_back),
                },
                json!(null),
            )
            .expect("install");

        // Returns immediately in Loading state without blocking.
        assert_eq!(handle.state(), FiberState::Loading);
        block_on(started.wait());
        assert!(!ctx.has("final-svc"));

        // Installing a sync component while another fiber is Loading must not block.
        let sync_handle = ctx
            .component(|_c: &Context, _: &Value| Ok(()), json!(null))
            .expect("sync install");
        assert_eq!(sync_handle.state(), FiberState::Active);

        // Dispose while still suspended in Loading: aborts future and rolls back partial effects.
        block_on(handle.dispose_async());
        assert_eq!(handle.state(), FiberState::Disposed);
        assert_eq!(rolled_back.load(Ordering::SeqCst), 1);
        assert!(!ctx.has("early-svc"));

        // Now test successful async completion.
        let started2 = Gate::new();
        let gate2 = Gate::new();
        let rolled_back2 = Arc::new(AtomicUsize::new(0));
        let handle2 = ctx
            .component_async_impl(
                SlowLoader {
                    started: started2.clone(),
                    gate: gate2.clone(),
                    rolled_back: Arc::clone(&rolled_back2),
                },
                json!(null),
            )
            .expect("install 2");
        assert_eq!(handle2.state(), FiberState::Loading);
        block_on(started2.wait());
        gate2.open();
        let snap = block_on(handle2.settled());
        assert_eq!(snap.state, FiberState::Active);
        assert!(ctx.has("final-svc"));

        block_on(handle2.dispose_async());
        assert_eq!(rolled_back2.load(Ordering::SeqCst), 1);
        assert!(!ctx.has("final-svc"));
        sync_handle.dispose();
        block_on(ctx.quiesce_async());
    }
}

#[test]
fn async_validation_enters_validating_and_transitions_to_active_or_failed() {
    let ctx = Context::new();
    let gate = Gate::new();

    struct AsyncValidated {
        gate: Gate,
        accept: bool,
    }

    impl AsyncComponent for AsyncValidated {
        fn provides(&self) -> Vec<String> {
            vec!["validated-cfg".into()]
        }
        fn name(&self) -> Option<&str> {
            Some("async-validated")
        }

        fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
            let gate = self.gate.clone();
            let accept = self.accept;
            MaybeAsync::Pending(Box::pin(async move {
                gate.wait().await;
                if accept {
                    Ok(raw)
                } else {
                    Err("remote validation failed".to_owned())
                }
            }))
        }

        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            Box::pin(async move {
                ctx.set("validated-cfg", Arc::new(config))?;
                Ok(())
            })
        }
    }

    let ok_handle = ctx
        .component_async_impl(
            AsyncValidated {
                gate: gate.clone(),
                accept: true,
            },
            json!({ "v": 7 }),
        )
        .expect("install ok");
    assert_eq!(ok_handle.state(), FiberState::Validating);
    gate.open();
    let snap = block_on(ok_handle.settled());
    assert_eq!(snap.state, FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("validated-cfg").unwrap(),
        json!({ "v": 7 })
    );
    block_on(ok_handle.dispose_async());

    let gate_fail = Gate::new();
    let fail_handle = ctx
        .component_async_impl(
            AsyncValidated {
                gate: gate_fail.clone(),
                accept: false,
            },
            json!({}),
        )
        .expect("install fail");
    assert_eq!(fail_handle.state(), FiberState::Validating);
    gate_fail.open();
    let snap = block_on(fail_handle.settled());
    assert_eq!(snap.state, FiberState::Failed);
    assert!(
        fail_handle
            .error()
            .unwrap_or_default()
            .contains("remote validation failed")
    );
    block_on(fail_handle.dispose_async());
}

#[derive(Deserialize)]
struct GreeterCfg {
    prefix: String,
}

#[component(name = "async-greeter", provides = ["greeting"])]
async fn async_greeter(ctx: Context, cfg: Arc<GreeterCfg>) -> ComponentResult {
    let eff = ctx
        .effect_async("async-setup", |inner_ctx| async move {
            inner_ctx.set("greeting", Arc::new(json!({ "prefix": cfg.prefix })))?;
            Ok(EffectOutcome::AsyncOne(Box::new(|| Box::pin(async {}))))
        })
        .await?;
    assert!(eff.is_alive());
    Ok(())
}

#[test]
fn async_component_macro_and_type_identity() {
    let ctx = Context::new();
    let f1 =
        block_on(ctx.component_async(AsyncGreeter, json!({ "prefix": "hi" }))).expect("install 1");
    assert_eq!(f1.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("greeting").unwrap(),
        json!({ "prefix": "hi" })
    );

    // Re-wrapping unit struct AsyncGreeter shares the same ComponentIdentity::Type.
    let f2 = block_on(
        ctx.isolate("greeting")
            .component_async(AsyncGreeter, json!({ "prefix": "yo" })),
    )
    .expect("install 2");
    assert_eq!(f2.state(), FiberState::Active);
    let summaries = ctx.installed_components();
    let greeter_entries: Vec<_> = summaries
        .iter()
        .filter(|s| s.name.as_deref() == Some("async-greeter"))
        .collect();
    assert_eq!(
        greeter_entries.len(),
        1,
        "unit #[component] structs share TypeId identity: {summaries:?}"
    );
    assert_eq!(greeter_entries[0].fibers.len(), 2);

    block_on(f1.dispose_async());
    block_on(f2.dispose_async());
}

#[service(name = "route-server")]
struct RouteServer {
    routes: Mutex<Vec<String>>,
    stopped: AtomicBool,
}

impl RouteServer {
    fn new() -> Self {
        Self {
            routes: Mutex::new(Vec::new()),
            stopped: AtomicBool::new(false),
        }
    }

    fn register_route(self: &Arc<Self>, caller: &Context, path: String) -> Result<(), CordisError> {
        self.routes.lock().unwrap().push(path.clone());
        let server = Arc::clone(self);
        caller.effect(format!("route:{path}"), move |_| {
            Ok(Some(Box::new(move || {
                server.routes.lock().unwrap().retain(|r| r != &path);
            }) as Disposer))
        })?;
        Ok(())
    }
}

impl Service for RouteServer {
    fn stop(&self) -> MaybeAsync<'static, ()> {
        self.stopped.store(true, Ordering::SeqCst);
        MaybeAsync::Ready(())
    }
}

#[test]
fn service_trait_caller_attribution_and_dynamic_rpc() {
    let ctx = Context::new();
    let server = Arc::new(RouteServer::new());
    let server_fiber = ctx
        .register_service(Arc::clone(&server), json!(null))
        .expect("register service");
    assert_eq!(server_fiber.state(), FiberState::Active);

    let consumer = ctx
        .inject(Inject::new().req_service::<RouteServer>(), |c| {
            let srv = c.service_checked::<RouteServer>().expect("route-server");
            srv.service()
                .register_route(srv.caller(), "/api/voice".to_owned())?;
            Ok(())
        })
        .expect("install consumer");
    assert_eq!(*server.routes.lock().unwrap(), vec!["/api/voice"]);

    consumer.dispose();
    assert!(
        server.routes.lock().unwrap().is_empty(),
        "caller-owned route must revert when consumer disposes"
    );

    // Dynamic async RPC service with caller attribution.
    let rpc_provider = ctx
        .provide(&["calc"], |c| {
            c.set_rpc(
                "calc",
                Arc::new(|caller, method, args| {
                    Box::pin(async move {
                        if method == "attach" {
                            let tag = args["tag"].as_str().unwrap_or("x").to_owned();
                            caller
                                .set(&format!("rpc-owned/{tag}"), Arc::new(json!(true)))
                                .map_err(ComponentError::new)?;
                            Ok(json!({ "attached": tag }))
                        } else {
                            Err(ComponentError::new("unknown method"))
                        }
                    })
                }),
            )?;
            Ok(())
        })
        .expect("rpc provider");

    let rpc_caller = block_on(ctx.component_async(
        AsyncAdapter::new({
            struct Caller;
            impl AsyncComponent for Caller {
                fn provides(&self) -> Vec<String> {
                    vec!["rpc-owned/alpha".into()]
                }
                fn inject(&self) -> Inject {
                    Inject::required(&["calc"])
                }
                fn apply(&self, ctx: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
                    Box::pin(async move {
                        let out = ctx
                            .call_rpc("calc", "attach", json!({ "tag": "alpha" }))
                            .await?;
                        assert_eq!(out, json!({ "attached": "alpha" }));
                        Ok(())
                    })
                }
            }
            Caller
        }),
        json!(null),
    ))
    .expect("rpc caller");
    assert_eq!(rpc_caller.state(), FiberState::Active);
    assert!(ctx.has("rpc-owned/alpha"));

    block_on(rpc_caller.dispose_async());
    assert!(
        !ctx.has("rpc-owned/alpha"),
        "RPC effect attached to caller must revert on caller dispose"
    );

    rpc_provider.dispose();
    server_fiber.dispose();
    assert!(server.stopped.load(Ordering::SeqCst));
}

#[test]
fn config_merge_deep_intercepts_and_track_caller_stack() {
    let base = Schema::object()
        .opt(
            "http",
            Schema::object()
                .opt_default("timeout", Schema::integer(), json!(30))
                .opt("headers", Schema::object().allow_unknown().build())
                .build(),
        )
        .build();
    let extra = Schema::object()
        .opt_default("retries", Schema::integer(), json!(3))
        .build();
    let combined = base.combine(&extra);

    let resolved = combined
        .resolve_merged(&[
            &json!({ "http": { "headers": { "a": "1", "b": "2" } } }),
            &json!({ "http": { "headers": { "b": "20", "c": "3" } } }),
        ])
        .expect("resolve_merged");
    assert_eq!(
        resolved,
        json!({
            "http": {
                "timeout": 30,
                "headers": { "a": "1", "b": "20", "c": "3" }
            },
            "retries": 3
        })
    );

    let ctx = Context::new();
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let errors_clone = Arc::clone(&errors);
    ctx.on_component_error(move |_, _, msg| {
        errors_clone.lock().unwrap().push(msg.to_owned());
    })
    .expect("on_component_error");

    let parent = ctx
        .provide(&["nested"], |c| {
            c.set("nested", Arc::new(json!({ "a": { "x": 1, "y": 2 } })))?;
            c.intercept("nested", json!({ "a": { "y": 20, "z": 3 } }))?;
            assert_eq!(
                *c.get::<Value>("nested").unwrap(),
                json!({ "a": { "x": 1, "y": 20, "z": 3 } })
            );
            let broken = c.component(
                |_: &Context, _: &Value| -> ComponentResult {
                    Err(ComponentError::new("boom-inner"))
                },
                json!(null),
            )?;
            let stack = broken.component_stack();
            assert_eq!(stack.len(), 2);
            assert!(stack[0].location.contains("async_lifecycle.rs"));
            Ok(())
        })
        .expect("parent");
    assert!(parent.is_active());
    let reported = errors.lock().unwrap();
    assert!(
        reported
            .iter()
            .any(|m| m.contains("boom-inner") && m.contains("async_lifecycle.rs")),
        "error report should carry component stack provenance: {reported:?}"
    );
    parent.dispose();
    let _ = Duration::from_millis(1);
}

#[test]
fn component_error_converts_into_boxed_error_and_cordis_error() {
    fn as_dyn_error() -> Result<(), Box<dyn std::error::Error>> {
        Err(ComponentError::new("dyn-err"))?
    }
    fn as_send_sync_error() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err(ComponentError::new("send-sync-err"))?
    }
    fn as_cordis_error() -> Result<(), CordisError> {
        Err(ComponentError::new("cordis-err"))?
    }

    assert_eq!(as_dyn_error().unwrap_err().to_string(), "dyn-err");
    assert_eq!(
        as_send_sync_error().unwrap_err().to_string(),
        "send-sync-err"
    );
    assert!(
        as_cordis_error()
            .unwrap_err()
            .to_string()
            .contains("cordis-err")
    );
    assert_eq!(
        ComponentError::new("unwrapped")
            .into_boxed_error()
            .to_string(),
        "unwrapped"
    );
}

#[test]
fn async_update_restarts_cleanly_when_unload_disposes_own_intercept() {
    struct InterceptingConsumer;

    impl AsyncComponent for InterceptingConsumer {
        fn provides(&self) -> Vec<String> {
            vec!["seen".into()]
        }
        fn name(&self) -> Option<&str> {
            Some("intercepting-consumer")
        }

        fn inject(&self) -> Inject {
            Inject::required(&["cfg"])
        }

        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            Box::pin(async move {
                let round = config["round"].as_u64().unwrap_or(0);
                ctx.intercept("cfg", json!({ "round": round }))?;
                ctx.set("seen", Arc::new(json!({ "round": round })))?;
                Ok(())
            })
        }
    }

    block_on(async {
        let ctx = Context::new();
        let provider = ctx
            .provide(&["cfg"], |c| {
                c.set("cfg", Arc::new(json!({ "base": true })))?;
                Ok(())
            })
            .expect("install provider");

        let handle = ctx
            .component_async(
                AsyncAdapter::new(InterceptingConsumer),
                json!({ "round": 0 }),
            )
            .await
            .expect("install consumer");
        assert_eq!(handle.state(), FiberState::Active);

        for round in 1..=25u64 {
            handle
                .update_async(json!({ "round": round }))
                .await
                .expect("update_async");
            assert_eq!(
                handle.state(),
                FiberState::Active,
                "consumer must return to Active on round {round}"
            );
            assert_eq!(
                *ctx.get::<Value>("seen").expect("seen service"),
                json!({ "round": round })
            );
        }

        assert!(handle.dispose_async().await);
        assert!(provider.dispose_async().await);
    });
}
