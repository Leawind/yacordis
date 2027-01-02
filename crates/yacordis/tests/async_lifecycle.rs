//! Asynchronous component lifecycle, async validation, structured
//! cancellation, `Service` + `caller` attribution, `Schema::merge`, and
//! `#[track_caller]` component stacks.

mod support;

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
fn updates_during_apply_publish_complete_executions_in_order() {
    struct Loader(Gate, Gate, bool);
    impl AsyncComponent for Loader {
        fn provides(&self) -> Vec<String> {
            vec!["partial".into(), "seen".into()]
        }
        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            let (entered, release, fail_first) = (self.0.clone(), self.1.clone(), self.2);
            Box::pin(async move {
                ctx.set("partial", Arc::new(config.clone()))?;
                if config == json!(1) {
                    entered.open();
                    release.wait().await;
                    if fail_first {
                        return Err(ComponentError::new("initial load failed"));
                    }
                }
                ctx.set("seen", Arc::new(config))?;
                Ok(())
            })
        }
    }
    for (asynchronous, fail_first) in [(false, false), (true, false), (true, true)] {
        let ctx = Context::new();
        let (entered, release) = (Gate::new(), Gate::new());
        let (send, values) = std::sync::mpsc::channel();
        ctx.inject(Inject::required(&["partial", "seen"]), move |ctx| {
            send.send(["partial", "seen"].map(|name| ctx.get::<Value>(name).map(|v| (*v).clone())))
                .unwrap();
            Ok(())
        })
        .unwrap();
        let h = ctx
            .component_async_impl(
                Loader(entered.clone(), release.clone(), fail_first),
                json!(1),
            )
            .unwrap();
        finish_transition(async move { entered.wait().await });
        let previous = h.signal();
        let mut update = h.update_async(json!(2));
        if asynchronous {
            assert!(poll_once(update.as_mut()).is_pending());
        } else {
            h.update(json!(2)).unwrap();
        }
        let during = (
            h.state(),
            h.config(),
            previous.is_cancelled(),
            ctx.has("partial"),
        );
        release.open();
        if asynchronous {
            finish_transition(update).unwrap();
        }
        assert_eq!(during, (FiberState::Loading, Some(json!(1)), false, false));
        assert_eq!(h.settle(Duration::from_secs(3)).state, FiberState::Active);
        assert_eq!(h.config(), Some(json!(2)));
        for name in ["partial", "seen"] {
            assert_eq!(*ctx.get::<Value>(name).unwrap(), json!(2));
        }
        let expected = [1, 2].map(|n| [Some(json!(n)), Some(json!(n))]);
        assert_eq!(
            values.try_iter().collect::<Vec<_>>(),
            &expected[usize::from(fail_first)..]
        );
        assert!(previous.is_cancelled());
        h.dispose();
    }
}

#[test]
fn async_apply_can_queue_its_own_update_without_waiting_for_publication() {
    struct Loader(std::sync::mpsc::Sender<Value>);
    impl AsyncComponent for Loader {
        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            let applied = self.0.clone();
            Box::pin(async move {
                if config == json!(1) {
                    ctx.fiber().update_async(json!(2)).await?;
                }
                applied.send(config).unwrap();
                Ok(())
            })
        }
    }

    let ctx = Context::new();
    let (send, applied) = std::sync::mpsc::channel();
    let item = ctx.component_async_impl(Loader(send), json!(1)).unwrap();
    let state = item.settle(Duration::from_secs(3)).state;
    let config = item.config();
    item.dispose();
    assert_eq!(state, FiberState::Active);
    assert_eq!(applied.try_iter().collect::<Vec<_>>(), [json!(1), json!(2)]);
    assert_eq!(config, Some(json!(2)));
}

#[test]
fn queued_updates_keep_the_latest_valid_request_and_settle_on_disposal() {
    use std::sync::mpsc;

    struct Config;
    impl Component for Config {
        fn provides(&self) -> Vec<String> {
            vec!["data".into()]
        }
        fn schema(&self) -> Option<Schema> {
            Some(Schema::string())
        }
        fn apply(&self, ctx: &Context, value: &Value) -> ComponentResult {
            ctx.set("data", Arc::new(value.clone()))?;
            Ok(())
        }
    }
    for dispose in [false, true] {
        let root = Context::new();
        let (log, changes) = mpsc::channel();
        root.on("internal/service", move |_, args| {
            if args[0] == "data" {
                log.send(args[1].clone()).unwrap();
            }
            None
        })
        .unwrap();
        let (send, recv) = mpsc::channel();
        let host = root.clone();
        root.inject(Inject::required(&["start"]), move |_| {
            let item = host.component(Config, json!("initial"))?;
            let mut first = item.update_async(json!("earlier"));
            let mut last = item.update_async(json!("latest"));
            let queued =
                poll_once(first.as_mut()).is_pending() && poll_once(last.as_mut()).is_pending();
            let rejected = item.update(json!(0)).is_err();
            let before = (item.state(), item.config());
            if dispose {
                item.dispose();
            }
            send.send((item, queued, rejected, before, first, last))
                .unwrap();
            Ok(())
        })
        .unwrap();
        root.provide(&["start"], |_| Ok(())).unwrap();
        let (item, queued, rejected, before, first, last) = recv.try_recv().unwrap();
        assert!(queued && rejected);
        assert_eq!(before, (FiberState::Loading, Some(json!("initial"))));
        assert!(
            finish_transition(first)
                .unwrap_err()
                .to_string()
                .contains("superseded")
        );
        let result = finish_transition(last);
        if dispose {
            assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
            assert_eq!(item.state(), FiberState::Disposed);
            assert!(changes.try_recv().is_err());
        } else {
            result.unwrap();
            assert_eq!(item.config(), Some(json!("latest")));
            assert_eq!(
                changes.try_iter().collect::<Vec<_>>(),
                [json!("initial"), Value::Null, json!("latest")]
            );
        }
        root.dispose_all();
    }
}

#[test]
fn queued_update_waits_for_newer_validation_across_initial_publication() {
    type Resolved = (Value, Option<Arc<dyn std::any::Any + Send + Sync>>);
    struct Config(Gate, bool);
    impl Component for Config {
        fn resolve_config_async(
            &self,
            raw: &Value,
        ) -> MaybeAsync<'static, Result<Resolved, String>> {
            if raw != &json!(3) {
                return MaybeAsync::Ready(Ok((raw.clone(), None)));
            }
            let (release, valid) = (self.0.wait(), self.1);
            MaybeAsync::Pending(Box::pin(async move {
                release.await;
                valid
                    .then(|| (json!(3), None))
                    .ok_or_else(|| "rejected".into())
            }))
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    for valid in [true, false] {
        let root = Context::new();
        let gate = Gate::new();
        let release = gate.clone();
        let (send, recv) = std::sync::mpsc::channel();
        let host = root.clone();
        root.inject(Inject::required(&["start"]), move |_| {
            let item = host.component(Config(release.clone(), valid), json!(1))?;
            let mut first = item.update_async(json!(2));
            let mut last = item.update_async(json!(3));
            assert!(poll_once(first.as_mut()).is_pending());
            assert!(poll_once(last.as_mut()).is_pending());
            send.send((item, first, last)).unwrap();
            Ok(())
        })
        .unwrap();
        root.provide(&["start"], |_| Ok(())).unwrap();
        let (item, first, last) = recv.try_recv().unwrap();
        let during = (item.state(), item.config());
        gate.open();
        let first = finish_transition(first);
        let last = finish_transition(last);
        assert_eq!(during, (FiberState::Updating, Some(json!(1))));
        if valid {
            assert!(first.unwrap_err().to_string().contains("superseded"));
            last.unwrap();
            assert_eq!(item.config(), Some(json!(3)));
        } else {
            first.unwrap();
            assert!(last.unwrap_err().to_string().contains("rejected"));
            assert_eq!(item.config(), Some(json!(2)));
        }
        assert_eq!(finish_transition(item.settled()).state, FiberState::Active);
        root.dispose_all();
    }
}

#[test]
fn asynchronous_update_middleware_runs_after_initial_consumers() {
    use std::sync::mpsc;

    let root = Context::new();
    let (record, log) = mpsc::channel();
    let consumer = record.clone();
    root.inject(Inject::required(&["data"]), move |_| {
        consumer.send("consumer").unwrap();
        Ok(())
    })
    .unwrap();
    let gate = Gate::new();
    let release = gate.clone();
    let (send, recv) = mpsc::channel();
    let host = root.clone();
    root.inject(Inject::required(&["start"]), move |_| {
        let release = release.clone();
        let record = record.clone();
        let item = host.provide(&["data"], move |ctx| {
            let release = release.clone();
            let record = record.clone();
            ctx.fiber_events()
                .middleware_async("update", move |_, value, _| {
                    let wait = release.wait();
                    let record = record.clone();
                    async move {
                        record.send("update").unwrap();
                        wait.await;
                        Ok(value)
                    }
                })?;
            Ok(())
        })?;
        item.update(json!("updated"))?;
        send.send(item).unwrap();
        Ok(())
    })
    .unwrap();
    let start = root.clone();
    finish_transition(async move { start.provide(&["start"], |_| Ok(())) }).unwrap();
    let item = recv.try_recv().unwrap();
    let during = item.state();
    gate.open();
    assert_eq!(during, FiberState::Updating);
    assert_eq!(finish_transition(item.settled()).state, FiberState::Active);
    assert_eq!(log.try_iter().collect::<Vec<_>>(), ["consumer", "update"]);
    root.dispose_all();
}

#[test]
fn withdrawal_during_async_setup_cannot_strand_the_provider() {
    use std::sync::mpsc;

    struct Starting {
        entered: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
        cleanup: mpsc::Sender<u32>,
    }

    impl AsyncComponent for Starting {
        fn inject(&self) -> Inject {
            Inject::required(&["db"])
        }

        fn apply(&self, ctx: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            if *ctx.get::<u32>("db").unwrap() == 2 {
                return Box::pin(async { Ok(()) });
            }
            let cleanup = self.cleanup.clone();
            let view = ctx.clone();
            ctx.effect("partial", move |_| {
                Ok(Box::new(move || {
                    cleanup.send(*view.get::<u32>("db").unwrap()).unwrap();
                }) as Disposer)
            })
            .unwrap();
            self.entered.send(()).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            Box::pin(std::future::pending())
        }
    }

    let root = Context::new();
    let (cleanup, cleaned) = mpsc::channel();
    let provider = root
        .provide(&["db"], {
            let cleanup = cleanup.clone();
            move |ctx| {
                ctx.set("db", Arc::new(1u32))?;
                let cleanup = cleanup.clone();
                ctx.effect("provider", |_| {
                    Ok(Box::new(move || cleanup.send(0).unwrap()) as Disposer)
                })?;
                Ok(())
            }
        })
        .unwrap();
    let (entered, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let component = Starting {
        entered,
        resume: Mutex::new(resume),
        cleanup,
    };
    let host = root.clone();
    let install = thread::spawn(move || host.component_async_impl(component, Value::Null).unwrap());
    ready.recv_timeout(Duration::from_secs(3)).unwrap();
    let mut teardown = provider.dispose_async();
    assert!(poll_once(teardown.as_mut()).is_pending());
    assert!(!root.has("db"));
    release.send(()).unwrap();
    let consumer = install.join().unwrap();
    let state = consumer.settle(Duration::from_secs(3));
    assert_eq!(state.state, FiberState::Pending);
    assert_eq!(state.missing, ["db"]);
    assert_eq!(
        provider.settle(Duration::from_secs(3)).state,
        FiberState::Disposed
    );
    assert!(block_on(teardown));
    assert_eq!(cleaned.try_iter().collect::<Vec<_>>(), [1, 0]);
    root.provide(&["db"], |ctx| {
        ctx.set("db", Arc::new(2u32))?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        consumer.settle(Duration::from_secs(3)).state,
        FiberState::Active
    );
    root.dispose_all();
}

#[test]
fn dropping_a_requirement_before_suspension_releases_the_provider() {
    struct Detach(Gate);
    impl AsyncComponent for Detach {
        fn inject(&self) -> Inject {
            Inject::required(&["db"])
        }
        fn apply(&self, ctx: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            ctx.fiber().set_inject(Inject::none()).unwrap();
            let resume = self.0.wait();
            Box::pin(async move {
                resume.await;
                Ok(())
            })
        }
    }
    let root = Context::new();
    let provider = root.provide(&["db"], |_| Ok(())).unwrap();
    let gate = Gate::new();
    let consumer = root
        .component_async_impl(Detach(gate.clone()), Value::Null)
        .unwrap();
    let signal = consumer.signal();
    let mut teardown = provider.dispose_async();
    let result = poll_once(teardown.as_mut());
    gate.open();
    assert_eq!(result, Poll::Ready(true));
    assert_eq!(
        consumer.settle(Duration::from_secs(3)).state,
        FiberState::Active
    );
    assert!(!signal.is_cancelled());
    consumer.dispose();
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
        let mut queued = h.update_async(json!(2));
        if !validating {
            assert!(poll_once(queued.as_mut()).is_pending());
        }
        let new = Arc::new(AsyncAdapter::new(Replacement(async_replacement)));
        ctx.replace_component(old, new).unwrap();
        if !validating {
            let error = finish_transition(queued).unwrap_err();
            assert!(error.to_string().contains("superseded"), "{error}");
        }
        assert_eq!(h.settle(Duration::from_secs(3)).state, FiberState::Active);
        assert_eq!(h.config(), Some(json!(1)));
        assert!(ctx.get::<Value>("new").is_some());
        h.dispose();
        block_on(ctx.quiesce_async());
    }
}

struct ValidatedConsumer;

impl AsyncComponent for ValidatedConsumer {
    fn inject(&self) -> Inject {
        Inject::required(&["db"])
    }
    fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
        MaybeAsync::Pending(Box::pin(async move { Ok(raw) }))
    }
    fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn async_replacement_of_a_failed_body_waits_for_its_own_dependencies() {
    let root = Context::new();
    let original = Arc::new(|_: &Context, _: &Value| Err(ComponentError::new("old failure")));
    let handle = root.component_dyn(original.clone(), Value::Null).unwrap();
    assert_eq!(handle.state(), FiberState::Failed);
    root.replace_component(original, Arc::new(AsyncAdapter::new(ValidatedConsumer)))
        .unwrap();
    let snapshot = handle.settle(Duration::from_secs(3));
    assert_eq!(snapshot.state, FiberState::Pending);
    assert_eq!(snapshot.missing, ["db"]);
    assert!(snapshot.reason.is_none());
    root.provide(&["db"], |_| Ok(())).unwrap();
    assert_eq!(
        handle.settle(Duration::from_secs(3)).state,
        FiberState::Active
    );
    root.dispose_all();
}

struct Refuse;
impl WorkExecutor for Refuse {
    fn spawn_blocking(&self, _: Box<dyn FnOnce() + Send>) -> std::io::Result<()> {
        unreachable!()
    }
    fn spawn_future(
        &self,
        _: u64,
        _: Arc<AtomicBool>,
        _: BoxFuture<'static, ()>,
    ) -> std::io::Result<()> {
        Err(std::io::Error::other("executor unavailable"))
    }
}

#[test]
fn refused_validation_reports_the_actual_previous_state() {
    let root = Context::with_executor(Arc::new(Refuse));
    let (tx, rx) = std::sync::mpsc::channel();
    root.on("internal/status", move |_, args| {
        tx.send(json!([args[1], args[0]["state"]])).unwrap();
        None
    })
    .unwrap();
    let handle = root
        .component_async_impl(ValidatedConsumer, Value::Null)
        .unwrap();
    let snapshot = handle.snapshot();
    assert_eq!(snapshot.state, FiberState::Failed);
    assert!(snapshot.is_settled());
    assert!(snapshot.reason.unwrap().contains("executor unavailable"));
    assert_eq!(
        rx.try_iter().collect::<Vec<_>>(),
        [
            json!(["pending", "validating"]),
            json!(["validating", "failed"])
        ]
    );
    handle.dispose();
}

#[test]
fn rejected_submission_cannot_clear_the_replacement_validator() {
    struct Executor {
        replace: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        submitted: std::sync::mpsc::Sender<BoxFuture<'static, ()>>,
    }
    impl WorkExecutor for Executor {
        fn spawn_blocking(&self, _: Box<dyn FnOnce() + Send>) -> std::io::Result<()> {
            unreachable!()
        }
        fn spawn_future(
            &self,
            _: u64,
            _: Arc<AtomicBool>,
            future: BoxFuture<'static, ()>,
        ) -> std::io::Result<()> {
            let replace = self.replace.lock().unwrap().take();
            if let Some(replace) = replace {
                replace();
                return Err(std::io::Error::other("old submission failed"));
            }
            self.submitted.send(future).unwrap();
            Ok(())
        }
    }

    let (submitted, tasks) = std::sync::mpsc::channel();
    let executor = Arc::new(Executor {
        replace: Mutex::new(None),
        submitted,
    });
    let root = Context::with_executor(executor.clone());
    let source = Arc::new(AsyncAdapter::new(ValidatedConsumer));
    let old = source.clone();
    let host = root.clone();
    *executor.replace.lock().unwrap() = Some(Box::new(move || {
        host.replace_component(old, Arc::new(AsyncAdapter::new(ValidatedConsumer)))
            .unwrap();
    }));
    let handle = root.component_dyn(source, Value::Null).unwrap();
    assert_eq!(handle.state(), FiberState::Validating);
    let mut settled = handle.settled();
    assert!(poll_once(settled.as_mut()).is_pending());
    block_on(tasks.try_recv().unwrap());
    let snapshot = block_on(settled);
    assert_eq!(snapshot.state, FiberState::Pending);
    assert_eq!(snapshot.missing, ["db"]);
    assert!(snapshot.reason.is_none());
    handle.dispose();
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

fn consumer_holding_a(
    root: &Context,
    deps: Inject,
    record: &std::sync::mpsc::Sender<(&'static str, bool)>,
) -> FiberHandle {
    let record = record.clone();
    root.inject(deps, move |ctx| {
        let view = ctx.clone();
        let record = record.clone();
        ctx.effect("consumer", move |_| {
            Ok(Box::new(move || {
                let live = view
                    .get::<AtomicBool>("a")
                    .is_some_and(|v| v.load(Ordering::SeqCst));
                let _ = record.send(("b", live));
            }) as Disposer)
        })?;
        Ok(())
    })
    .unwrap()
}

#[test]
fn dispose_all_inside_update_drains_the_updating_consumer_before_its_provider() {
    for asynchronous in [false, true] {
        let root = Context::new();
        let (record, log) = std::sync::mpsc::channel();
        let a = tracked_provider(&root, "a", Inject::none(), &record);
        let b = consumer_holding_a(&root, Inject::required(&["a"]), &record);
        let resource = root.get::<AtomicBool>("a").unwrap();
        root.middleware("internal/update", move |ctx, config, next| {
            ctx.dispose_all();
            let _ = record.send(("update", resource.load(Ordering::SeqCst)));
            next.call(config)
        })
        .unwrap();
        let target = b.clone();
        let result = finish_transition(async move {
            if asynchronous {
                target.update_async(json!(1)).await
            } else {
                target.update(json!(1))
            }
        });
        assert!(result.is_err());
        assert_eq!(b.settle(Duration::from_secs(3)).state, FiberState::Disposed);
        assert_eq!(a.settle(Duration::from_secs(3)).state, FiberState::Disposed);
        assert_eq!(
            log.try_iter().collect::<Vec<_>>(),
            [("update", true), ("b", true), ("a", true)]
        );
    }
}

#[test]
fn set_inject_check_can_dispose_a_still_committed_provider() {
    struct Check(Mutex<Option<FiberHandle>>);
    impl ServiceSpec for Check {
        const NAME: &'static str = "check";
        type Value = Self;
    }
    impl Service for Check {
        fn check(&self, _: &Context) -> bool {
            let old = self.0.lock().unwrap().take();
            if let Some(old) = old {
                old.dispose();
            }
            true
        }
    }

    for asynchronous in [false, true] {
        for same in [false, true] {
            let root = Context::new();
            let (record, log) = std::sync::mpsc::channel();
            let a = tracked_provider(&root, "a", Inject::none(), &record);
            let check = Arc::new(Check(Mutex::new(None)));
            let c = root.register_service(check.clone(), Value::Null).unwrap();
            let initial = if same {
                Inject::required(&["a", "check"])
            } else {
                Inject::required(&["a"])
            };
            let b = consumer_holding_a(&root, initial, &record);
            assert!(a.is_active() && b.is_active() && c.is_active());
            let before = b.signal();
            *check.0.lock().unwrap() = Some(a.clone());
            let next = if same {
                Inject::required(&["a", "check"])
            } else {
                Inject::required(&["check"])
            };
            let target = b.clone();
            finish_transition(async move {
                if asynchronous {
                    target.set_inject_async(next).await
                } else {
                    target.set_inject(next)
                }
            })
            .unwrap();
            assert!(check.0.lock().unwrap().is_none());
            assert!(before.is_cancelled());
            assert_eq!(a.settle(Duration::from_secs(3)).state, FiberState::Disposed);
            assert_eq!(
                log.try_iter().collect::<Vec<_>>(),
                [("b", true), ("a", true)]
            );
            if same {
                assert_eq!(b.snapshot().missing, ["a"]);
            } else {
                assert!(b.is_active());
            }
            assert!(c.is_active());
            root.dispose_all();
        }
    }
}

#[test]
fn consumer_cleanup_can_trigger_dependency_loss_on_its_provider() {
    let root = Context::new();
    let (record, log) = std::sync::mpsc::channel();
    let provider = tracked_provider(&root, "a", Inject::none(), &record);
    let owner = provider.clone();
    let consumer = root
        .inject(Inject::required(&["a"]), move |ctx| {
            let view = ctx.clone();
            let owner = owner.clone();
            let record = record.clone();
            ctx.effect("change provider", move |_| {
                Ok(Box::new(move || {
                    let changed = owner.set_inject(Inject::required(&["missing"])).is_ok();
                    let live = view
                        .get::<AtomicBool>("a")
                        .is_some_and(|v| v.load(Ordering::SeqCst));
                    let _ = record.send(("b", changed && live));
                }) as Disposer)
            })?;
            Ok(())
        })
        .unwrap();
    assert!(finish_transition(async move { consumer.dispose() }));
    assert_eq!(
        log.try_iter().collect::<Vec<_>>(),
        [("b", true), ("a", true)]
    );
    assert_eq!(provider.snapshot().missing, ["missing"]);
    provider.set_inject(Inject::none()).unwrap();
    assert!(provider.is_active());
}

#[test]
fn async_consumer_can_request_provider_disposal_and_keep_using_its_binding() {
    for (wait_async, indirect) in [(false, false), (true, false), (true, true)] {
        let root = Context::new();
        let (record, log) = std::sync::mpsc::channel();
        let a = tracked_provider(&root, "a", Inject::none(), &record);
        let binding = if indirect {
            tracked_provider(&root, "middle", Inject::required(&["a"]), &record);
            "middle"
        } else {
            "a"
        };
        let before = Gate::new();
        let after = Gate::new();
        let enter = before.clone();
        let release = after.clone();
        let owner = a.clone();
        let b = root
            .inject(Inject::required(&[binding]), move |ctx| {
                let view = ctx.clone();
                let owner = owner.clone();
                let record = record.clone();
                let enter = enter.wait();
                let release = release.wait();
                ctx.effect("consumer", move |_| {
                    Ok(EffectOutcome::AsyncOne(Box::new(move || {
                        Box::pin(async move {
                            enter.await;
                            let accepted = if wait_async {
                                owner.dispose_async().await
                            } else {
                                owner.dispose()
                            };
                            let duplicate = owner.dispose_async().await;
                            let live = view
                                .get::<AtomicBool>(binding)
                                .is_some_and(|v| v.load(Ordering::SeqCst));
                            let _ = record.send(("b", accepted && !duplicate && live));
                            release.await;
                        })
                    })))
                })?;
                Ok(())
            })
            .unwrap();
        let mut cleanup = b.dispose_async();
        assert!(poll_once(cleanup.as_mut()).is_pending());
        before.open();
        let requested = log.recv_timeout(Duration::from_secs(3)).unwrap();
        let mut external = a.dispose_async();
        let waiting = poll_once(external.as_mut()).is_pending();
        after.open();
        assert_eq!(requested, ("b", true));
        assert!(waiting, "only the reentrant waiter can return early");
        assert!(finish_transition(cleanup));
        assert!(!finish_transition(external));
        assert_eq!(a.settle(Duration::from_secs(3)).state, FiberState::Disposed);
        if indirect {
            assert_eq!(log.try_recv().unwrap(), ("middle", true));
        }
        assert_eq!(log.try_iter().collect::<Vec<_>>(), [("a", true)]);
    }
}

#[test]
fn synchronous_diamond_disposal_drains_the_consumer_before_both_providers() {
    for consumer_first in [false, true] {
        dispose_diamond(consumer_first, None);
    }
}

#[test]
fn asynchronous_diamond_disposal_yields_while_the_consumer_is_cleaning_up() {
    for consumer_first in [false, true] {
        dispose_diamond(consumer_first, Some(Gate::new()));
    }
}

fn tracked_provider(
    root: &Context,
    name: &'static str,
    deps: Inject,
    closed: &std::sync::mpsc::Sender<(&'static str, bool)>,
) -> FiberHandle {
    let closed = closed.clone();
    root.inject_provide(deps, &[name], move |ctx| {
        let open = Arc::new(AtomicBool::new(true));
        ctx.set(name, open.clone())?;
        let closed = closed.clone();
        ctx.effect("resource", move |_| {
            Ok(Box::new(move || {
                let was_open = open.swap(false, Ordering::SeqCst);
                let _ = closed.send((name, was_open));
            }) as Disposer)
        })?;
        Ok(())
    })
    .unwrap()
}

fn dispose_diamond(consumer_first: bool, release: Option<Gate>) {
    use std::sync::mpsc;

    let root = Context::new();
    let (record, events) = mpsc::channel();
    let a = tracked_provider(&root, "a", Inject::none(), &record);
    let install_b = || tracked_provider(&root, "b", Inject::required(&["a"]), &record);
    let install_c = || {
        let record = record.clone();
        let gate = release.clone();
        root.inject(Inject::required(&["a", "b"]), move |ctx| {
            let view = ctx.clone();
            let record = record.clone();
            let wait = gate.as_ref().map(Gate::wait);
            ctx.effect("consumer", move |_| {
                let cleanup = move || {
                    let both_open = ["a", "b"].iter().all(|name| {
                        view.get::<AtomicBool>(name)
                            .is_some_and(|v| v.load(Ordering::SeqCst))
                    });
                    let _ = record.send(("c", both_open));
                };
                Ok(match wait {
                    None => EffectOutcome::One(Box::new(cleanup)),
                    Some(wait) => EffectOutcome::AsyncOne(Box::new(move || {
                        Box::pin(async move {
                            wait.await;
                            cleanup();
                        })
                    })),
                })
            })?;
            Ok(())
        })
        .unwrap()
    };
    let (b, c) = if consumer_first {
        let c = install_c();
        (install_b(), c)
    } else {
        (install_b(), install_c())
    };
    assert!(a.is_active() && b.is_active() && c.is_active());

    // Keep the watchdog outside the thread that drives the entire cascade.
    let timeout = Duration::from_secs(3);
    let (send, result) = mpsc::channel();
    let provider = a.clone();
    let asynchronous = release.is_some();
    let caller = thread::spawn(move || {
        let disposed = if asynchronous {
            let mut op = provider.dispose_async();
            match poll_once(op.as_mut()) {
                Poll::Ready(value) => value,
                Poll::Pending => {
                    send.send(Poll::Pending).unwrap();
                    block_on(op)
                }
            }
        } else {
            provider.dispose()
        };
        send.send(Poll::Ready(disposed)).unwrap();
    });
    if let Some(release) = release {
        let first = result.recv_timeout(timeout);
        let states = [a.state(), b.state(), c.state()];
        let early = events.try_recv();
        release.open();
        assert_eq!(first, Ok(Poll::Pending));
        assert_eq!(states, [FiberState::Unloading; 3]);
        assert_eq!(early, Err(mpsc::TryRecvError::Empty));
    }
    assert_eq!(
        result.recv_timeout(timeout),
        Ok(Poll::Ready(true)),
        "diamond disposal stalled (consumer_first={consumer_first})"
    );
    caller.join().unwrap();
    assert_eq!(a.state(), FiberState::Disposed);
    for snapshot in [b.settle(timeout), c.settle(timeout)] {
        assert!(snapshot.is_settled());
        assert_eq!(snapshot.state, FiberState::Pending);
    }
    assert_eq!(b.snapshot().missing, ["a"]);
    assert_eq!(c.snapshot().missing, ["a", "b"]);
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [("c", true), ("b", true), ("a", true)]
    );
}

#[test]
fn outer_diamond_notification_cannot_retire_a_new_execution() {
    let root = Context::new();
    let a = root.provide(&["a"], |_| Ok(())).unwrap();
    let b = root
        .inject_provide(Inject::required(&["a"]), &["b"], |_| Ok(()))
        .unwrap();
    let (send, steps) = std::sync::mpsc::channel();
    let c = root
        .inject(Inject::required(&["a", "b"]), move |ctx| {
            send.send("setup").unwrap();
            let send = send.clone();
            ctx.effect("consumer", move |_| {
                Ok(Box::new(move || send.send("dispose").unwrap()) as Disposer)
            })?;
            Ok(())
        })
        .unwrap();
    assert!(c.is_active());
    let original = c.signal();
    let consumer = c.clone();
    // B's withdrawal has drained C. Start a new execution before A's
    // original notification resumes and reaches C.
    root.on("internal/status", move |_, args| {
        if args[0]["id"].as_u64() == b.id() && args[0]["state"] == "pending" {
            consumer.set_inject(Inject::none()).unwrap();
        }
        None
    })
    .unwrap();
    assert!(finish_transition(async move { a.dispose() }));
    assert!(original.is_cancelled());
    assert!(c.is_active() && !c.signal().is_cancelled());
    assert_eq!(
        steps.try_iter().collect::<Vec<_>>(),
        ["setup", "dispose", "setup"]
    );
    assert!(c.dispose());
    assert_eq!(steps.try_iter().collect::<Vec<_>>(), ["dispose"]);
}

#[test]
fn withdrawal_snapshot_skips_a_consumer_rebound_by_an_earlier_disposer() {
    use std::sync::{OnceLock, mpsc};

    let root = Context::new();
    let (record, events) = mpsc::channel();
    let old = tracked_provider(&root, "old", Inject::none(), &record);
    let new = tracked_provider(&root, "new", Inject::none(), &record);
    let open = |ctx: &Context, name: &str| {
        ctx.get::<AtomicBool>(name)
            .is_some_and(|v| v.load(Ordering::SeqCst))
    };
    let target = Arc::new(OnceLock::<FiberHandle>::new());
    let (switched, result) = mpsc::channel();
    let first = root
        .inject(Inject::required(&["old"]), {
            let target = target.clone();
            let record = record.clone();
            move |ctx| {
                let view = ctx.clone();
                let target = target.clone();
                let switched = switched.clone();
                let record = record.clone();
                ctx.effect("switch later subscriber", move |_| {
                    Ok(Box::new(move || {
                        let later = target.get().unwrap();
                        let _ = record.send(("begin switch", later.is_active()));
                        let outcome = later.set_inject(Inject::required(&["new"]));
                        let _ = switched.send((outcome, later.state(), later.signal()));
                        let _ = record.send(("first", open(&view, "old")));
                    }) as Disposer)
                })?;
                Ok(())
            }
        })
        .unwrap();
    let later = root
        .inject(Inject::required(&["old"]), move |ctx| {
            let (name, start, end) = if ctx.has("old") {
                ("old", "start old", "end old")
            } else {
                ("new", "start new", "end new")
            };
            record.send((start, open(ctx, name))).unwrap();
            let record = record.clone();
            let view = ctx.clone();
            ctx.effect("later subscriber", move |_| {
                Ok(Box::new(move || {
                    // Both providers withdraw from the store before cleanup.
                    // Only the committed binding can still supply this value.
                    let _ = record.send((end, open(&view, name)));
                }) as Disposer)
            })?;
            Ok(())
        })
        .unwrap();
    assert!(target.set(later.clone()).is_ok());
    assert!(first.is_active() && later.is_active());
    let original = later.signal();
    assert!(finish_transition(async move { old.dispose() }));
    let (outcome, during, replacement) = result.try_recv().unwrap();
    outcome.unwrap();
    // The new execution is already bound, but the outer withdrawal still
    // owns publication until the rest of its subscribers have advanced.
    assert_eq!(during, FiberState::Loading);
    assert!(original.is_cancelled());
    assert!(later.is_active() && !replacement.is_cancelled());
    assert!(!root.has("old") && open(&root, "new"));
    assert_eq!(first.state(), FiberState::Pending);
    assert_eq!(first.snapshot().missing, ["old"]);
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [
            ("start old", true),
            ("begin switch", true),
            ("end old", true),
            ("start new", true),
            ("first", true),
            ("old", true)
        ]
    );

    assert!(finish_transition(async move { new.dispose() }));
    assert!(replacement.is_cancelled());
    assert_eq!(later.state(), FiberState::Pending);
    assert_eq!(later.snapshot().missing, ["new"]);
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [("end new", true), ("new", true)]
    );
}

#[test]
fn both_providers_wait_for_the_same_consumer_cleanup() {
    use std::sync::{Barrier, mpsc};

    // Also exercise a second withdrawal that arrives after the first has
    // already started the consumer's asynchronous rollback.
    for simultaneous in [true, false] {
        let root = Context::new();
        let (closed, events) = mpsc::channel();
        let a = tracked_provider(&root, "a", Inject::none(), &closed);
        let b = tracked_provider(&root, "b", Inject::none(), &closed);
        let originals =
            ["a", "b"].map(|name| Arc::downgrade(&root.get::<AtomicBool>(name).unwrap()));
        let unrelated = root
            .provide(&["other"], |ctx| {
                ctx.set("other", Arc::new(7u8))?;
                Ok(())
            })
            .unwrap();
        let release = Gate::new();
        let gate = release.clone();
        let (enter, entered) = mpsc::channel();
        let consumer = root
            .inject(Inject::required(&["a", "b"]), move |ctx| {
                let view = ctx.clone();
                let wait = gate.wait();
                let enter = enter.clone();
                let closed = closed.clone();
                ctx.effect("shared consumer", move |_| {
                    Ok(EffectOutcome::AsyncOne(Box::new(move || {
                        Box::pin(async move {
                            let _ = enter.send(view.clone());
                            wait.await;
                            let both_open = ["a", "b"].iter().all(|name| {
                                view.get::<AtomicBool>(name)
                                    .is_some_and(|v| v.load(Ordering::SeqCst))
                            });
                            let _ = closed.send(("consumer", both_open));
                        })
                    })))
                })?;
                Ok(())
            })
            .unwrap();
        assert!(consumer.is_active());

        let barrier = Arc::new(Barrier::new(2));
        let begin = |provider: &FiberHandle| {
            let mut waiter = provider.dispose_async();
            let barrier = barrier.clone();
            let (sent, ready) = mpsc::channel();
            thread::spawn(move || {
                if simultaneous {
                    barrier.wait();
                }
                // Each caller must be woken independently after the gate opens.
                let mut first = true;
                block_on(std::future::poll_fn(|cx| {
                    let poll = waiter.as_mut().poll(cx);
                    if first || poll.is_ready() {
                        let _ = sent.send(poll);
                        first = false;
                    }
                    poll
                }));
            });
            ready
        };
        let timeout = Duration::from_secs(3);
        let left = begin(&a);
        let right = simultaneous.then(|| begin(&b));
        assert_eq!(left.recv_timeout(timeout), Ok(Poll::Pending));
        let view = entered
            .recv_timeout(timeout)
            .expect("consumer cleanup started");
        let right = right.unwrap_or_else(|| begin(&b));
        assert_eq!(right.recv_timeout(timeout), Ok(Poll::Pending));
        for handle in [&a, &b, &consumer] {
            assert_eq!(handle.state(), FiberState::Unloading);
        }
        for (name, original) in ["a", "b"].into_iter().zip(originals) {
            assert!(!root.has(name));
            let resource = view.get::<AtomicBool>(name).unwrap();
            assert!(original.ptr_eq(&Arc::downgrade(&resource)));
            assert!(resource.load(Ordering::SeqCst));
        }
        assert_eq!(*root.get::<u8>("other").unwrap(), 7);
        assert!(finish_transition(unrelated.dispose_async()));
        assert_eq!(left.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(right.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));

        release.open();
        assert_eq!(left.recv_timeout(timeout), Ok(Poll::Ready(true)));
        assert_eq!(right.recv_timeout(timeout), Ok(Poll::Ready(true)));
        assert_eq!(a.state(), FiberState::Disposed);
        assert_eq!(b.state(), FiberState::Disposed);
        let snapshot = consumer.settle(timeout);
        assert!(snapshot.is_settled());
        assert_eq!(snapshot.state, FiberState::Pending);
        assert_eq!(snapshot.missing, ["a", "b"]);
        assert!(entered.try_recv().is_err());
        assert_eq!(events.try_recv(), Ok(("consumer", true)));
        let mut providers = events.try_iter().collect::<Vec<_>>();
        providers.sort_unstable();
        assert_eq!(providers, [("a", true), ("b", true)]);
        consumer.dispose();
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

fn finish_transition<F: Future + Send + 'static>(future: F) -> F::Output
where
    F::Output: Send + 'static,
{
    let (send, result) = std::sync::mpsc::channel();
    thread::spawn(move || send.send(block_on(future)).unwrap());
    result
        .recv_timeout(Duration::from_secs(3))
        .expect("transition must complete")
}

#[test]
fn validation_drop_panic_rejects_update_without_replacing_committed_service() {
    use std::sync::mpsc;

    type Resolved = (Value, Option<Arc<dyn std::any::Any + Send + Sync>>);
    struct Validator(Gate, mpsc::Sender<&'static str>);
    impl Component for Validator {
        fn provides(&self) -> Vec<String> {
            vec!["revision".into()]
        }

        fn resolve_config_async(
            &self,
            raw: &Value,
        ) -> MaybeAsync<'static, Result<Resolved, String>> {
            if raw != "rejected" {
                return MaybeAsync::Ready(Ok((raw.clone(), None)));
            }
            let raw = raw.clone();
            let mut gate = self.0.wait();
            MaybeAsync::Pending(Box::pin(PanicOnDrop {
                inner: std::future::poll_fn(move |cx| {
                    std::task::ready!(Pin::new(&mut gate).poll(cx));
                    Poll::Ready(Ok((raw.clone(), None)))
                }),
                trace: self.1.clone(),
            }))
        }

        fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
            ctx.set("revision", Arc::new(config.clone()))?;
            Ok(())
        }
    }

    let root = Context::new();
    let release = Gate::new();
    let (trace, steps) = mpsc::channel();
    let owner = root
        .component(Validator(release.clone(), trace), json!("old"))
        .unwrap();
    let original = root.get::<Value>("revision").unwrap();
    let mut update = owner.update_async(json!("rejected"));
    assert!(poll_once(update.as_mut()).is_pending());
    let mut settled = owner.settled();
    assert!(poll_once(settled.as_mut()).is_pending());
    assert_eq!(owner.state(), FiberState::Updating);
    release.open();

    let (result, state) = finish_transition(async move { (update.await, settled.await.state) });
    let error = result.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("config validation panicked: future drop failed"),
        "{error}"
    );
    assert_eq!(state, FiberState::Active);
    assert_eq!(steps.try_iter().collect::<Vec<_>>(), ["drop"]);
    assert_eq!(owner.config(), Some(json!("old")));
    assert_eq!(*original, "old");
    assert!(Arc::ptr_eq(
        &original,
        &root.get::<Value>("revision").unwrap()
    ));

    finish_transition(owner.update_async(json!("new"))).unwrap();
    assert_eq!(owner.config(), Some(json!("new")));
    assert_eq!(*root.get::<Value>("revision").unwrap(), "new");
    assert!(owner.is_active());
    owner.dispose();
}

#[test]
fn async_adapter_validation_panics_fail_once_without_running_apply() {
    use std::sync::mpsc;

    if !support::in_panic_subprocess(
        "async_adapter_validation_panics_fail_once_without_running_apply",
    ) {
        return;
    }

    struct Validator(mpsc::Sender<&'static str>);
    impl AsyncComponent for Validator {
        fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
            MaybeAsync::Pending(Box::pin(PanicOnDrop {
                inner: std::future::poll_fn(move |_| {
                    if raw == "both" {
                        panic!("validation poll failed");
                    }
                    Poll::Ready(Ok(raw.clone()))
                }),
                trace: self.0.clone(),
            }))
        }

        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            self.0.send("apply").unwrap();
            Box::pin(std::future::ready(Ok(())))
        }
    }

    for (input, cause) in [
        ("ready", "future drop failed"),
        ("both", "validation poll failed"),
    ] {
        let root = Context::new();
        let (trace, steps) = mpsc::channel();
        let (report, errors) = mpsc::channel();
        root.on_component_error(move |_, _, error| report.send(error.to_owned()).unwrap())
            .unwrap();
        let owner = root
            .component_async_impl(Validator(trace), json!(input))
            .unwrap();
        assert_eq!(
            owner.settle(Duration::from_secs(3)).state,
            FiberState::Failed
        );
        assert_eq!(steps.try_iter().collect::<Vec<_>>(), ["drop"]);
        let message = errors.try_recv().unwrap();
        assert!(
            message.contains(&format!("config validation panicked: {cause}")),
            "{message}"
        );
        assert!(errors.try_recv().is_err());
        owner.dispose();
    }
}

struct FragileBody(std::sync::mpsc::Sender<&'static str>);
impl AsyncComponent for FragileBody {
    fn provides(&self) -> Vec<String> {
        vec!["resource".into()]
    }

    fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
        ctx.set("resource", Arc::new(config.clone())).unwrap();
        if config != "broken" {
            return Box::pin(std::future::ready(Ok(())));
        }
        let trace = self.0.clone();
        ctx.effect("temporary", |_| {
            Ok(Box::new(move || trace.send("rollback").unwrap()) as Disposer)
        })
        .unwrap();
        let trace = self.0.clone();
        Box::pin(PanicOnDrop {
            inner: std::future::poll_fn(move |_| {
                trace.send("poll").unwrap();
                Poll::Ready(Ok(()))
            }),
            trace: self.0.clone(),
        })
    }
}

#[test]
fn rejected_async_apply_drops_unpolled_body_and_rolls_back() {
    let root = Context::with_executor(Arc::new(Refuse));
    let (trace, steps) = std::sync::mpsc::channel();
    let owner = root
        .component_async_impl(FragileBody(trace), json!("broken"))
        .unwrap();
    assert_eq!(owner.state(), FiberState::Failed);
    assert!(owner.error().unwrap().contains("executor unavailable"));
    assert_eq!(steps.try_iter().collect::<Vec<_>>(), ["drop", "rollback"]);
    assert!(!root.has("resource"));
    owner.dispose();
}

#[test]
fn async_apply_drop_panic_rolls_back_before_reporting_failure_and_can_recover() {
    use std::sync::mpsc;

    let root = Context::new();
    let (report, errors) = mpsc::channel();
    let (trace, steps) = mpsc::channel();
    let log = trace.clone();
    root.on_component_error(move |_, owner, message| {
        log.send("error").unwrap();
        report.send((owner.id(), message.to_owned())).unwrap();
    })
    .unwrap();
    let owner = root
        .component_async_impl(FragileBody(trace), json!("original"))
        .unwrap();
    assert_eq!(
        owner.settle(Duration::from_secs(3)).state,
        FiberState::Active
    );
    assert_eq!(*root.get::<Value>("resource").unwrap(), "original");
    let err = finish_transition(owner.update_async(json!("broken"))).unwrap_err();
    assert!(
        err.to_string()
            .contains("component panicked: future drop failed"),
        "{err}"
    );
    assert_eq!(owner.state(), FiberState::Failed);
    assert_eq!(owner.config(), Some(json!("broken")));
    assert!(!root.has("resource"));
    assert_eq!(
        steps.try_iter().collect::<Vec<_>>(),
        ["poll", "drop", "rollback", "error"]
    );
    let (id, message) = errors.try_recv().unwrap();
    assert_eq!(id, owner.id());
    assert!(
        message.contains("component panicked: future drop failed"),
        "{message}"
    );
    assert!(errors.try_recv().is_err());

    finish_transition(owner.update_async(json!("recovered"))).unwrap();
    assert!(owner.is_active());
    assert_eq!(*root.get::<Value>("resource").unwrap(), "recovered");
    finish_transition(owner.dispose_async());
    assert!(steps.try_recv().is_err());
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
