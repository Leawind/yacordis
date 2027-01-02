//! `ComponentLibrary::replace_in` replaces the installed fibers of one
//! library with another library's component in place and transfers the
//! unload ledger, so the old library can unmap while the replacement keeps
//! serving the same fibers.

mod common;

use std::future::Future;
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::{ComponentLibrary, Loader, UnloadError};

const TIMEOUT: Duration = Duration::from_secs(5);

fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut TaskContext::from_waker(Waker::noop()))
}

fn block_on<F: Future>(fut: F) -> F::Output {
    struct ThreadWaker(std::thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let mut fut = pin!(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => {
                let left = deadline
                    .checked_duration_since(Instant::now())
                    .expect("future stalled");
                std::thread::park_timeout(left);
            }
        }
    }
}

// A single asynchronous waiter. Releasing the gate never blocks the executor.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<GateState>>);

#[derive(Default)]
struct GateState {
    open: bool,
    waiter: Option<Waker>,
}

impl Gate {
    async fn wait(self) {
        std::future::poll_fn(|cx| {
            let mut state = self.0.lock().unwrap();
            if state.open {
                return Poll::Ready(());
            }
            state.waiter = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn open(&self) {
        let waiter = {
            let mut state = self.0.lock().unwrap();
            state.open = true;
            state.waiter.take()
        };
        if let Some(waker) = waiter {
            waker.wake();
        }
    }
}

fn unique_artifact(test: &str) -> PathBuf {
    common::unique_fixture_copy("replace", test, "demo-component")
}

fn assert_unloaded(library: &ComponentLibrary) {
    assert!(library.is_unloaded());
    let audit = library.audit();
    assert_eq!(audit.live_fibers, 0);
    assert_eq!(audit.live_futures, 0);
    assert_eq!(audit.in_flight_calls, 0);
    assert_eq!(audit.allocated_buffers, 0);
}

fn hold_greeter(ctx: &Context) -> (FiberHandle, Gate) {
    let gate = Gate::default();
    let dependent = ctx
        .inject(Inject::required(&["greeter"]), {
            let gate = gate.clone();
            move |ctx| {
                let wait = gate.clone().wait();
                ctx.effect("hold old provider", |_| {
                    Ok(EffectOutcome::AsyncOne(Box::new(move || Box::pin(wait))))
                })?;
                Ok(())
            }
        })
        .unwrap();
    assert!(dependent.is_active());
    (dependent, gate)
}

#[test]
fn direct_install_and_replacement_track_only_the_selected_context() {
    let artifact = unique_artifact("multiple-contexts");
    let old = Loader::load_file(&artifact).unwrap();
    let target = Loader::load_file(&artifact).unwrap();
    let ctx = Context::new();
    let peer = Context::new();
    let first = ctx.component_dyn(old.component(), Value::Null).unwrap();
    let other = peer.component_dyn(old.component(), Value::Null).unwrap();
    assert_eq!(old.audit().live_fibers, 2);
    assert_eq!(first.state(), FiberState::Pending);
    ctx.replace_component(old.component(), target.component())
        .unwrap();
    assert_eq!(old.audit().live_fibers, 1);
    assert_eq!(target.audit().live_fibers, 1);
    assert!(matches!(old.unload(), Err(UnloadError::FibersAlive { .. })));
    other.dispose();
    old.unload().unwrap();
    common::provide_database(&ctx, "pg://late");
    assert!(first.is_active());
    assert!(matches!(
        target.unload(),
        Err(UnloadError::FibersAlive { .. })
    ));
    first.dispose();
    target.unload().unwrap();
}

#[test]
fn replacement_body_error_moves_the_failed_fiber_and_its_pending_sibling() {
    let artifact = unique_artifact("failed-body");
    let old = Loader::load_file(&artifact).unwrap();
    let target = Loader::load_file(&artifact).unwrap();
    let ctx = Context::new();
    common::provide_database(&ctx, "pg://failed");
    let first = old.install(&ctx, json!({"fail": true})).unwrap();
    let other = old.install(&ctx, Value::Null).unwrap();
    assert!(old.replace_in(&ctx, &target).is_err());
    assert_eq!(first.state(), FiberState::Failed);
    assert_eq!(old.audit().live_fibers, 0);
    assert_eq!(target.audit().live_fibers, 2);
    old.unload().unwrap();
    first.dispose();
    assert!(other.is_active());
    other.dispose();
    target.unload().unwrap();
}

#[test]
fn cancelling_a_batch_keeps_each_library_responsible_for_its_own_member() {
    let old = Loader::load_file(unique_artifact("cancel-source")).unwrap();
    let target = Loader::load_file(common::unique_fixture_copy(
        "replace",
        "cancel-target",
        "async-component",
    ))
    .unwrap();
    let ctx = Context::new();
    let first = old.install(&ctx, json!({"delay_ms": 3000})).unwrap();
    let second = old.install(&ctx, Value::Null).unwrap();
    let mut op = Box::pin(old.replace_in_async(&ctx, &target));
    assert!(poll_once(op.as_mut()).is_pending());
    drop(op);
    assert_eq!(old.audit().live_fibers, 1);
    assert_eq!(target.audit().live_fibers, 1);
    assert_eq!(second.state(), FiberState::Pending);
    second.dispose();
    old.unload().unwrap();
    first.dispose();
    assert_eq!(first.settle(TIMEOUT).state, FiberState::Disposed);
    target.unload().unwrap();
}

#[test]
fn cancelling_a_partial_replacement_while_the_source_is_unloading() {
    let old = Loader::load_file(unique_artifact("overlap-source")).unwrap();
    let target = Loader::load_file(common::unique_fixture_copy(
        "replace",
        "overlap-target",
        "async-component",
    ))
    .unwrap();
    let root = Context::new();
    common::provide_database(&root, "pg://overlap");
    let branch = || root.isolate("greeter").isolate("async_ready");
    let (moved, starting, remaining) = (branch(), branch(), branch());
    let first = old
        .install(&moved, json!({ "status": "first", "delay_ms": 0 }))
        .unwrap();
    let second = old
        .install(
            &starting,
            json!({ "status": "second", "delay_ms": 0, "fire_events": true }),
        )
        .unwrap();
    let last = old
        .install(&remaining, json!({ "event_probe": "receiver" }))
        .unwrap();
    assert!(first.is_active() && second.is_active() && last.is_active());

    // The second guest has registered effects but has not published its service.
    let init = Gate::default();
    let (entered, ready) = mpsc::channel();
    root.on_async("async-demo/host-hook", {
        let init = init.clone();
        move |_, _| {
            let wait = init.clone().wait();
            entered.send(()).unwrap();
            async move {
                wait.await;
                None
            }
        }
    })
    .unwrap();
    let disposed = Arc::new(AtomicUsize::new(0));
    root.on("async-demo/effect-disposed", {
        let disposed = disposed.clone();
        move |_, _| {
            disposed.fetch_add(1, Ordering::SeqCst);
            None
        }
    })
    .unwrap();
    let mut batch = Box::pin(old.replace_in_async(&root, &target));
    assert!(poll_once(batch.as_mut()).is_pending());
    assert_eq!(first.settle(TIMEOUT).state, FiberState::Active);
    assert!(poll_once(batch.as_mut()).is_pending());
    ready
        .recv_timeout(TIMEOUT)
        .expect("second guest reached host hook");
    assert_eq!(second.state(), FiberState::Loading);
    assert_eq!(old.audit().live_fibers, 1);
    assert_eq!(target.audit().live_fibers, 2);
    assert!(
        matches!(old.unload(), Err(UnloadError::FibersAlive { fibers })
        if fibers == [format!("demo-greeter#{} (active)", last.id().unwrap())])
    );

    // Retain a suspended guest listener independently of the last binding.
    assert!(remaining.bail("probe/once", &Value::Null).is_some());
    let args = json!({ "wait": true });
    let mut listener = Box::pin(remaining.serial("probe/async", &args));
    assert!(poll_once(listener.as_mut()).is_pending());
    assert_eq!(old.audit().live_futures, 1);
    // A second dispatch still holds the old listener in its snapshot, but
    // suspends in a host hook before constructing another guest future.
    root.on_async_prepend("probe/async", |_, _| std::future::pending())
        .unwrap();
    let mut dispatch = Box::pin(remaining.serial("probe/async", &args));
    assert!(poll_once(dispatch.as_mut()).is_pending());
    assert_eq!(old.audit().live_futures, 1);

    // The last old execution must drain its dependent before it can retire.
    let (dependent, drain) = hold_greeter(&remaining);
    let mut teardown = last.dispose_async();
    assert!(poll_once(teardown.as_mut()).is_pending());
    assert!(dependent.wait_for(FiberState::Unloading, TIMEOUT));
    assert_eq!(last.state(), FiberState::Unloading);
    let mut unload = Box::pin(old.unload_async());
    assert!(poll_once(unload.as_mut()).is_pending());
    drop(batch);
    assert!(poll_once(unload.as_mut()).is_pending());
    assert!(!old.is_unloaded());
    drain.open();
    assert!(block_on(teardown));
    assert_eq!(old.audit().live_fibers, 0);
    assert!(
        matches!(block_on(unload), Err(UnloadError::InFlight { calls })
        if calls == ["async future × 1"])
    );
    assert!(!old.is_unloaded());
    drop(listener);
    assert_eq!(old.audit().live_futures, 0);
    assert!(matches!(old.unload(), Err(UnloadError::InFlight { calls })
        if calls == ["guest callback × 1"]));
    assert!(!old.is_unloaded());
    drop(dispatch);
    assert!(matches!(
        poll_once(pin!(old.unload_async())),
        Poll::Ready(Ok(()))
    ));

    assert_unloaded(&old);
    assert_eq!(target.audit().live_fibers, 2);
    assert_eq!(second.state(), FiberState::Loading);
    assert_eq!(
        moved.get::<Value>("async_ready").unwrap()["status"],
        "first"
    );
    assert_eq!(
        block_on(moved.serial("async-demo/ping", &json!({ "msg": "live" }))),
        Some(json!({ "pong": "live" }))
    );
    assert_eq!(disposed.load(Ordering::SeqCst), 0);
    init.open();
    assert_eq!(second.settle(TIMEOUT).state, FiberState::Active);
    assert_eq!(
        starting.get::<Value>("async_ready").unwrap()["status"],
        "second"
    );
    assert!(block_on(first.dispose_async()));
    assert_eq!(disposed.load(Ordering::SeqCst), 1);
    assert!(starting.has("async_ready") && !moved.has("async_ready"));
    assert!(block_on(second.dispose_async()));
    assert_eq!(disposed.load(Ordering::SeqCst), 2);
    assert!(dependent.dispose());
    block_on(target.unload_async()).unwrap();
    assert_unloaded(&target);
}

#[test]
fn cancelled_replacement_keeps_the_source_mapped_through_its_last_disposer() {
    let artifact = unique_artifact("retiring-source");
    let log = artifact.with_extension("log");
    let old = Arc::new(Loader::load_file(&artifact).unwrap());
    let target = Arc::new(
        Loader::load_file(common::unique_fixture_copy(
            "replace",
            "retiring-target",
            "async-component",
        ))
        .unwrap(),
    );
    let root = Context::new();
    common::provide_database(&root, "pg://retiring");
    let fiber = old
        .install(&root, json!({ "log": log, "delay_ms": 0 }))
        .unwrap();
    let (dependent, drain) = hold_greeter(&root);
    let (tx, rx) = mpsc::channel();
    // Run on the executor so the replacement yields to the dependent's
    // async disposer, leaving the rest of the old batch to the runtime.
    root.spawn("cancel replacement", {
        let (old, target, ctx) = (old.clone(), target.clone(), root.clone());
        async move {
            let mut batch = Box::pin(old.replace_in_async(&ctx, &target));
            let pending = poll_once(batch.as_mut()).is_pending();
            drop(batch);
            tx.send(pending).unwrap();
        }
    })
    .unwrap();
    assert!(rx.recv_timeout(TIMEOUT).unwrap());
    assert_eq!(fiber.state(), FiberState::Unloading);
    assert_eq!(old.audit().live_fibers, 0);
    assert_eq!(target.audit().live_fibers, 1);
    assert_eq!(std::fs::read_to_string(&log).unwrap(), "setup\n");
    let early = poll_once(pin!(old.unload_async()));
    let mapped = !old.is_unloaded();
    drain.open();
    assert_eq!(fiber.settle(TIMEOUT).state, FiberState::Active);
    let final_log = std::fs::read_to_string(&log).unwrap();
    assert!(
        mapped
            && matches!(&early, Poll::Ready(Err(UnloadError::InFlight { calls }))
            if calls.iter().any(|call| call.starts_with("guest callback"))),
        "{early:?}, {final_log:?}"
    );
    assert_eq!(final_log, "setup\ndisposed\n");
    old.unload().unwrap();
    assert_unloaded(&old);
    assert!(root.has("async_ready"));
    assert!(dependent.dispose());
    assert!(block_on(fiber.dispose_async()));
    block_on(target.unload_async()).unwrap();
    assert_unloaded(&target);
}

#[test]
fn replace_in_preserves_identity_and_config_and_transfers_unload_ownership() {
    let artifact = unique_artifact("transfer");
    let old = Loader::load_file(&artifact).expect("load old library");
    let replacement = Loader::load_file(&artifact).expect("load replacement library");
    let ctx = Context::new();
    common::provide_database(&ctx, "pg://replace");

    let handle = old
        .install(&ctx, json!({ "greeting": "before" }))
        .expect("install old component");
    assert!(handle.is_active());
    let fiber_id = handle.id().expect("fiber id");
    handle
        .update(json!({ "greeting": "custom" }))
        .expect("update config");

    let replaced = Arc::new(AtomicUsize::new(0));
    {
        let replaced = Arc::clone(&replaced);
        ctx.component_events()
            .on("replace", move |_, _| {
                replaced.fetch_add(1, Ordering::SeqCst);
                None
            })
            .expect("watch replace events");
    }

    let handles = old
        .replace_in(&ctx, &replacement)
        .expect("replace in place");
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].id(), Some(fiber_id));
    assert_eq!(handle.id(), Some(fiber_id), "fiber identity is preserved");
    assert!(
        handle.is_active(),
        "the replacement body runs on the same fiber: {:?}",
        handle.snapshot()
    );
    assert_eq!(
        handle.config(),
        Some(json!({ "greeting": "custom" })),
        "the raw config survives the replacement"
    );
    assert_eq!(
        ctx.get::<Value>("greeter").expect("greeter service")["greeting"],
        json!("custom")
    );
    assert_eq!(
        ctx.bail("greet", &json!({ "who": "world" })),
        Some(json!({ "text": "custom, world (db: pg://replace)" }))
    );
    assert_eq!(
        replaced.load(Ordering::SeqCst),
        1,
        "the replacement re-runs the body through the replace cascade"
    );

    // The replacement now owns the fiber: its unload proof names it.
    match replacement.unload() {
        Err(UnloadError::FibersAlive { fibers }) => {
            assert_eq!(fibers.len(), 1, "{fibers:?}");
            assert!(fibers[0].starts_with("demo-greeter#"), "{fibers:?}");
        }
        other => panic!("expected FibersAlive from the replacement, got {other:?}"),
    }

    // The old library no longer holds any fiber and unmaps while the
    // replacement keeps serving the same fiber.
    old.unload().expect("old library unloads after replace_in");
    assert!(old.is_unloaded());
    assert!(handle.is_active());
    assert_eq!(
        ctx.bail("greet", &json!({ "who": "again" })),
        Some(json!({ "text": "custom, again (db: pg://replace)" })),
        "the replacement mapping still serves after the old library unloaded"
    );
    let error = old
        .replace_in(&ctx, &replacement)
        .expect_err("an unloaded source library is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");

    handle.dispose();
    replacement
        .unload()
        .expect("replacement unloads once its fiber is disposed");
    assert!(replacement.is_unloaded());
}

#[test]
fn replace_in_refuses_closed_leases_before_changing_anything() {
    let artifact = unique_artifact("closed");
    let old = Loader::load_file(&artifact).expect("load old library");
    let closed_replacement = Loader::load_file(&artifact).expect("load replacement library");
    closed_replacement
        .unload()
        .expect("unload the unused replacement");

    let ctx = Context::new();
    common::provide_database(&ctx, "pg://closed");
    let handle = old
        .install(&ctx, json!({ "greeting": "keep" }))
        .expect("install component");
    assert!(handle.is_active());

    let error = old
        .replace_in(&ctx, &closed_replacement)
        .expect_err("a closed replacement is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");
    assert!(
        handle.is_active(),
        "a refused replacement leaves the fiber untouched"
    );
    assert_eq!(
        ctx.get::<Value>("greeter").expect("greeter service")["greeting"],
        json!("keep")
    );

    handle.dispose();
    old.unload().expect("unload the old library");
    let error = old
        .replace_in(&ctx, &closed_replacement)
        .expect_err("an unloaded source is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");
}

#[test]
fn replace_in_async_transfers_async_component_fibers_and_allows_old_unload() {
    let artifact = common::unique_fixture_copy("replace", "async-transfer", "async-component");
    let old = Loader::load_file(&artifact).expect("load old async");
    let replacement = Loader::load_file(&artifact).expect("load new async");
    let ctx = Context::new();

    block_on(async {
        let handle = old
            .install_async(&ctx, json!({ "delay_ms": 1, "status": "v1" }))
            .await
            .expect("install old");
        assert_eq!(handle.state(), FiberState::Active);
        let fiber_id = handle.id().unwrap();

        let replaced = old
            .replace_in_async(&ctx, &replacement)
            .await
            .expect("replace_in_async");
        assert_eq!(replaced.len(), 1);
        assert_eq!(replaced[0].id(), Some(fiber_id));
        assert_eq!(handle.state(), FiberState::Active);

        old.unload_async().await.expect("old unloads cleanly");
        assert!(old.is_unloaded());
        assert!(handle.dispose_async().await);
        replacement
            .unload_async()
            .await
            .expect("replacement unloads cleanly");
    });
}
