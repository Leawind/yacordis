mod common;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;
#[cfg(windows)]
use yacordis_loader::UnloadError;
use yacordis_loader::{Loader, lint_clippy};

struct ThreadWaker(thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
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

#[test]
fn unloading_one_library_does_not_wait_for_an_unrelated_runtime() {
    let artifact = common::unique_fixture_copy("async_and_verify", "lease_scope", "demo-component");
    let lib = Loader::load_file(&artifact).unwrap();
    let ctx = Context::new();
    let handle = lib.install(&ctx, json!({})).unwrap();
    handle.dispose();

    let (entered, wait_entered) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel();
    let wait_release = std::sync::Mutex::new(wait_release);
    let other = thread::spawn(move || {
        let unrelated = Context::new();
        let blocker = unrelated
            .component(
                move |_: &Context, _: &Value| {
                    entered.send(()).unwrap();
                    let _ = wait_release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(3));
                    Ok(())
                },
                Value::Null,
            )
            .unwrap();
        blocker.dispose();
    });
    wait_entered.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(yacordis::test_support::pending_ops() > 0);
    let mut unload = std::pin::pin!(lib.unload_async());
    let first = unload
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()));
    let _ = release.send(());
    other.join().unwrap();
    assert!(matches!(first, Poll::Ready(Ok(()))), "{first:?}");
}

#[test]
fn guest_listeners_keep_their_owner_and_borrow_each_dispatcher() {
    let root = Context::new();
    let branch = |uri| {
        let ctx = root.isolate("database").isolate("greeter");
        common::provide_database(&ctx, uri);
        ctx
    };
    let load = |name| {
        Loader::load_file(common::unique_fixture_copy(
            "event-context",
            name,
            "demo-component",
        ))
        .expect("load independent library")
    };
    let receiver = load("receiver");
    let sender = load("sender");
    let owner = receiver
        .install(&branch("receiver"), json!({ "event_probe": "receiver" }))
        .unwrap();
    let emitter = sender
        .install(&branch("sender"), json!({ "event_probe": "sender" }))
        .unwrap();
    assert!(owner.is_active() && emitter.is_active());
    let a = branch("a");
    let b = branch("b");
    let views = |caller: &str| json!({ "owner": "receiver", "caller": caller });
    let (done, result) = std::sync::mpsc::channel();
    root.on("probe/done", move |_, args| {
        done.send(args.clone()).unwrap();
        None
    })
    .unwrap();

    assert_eq!(a.bail("probe/views", &Value::Null), Some(views("a")));
    assert_eq!(b.bail("probe/views", &Value::Null), Some(views("b")));
    assert_eq!(root.bail("probe/views", &Value::Null), None);
    assert_eq!(
        a.bail("probe/send", &Value::Null),
        Some(json!({ "nested": views("receiver"), "outer": views("sender") }))
    );
    assert_eq!(a.bail("probe/send", &Value::Null), None, "one shot");
    assert_eq!(
        result
            .recv_timeout(Duration::from_secs(3))
            .expect("work completion"),
        json!({ "owner": { "uri": "receiver" }, "has_caller": false })
    );
    assert_eq!(
        b.bail("probe/later", &Value::Null),
        Some(json!({ "current": views("b"), "expired": true })),
        "the first dispatch has ended even though its sender is alive"
    );

    // Overlap dispatches, then cancel the suspended one. Both nested
    // registrations must belong to the receiving library.
    {
        let args = json!({ "wait": true });
        let mut pending = std::pin::pin!(a.serial("probe/async", &args));
        assert!(
            pending
                .as_mut()
                .poll(&mut TaskContext::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(receiver.audit().live_futures, 1);
        assert_eq!(sender.audit().live_futures, 0);
        assert_eq!(
            block_on(b.serial("probe/async", &Value::Null)),
            Some(views("b"))
        );
    }
    assert_eq!(receiver.audit().live_futures, 0);
    assert_eq!(root.bail("probe/expired", &Value::Null), Some(json!(true)));
    emitter.dispose();
    sender
        .unload()
        .expect("unload the dispatcher independently");
    assert_eq!(
        block_on(a.serial("probe/async", &Value::Null)),
        Some(views("a"))
    );
    assert_eq!(
        a.bail("probe/later", &Value::Null),
        Some(json!({ "current": views("a"), "expired": true }))
    );
    owner.dispose();
    assert_eq!(a.bail("probe/later", &Value::Null), None);
    receiver.unload().expect("unload the listener library");
}

#[test]
fn async_cdylib_full_lifecycle_events_rpc_and_clean_unload() {
    let artifact =
        common::unique_fixture_copy("async_and_verify", "full_lifecycle", "async-component");
    let lib = Loader::load_file(&artifact).expect("load async cdylib");
    let ctx = Context::new();

    // Register host async RPC service.
    ctx.provide(&["math"], |ctx| {
        ctx.set_rpc(
            "math",
            Arc::new(|_caller, method, args: Value| {
                Box::pin(async move {
                    if method == "double" {
                        let n = args.as_i64().unwrap_or(0);
                        Ok(json!(n * 2))
                    } else {
                        Err(ComponentError::new("unknown method"))
                    }
                })
            }),
        )?;
        Ok(())
    })
    .expect("install math provider");

    // Register host listeners to observe cdylib async calls.
    let rpc_seen = Arc::new(std::sync::Mutex::new(None::<Value>));
    let rpc_seen_c = Arc::clone(&rpc_seen);
    ctx.on("async-demo/rpc-reply", move |_, args| {
        *rpc_seen_c.lock().unwrap() = Some(args.clone());
        None
    })
    .unwrap();

    let serial_seen = Arc::new(std::sync::Mutex::new(None::<Value>));
    let serial_seen_c = Arc::clone(&serial_seen);
    ctx.on("async-demo/serial-result", move |_, args| {
        *serial_seen_c.lock().unwrap() = Some(args.clone());
        None
    })
    .unwrap();

    let parallel_seen = Arc::new(AtomicBool::new(false));
    let parallel_seen_c = Arc::clone(&parallel_seen);
    ctx.on_async("async-demo/host-parallel", move |_, _| {
        let flag = Arc::clone(&parallel_seen_c);
        async move {
            flag.store(true, Ordering::SeqCst);
            None
        }
    })
    .unwrap();

    ctx.on_async("async-demo/host-hook", |_, args| async move {
        Some(json!({ "echo": args["v"] }))
    })
    .unwrap();

    let bg_done = Arc::new(AtomicBool::new(false));
    let bg_done_c = Arc::clone(&bg_done);
    ctx.on("async-demo/bg-done", move |_, _| {
        bg_done_c.store(true, Ordering::SeqCst);
        None
    })
    .unwrap();

    let effect_disposed = Arc::new(AtomicBool::new(false));
    let effect_disposed_c = Arc::clone(&effect_disposed);
    ctx.on("async-demo/effect-disposed", move |_, _| {
        effect_disposed_c.store(true, Ordering::SeqCst);
        None
    })
    .unwrap();

    block_on(async {
        let handle = lib
            .install_async(
                &ctx,
                json!({
                    "delay_ms": 10,
                    "rpc_service": "math",
                    "fire_events": true,
                    "spawn_bg": true,
                }),
            )
            .await
            .expect("install_async");

        assert_eq!(handle.state(), FiberState::Active);
        assert_eq!(*rpc_seen.lock().unwrap(), Some(json!(42)));
        assert_eq!(*serial_seen.lock().unwrap(), Some(json!({ "echo": 1 })));
        assert!(parallel_seen.load(Ordering::SeqCst));
        assert!(ctx.has("async_ready"));

        // Call component's async listener via host ctx.serial().
        let pong = ctx
            .serial("async-demo/ping", &json!({ "msg": "hello" }))
            .await;
        assert_eq!(pong, Some(json!({ "pong": "hello" })));

        // Wait briefly for the spawned background future to emit.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !bg_done.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(bg_done.load(Ordering::SeqCst));

        // Dispose asynchronously and verify effect disposer ran.
        assert!(handle.dispose_async().await);
        assert!(effect_disposed.load(Ordering::SeqCst));
        assert!(!ctx.has("async_ready"));

        // Unload cleanly.
        lib.unload_async().await.expect("unload_async");
        let audit = lib.audit();
        assert_eq!(audit.live_fibers, 0);
        assert_eq!(audit.in_flight_calls, 0);
        assert_eq!(audit.live_futures, 0);
    });
}

#[test]
fn async_cdylib_drop_panic_rolls_back_once_and_allows_a_valid_update() {
    let artifact = common::unique_fixture_copy("async_and_verify", "drop_panic", "async-component");
    let lib = Loader::load_file(&artifact).unwrap();
    let ctx = Context::new();
    let (trace, steps) = std::sync::mpsc::channel();
    let record = trace.clone();
    ctx.on("async-demo/rollback", move |_, step| {
        record.send(step.clone()).unwrap();
        None
    })
    .unwrap();
    ctx.on_component_error(move |_, _, _| trace.send(json!("error")).unwrap())
        .unwrap();

    block_on(async {
        let handle = lib
            .install_async(&ctx, json!({"delay_ms": 0}))
            .await
            .unwrap();
        assert!(handle.is_active());
        for (mode, message, expected) in [
            (
                "apply",
                "component async future panicked",
                json!(["drop", "registered", "error"]),
            ),
            (
                "error",
                "original apply error",
                json!(["drop", "registered", "error"]),
            ),
            (
                "effect",
                "component async future panicked",
                json!(["drop", "second", "first", "nested", "registered", "error"]),
            ),
        ] {
            let err = handle
                .update_async(json!({"drop_panic": mode}))
                .await
                .unwrap_err();
            assert!(err.to_string().contains(message), "{mode}: {err}");
            assert_eq!(handle.state(), FiberState::Failed);
            assert!(!ctx.has("async_ready"));
            assert_eq!(Value::Array(steps.try_iter().collect()), expected, "{mode}");
            assert_eq!(lib.audit().live_futures, 0);
            handle
                .update_async(json!({"delay_ms": 0, "status": mode}))
                .await
                .unwrap();
            assert!(handle.is_active());
            assert_eq!(ctx.get::<Value>("async_ready").unwrap()["status"], mode);
        }
        assert!(handle.dispose_async().await);
        lib.unload_async().await.unwrap();
        assert!(steps.try_recv().is_err());
        let audit = lib.audit();
        assert_eq!(audit.live_futures, 0);
        assert_eq!(audit.allocated_buffers, 0);
    });
}

#[test]
fn async_cdylib_cancellation_on_dispose_while_loading() {
    let artifact =
        common::unique_fixture_copy("async_and_verify", "cancel_loading", "async-component");
    let lib = Loader::load_file(&artifact).expect("load async cdylib");
    let ctx = Context::new();

    block_on(async {
        let handle = lib
            .install(&ctx, json!({ "delay_ms": 5000 }))
            .expect("install");
        assert_eq!(handle.state(), FiberState::Loading);

        // Dispose while still sleeping in apply_async.
        assert!(handle.dispose_async().await);
        assert_eq!(handle.state(), FiberState::Disposed);
        assert!(!ctx.has("async_ready"));

        lib.unload_async().await.expect("unload_async after cancel");
    });
}

#[test]
fn async_cdylib_update_refreshes_context_and_max_sleep_cancels_cleanly() {
    let artifact = common::unique_fixture_copy("async_and_verify", "update_max", "async-component");
    let lib = Loader::load_file(&artifact).expect("load async cdylib");
    let ctx = Context::new();
    let disposed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let disposed_c = Arc::clone(&disposed);
    ctx.on("async-demo/effect-disposed", move |_, _| {
        disposed_c.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();

    block_on(async {
        let handle = lib
            .install_async(&ctx, json!({ "delay_ms": 1, "status": "first" }))
            .await
            .expect("install_async");
        assert_eq!(
            ctx.get::<Value>("async_ready").unwrap()["status"],
            json!("first")
        );

        handle
            .update_async(json!({ "delay_ms": 1, "status": "second" }))
            .await
            .expect("update_async");
        assert_eq!(handle.state(), FiberState::Active);
        assert_eq!(
            ctx.get::<Value>("async_ready").unwrap()["status"],
            json!("second")
        );
        assert_eq!(disposed.load(Ordering::SeqCst), 1);
        assert!(handle.dispose_async().await);
        assert_eq!(disposed.load(Ordering::SeqCst), 2);

        // u64::MAX sleep must not overflow Instant and must cancel cleanly.
        let max_sleep = lib
            .install(&ctx, json!({ "delay_ms": u64::MAX }))
            .expect("install max sleep");
        assert_eq!(max_sleep.state(), FiberState::Loading);
        assert!(max_sleep.dispose_async().await);
        assert_eq!(max_sleep.state(), FiberState::Disposed);

        lib.unload_async().await.expect("unload_async");
        assert_eq!(lib.audit().allocated_buffers, 0);
    });
}

#[cfg(windows)]
#[test]
fn unload_refuses_when_rogue_os_thread_originates_in_cdylib_image() {
    let artifact =
        common::unique_fixture_copy("async_and_verify", "rogue_thread", "async-component");
    let scratch = common::scratch_dir("async_and_verify", "rogue_signals");
    let ready_path = scratch.join("ready");
    let signal_path = scratch.join("stop");

    let lib = Loader::load_file(&artifact).expect("load async cdylib");
    let ctx = Context::new();

    block_on(async {
        let handle = lib
            .install_async(
                &ctx,
                json!({
                    "rogue_ready_path": ready_path.to_string_lossy(),
                    "rogue_signal_path": signal_path.to_string_lossy(),
                }),
            )
            .await
            .expect("install_async");

        // Wait until the rogue thread is definitely running.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !ready_path.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(ready_path.exists(), "rogue thread did not start");

        // Dispose the fiber so no fibers remain, only the rogue OS thread.
        handle.dispose_async().await;

        let err = lib
            .unload_async()
            .await
            .expect_err("unload must refuse while rogue thread runs");
        assert!(
            matches!(err, UnloadError::RogueThreads { count } if count >= 1),
            "expected UnloadError::RogueThreads, got: {err}"
        );

        // Signal the rogue thread to exit and wait for it to finish.
        std::fs::write(&signal_path, b"stop").expect("write stop signal");
        let exit_deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match lib.unload_async().await {
                Ok(()) => break,
                Err(UnloadError::RogueThreads { .. }) if Instant::now() < exit_deadline => {
                    std::thread::sleep(Duration::from_millis(15));
                }
                Err(other) => {
                    panic!("unexpected unload error after stopping rogue thread: {other}")
                }
            }
        }
    });
}

#[test]
fn clippy_lint_rejects_aliased_std_thread_spawn() {
    let dir = common::scratch_dir("async_and_verify", "clippy_alias");
    std::fs::create_dir_all(dir.join("src")).expect("src dir");
    std::fs::write(
        dir.join("Cargo.toml"),
        "[package]\nname = \"sneaky-component\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\ncrate-type = [\"cdylib\"]\n\n[workspace]\n",
    )
    .expect("write Cargo.toml");
    std::fs::write(
        dir.join("src/lib.rs"),
        "use std::thread::spawn as sneaky;\npub fn run() {\n    let _ = sneaky(|| 42);\n}\n",
    )
    .expect("write lib.rs");

    let target_dir = common::shared_fixture_target_dir();
    let err = lint_clippy(&dir, true, Some(&target_dir))
        .expect_err("clippy disallowed_methods must reject aliased std::thread::spawn");
    assert!(
        err.contains("disallowed_methods") || err.contains("std::thread::spawn"),
        "unexpected clippy output: {err}"
    );
}
