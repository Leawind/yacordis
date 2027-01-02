//! Asynchronous event dispatch (`serial`, `parallel`, mixed sync+async
//! listeners, mid-dispatch removal, `waterfall_async`, and async `update`
//! middleware).

mod support;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;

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
fn emitter_views_preserve_the_caller_through_listeners_and_middleware() {
    let root = Context::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = root
        .isolate("marker")
        .provide(&["marker"], move |owner| {
            owner.set("marker", Arc::new(json!("caller")))?;
            tx.send(owner.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let caller = rx.try_recv().unwrap();
    fn marker(ctx: &Context) -> Option<Value> {
        ctx.caller()?.get::<Value>("marker").map(|v| (*v).clone())
    }

    // The attributed dispatch context is temporary. The emitter must retain
    // the caller's view without owning its runtime.
    for emitter in [
        EventEmitter::new(&root.with_caller(caller.clone())),
        EventEmitter::new(&root)
            .bind(&root.with_caller(caller.clone()))
            .unwrap(),
        root.with_caller(caller.clone()).events(),
    ] {
        emitter
            .on("sync", |ctx, _| {
                ctx.caller()?
                    .on("caller-owned", |_, _| Some(json!(true)))
                    .unwrap();
                marker(ctx)
            })
            .unwrap();
        emitter
            .on_async("async", |ctx, _| async move { marker(&ctx) })
            .unwrap();
        emitter
            .middleware("pipe", |ctx, _, next| next.call(json!([marker(ctx)])))
            .unwrap();
        emitter
            .middleware_async("pipe", |ctx, mut values, next| async move {
                values.as_array_mut().unwrap().push(json!(marker(&ctx)));
                next.call(values).await
            })
            .unwrap();

        assert_eq!(emitter.bail("sync", &Value::Null), Some(json!("caller")));
        assert_eq!(
            block_on(emitter.serial("async", &Value::Null)),
            Some(json!("caller"))
        );
        assert_eq!(
            block_on(emitter.waterfall_async("pipe", Value::Null, |v| v)).unwrap(),
            json!(["caller", "caller"])
        );
    }
    assert_eq!(root.bail("caller-owned", &Value::Null), Some(json!(true)));
    assert!(owner.dispose());
    assert_eq!(root.bail("caller-owned", &Value::Null), None);
}

#[test]
fn targeted_bail_skips_async_once_and_preserves_other_fibers_once_listeners() {
    let root = Context::new();
    root.once("dispatch", |_, _| Some(json!("root"))).unwrap();
    let owner = root
        .provide(&["definition"], |ctx| {
            ctx.set("definition", Arc::new(json!({})))?;
            ctx.once_async("dispatch", |_, _| async { Some(json!("async")) })?;
            ctx.once_dual(
                "dispatch",
                |_, _| Some(json!("sync")),
                |_, _| async { Some(json!("dual")) },
            )?;
            Ok(())
        })
        .unwrap();
    let service = root.bind_service("definition").unwrap();
    assert_eq!(service.bail("dispatch", &Value::Null), Some(json!("sync")));
    assert_eq!(root.bail_on(&owner, "dispatch", &Value::Null), None);
    assert_eq!(root.bail("dispatch", &Value::Null), Some(json!("root")));
    assert_eq!(
        block_on(root.serial("dispatch", &Value::Null)),
        Some(json!("async"))
    );
    owner.dispose();
}

#[test]
fn rpc_binding_tracks_a_publication_even_when_the_same_handler_is_reused() {
    let root = Context::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let handler = Arc::new(RpcService::new(
        "calc",
        Arc::new(|caller, _, args| {
            Box::pin(async move { Ok(json!([caller.get::<u32>("tenant").as_deref(), args])) })
        }),
    ));
    let retained = handler.clone();
    let owner = root
        .provide(&["calc"], move |ctx| {
            ctx.set("calc", retained.clone())?;
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let publisher = rx.try_recv().unwrap();
    let caller = root.isolate("tenant");
    let tenant = caller
        .provide(&["tenant"], |c| {
            c.set("tenant", Arc::new(42u32))?;
            Ok(())
        })
        .unwrap();
    let binding = caller.bind_rpc("calc").unwrap();
    assert!(binding.is_current());
    assert_eq!(
        block_on(binding.call("get", json!(1))).unwrap(),
        json!([42, 1])
    );

    let deferred = binding.call("get", Value::Null);
    publisher.set("calc", handler).unwrap();
    assert!(!binding.is_current());
    let err = block_on(deferred).unwrap_err();
    assert!(err.source().is::<StaleRpcBinding>());
    let next = caller.bind_rpc("calc").unwrap();
    assert!(next.is_current());
    owner.dispose();
    assert!(!next.is_current());
    assert!(caller.bind_rpc("calc").is_none());
    tenant.dispose();
}

#[test]
fn idle_rpc_binding_retains_neither_runtime_nor_handler() {
    let marker = Arc::new(());
    let weak = Arc::downgrade(&marker);
    let binding = {
        let root = Context::new();
        root.provide(&["identity"], move |ctx| {
            let witness = marker.clone();
            ctx.set_rpc(
                "identity",
                Arc::new(move |_, _, _| {
                    let _ = &witness;
                    Box::pin(async { Ok(Value::Null) })
                }),
            )?;
            Ok(())
        })
        .unwrap();
        root.bind_rpc("identity").unwrap()
    };
    assert!(weak.upgrade().is_none());
    assert!(!binding.is_current());
}

#[test]
fn positional_rpc_keeps_the_argument_shape_of_the_selected_publication() {
    let root = Context::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = root
        .provide(&["echo"], move |ctx| {
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let publisher = rx.try_recv().unwrap();
    let request = || root.call_rpc_positional("echo", "capture", vec![json!([1, 2])]);
    let before_publish = request();
    publisher
        .set_rpc_event(
            "echo",
            json!({"$rpc": {"event": "capture"}}),
            |_, _| None,
            |_, request| async move {
                // Suspend after dispatch so the native replacement can take over.
                let mut first = true;
                std::future::poll_fn(|cx| {
                    if std::mem::take(&mut first) {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                Some(json!({"ok": true, "value": request["args"]}))
            },
        )
        .unwrap();
    let mut in_flight = std::pin::pin!(before_publish);
    assert!(
        in_flight
            .as_mut()
            .poll(&mut TaskContext::from_waker(Waker::noop()))
            .is_pending()
    );
    let next = request();
    publisher
        .set_rpc(
            "echo",
            Arc::new(|_, _, args| Box::pin(async move { Ok(args) })),
        )
        .unwrap();
    assert_eq!(block_on(next).unwrap(), json!([1, 2]));
    assert_eq!(block_on(in_flight).unwrap(), json!([[1, 2]]));
    owner.dispose();
    assert!(block_on(request()).is_err());
}

#[test]
fn bound_rpc_targets_only_its_own_hook_and_releases_it_during_replacement() {
    let root = Context::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = root
        .provide(&["echo", "raw"], move |ctx| {
            let meta = json!({"$rpc": {"event": "shared"}});
            ctx.set("raw", Arc::new(meta.clone()))?;
            ctx.set_rpc_event(
                "echo",
                meta,
                |_, _| Some(json!("old")),
                |_, _| async { std::future::pending().await },
            )?;
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let publisher = rx.try_recv().unwrap();
    assert!(root.bind_rpc("raw").is_none());
    let original = root.bind_rpc("echo").unwrap();
    let mut suspended = std::pin::pin!(original.call("get", Value::Null));
    assert!(
        suspended
            .as_mut()
            .poll(&mut TaskContext::from_waker(Waker::noop()))
            .is_pending()
    );
    publisher
        .set_rpc_event(
            "echo",
            json!({"$rpc": {"event": "shared"}}),
            |_, _| Some(json!("new")),
            |_, _| async { Some(json!({"ok": true, "value": "new"})) },
        )
        .unwrap();
    assert_eq!(root.bail("shared", &Value::Null), Some(json!("new")));
    assert!(!original.is_current());
    let replacement = root.bind_rpc("echo").unwrap();
    // A normal event listener may answer before the service on this channel.
    let first = root
        .on_prepend("shared", |_, _| Some(json!({"ok": true, "value": "other"})))
        .unwrap();
    assert_eq!(
        block_on(replacement.call("get", Value::Null)).unwrap(),
        "new"
    );
    assert_eq!(
        block_on(root.call_rpc("echo", "get", Value::Null)).unwrap(),
        "new"
    );
    assert!(block_on(root.call_rpc("raw", "get", Value::Null)).is_err());
    assert_eq!(
        block_on(root.serial("shared", &Value::Null)).unwrap()["value"],
        "other"
    );
    first.dispose();
    owner.dispose();
}

#[test]
fn rpc_listeners_using_the_same_event_are_filtered_by_the_service_label() {
    let root = Context::new();
    let label = IsolateLabel::new();
    let branch = root.isolate_with("rpc", label);
    let peer = root.isolate("other").isolate_with("rpc", label);
    let install = |ctx: &Context, tag: &'static str| {
        ctx.provide(&["rpc"], move |ctx| {
            ctx.set_rpc_event(
                "rpc",
                json!({"$rpc": {"event": "dispatch"}}),
                move |_, _| Some(json!(tag)),
                move |_, _| async move { Some(json!({"ok": true, "value": tag})) },
            )?;
            Ok(())
        })
        .unwrap()
    };
    let global = install(&root, "global");
    let local = install(&branch, "local");
    assert_eq!(peer.bail("dispatch", &Value::Null), Some(json!("local")));
    assert_eq!(
        block_on(peer.call_rpc("rpc", "get", Value::Null)).unwrap(),
        "local"
    );
    assert_eq!(
        block_on(root.call_rpc("rpc", "get", Value::Null)).unwrap(),
        "global"
    );
    local.dispose();
    assert!(peer.bail("dispatch", &Value::Null).is_none());
    assert!(block_on(peer.serial("dispatch", &Value::Null)).is_none());
    global.dispose();
}

#[test]
fn serial_runs_mixed_sync_and_async_listeners_in_order_and_short_circuits() {
    let ctx = Context::new();
    let trace: Arc<Mutex<Vec<&'static str>>> = Arc::default();

    let t1 = Arc::clone(&trace);
    ctx.on("work", move |_, _| {
        t1.lock().unwrap().push("sync-1");
        None
    })
    .unwrap();

    let t2 = Arc::clone(&trace);
    ctx.on_async("work", move |_, args| {
        let t2 = Arc::clone(&t2);
        async move {
            t2.lock().unwrap().push("async-2");
            if args["stop_at"] == json!(2) {
                Some(json!("from-async-2"))
            } else {
                None
            }
        }
    })
    .unwrap();

    let t3 = Arc::clone(&trace);
    ctx.on("work", move |_, _| {
        t3.lock().unwrap().push("sync-3");
        Some(json!("from-sync-3"))
    })
    .unwrap();

    let res = block_on(ctx.serial("work", &json!({ "stop_at": 2 })));
    assert_eq!(res, Some(json!("from-async-2")));
    assert_eq!(*trace.lock().unwrap(), vec!["sync-1", "async-2"]);

    trace.lock().unwrap().clear();
    let res2 = block_on(ctx.serial("work", &json!({ "stop_at": 99 })));
    assert_eq!(res2, Some(json!("from-sync-3")));
    assert_eq!(*trace.lock().unwrap(), vec!["sync-1", "async-2", "sync-3"]);
}

#[test]
fn serial_respects_mid_dispatch_removal_and_parallel_runs_all() {
    let ctx = Context::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let second_handle: Arc<Mutex<Option<EffectHandle>>> = Arc::default();

    let sh = Arc::clone(&second_handle);
    ctx.on_async("ev", move |_, _| {
        let sh = Arc::clone(&sh);
        async move {
            if let Some(h) = sh.lock().unwrap().take() {
                h.dispose();
            }
            None
        }
    })
    .unwrap();

    let h = Arc::clone(&hits);
    let handle2 = ctx
        .on_async("ev", move |_, _| {
            let h = Arc::clone(&h);
            async move {
                h.fetch_add(1, Ordering::SeqCst);
                Some(json!("should-not-run"))
            }
        })
        .unwrap();
    *second_handle.lock().unwrap() = Some(handle2);

    assert_eq!(block_on(ctx.serial("ev", &json!(null))), None);
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Parallel dispatches both sync and async listeners and isolates panics.
    let p_hits = Arc::new(AtomicUsize::new(0));
    let p1 = Arc::clone(&p_hits);
    ctx.on("par", move |_, _| {
        p1.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();
    let p2 = Arc::clone(&p_hits);
    ctx.on_async("par", move |_, _| {
        let p2 = Arc::clone(&p2);
        async move {
            p2.fetch_add(1, Ordering::SeqCst);
            None
        }
    })
    .unwrap();
    ctx.on_async("par", |_, _| async {
        panic!("async listener panic must be isolated");
    })
    .unwrap();

    block_on(ctx.parallel("par", &json!(null)));
    assert_eq!(p_hits.load(Ordering::SeqCst), 2);
}

struct PanicOnDrop<T> {
    poll: fn() -> Poll<T>,
    drops: Arc<AtomicUsize>,
}

impl<T> Future for PanicOnDrop<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Self::Output> {
        (self.poll)()
    }
}

impl<T> Drop for PanicOnDrop<T> {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        panic!("future drop failed");
    }
}

fn check_listener_failure(poll: fn() -> Poll<Option<Value>>, expected: &str) {
    let root = Context::new();
    let (tx, errors) = std::sync::mpsc::channel();
    root.on_component_error(move |_, fiber, message| {
        tx.send((fiber.id(), message.to_owned())).unwrap();
    })
    .unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let counter = drops.clone();
    let owner = root
        .inject(Inject::none(), move |ctx| {
            let drops = counter.clone();
            ctx.on_async("event", move |_, _| PanicOnDrop {
                poll,
                drops: drops.clone(),
            })?;
            Ok(())
        })
        .unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    root.on_async("event", move |_, _| {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Some(json!("next"))
        }
    })
    .unwrap();

    let check_dispatch = |count| {
        assert_eq!(hits.load(Ordering::SeqCst), count);
        assert_eq!(drops.load(Ordering::SeqCst), count);
        let (id, message) = errors.try_recv().unwrap();
        assert_eq!(id, owner.id());
        assert!(message.contains(expected), "{message}");
        assert!(errors.try_recv().is_err(), "duplicate component error");
    };
    assert_eq!(
        block_on(root.serial("event", &Value::Null)),
        Some(json!("next"))
    );
    check_dispatch(1);
    block_on(root.parallel("event", &Value::Null));
    check_dispatch(2);
}

#[test]
fn ready_listener_drop_panic_is_reported_and_dispatch_continues() {
    check_listener_failure(
        || Poll::Ready(Some(json!("discarded"))),
        "listener panicked: future drop failed",
    );
}

#[test]
fn listener_poll_and_drop_panics_report_only_the_poll_failure() {
    if support::in_panic_subprocess("listener_poll_and_drop_panics_report_only_the_poll_failure") {
        check_listener_failure(|| panic!("poll failed"), "listener panicked: poll failed");
    }
}

#[test]
fn async_once_retires_before_suspending_and_tolerates_manual_disposal() {
    let ctx = Context::new();
    let baseline = yacordis::test_support::effect_batches(&ctx);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut cx = TaskContext::from_waker(Waker::noop());
    for parallel in [false, true] {
        let handle = ctx
            .once_async("once", {
                let calls = calls.clone();
                move |_, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::future::pending()
                }
            })
            .unwrap();
        let mut dispatch = Box::pin(async {
            if parallel {
                ctx.parallel("once", &Value::Null).await;
            } else {
                ctx.serial("once", &Value::Null).await;
            }
        });
        assert!(dispatch.as_mut().poll(&mut cx).is_pending());
        assert!(!handle.is_alive());
        assert_eq!(yacordis::test_support::effect_batches(&ctx), baseline);
        thread::scope(|s| {
            s.spawn(|| handle.dispose());
            let mut nested = std::pin::pin!(ctx.serial("once", &Value::Null));
            assert_eq!(nested.as_mut().poll(&mut cx), Poll::Ready(None));
        });
        drop(dispatch);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn cancelling_dispatch_contains_pending_listener_drop_panics() {
    if !support::in_panic_subprocess("cancelling_dispatch_contains_pending_listener_drop_panics") {
        return;
    }
    let ctx = Context::new();
    let drops = Arc::new(AtomicUsize::new(0));
    for _ in 0..2 {
        let drops = drops.clone();
        ctx.on_async("pending", move |_, _| PanicOnDrop {
            poll: || Poll::Pending,
            drops: drops.clone(),
        })
        .unwrap();
    }

    let mut cx = TaskContext::from_waker(Waker::noop());
    let mut serial = Box::pin(ctx.serial("pending", &Value::Null));
    assert!(serial.as_mut().poll(&mut cx).is_pending());
    drop(serial);
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    let outer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut parallel = std::pin::pin!(ctx.parallel("pending", &Value::Null));
        assert!(parallel.as_mut().poll(&mut cx).is_pending());
        panic!("caller failed");
    }))
    .unwrap_err();
    assert_eq!(outer.downcast_ref::<&str>(), Some(&"caller failed"));
    assert_eq!(drops.load(Ordering::SeqCst), 3);
}

#[test]
fn ready_middleware_drop_panic_is_returned_and_reported_once() {
    let ctx = Context::new();
    let (tx, errors) = std::sync::mpsc::channel();
    ctx.on_component_error(move |_, _, message| tx.send(message.to_owned()).unwrap())
        .unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let counter = drops.clone();
    ctx.middleware_async("pipe", move |_, _, _| PanicOnDrop {
        poll: || Poll::Ready(Ok(Value::Null)),
        drops: counter.clone(),
    })
    .unwrap();

    let error = block_on(ctx.waterfall_async("pipe", Value::Null, |v| v)).unwrap_err();
    let expected = "middleware panicked: future drop failed";
    assert!(error.to_string().contains(expected), "{error}");
    assert!(errors.try_recv().unwrap().contains(expected));
    assert!(errors.try_recv().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn waterfall_async_and_async_update_middleware() {
    let ctx = Context::new();
    ctx.middleware("pipe", |_, mut v: Value, next| {
        v["steps"].as_array_mut().unwrap().push(json!("sync-1"));
        next.call(v)
    })
    .unwrap();
    ctx.middleware_async("pipe", |_, mut v: Value, next| async move {
        v["steps"].as_array_mut().unwrap().push(json!("async-2"));
        let mut out = next.call(v).await?;
        out["steps"]
            .as_array_mut()
            .unwrap()
            .push(json!("async-2-after"));
        Ok(out)
    })
    .unwrap();

    let out = block_on(
        ctx.waterfall_async("pipe", json!({ "steps": [] }), |mut v| {
            v["steps"].as_array_mut().unwrap().push(json!("tail"));
            v
        }),
    )
    .expect("waterfall_async");
    assert_eq!(
        out["steps"],
        json!(["sync-1", "async-2", "tail", "async-2-after"])
    );

    // Async per-fiber update middleware short-circuiting reload.
    let applied = Arc::new(AtomicUsize::new(0));
    let updated_in_place = Arc::new(Mutex::new(Value::Null));
    let a = Arc::clone(&applied);
    let u = Arc::clone(&updated_in_place);
    let handle = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                a.fetch_add(1, Ordering::SeqCst);
                let u = Arc::clone(&u);
                c.fiber_events()
                    .middleware_async("update", move |_, cfg, _next| {
                        let u = Arc::clone(&u);
                        async move {
                            *u.lock().unwrap() = cfg.clone();
                            Ok(cfg)
                        }
                    })?;
                Ok(())
            },
            json!({ "v": 1 }),
        )
        .expect("install");
    assert_eq!(applied.load(Ordering::SeqCst), 1);

    block_on(handle.update_async(json!({ "v": 2 }))).expect("update_async");
    assert_eq!(
        applied.load(Ordering::SeqCst),
        1,
        "short-circuiting async update middleware avoids restart"
    );
    assert_eq!(*updated_in_place.lock().unwrap(), json!({ "v": 2 }));
    handle.dispose();
}
