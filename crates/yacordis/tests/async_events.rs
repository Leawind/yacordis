//! Asynchronous event dispatch (`serial`, `parallel`, mixed sync+async
//! listeners, mid-dispatch removal, `waterfall_async`, and async `update`
//! middleware).

use std::future::Future;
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
