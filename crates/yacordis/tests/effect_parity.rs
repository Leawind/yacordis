use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use yacordis::prelude::*;

fn block_on<F: Future>(fut: F) -> F::Output {
    struct ParkWaker(std::thread::Thread);
    impl Wake for ParkWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::from(Arc::new(ParkWaker(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending => std::thread::park(),
        }
    }
}

fn gate() -> (impl Fn() + Send + Sync + Clone, BoxFuture<'static, ()>) {
    #[derive(Default)]
    struct State {
        open: bool,
        waker: Option<Waker>,
    }
    struct GateFut(Arc<Mutex<State>>);
    impl Future for GateFut {
        type Output = ();
        fn poll(self: std::pin::Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
            let mut s = self.0.lock().unwrap();
            if s.open {
                Poll::Ready(())
            } else {
                s.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
    let state = Arc::new(Mutex::new(State::default()));
    let open_state = state.clone();
    let opener = move || {
        let w = {
            let mut s = open_state.lock().unwrap();
            s.open = true;
            s.waker.take()
        };
        if let Some(w) = w {
            w.wake();
        }
    };
    (opener, Box::pin(GateFut(state)))
}

#[test]
fn fiber_effects_tree_and_leak_parity() {
    let ctx = Context::new();
    let leaked_disposed = Arc::new(AtomicBool::new(false));
    let leaked_flag = leaked_disposed.clone();
    let leaked_slot: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let leaked_slot_body = leaked_slot.clone();

    let source = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let leaked_flag = leaked_flag.clone();
                let leaked_slot_body = leaked_slot_body.clone();
                c.effect("outer", move |inner_ctx| {
                    let h = inner_ctx.effect("leaked", {
                        let flag = leaked_flag.clone();
                        move |_| {
                            let flag = flag.clone();
                            Ok(Some(Box::new(move || {
                                flag.store(true, Ordering::SeqCst);
                            }) as Disposer))
                        }
                    })?;
                    *leaked_slot_body.lock().unwrap() = Some(h);
                    inner_ctx.effect("kept", |_| Ok(()))?;
                    Ok(())
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install source");

    let tree = source.effects();
    assert_eq!(tree.len(), 1);
    assert_eq!(tree[0].label, "component body");
    assert_eq!(tree[0].children.len(), 1);
    assert_eq!(tree[0].children[0].label, "outer");
    let child_labels: Vec<&str> = tree[0].children[0]
        .children
        .iter()
        .map(|e| e.label.as_str())
        .collect();
    assert_eq!(child_labels, vec!["leaked", "kept"]);

    let leaked = leaked_slot.lock().unwrap().clone().expect("leaked handle");
    let other = ctx
        .component(|_: &Context, _: &Value| Ok(()), json!(null))
        .expect("install other");
    assert!(!other.leak(&leaked), "foreign fiber cannot leak an effect");
    assert!(source.leak(&leaked), "owning fiber detaches its effect");

    source.dispose();
    assert!(
        !leaked_disposed.load(Ordering::SeqCst),
        "leaked effect must survive owning fiber disposal"
    );
    leaked.dispose();
    assert!(leaked_disposed.load(Ordering::SeqCst));
    other.dispose();
}

#[test]
fn effect_async_rollback_on_err_panic_and_drop_and_async_many() {
    let ctx = Context::new();
    let rolled = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    // Error rollback
    let log = rolled.clone();
    let err = block_on(ctx.effect_async::<(), _, _>("err-fx", move |c| {
        let log = log.clone();
        async move {
            c.effect("inner", move |_| {
                let log = log.clone();
                Ok(Some(Box::new(move || {
                    log.lock().unwrap().push("err-inner");
                }) as Disposer))
            })?;
            Err("setup fail".into())
        }
    }));
    assert!(err.is_err());

    // Panic rollback
    let log = rolled.clone();
    let panic_err = block_on(ctx.effect_async::<(), _, _>("panic-fx", move |c| {
        let log = log.clone();
        async move {
            c.effect("inner", move |_| {
                let log = log.clone();
                Ok(Some(Box::new(move || {
                    log.lock().unwrap().push("panic-inner");
                }) as Disposer))
            })?;
            panic!("fx boom");
        }
    }));
    assert!(panic_err.unwrap_err().to_string().contains("fx boom"));

    // Mid-flight drop rollback
    let log = rolled.clone();
    let (_open, never_fut) = gate();
    let mut fut = Box::pin(ctx.effect_async::<(), _, _>("drop-fx", move |c| {
        let log = log.clone();
        async move {
            c.effect("inner", move |_| {
                let log = log.clone();
                Ok(Some(Box::new(move || {
                    log.lock().unwrap().push("drop-inner");
                }) as Disposer))
            })?;
            never_fut.await;
            Ok(())
        }
    }));
    let noop = Waker::noop();
    let mut cx = TaskContext::from_waker(noop);
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    drop(fut);

    assert_eq!(
        *rolled.lock().unwrap(),
        vec!["err-inner", "panic-inner", "drop-inner"]
    );

    // EffectOutcome::AsyncMany runs in reverse order.
    let order = Arc::new(Mutex::new(Vec::<u32>::new()));
    let o1 = order.clone();
    let o2 = order.clone();
    let fx = ctx
        .effect("async-many", move |_| {
            let d1: AsyncDisposer = Box::new(move || {
                let o1 = o1.clone();
                Box::pin(async move {
                    o1.lock().unwrap().push(1);
                })
            });
            let d2: AsyncDisposer = Box::new(move || {
                let o2 = o2.clone();
                Box::pin(async move {
                    o2.lock().unwrap().push(2);
                })
            });
            Ok(EffectOutcome::AsyncMany(vec![d1, d2]))
        })
        .expect("async-many");
    block_on(fx.dispose_async());
    assert_eq!(*order.lock().unwrap(), vec![2, 1]);
}

#[test]
fn reentrant_dispose_async_inside_async_disposer_does_not_deadlock() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let slot_d = slot.clone();
    let fx = ctx
        .effect("reentrant", move |_| {
            let slot_d = slot_d.clone();
            let d: AsyncDisposer = Box::new(move || {
                let slot_d = slot_d.clone();
                Box::pin(async move {
                    let h = slot_d.lock().unwrap().clone();
                    if let Some(h) = h {
                        h.dispose_async().await;
                    }
                })
            });
            Ok(EffectOutcome::AsyncOne(d))
        })
        .expect("effect");
    *slot.lock().unwrap() = Some(fx.clone());
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        block_on(fx.dispose_async());
        let _ = tx.send(());
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok(()));
}

#[test]
fn dispose_async_waits_for_inflight_update_async_middleware() {
    let ctx = Context::new();
    let timeline = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (open_mw, mw_gate) = gate();
    let mw_gate = Arc::new(Mutex::new(Some(mw_gate)));
    let (mw_entered_tx, mw_entered_rx) = mpsc::channel();
    let tl_body = timeline.clone();

    let fiber = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let tl_d = tl_body.clone();
                c.effect("cleanup", move |_| {
                    let tl_d = tl_d.clone();
                    Ok(Some(Box::new(move || {
                        tl_d.lock().unwrap().push("effect-disposed");
                    }) as Disposer))
                })?;
                let tl_mw = tl_body.clone();
                let mw_gate = mw_gate.clone();
                let mw_entered_tx = mw_entered_tx.clone();
                c.fiber_events()
                    .middleware_async("update", move |_c, _v, _next| {
                        let tl_mw = tl_mw.clone();
                        let mw_gate = mw_gate.clone();
                        let mw_entered_tx = mw_entered_tx.clone();
                        async move {
                            let _ = mw_entered_tx.send(());
                            let g = mw_gate.lock().unwrap().take();
                            if let Some(g) = g {
                                g.await;
                            }
                            tl_mw.lock().unwrap().push("mw-finished");
                            Ok(Value::Null)
                        }
                    })?;
                Ok(())
            },
            json!({ "v": 0 }),
        )
        .expect("install");

    let (upd_tx, upd_rx) = mpsc::channel();
    let f_upd = fiber.clone();
    std::thread::spawn(move || {
        let _ = upd_tx.send(block_on(f_upd.update_async(json!({ "v": 1 }))));
    });
    mw_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mw entered");

    let (disp_tx, disp_rx) = mpsc::channel();
    let f_disp = fiber.clone();
    std::thread::spawn(move || {
        let _ = disp_tx.send(block_on(f_disp.dispose_async()));
    });
    assert!(
        disp_rx.recv_timeout(Duration::from_millis(50)).is_err(),
        "dispose_async must wait for in-flight update_async middleware"
    );
    open_mw();
    assert!(upd_rx.recv_timeout(Duration::from_secs(2)).is_ok());
    assert_eq!(disp_rx.recv_timeout(Duration::from_secs(2)), Ok(true));
    assert_eq!(
        *timeline.lock().unwrap(),
        vec!["mw-finished", "effect-disposed"]
    );
}

#[test]
fn validate_async_panic_does_not_hang_update_async() {
    struct PanicValidator;
    impl AsyncComponent for PanicValidator {
        fn name(&self) -> Option<&str> {
            Some("panic-validator")
        }
        fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
            if raw["boom"] == json!(true) {
                MaybeAsync::Pending(Box::pin(async move {
                    panic!("validator exploded");
                }))
            } else {
                MaybeAsync::Ready(Ok(raw))
            }
        }
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            Box::pin(async { Ok(()) })
        }
    }

    let ctx = Context::new();
    let h =
        block_on(ctx.component_async(AsyncAdapter::new(PanicValidator), json!({ "boom": false })))
            .expect("install");
    assert!(h.is_active());
    let (tx, rx) = mpsc::channel();
    let h2 = h.clone();
    std::thread::spawn(move || {
        let _ = tx.send(block_on(h2.update_async(json!({ "boom": true }))));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("update_async must not hang on validator panic");
    assert!(res.is_err());
    assert!(h.is_active());
    block_on(h.dispose_async());
}

#[test]
fn consumer_async_disposer_calling_provider_dispose_async_does_not_deadlock() {
    let ctx = Context::new();
    let provider = ctx
        .provide(&["svc"], |c| {
            c.set("svc", Arc::new(1u32))?;
            Ok(())
        })
        .expect("provider");
    let prov_for_disposer = provider.clone();
    let consumer = ctx
        .inject(Inject::required(&["svc"]), move |c| {
            let p = prov_for_disposer.clone();
            c.effect("dispose-provider", move |_| {
                let d: AsyncDisposer = Box::new(move || {
                    let p = p.clone();
                    Box::pin(async move {
                        let _ = p.dispose_async().await;
                    })
                });
                Ok(EffectOutcome::AsyncOne(d))
            })?;
            Ok(())
        })
        .expect("consumer");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        block_on(consumer.dispose_async());
        let _ = tx.send(());
    });
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok(()));
    assert!(provider.is_disposed());
}

#[test]
fn native_once_async_survives_emit_native_and_parallel_awaits_out_of_order() {
    struct NativeSig;
    impl NativeEvent for NativeSig {
        const NAME: &'static str = "native/sig";
        type Args = u32;
        type Ret = u32;
    }

    let ctx = Context::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let h_clone = hits.clone();
    ctx.once_native_async::<NativeSig, _>(move |_c, v| {
        let h_clone = h_clone.clone();
        async move {
            let n = *v;
            h_clone.fetch_add(n as usize, Ordering::SeqCst);
            Some(n)
        }
    })
    .expect("once_native_async");

    // Sync emit_native must not consume once_native_async.
    ctx.emit_native::<NativeSig>(&7);
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Async serial_native invokes and consumes it.
    assert_eq!(block_on(ctx.serial_native::<NativeSig>(7)), Some(7));
    assert_eq!(hits.load(Ordering::SeqCst), 7);
    assert_eq!(block_on(ctx.serial_native::<NativeSig>(9)), None);
    assert_eq!(hits.load(Ordering::SeqCst), 7);

    // Truly suspending parallel listeners finishing out of order.
    let (open1, g1) = gate();
    let g1 = Arc::new(Mutex::new(Some(g1)));
    let order = Arc::new(Mutex::new(Vec::<u32>::new()));
    let o1 = order.clone();
    let o2 = order.clone();
    let g1 = g1.clone();
    let o1 = o1.clone();
    ctx.on_async("par/test", move |_, _| {
        let g1 = g1.clone();
        let o1 = o1.clone();
        async move {
            let g = g1.lock().unwrap().take();
            if let Some(g) = g {
                g.await;
            }
            o1.lock().unwrap().push(1);
            None
        }
    })
    .unwrap();
    ctx.on_async("par/test", move |_, _| {
        let o2 = o2.clone();
        async move {
            o2.lock().unwrap().push(2);
            None
        }
    })
    .unwrap();
    let mut par_fut = std::pin::pin!(ctx.parallel("par/test", &Value::Null));
    let mut cx = TaskContext::from_waker(Waker::noop());
    assert!(par_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*order.lock().unwrap(), vec![2]);
    open1();
    assert!(par_fut.as_mut().poll(&mut cx).is_ready());
    assert_eq!(*order.lock().unwrap(), vec![2, 1]);
}

#[test]
fn typed_event_async_rpc_positional_and_root_restart() {
    #[derive(Clone, Serialize, Deserialize)]
    struct Msg {
        n: u32,
    }
    struct TypedEv;
    impl Event for TypedEv {
        const NAME: &'static str = "typed/ev";
        type Args = Msg;
        type Ret = u32;
    }

    let ctx = Context::new();
    ctx.once_event_async::<TypedEv, _>(|_, m| async move { Some(m.n + 1) })
        .unwrap();
    assert_eq!(
        block_on(ctx.serial_event::<TypedEv>(Msg { n: 41 })),
        Some(42)
    );
    assert_eq!(block_on(ctx.serial_event::<TypedEv>(Msg { n: 1 })), None);

    // call_rpc_positional with 0, 1, 2 args.
    ctx.provide(&["math"], |c| {
        c.set_rpc(
            "math",
            Arc::new(|_, method, args| {
                Box::pin(async move { Ok(json!({ "m": method, "a": args })) })
            }),
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        block_on(ctx.call_rpc_positional("math", "zero", vec![])).unwrap(),
        json!({ "m": "zero", "a": null })
    );
    assert_eq!(
        block_on(ctx.call_rpc_positional("math", "one", vec![json!(5)])).unwrap(),
        json!({ "m": "one", "a": 5 })
    );
    assert_eq!(
        block_on(ctx.call_rpc_positional("math", "two", vec![json!(1), json!(2)])).unwrap(),
        json!({ "m": "two", "a": [1, 2] })
    );

    // Root fiber restart keeps root active instead of stranding in Pending.
    assert!(ctx.fiber().is_active());
    ctx.fiber().restart().expect("root restart");
    assert!(ctx.fiber().is_active());
}

#[test]
fn schema_edge_cases_and_dynamic_cycle_reporting() {
    let s = Schema::object()
        .req("count", Schema::integer())
        .req("nullable", Schema::any())
        .opt("flag", Schema::bool_())
        .opt("ratio", Schema::number().at_least(0.0).at_most(1.0))
        .opt("name", Schema::string().max(3))
        .opt("items", Schema::array(Schema::string()).max(2))
        .build();
    assert!(
        !s.validate(&json!({ "count": 1.0, "nullable": null }))
            .is_empty(),
        "float literal must not pass Schema::integer"
    );
    assert!(
        s.validate(&json!({
            "count": 2,
            "nullable": null,
            "flag": true,
            "ratio": 0.5,
            "name": "你好啊",
            "items": ["a", "b"]
        }))
        .is_empty()
    );
    assert!(
        !s.validate(&json!({ "count": 2, "nullable": null, "name": "abcd" }))
            .is_empty()
    );
    assert!(
        !s.validate(&json!({ "count": 2, "nullable": null, "items": ["a", "b", "c"] }))
            .is_empty()
    );
    assert!(s.resolve_merged(&[]).is_err());
    assert_eq!(
        Diagnostic {
            path: String::new(),
            message: "bad".into()
        }
        .to_string(),
        "bad"
    );

    // Cycle formed via set_inject is reported, broken via dispose, then re-reported.
    let ctx = Context::new();
    let reported = Arc::new(AtomicUsize::new(0));
    let r = reported.clone();
    ctx.on_component_error(move |_, _, msg| {
        if msg.contains("cycle") {
            r.fetch_add(1, Ordering::SeqCst);
        }
    })
    .unwrap();
    let a = ctx
        .inject_provide(Inject::none(), &["a"], |_| Ok(()))
        .unwrap();
    let b = ctx
        .inject_provide(Inject::required(&["a"]), &["b"], |_| Ok(()))
        .unwrap();
    a.set_inject(Inject::required(&["b"])).unwrap();
    assert!(reported.load(Ordering::SeqCst) >= 1);
    let before = reported.load(Ordering::SeqCst);
    a.dispose();
    b.dispose();

    let a2 = ctx
        .inject_provide(Inject::none(), &["a"], |_| Ok(()))
        .unwrap();
    let b2 = ctx
        .inject_provide(Inject::required(&["a"]), &["b"], |_| Ok(()))
        .unwrap();
    a2.set_inject(Inject::required(&["b"])).unwrap();
    assert!(reported.load(Ordering::SeqCst) > before);
    a2.dispose();
    b2.dispose();
}

#[test]
fn concurrent_update_async_serializes_and_keep_alive_unload_accepts_restart_async() {
    let ctx = Context::new();
    let in_mw = Arc::new(AtomicUsize::new(0));
    let max_in_mw = Arc::new(AtomicUsize::new(0));
    let order = Arc::new(Mutex::new(Vec::<u64>::new()));
    let (open_first, first_gate) = gate();
    let first_gate = Arc::new(Mutex::new(Some(first_gate)));
    let (first_entered_tx, first_entered_rx) = mpsc::channel();

    let in_mw_body = in_mw.clone();
    let max_body = max_in_mw.clone();
    let order_body = order.clone();
    let fiber = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let in_mw = in_mw_body.clone();
                let max_in_mw = max_body.clone();
                let order = order_body.clone();
                let first_gate = first_gate.clone();
                let first_entered_tx = first_entered_tx.clone();
                c.fiber_events()
                    .middleware_async("update", move |_c, val, _next| {
                        let in_mw = in_mw.clone();
                        let max_in_mw = max_in_mw.clone();
                        let order = order.clone();
                        let first_gate = first_gate.clone();
                        let first_entered_tx = first_entered_tx.clone();
                        async move {
                            let cur = in_mw.fetch_add(1, Ordering::SeqCst) + 1;
                            max_in_mw.fetch_max(cur, Ordering::SeqCst);
                            let n = val["n"].as_u64().unwrap_or(0);
                            order.lock().unwrap().push(n);
                            if n == 1 {
                                let _ = first_entered_tx.send(());
                                let g = first_gate.lock().unwrap().take();
                                if let Some(g) = g {
                                    g.await;
                                }
                            }
                            in_mw.fetch_sub(1, Ordering::SeqCst);
                            Ok(val)
                        }
                    })?;
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install");

    let (t1_tx, t1_rx) = mpsc::channel();
    let (t2_tx, t2_rx) = mpsc::channel();
    let f1 = fiber.clone();
    std::thread::spawn(move || {
        let _ = t1_tx.send(block_on(f1.update_async(json!({ "n": 1 }))));
    });
    first_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("first update entered");

    let f2 = fiber.clone();
    std::thread::spawn(move || {
        let _ = t2_tx.send(block_on(f2.update_async(json!({ "n": 2 }))));
    });
    assert!(
        t2_rx.recv_timeout(Duration::from_millis(40)).is_err(),
        "second update_async must wait for the first to finish"
    );
    open_first();
    assert!(t1_rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    assert!(t2_rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    assert_eq!(max_in_mw.load(Ordering::SeqCst), 1);
    assert_eq!(*order.lock().unwrap(), vec![1, 2]);
    block_on(fiber.dispose_async());

    // Keep-alive unload: restart_async waits instead of returning InactiveContext.
    let (open_unload, unload_gate) = gate();
    let unload_gate = Arc::new(Mutex::new(Some(unload_gate)));
    let (unloading_tx, unloading_rx) = mpsc::channel();
    let prov = ctx
        .provide(&["dep"], |c| {
            c.set("dep", Arc::new(1u32))?;
            Ok(())
        })
        .unwrap();
    let loads = Arc::new(AtomicUsize::new(0));
    let loads_b = loads.clone();
    let consumer = ctx
        .inject(Inject::required(&["dep"]), move |c| {
            loads_b.fetch_add(1, Ordering::SeqCst);
            let ug = unload_gate.clone();
            let utx = unloading_tx.clone();
            c.effect("slow-unload", move |_| {
                let ug = ug.clone();
                let utx = utx.clone();
                let d: AsyncDisposer = Box::new(move || {
                    let ug = ug.clone();
                    let utx = utx.clone();
                    Box::pin(async move {
                        let _ = utx.send(());
                        let g = ug.lock().unwrap().take();
                        if let Some(g) = g {
                            g.await;
                        }
                    })
                });
                Ok(EffectOutcome::AsyncOne(d))
            })?;
            Ok(())
        })
        .unwrap();
    let (disp_tx, disp_rx) = mpsc::channel();
    let prov_d = prov.clone();
    std::thread::spawn(move || {
        let _ = disp_tx.send(block_on(prov_d.dispose_async()));
    });
    unloading_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("consumer unloading");
    let (r_tx, r_rx) = mpsc::channel();
    let c_r = consumer.clone();
    std::thread::spawn(move || {
        let _ = r_tx.send(block_on(c_r.restart_async()));
    });
    std::thread::sleep(Duration::from_millis(30));
    open_unload();
    assert_eq!(disp_rx.recv_timeout(Duration::from_secs(2)), Ok(true));
    assert!(
        r_rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok(),
        "restart_async during keep-alive unload must not fail with InactiveContext"
    );
    block_on(consumer.dispose_async());
}

#[test]
fn async_helpers_service_lifecycle_and_once_mismatch_protection() {
    #[derive(Deserialize)]
    struct TypedCfg {
        v: u32,
    }
    struct MyTypedAsync;
    impl TypedAsyncComponent for MyTypedAsync {
        type Config = TypedCfg;
        fn name(&self) -> Option<&str> {
            Some("my-typed-async")
        }
        fn provides(&self) -> Vec<String> {
            vec!["ta".into()]
        }
        fn apply(&self, ctx: Context, cfg: Arc<TypedCfg>) -> BoxFuture<'static, ComponentResult> {
            Box::pin(async move {
                ctx.set("ta", Arc::new(cfg.v))?;
                Ok(())
            })
        }
    }

    struct AsyncSvc {
        started: Arc<AtomicBool>,
        stopped: Arc<AtomicBool>,
    }
    impl ServiceSpec for AsyncSvc {
        const NAME: &'static str = "async_svc";
        type Value = Self;
    }
    impl Service for AsyncSvc {
        fn start_async(&self, _: Context, _: Value) -> MaybeAsync<'static, ComponentResult> {
            let started = self.started.clone();
            MaybeAsync::Pending(Box::pin(async move {
                started.store(true, Ordering::SeqCst);
                Ok(())
            }))
        }
        fn stop(&self) -> MaybeAsync<'static, ()> {
            let stopped = self.stopped.clone();
            MaybeAsync::Pending(Box::pin(async move {
                stopped.store(true, Ordering::SeqCst);
            }))
        }
    }

    let ctx = Context::new();
    let ta = block_on(ctx.component_typed_async(MyTypedAsync, json!({ "v": 7 }))).unwrap();
    assert!(block_on(ta.wait_for_async(FiberState::Active)));
    assert_eq!(*ctx.get::<u32>("ta").unwrap(), 7);
    block_on(ta.set_inject_async(Inject::none())).unwrap();

    let old_comp: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| Ok(()));
    let new_comp: Arc<dyn Component> = Arc::new(|c: &Context, _: &Value| {
        c.emit("replaced", &json!(true));
        Ok(())
    });
    let h_dyn = block_on(ctx.component_dyn_async(old_comp.clone(), Value::Null)).unwrap();
    assert!(h_dyn.is_active());
    let replaced = block_on(ctx.replace_component_async(old_comp, new_comp)).unwrap();
    assert_eq!(replaced.len(), 1);
    block_on(h_dyn.dispose_async());
    assert!(!block_on(h_dyn.wait_for_async(FiberState::Active)));

    let started = Arc::new(AtomicBool::new(false));
    let stopped = Arc::new(AtomicBool::new(false));
    let svc_handle = ctx
        .register_service(
            Arc::new(AsyncSvc {
                started: started.clone(),
                stopped: stopped.clone(),
            }),
            Value::Null,
        )
        .unwrap();
    assert!(block_on(svc_handle.wait_for_async(FiberState::Active)));
    assert!(started.load(Ordering::SeqCst));
    block_on(svc_handle.dispose_async());
    assert!(stopped.load(Ordering::SeqCst));

    // Once mismatch protection: all 3 cases.
    struct NativeEv;
    impl NativeEvent for NativeEv {
        const NAME: &'static str = "ev/mix";
        type Args = u32;
        type Ret = u32;
    }
    let json_hits = Arc::new(AtomicUsize::new(0));
    let native_hits = Arc::new(AtomicUsize::new(0));
    let jh = json_hits.clone();
    let nh = native_hits.clone();
    ctx.once("ev/mix", move |_, _| {
        jh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();
    ctx.once_native::<NativeEv>(move |_, _| {
        nh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();

    // emit_native must not consume raw JSON once.
    ctx.emit_native::<NativeEv>(&1);
    assert_eq!(native_hits.load(Ordering::SeqCst), 1);
    assert_eq!(json_hits.load(Ordering::SeqCst), 0);

    // emit must not consume once_native (re-arm to verify).
    let nh2 = native_hits.clone();
    ctx.once_native::<NativeEv>(move |_, _| {
        nh2.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();
    ctx.emit("ev/mix", &json!({}));
    assert_eq!(json_hits.load(Ordering::SeqCst), 1);
    assert_eq!(native_hits.load(Ordering::SeqCst), 1);
    ctx.emit_native::<NativeEv>(&2);
    assert_eq!(native_hits.load(Ordering::SeqCst), 2);

    // Prepend / dual / middleware_async_prepend / middleware_dual / set_rpc_event errors.
    let seq = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let s1 = seq.clone();
    let s2 = seq.clone();
    ctx.on_async("order/ev", move |_, _| {
        let s1 = s1.clone();
        async move {
            s1.lock().unwrap().push("append");
            None
        }
    })
    .unwrap();
    ctx.on_async_prepend("order/ev", move |_, _| {
        let s2 = s2.clone();
        async move {
            s2.lock().unwrap().push("prepend");
            None
        }
    })
    .unwrap();
    let _ = block_on(ctx.serial("order/ev", &Value::Null));
    assert_eq!(*seq.lock().unwrap(), vec!["prepend", "append"]);

    ctx.on_dual(
        "dual/ev",
        |_, _| Some(json!("sync")),
        |_, _| async { Some(json!("async")) },
    )
    .unwrap();
    assert_eq!(ctx.bail("dual/ev", &Value::Null), Some(json!("sync")));
    assert_eq!(
        block_on(ctx.serial("dual/ev", &Value::Null)),
        Some(json!("async"))
    );

    ctx.middleware_dual(
        "mw/dual",
        |_, v, next| next.call(json!([v, "s"])),
        |_, v, next| async move { next.call(json!([v, "a"])).await },
    )
    .unwrap();
    ctx.middleware_async_prepend("mw/dual", |_, v, next| async move {
        next.call(json!([v, "p"])).await
    })
    .unwrap();
    assert_eq!(
        block_on(ctx.waterfall_async("mw/dual", json!(0), |v| v)).unwrap(),
        json!([[0, "p"], "a"])
    );

    let rpc_err = ctx.provide(&["bad_rpc"], |c| {
        assert!(
            c.set_rpc_event("bad_rpc", json!({}), |_, _| None, |_, _| async { None })
                .is_err()
        );
        Ok(())
    });
    assert!(rpc_err.is_ok());
    block_on(ta.dispose_async());
}
