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
                    ctx.provide("early-svc", Arc::new(json!({ "ok": true })))?;
                    started.open();
                    gate.wait().await;
                    ctx.provide("final-svc", Arc::new(json!({ "ready": true })))?;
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
                ctx.provide("validated-cfg", Arc::new(config))?;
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
            inner_ctx.provide("greeting", Arc::new(json!({ "prefix": cfg.prefix })))?;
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
        .component(
            |c: &Context, _: &Value| -> ComponentResult {
                c.provide_rpc(
                    "calc",
                    Arc::new(|caller, method, args| {
                        Box::pin(async move {
                            if method == "attach" {
                                let tag = args["tag"].as_str().unwrap_or("x").to_owned();
                                caller
                                    .provide(format!("rpc-owned/{tag}"), Arc::new(json!(true)))
                                    .map_err(ComponentError::new)?;
                                Ok(json!({ "attached": tag }))
                            } else {
                                Err(ComponentError::new("unknown method"))
                            }
                        })
                    }),
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("rpc provider");

    let rpc_caller = block_on(ctx.component_async(
        AsyncAdapter::new({
            struct Caller;
            impl AsyncComponent for Caller {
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
        .component(
            |c: &Context, _: &Value| -> ComponentResult {
                c.provide("nested", Arc::new(json!({ "a": { "x": 1, "y": 2 } })))?;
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
            },
            json!(null),
        )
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
                ctx.provide("seen", Arc::new(json!({ "round": round })))?;
                Ok(())
            })
        }
    }

    block_on(async {
        let ctx = Context::new();
        let provider = ctx
            .component(
                |c: &Context, _: &Value| -> ComponentResult {
                    c.provide("cfg", Arc::new(json!({ "base": true })))?;
                    Ok(())
                },
                json!(null),
            )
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
