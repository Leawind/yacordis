//! Regression tests for native strongly-typed services, intercepts, events,
//! cascades, typed component configs, and pluggable work executors.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use yacordis::prelude::*;

// ---------------------------------------------------------------------
// Typed service + typed intercept
// ---------------------------------------------------------------------

struct DbService {
    dsn: String,
}

struct Db;

impl ServiceSpec for Db {
    const NAME: &'static str = "db";
    type Value = DbService;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DbOptions {
    timeout_ms: Option<u64>,
    read_only: Option<bool>,
}

impl InterceptableService for Db {
    type Intercept = DbOptions;

    fn merge_intercept(layers: &[&Self::Intercept]) -> Self::Intercept {
        let mut out = DbOptions {
            timeout_ms: None,
            read_only: None,
        };
        for layer in layers {
            if layer.timeout_ms.is_some() {
                out.timeout_ms = layer.timeout_ms;
            }
            if layer.read_only.is_some() {
                out.read_only = layer.read_only;
            }
        }
        out
    }
}

#[test]
fn typed_service_and_intercept_layers_merge_and_rollback() {
    let root = Context::new();
    let (owner_tx, owner_rx) = mpsc::channel();
    root.provide(&[Db::NAME], move |c| {
        c.set_service::<Db>(Arc::new(DbService {
            dsn: "postgres://local".into(),
        }))?;
        owner_tx.send(c.clone()).unwrap();
        Ok(())
    })
    .expect("provide db");
    let owner = owner_rx.try_recv().unwrap();
    assert!(root.has_service::<Db>());
    assert_eq!(root.service::<Db>().unwrap().dsn, "postgres://local");
    assert_eq!(root.resolve_intercept::<Db>(), None);

    let parent_ctx: Arc<Mutex<Option<Context>>> = Arc::default();
    let child_ctx: Arc<Mutex<Option<Context>>> = Arc::default();

    let parent_slot = parent_ctx.clone();
    let child_slot = child_ctx.clone();
    let parent = root
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.intercept_service::<Db>(DbOptions {
                    timeout_ms: Some(1000),
                    read_only: Some(true),
                })?;
                *parent_slot.lock().unwrap() = Some(ctx.clone());
                let inner_slot = child_slot.clone();
                ctx.inject(Inject::new().req_service::<Db>(), move |c| {
                    c.intercept_service::<Db>(DbOptions {
                        timeout_ms: Some(250),
                        read_only: None,
                    })?;
                    *inner_slot.lock().unwrap() = Some(c.clone());
                    Ok(())
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install parent");

    let pctx = parent_ctx.lock().unwrap().clone().unwrap();
    let cctx = child_ctx.lock().unwrap().clone().unwrap();
    assert_eq!(
        pctx.resolve_intercept::<Db>(),
        Some(DbOptions {
            timeout_ms: Some(1000),
            read_only: Some(true),
        })
    );
    assert_eq!(
        cctx.resolve_intercept::<Db>(),
        Some(DbOptions {
            timeout_ms: Some(250),
            read_only: Some(true),
        })
    );

    parent.dispose();
    assert_eq!(root.resolve_intercept::<Db>(), None);
    owner
        .set_service::<Db>(Arc::new(DbService {
            dsn: "postgres://updated".into(),
        }))
        .expect("set db");
    assert_eq!(root.service::<Db>().unwrap().dsn, "postgres://updated");
}

// ---------------------------------------------------------------------
// Non-serde NativeEvent, typed EventEmitter methods, and typed Cascade
// ---------------------------------------------------------------------

struct PingHandle {
    hits: Arc<AtomicUsize>,
}

struct NativePing;

impl NativeEvent for NativePing {
    const NAME: &'static str = "native/ping";
    type Args = PingHandle;
    type Ret = Arc<AtomicUsize>;
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
struct BridgeArgs {
    value: u32,
}

struct BridgeEvent;

impl Event for BridgeEvent {
    const NAME: &'static str = "bridge/event";
    type Args = BridgeArgs;
    type Ret = u32;
}

struct NonSerdePipe(String);

struct PipeCascade;

impl Cascade for PipeCascade {
    const NAME: &'static str = "pipe/typed";
    type Value = NonSerdePipe;
}

#[test]
fn native_event_typed_emitter_and_cascade_work_without_serde() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);

    let hits = Arc::new(AtomicUsize::new(0));
    let ret_marker = Arc::new(AtomicUsize::new(77));
    let ret_clone = ret_marker.clone();
    emitter
        .on_native::<NativePing>(|_, args| {
            args.hits.fetch_add(1, Ordering::SeqCst);
            None
        })
        .expect("on_native");
    emitter
        .once_native::<NativePing>(move |_, args| {
            args.hits.fetch_add(10, Ordering::SeqCst);
            Some(ret_clone.clone())
        })
        .expect("once_native");

    let first = emitter.bail_native::<NativePing>(&PingHandle { hits: hits.clone() });
    assert_eq!(first.unwrap().load(Ordering::SeqCst), 77);
    assert_eq!(hits.load(Ordering::SeqCst), 11);

    let second = emitter.bail_native::<NativePing>(&PingHandle { hits: hits.clone() });
    assert!(second.is_none());
    assert_eq!(hits.load(Ordering::SeqCst), 12);

    // Typed Event methods directly on EventEmitter.
    emitter
        .on_event::<BridgeEvent>(|_, args| Some(args.value + 1))
        .expect("emitter on_event");
    assert_eq!(
        emitter.bail_event::<BridgeEvent>(&BridgeArgs { value: 41 }),
        Some(42)
    );

    // Typed Cascade with prepend ordering and non-Serialize payload.
    ctx.middleware_typed::<PipeCascade>(|_, mut v, next| {
        v.0.push_str("A>");
        let mut out = next.call(v)?;
        out.0.push_str("<A");
        Ok(out)
    })
    .expect("mw A");
    ctx.middleware_typed_prepend::<PipeCascade>(|_, mut v, next| {
        v.0.push_str("P>");
        let mut out = next.call(v)?;
        out.0.push_str("<P");
        Ok(out)
    })
    .expect("mw P");
    let out = ctx
        .cascade_typed::<PipeCascade>(NonSerdePipe(String::new()), |mut v| {
            v.0.push_str("core");
            v
        })
        .expect("cascade");
    assert_eq!(out.0, "P>A>core<A<P");
}

// ---------------------------------------------------------------------
// TypedComponent & #[component] with typed config struct
// ---------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ServerConfig {
    host: String,
    port: u16,
}

static PARSED_HOST: Mutex<Option<String>> = Mutex::new(None);
static RUN_COUNT: AtomicUsize = AtomicUsize::new(0);

#[component(
    name = "typed-server",
    schema = Schema::object()
        .req("host", Schema::string())
        .opt_default("port", Schema::integer().at_least(1.0), json!(8080))
        .build()
)]
fn typed_server(_ctx: &Context, config: &ServerConfig) -> ComponentResult {
    RUN_COUNT.fetch_add(1, Ordering::SeqCst);
    *PARSED_HOST.lock().unwrap() = Some(format!("{}:{}", config.host, config.port));
    Ok(())
}

#[test]
fn typed_component_macro_validates_caches_and_preserves_state_on_rejection() {
    RUN_COUNT.store(0, Ordering::SeqCst);
    let ctx = Context::new();
    let handle = ctx
        .component_typed(TypedServer, json!({ "host": "127.0.0.1" }))
        .expect("install typed server");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        PARSED_HOST.lock().unwrap().as_deref(),
        Some("127.0.0.1:8080")
    );
    assert_eq!(RUN_COUNT.load(Ordering::SeqCst), 1);

    // Invalid update is rejected and leaves previous config and state intact.
    assert!(handle.update(json!({ "host": "bad", "port": 0 })).is_err());
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        PARSED_HOST.lock().unwrap().as_deref(),
        Some("127.0.0.1:8080")
    );

    // Valid update re-parses and runs again.
    handle
        .update(json!({ "host": "0.0.0.0", "port": 9090 }))
        .expect("valid update");
    assert_eq!(PARSED_HOST.lock().unwrap().as_deref(), Some("0.0.0.0:9090"));
    assert_eq!(RUN_COUNT.load(Ordering::SeqCst), 2);

    // Restart reuses cached parsed config.
    handle.restart().expect("restart");
    assert_eq!(RUN_COUNT.load(Ordering::SeqCst), 3);
}

// ---------------------------------------------------------------------
// Typed work outcomes & pluggable WorkExecutor
// ---------------------------------------------------------------------

struct RecordingExecutor {
    blocking_calls: AtomicUsize,
    future_calls: AtomicUsize,
}

impl WorkExecutor for RecordingExecutor {
    fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), std::io::Error> {
        self.blocking_calls.fetch_add(1, Ordering::SeqCst);
        std::thread::spawn(task);
        Ok(())
    }

    fn spawn_future(
        &self,
        _id: u64,
        _cancelled: Arc<AtomicBool>,
        future: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Result<(), std::io::Error> {
        self.future_calls.fetch_add(1, Ordering::SeqCst);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut fut = future;
        let _ = fut.as_mut().poll(&mut cx);
        Ok(())
    }
}

struct NonSerdeResult(usize);

#[test]
fn typed_work_and_custom_executor_work_end_to_end() {
    let exec = Arc::new(RecordingExecutor {
        blocking_calls: AtomicUsize::new(0),
        future_calls: AtomicUsize::new(0),
    });
    let ctx = Context::with_executor(exec.clone());

    let (tx1, rx1) = mpsc::channel();
    ctx.run_blocking_typed(
        "typed-blocking",
        |_| Ok(NonSerdeResult(21)),
        move |_, outcome| {
            if let WorkOutcome::Done(res) = outcome {
                let _ = tx1.send(res.0 * 2);
            }
        },
    )
    .expect("run_blocking_typed");
    assert_eq!(rx1.recv_timeout(Duration::from_secs(2)).unwrap(), 42);

    let (tx2, rx2) = mpsc::channel();
    ctx.spawn_future_typed(
        "typed-future",
        async { Ok(NonSerdeResult(99)) },
        move |_, outcome| {
            if let WorkOutcome::Done(res) = outcome {
                let _ = tx2.send(res.0);
            }
        },
    )
    .expect("spawn_future_typed");
    assert_eq!(rx2.recv_timeout(Duration::from_secs(2)).unwrap(), 99);

    assert_eq!(exec.blocking_calls.load(Ordering::SeqCst), 1);
    assert_eq!(exec.future_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn typed_intercept_respects_same_fiber_stack_rollback_and_isolate() {
    let root = Context::new();
    let inner_effect: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let inner_slot = inner_effect.clone();
    let fiber_ctx: Arc<Mutex<Option<Context>>> = Arc::default();
    let ctx_slot = fiber_ctx.clone();

    let handle = root
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.intercept_service::<Db>(DbOptions {
                    timeout_ms: Some(1000),
                    read_only: Some(true),
                })?;
                let eff = ctx.effect("nested-intercept", |c| {
                    c.intercept_service::<Db>(DbOptions {
                        timeout_ms: Some(50),
                        read_only: None,
                    })?;
                    Ok(())
                })?;
                *inner_slot.lock().unwrap() = Some(eff);
                *ctx_slot.lock().unwrap() = Some(ctx.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install");

    let c = fiber_ctx.lock().unwrap().clone().unwrap();
    // Within one fiber, intercepts behave as a stack where the top entry
    // replaces earlier layers (merging happens across ancestor/child fibers).
    assert_eq!(
        c.resolve_intercept::<Db>(),
        Some(DbOptions {
            timeout_ms: Some(50),
            read_only: None,
        })
    );
    inner_effect.lock().unwrap().take().unwrap().dispose();
    assert_eq!(
        c.resolve_intercept::<Db>(),
        Some(DbOptions {
            timeout_ms: Some(1000),
            read_only: Some(true),
        })
    );
    handle.dispose();
    assert_eq!(root.resolve_intercept::<Db>(), None);

    // Isolate keeps typed service provisions separated per group.
    let iso_a = root.isolate("db");
    let iso_b = root.isolate("db");
    iso_a
        .provide(&[Db::NAME], |c| {
            c.set_service::<Db>(Arc::new(DbService {
                dsn: "postgres://a".into(),
            }))?;
            Ok(())
        })
        .expect("provide a");
    iso_b
        .provide(&[Db::NAME], |c| {
            c.set_service::<Db>(Arc::new(DbService {
                dsn: "postgres://b".into(),
            }))?;
            Ok(())
        })
        .expect("provide b");
    assert_eq!(iso_a.service::<Db>().unwrap().dsn, "postgres://a");
    assert_eq!(iso_b.service::<Db>().unwrap().dsn, "postgres://b");
    assert!(root.service::<Db>().is_none());
}

struct SharedNameNative;

impl NativeEvent for SharedNameNative {
    const NAME: &'static str = "shared/native-json";
    type Args = usize;
    type Ret = usize;
}

#[test]
fn native_event_does_not_interfere_with_raw_json_listeners() {
    let ctx = Context::new();
    let json_hits = Arc::new(AtomicUsize::new(0));
    let native_hits = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(AtomicUsize::new(0));

    let jh = json_hits.clone();
    let nh = native_hits.clone();
    let ec = errors.clone();
    ctx.on_component_error(move |_, _, _| {
        ec.fetch_add(1, Ordering::SeqCst);
    })
    .expect("error watcher");
    ctx.on("shared/native-json", move |_, _| {
        jh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .expect("raw on");
    ctx.on_native::<SharedNameNative>(move |_, _| {
        nh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .expect("native on");

    ctx.emit_native::<SharedNameNative>(&123);
    assert_eq!(native_hits.load(Ordering::SeqCst), 1);
    assert_eq!(json_hits.load(Ordering::SeqCst), 0);
    assert_eq!(errors.load(Ordering::SeqCst), 0);

    ctx.emit("shared/native-json", &json!({ "k": 1 }));
    assert_eq!(native_hits.load(Ordering::SeqCst), 1);
    assert_eq!(json_hits.load(Ordering::SeqCst), 1);
    assert_eq!(errors.load(Ordering::SeqCst), 0);
}

struct StepCascade;

impl Cascade for StepCascade {
    const NAME: &'static str = "pipe/edge-cases";
    type Value = Vec<&'static str>;
}

#[test]
fn typed_cascade_supports_dynamic_mutation_short_circuit_error_and_panic() {
    let ctx = Context::new();

    // 1. Mid-dispatch removal skips downstream; mid-dispatch add is deferred.
    let drop_b: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let added = Arc::new(AtomicBool::new(false));
    let drop_b_cap = drop_b.clone();
    let added_cap = added.clone();
    let h_a = ctx
        .middleware_typed::<StepCascade>(move |c, mut v, next| {
            v.push("a");
            if let Some(h) = drop_b_cap.lock().unwrap().take() {
                h.dispose();
            }
            if !added_cap.swap(true, Ordering::SeqCst) {
                c.middleware_typed::<StepCascade>(|_, mut v, next| {
                    v.push("late");
                    next.call(v)
                })
                .expect("add late");
            }
            next.call(v)
        })
        .expect("mw a");
    let h_b = ctx
        .middleware_typed::<StepCascade>(|_, mut v, next| {
            v.push("b");
            next.call(v)
        })
        .expect("mw b");
    *drop_b.lock().unwrap() = Some(h_b);

    let first = ctx
        .cascade_typed::<StepCascade>(Vec::new(), |mut v| {
            v.push("core");
            v
        })
        .expect("first cascade");
    assert_eq!(first, vec!["a", "core"]);
    let second = ctx
        .cascade_typed::<StepCascade>(Vec::new(), |mut v| {
            v.push("core");
            v
        })
        .expect("second cascade");
    assert_eq!(second, vec!["a", "late", "core"]);
    h_a.dispose();

    // 2. Short-circuit stops chain.
    let sc_ctx = Context::new();
    let core_ran = Arc::new(AtomicBool::new(false));
    let cr = core_ran.clone();
    sc_ctx
        .middleware_typed::<StepCascade>(|_, mut v, _next| {
            v.push("short");
            Ok(v)
        })
        .expect("short");
    let sc = sc_ctx
        .cascade_typed::<StepCascade>(Vec::new(), move |mut v| {
            cr.store(true, Ordering::SeqCst);
            v.push("core");
            v
        })
        .expect("short circuit");
    assert_eq!(sc, vec!["short"]);
    assert!(!core_ran.load(Ordering::SeqCst));

    // 3. Error propagates.
    let err_ctx = Context::new();
    err_ctx
        .middleware_typed::<StepCascade>(|_, _, _| {
            Err(CordisError::ComponentError(ComponentError::new("nope")))
        })
        .expect("err mw");
    assert!(matches!(
        err_ctx.cascade_typed::<StepCascade>(Vec::new(), |v| v),
        Err(CordisError::ComponentError(_))
    ));

    // 4. Panic is caught and reported as Err without poisoning subsequent calls.
    let panic_ctx = Context::new();
    let reports = Arc::new(AtomicUsize::new(0));
    let rc = reports.clone();
    panic_ctx
        .on_component_error(move |_, _, _| {
            rc.fetch_add(1, Ordering::SeqCst);
        })
        .expect("err listener");
    let h_panic = panic_ctx
        .middleware_typed::<StepCascade>(|_, _, _| panic!("cascade boom"))
        .expect("panic mw");
    let err = panic_ctx
        .cascade_typed::<StepCascade>(Vec::new(), |v| v)
        .expect_err("panic returns Err");
    assert!(err.to_string().contains("cascade boom"), "{err}");
    assert_eq!(reports.load(Ordering::SeqCst), 1);
    h_panic.dispose();
    let recovered = panic_ctx
        .cascade_typed::<StepCascade>(Vec::new(), |mut v| {
            v.push("ok");
            v
        })
        .expect("recovered");
    assert_eq!(recovered, vec!["ok"]);
}

struct PortOnlyComp {
    tag: &'static str,
    seen: Arc<Mutex<Vec<String>>>,
}

#[derive(Deserialize)]
struct PortConfig {
    host: String,
    port: u16,
}

impl TypedComponent for PortOnlyComp {
    type Config = PortConfig;

    fn name(&self) -> Option<&str> {
        Some(self.tag)
    }

    fn apply(&self, _ctx: &Context, config: &Self::Config) -> ComponentResult {
        self.seen
            .lock()
            .unwrap()
            .push(format!("{}:{}:{}", self.tag, config.host, config.port));
        Ok(())
    }
}

#[test]
fn typed_component_handles_update_middleware_replace_and_deserialize_error() {
    let ctx = Context::new();
    ctx.middleware("internal/update", |_, config: Value, next| {
        if let Some(alias) = config.get("alias").and_then(Value::as_str) {
            return next.call(json!({ "host": alias, "port": 7000 }));
        }
        next.call(config)
    })
    .expect("internal/update");

    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let comp_a: Arc<dyn Component> = Arc::new(TypedAdapter::new(PortOnlyComp {
        tag: "A",
        seen: seen.clone(),
    }));
    let comp_b: Arc<dyn Component> = Arc::new(TypedAdapter::new(PortOnlyComp {
        tag: "B",
        seen: seen.clone(),
    }));

    // `internal/update` runs on `handle.update(...)`, not on initial install.
    let handle = ctx
        .component_dyn(comp_a.clone(), json!({ "host": "127.0.0.1", "port": 6000 }))
        .expect("install initial");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(seen.lock().unwrap().as_slice(), ["A:127.0.0.1:6000"]);

    handle
        .update(json!({ "alias": "10.0.0.1" }))
        .expect("update rewritten");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["A:127.0.0.1:6000", "A:10.0.0.1:7000"]
    );

    // Deserialize failure on update rejects and preserves active state.
    assert!(
        handle
            .update(json!({ "host": "bad", "port": "not-a-number" }))
            .is_err()
    );
    assert_eq!(handle.state(), FiberState::Active);

    // Replace swaps typed adapter in place keeping the raw config.
    ctx.replace_component(comp_a, comp_b)
        .expect("replace typed adapter");
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["A:127.0.0.1:6000", "A:10.0.0.1:7000", "B:10.0.0.1:7000"]
    );

    // Deserialize failure on initial install lands in Failed state.
    let bad = ctx
        .component_typed(
            PortOnlyComp {
                tag: "C",
                seen: seen.clone(),
            },
            json!({ "host": "bad", "port": "oops" }),
        )
        .expect("install invalid");
    assert_eq!(bad.state(), FiberState::Failed);
}

#[test]
fn custom_executor_delivers_panicked_outcome_for_panicking_future() {
    let exec = Arc::new(RecordingExecutor {
        blocking_calls: AtomicUsize::new(0),
        future_calls: AtomicUsize::new(0),
    });
    let ctx = Context::with_executor(exec.clone());
    let (tx, rx) = mpsc::channel();
    ctx.spawn_future_typed::<(), _, _>(
        "panic-future",
        async { panic!("boom-future") },
        move |_, outcome| {
            let msg = match outcome {
                WorkOutcome::Panicked(m) => Some(m),
                _ => None,
            };
            let _ = tx.send(msg);
        },
    )
    .expect("spawn_future_typed");
    let panic_msg = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("outcome")
        .expect("expected Panicked outcome");
    assert!(panic_msg.contains("boom-future"), "{panic_msg}");
    assert_eq!(exec.future_calls.load(Ordering::SeqCst), 1);
}
