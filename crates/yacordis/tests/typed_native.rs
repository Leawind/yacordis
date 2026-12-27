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
    root.provide_service::<Db>(Arc::new(DbService {
        dsn: "postgres://local".into(),
    }))
    .expect("provide db");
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
    root.set_service::<Db>(Arc::new(DbService {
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
