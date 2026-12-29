//! Cross-regressions between host-scoped update events and the config
//! validation/update lifecycle.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

type Errors = Arc<Mutex<Vec<String>>>;
type Values = Arc<Mutex<Vec<Value>>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Next,
    ShortCircuit,
    FailBeforeNext,
    PanicBeforeNext,
    FailAfterNext,
    AcceptDownstreamThenFail,
    ReentrantUpdate,
    ReentrantDispose,
}

fn update_schema() -> Schema {
    Schema::object()
        .req("uri", Schema::string().min(4))
        .opt_default("port", Schema::integer().at_least(1.0), json!(8080))
        .build()
}

struct Probe {
    mode: Arc<Mutex<Mode>>,
    armed: Arc<AtomicBool>,
    with_downstream: bool,
    body_runs: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
    seen: Values,
    handled: Values,
    raw_seen: Arc<Mutex<Vec<Option<Value>>>>,
    handle: Arc<Mutex<Option<FiberHandle>>>,
}

impl Probe {
    fn new(mode: Mode) -> Self {
        Self {
            mode: Arc::new(Mutex::new(mode)),
            armed: Arc::new(AtomicBool::new(false)),
            with_downstream: mode == Mode::AcceptDownstreamThenFail,
            body_runs: Arc::new(AtomicUsize::new(0)),
            disposed: Arc::new(AtomicUsize::new(0)),
            seen: Arc::default(),
            handled: Arc::default(),
            raw_seen: Arc::default(),
            handle: Arc::default(),
        }
    }
}

impl Component for Probe {
    fn provides(&self) -> Vec<String> {
        vec!["probe/svc".into()]
    }
    fn name(&self) -> Option<&str> {
        Some("probe")
    }

    fn schema(&self) -> Option<Schema> {
        Some(update_schema())
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self.body_runs.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push(config.clone());
        ctx.set("probe/svc", Arc::new(config.clone()))?;
        let disposed = self.disposed.clone();
        ctx.effect("probe-body", move |_| {
            Ok(Some(Box::new(move || {
                disposed.fetch_add(1, Ordering::SeqCst);
            }) as Disposer))
        })?;

        let mode = self.mode.clone();
        let armed = self.armed.clone();
        let handled = self.handled.clone();
        let raw_seen = self.raw_seen.clone();
        let handle = self.handle.clone();
        ctx.fiber_events()
            .middleware("update", move |_, resolved, next| {
                handled.lock().unwrap().push(resolved.clone());
                raw_seen.lock().unwrap().push(
                    handle
                        .lock()
                        .unwrap()
                        .as_ref()
                        .and_then(FiberHandle::config),
                );
                let current_mode = *mode.lock().unwrap();
                match current_mode {
                    Mode::Next => next.call(resolved),
                    Mode::ShortCircuit => Ok(resolved),
                    Mode::FailBeforeNext => Err(CordisError::ComponentError(ComponentError::new(
                        "handler failed",
                    ))),
                    Mode::PanicBeforeNext => panic!("handler panic"),
                    Mode::FailAfterNext => {
                        let _ = next.call(resolved)?;
                        Err(CordisError::ComponentError(ComponentError::new(
                            "handler failed after next",
                        )))
                    }
                    Mode::AcceptDownstreamThenFail => {
                        let _ = next.call(resolved)?;
                        Err(CordisError::ComponentError(ComponentError::new(
                            "handler failed after accepting",
                        )))
                    }
                    Mode::ReentrantUpdate => {
                        if armed.swap(false, Ordering::SeqCst) {
                            let target = handle.lock().unwrap().clone().expect("fiber handle");
                            target.update(json!({ "uri": "pg://nested" }))?;
                        }
                        next.call(resolved)
                    }
                    Mode::ReentrantDispose => {
                        if armed.swap(false, Ordering::SeqCst) {
                            let target = handle.lock().unwrap().clone().expect("fiber handle");
                            assert!(target.dispose());
                        }
                        next.call(resolved)
                    }
                }
            })?;
        if self.with_downstream {
            ctx.fiber_events()
                .middleware("update", move |_, config, _next| Ok(config))?;
        }
        Ok(())
    }
}

fn capture_errors(ctx: &Context) -> Errors {
    let errors: Errors = Arc::default();
    let sink = errors.clone();
    ctx.on_component_error(move |_, _, error| {
        sink.lock().unwrap().push(error.to_owned());
    })
    .expect("register error listener");
    errors
}

fn install(ctx: &Context, probe: Probe) -> (FiberHandle, ProbeRefs) {
    let refs = ProbeRefs {
        mode: probe.mode.clone(),
        armed: probe.armed.clone(),
        body_runs: probe.body_runs.clone(),
        disposed: probe.disposed.clone(),
        seen: probe.seen.clone(),
        handled: probe.handled.clone(),
        raw_seen: probe.raw_seen.clone(),
        handle: probe.handle.clone(),
    };
    let handle = ctx
        .component(probe, json!({ "uri": "pg://zero" }))
        .expect("install probe");
    *refs.handle.lock().unwrap() = Some(handle.clone());
    (handle, refs)
}

struct ProbeRefs {
    mode: Arc<Mutex<Mode>>,
    armed: Arc<AtomicBool>,
    body_runs: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
    seen: Values,
    handled: Values,
    raw_seen: Arc<Mutex<Vec<Option<Value>>>>,
    handle: Arc<Mutex<Option<FiberHandle>>>,
}

#[test]
fn rejected_update_never_enters_the_local_update_chain() {
    let ctx = Context::new();
    let errors = capture_errors(&ctx);
    let (handle, probe) = install(&ctx, Probe::new(Mode::ShortCircuit));

    let err = handle
        .update(json!({ "uri": "x" }))
        .expect_err("schema rejection");
    assert!(err.to_string().contains("at least 4 characters"), "{err}");
    assert!(probe.handled.lock().unwrap().is_empty());
    assert!(probe.raw_seen.lock().unwrap().is_empty());
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 1);
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://zero" })));
    assert!(errors.lock().unwrap().is_empty());
    assert_eq!(
        ctx.get::<Value>("probe/svc").unwrap().as_ref(),
        &json!({ "uri": "pg://zero", "port": 8080 })
    );
}

#[test]
fn short_circuit_keeps_instance_service_signal_and_reads_committed_raw() {
    let ctx = Context::new();
    let (handle, probe) = install(&ctx, Probe::new(Mode::ShortCircuit));
    let dependent = ctx
        .inject(Inject::required(&["probe/svc"]), |_: &Context| Ok(()))
        .expect("install dependent");
    assert!(dependent.is_active());
    let signal = handle.signal();
    assert!(!signal.is_cancelled());

    handle
        .update(json!({ "uri": "pg://two" }))
        .expect("handled in place");
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 1);
    assert_eq!(probe.disposed.load(Ordering::SeqCst), 0);
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://two" })));
    assert_eq!(
        *probe.handled.lock().unwrap(),
        [json!({ "uri": "pg://two", "port": 8080 })],
        "the local chain receives the resolved config"
    );
    assert_eq!(
        *probe.raw_seen.lock().unwrap(),
        [Some(json!({ "uri": "pg://two" }))],
        "raw config is already committed when the handler runs"
    );
    assert_eq!(dependent.state(), FiberState::Active);
    assert_eq!(
        ctx.get::<Value>("probe/svc").unwrap().as_ref(),
        &json!({ "uri": "pg://zero", "port": 8080 }),
        "the running instance's service stays in place"
    );
    assert!(!signal.is_cancelled());
    assert!(!handle.signal().is_cancelled());
}

#[test]
fn handler_failure_before_tail_rolls_back_and_restart_recovers() {
    for mode in [Mode::FailBeforeNext, Mode::PanicBeforeNext] {
        let ctx = Context::new();
        let errors = capture_errors(&ctx);
        let (handle, probe) = install(&ctx, Probe::new(mode));
        assert_eq!(
            ctx.get::<Value>("probe/svc").unwrap().as_ref(),
            &json!({ "uri": "pg://zero", "port": 8080 })
        );

        let result = handle.update(json!({ "uri": "pg://two" }));
        assert!(result.is_err(), "update must report the handler failure");
        assert_eq!(handle.config(), Some(json!({ "uri": "pg://two" })));
        assert_eq!(handle.state(), FiberState::Failed);
        assert!(
            handle.error().as_deref().is_some_and(
                |error| error.contains("handler failed") || error.contains("handler panic")
            ),
            "{:?}",
            handle.error()
        );
        assert_eq!(probe.body_runs.load(Ordering::SeqCst), 1);
        assert_eq!(probe.disposed.load(Ordering::SeqCst), 1);
        assert!(
            ctx.get::<Value>("probe/svc").is_none(),
            "the failed execution's service must not remain live"
        );
        let captured = errors.lock().unwrap().clone();
        assert_eq!(captured.len(), 1, "{captured:?}");
        assert!(
            captured[0].contains("handler failed") || captured[0].contains("handler panic"),
            "{captured:?}"
        );

        *probe.mode.lock().unwrap() = Mode::Next;
        handle
            .restart()
            .expect("restart recovers the accepted config");
        assert_eq!(handle.state(), FiberState::Active);
        assert!(handle.error().is_none());
        assert_eq!(probe.body_runs.load(Ordering::SeqCst), 2);
        assert_eq!(
            probe.seen.lock().unwrap().last(),
            Some(&json!({ "uri": "pg://two", "port": 8080 }))
        );
        assert_eq!(
            ctx.get::<Value>("probe/svc").unwrap().as_ref(),
            &json!({ "uri": "pg://two", "port": 8080 })
        );
        assert_eq!(errors.lock().unwrap().len(), 1);
    }
}

#[test]
fn handler_error_after_tail_restarts_and_downstream_accept_does_not() {
    let ctx = Context::new();
    let errors = capture_errors(&ctx);
    let (handle, probe) = install(&ctx, Probe::new(Mode::FailAfterNext));
    handle
        .update(json!({ "uri": "pg://two" }))
        .expect("default tail restart runs despite the handler error");
    assert_eq!(handle.state(), FiberState::Active);
    assert!(handle.error().is_none());
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.seen.lock().unwrap().last(),
        Some(&json!({ "uri": "pg://two", "port": 8080 }))
    );
    assert_eq!(
        ctx.get::<Value>("probe/svc").unwrap().as_ref(),
        &json!({ "uri": "pg://two", "port": 8080 })
    );
    let captured = errors.lock().unwrap().clone();
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert!(
        captured[0].contains("handler failed after next"),
        "{captured:?}"
    );

    let ctx = Context::new();
    let errors = capture_errors(&ctx);
    let (handle, probe) = install(&ctx, Probe::new(Mode::AcceptDownstreamThenFail));
    assert!(
        handle.update(json!({ "uri": "pg://two" })).is_err(),
        "a downstream short-circuit does not call the default tail"
    );
    assert_eq!(handle.state(), FiberState::Failed);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://two" })));
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 1);
    assert_eq!(probe.disposed.load(Ordering::SeqCst), 1);
    assert!(ctx.get::<Value>("probe/svc").is_none());
    let captured = errors.lock().unwrap().clone();
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert!(
        captured[0].contains("handler failed after accepting"),
        "{captured:?}"
    );

    *probe.mode.lock().unwrap() = Mode::Next;
    handle
        .update(json!({ "uri": "pg://recovered" }))
        .expect("valid update recovers through the config path");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.seen.lock().unwrap().last(),
        Some(&json!({ "uri": "pg://recovered", "port": 8080 }))
    );
    assert_eq!(
        ctx.get::<Value>("probe/svc").unwrap().as_ref(),
        &json!({ "uri": "pg://recovered", "port": 8080 })
    );
    assert_eq!(errors.lock().unwrap().len(), 1);
}

#[test]
fn reentrant_update_or_dispose_from_an_update_handler_wins_without_extra_restart() {
    let ctx = Context::new();
    let (handle, probe) = install(&ctx, Probe::new(Mode::ReentrantUpdate));
    probe.armed.store(true, Ordering::SeqCst);
    let err = handle
        .update(json!({ "uri": "pg://outer" }))
        .expect_err("outer update is superseded by the nested one");
    assert!(err.to_string().contains("superseded"), "{err}");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://nested" })));
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        probe.seen.lock().unwrap().last(),
        Some(&json!({ "uri": "pg://nested", "port": 8080 }))
    );
    assert_eq!(
        ctx.get::<Value>("probe/svc").unwrap().as_ref(),
        &json!({ "uri": "pg://nested", "port": 8080 })
    );

    let ctx = Context::new();
    let (handle, probe) = install(&ctx, Probe::new(Mode::ReentrantDispose));
    probe.armed.store(true, Ordering::SeqCst);
    assert!(handle.update(json!({ "uri": "pg://outer" })).is_err());
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(probe.body_runs.load(Ordering::SeqCst), 1);
    assert_eq!(probe.disposed.load(Ordering::SeqCst), 1);
    assert!(ctx.get::<Value>("probe/svc").is_none());
}
