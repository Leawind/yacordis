//! Lifecycle hardening: running-state guards, serialized updates and
//! disposal, waitable effect teardown, and disposal error reporting.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);
const PREMATURE_WAIT: Duration = Duration::from_millis(200);

fn assert_inactive(ctx: &Context) {
    assert!(
        matches!(
            ctx.on("rejected-event", |_, _: &Value| None),
            Err(CordisError::InactiveContext { .. })
        ),
        "listener registration must be rejected"
    );
    assert!(
        matches!(
            ctx.effect("rejected-effect", |_| Ok(())),
            Err(CordisError::InactiveContext { .. })
        ),
        "effect registration must be rejected"
    );
    assert!(
        matches!(
            ctx.provide(&["rejected-service"], |c| {
                c.set("rejected-service", Arc::new(1u32))?;
                Ok(())
            }),
            Err(CordisError::InactiveContext { .. })
        ),
        "service provision must be rejected"
    );
    assert!(
        matches!(
            ctx.component(
                |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
                json!(null)
            ),
            Err(CordisError::InactiveContext { .. })
        ),
        "component installation must be rejected"
    );
}

#[test]
fn pending_and_failed_fibers_reject_registration() {
    let ctx = Context::new();

    let provider = ctx
        .provide(&["dep"], |ctx| {
            ctx.set("dep", Arc::new(1u32))?;
            Ok(())
        })
        .expect("install provider");
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let consumer = {
        let slot = slot.clone();
        ctx.inject(
            Inject::required(&["dep"]),
            move |ctx: &Context| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.clone());
                Ok(())
            },
        )
        .expect("install consumer")
    };
    assert!(consumer.is_active());

    provider.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
    let pending_ctx = slot.lock().unwrap().clone().expect("captured context");
    assert_inactive(&pending_ctx);
    assert!(!ctx.has("rejected-service"));

    ctx.provide(&["dep"], |c| {
        c.set("dep", Arc::new(2u32))?;
        Ok(())
    })
    .expect("restore dep");
    assert!(consumer.wait_for(FiberState::Active, TIMEOUT));

    let failed_slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let failed = {
        let slot = failed_slot.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.clone());
                Err(ComponentError::new("boom"))
            },
            json!(null),
        )
        .expect("install failing component")
    };
    assert_eq!(failed.state(), FiberState::Failed);
    let failed_ctx = failed_slot
        .lock()
        .unwrap()
        .clone()
        .expect("captured failed context");
    assert_inactive(&failed_ctx);
    assert!(!ctx.has("rejected-service"));
}

#[test]
fn concurrent_updates_are_serialized() {
    let ctx = Context::new();
    let handle = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!({ "n": 0 }),
        )
        .expect("install target");

    let log: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let (entered1_tx, entered1_rx) = mpsc::channel();
    let (entered2_tx, entered2_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let middleware_log = log.clone();
    ctx.middleware("internal/update", move |_, config: Value, next| {
        match config["n"].as_u64() {
            Some(1) => {
                middleware_log.lock().unwrap().push("1-enter");
                entered1_tx.send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(TIMEOUT)
                    .expect("release update 1");
                middleware_log.lock().unwrap().push("1-exit");
            }
            Some(2) => {
                middleware_log.lock().unwrap().push("2-enter");
                entered2_tx.send(()).unwrap();
            }
            _ => {}
        }
        next.call(config)
    })
    .expect("register update middleware");

    let h1 = handle.clone();
    let first = thread::spawn(move || h1.update(json!({ "n": 1 })));
    entered1_rx
        .recv_timeout(TIMEOUT)
        .expect("first update entered its hook");

    let h2 = handle.clone();
    let second = thread::spawn(move || h2.update(json!({ "n": 2 })));
    let premature = entered2_rx.recv_timeout(PREMATURE_WAIT);
    release_tx.send(()).expect("release first update");

    let r1 = first.join().expect("join first update");
    let r2 = second.join().expect("join second update");
    let second_entered = if premature.is_ok() {
        true
    } else {
        entered2_rx.recv_timeout(TIMEOUT).is_ok()
    };

    assert!(
        matches!(premature, Err(RecvTimeoutError::Timeout)),
        "second update entered before the first left its hook"
    );
    assert!(second_entered, "second update never ran");
    assert!(r1.is_ok(), "first update failed: {r1:?}");
    assert!(r2.is_ok(), "second update failed: {r2:?}");
    assert_eq!(*log.lock().unwrap(), ["1-enter", "1-exit", "2-enter"]);
    assert_eq!(handle.config().expect("config"), json!({ "n": 2 }));
    assert!(handle.is_active());
}

#[test]
fn disposed_fiber_rejects_update() {
    let ctx = Context::new();
    let handle = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!({ "n": 0 }),
        )
        .expect("install target");
    handle.dispose();

    assert!(matches!(
        handle.update(json!({ "n": 1 })),
        Err(CordisError::InactiveContext { .. })
    ));
    assert_eq!(handle.state(), FiberState::Disposed);
}

#[test]
fn concurrent_dispose_waits_for_running_body() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let block = Arc::new(AtomicBool::new(false));
    let body_runs = Arc::new(AtomicUsize::new(0));
    let disposed_effects = Arc::new(AtomicUsize::new(0));

    let handle = {
        let block = block.clone();
        let body_runs = body_runs.clone();
        let disposed_effects = disposed_effects.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                body_runs.fetch_add(1, Ordering::SeqCst);
                let disposed_effects = disposed_effects.clone();
                ctx.effect("body-effect", move |_| {
                    Ok(Some(Box::new(move || {
                        disposed_effects.fetch_add(1, Ordering::SeqCst);
                    }) as Disposer))
                })?;
                if block.swap(false, Ordering::SeqCst) {
                    started_tx.send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(TIMEOUT)
                        .expect("release body");
                }
                Ok(())
            },
            json!(null),
        )
        .expect("install target")
    };
    block.store(true, Ordering::SeqCst);

    let restarter = {
        let handle = handle.clone();
        thread::spawn(move || handle.restart())
    };
    started_rx
        .recv_timeout(TIMEOUT)
        .expect("restart body started");

    let (dispose_started_tx, dispose_started_rx) = mpsc::channel();
    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            dispose_started_tx.send(()).unwrap();
            let result = handle.dispose();
            disposed_tx.send((result, handle.state())).unwrap();
        })
    };
    dispose_started_rx
        .recv_timeout(TIMEOUT)
        .expect("disposer started");
    let premature = disposed_rx.recv_timeout(PREMATURE_WAIT);

    release_tx.send(()).expect("release body");
    let restart_result = restarter.join().expect("join restart");
    let (disposed, state) = disposed_rx
        .recv_timeout(TIMEOUT)
        .expect("dispose must finish after the body");
    disposer.join().expect("join disposer");

    assert!(
        matches!(premature, Err(RecvTimeoutError::Timeout)),
        "dispose returned while the component body was still running"
    );
    assert!(restart_result.is_ok(), "restart failed: {restart_result:?}");
    assert!(disposed);
    assert_eq!(state, FiberState::Disposed);
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(body_runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        disposed_effects.load(Ordering::SeqCst),
        2,
        "both runs' effects must be reverted exactly once"
    );
}

#[test]
fn effect_dispose_waits_for_in_progress_teardown() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let events: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let handle = {
        let events = events.clone();
        ctx.effect("slow-effect", move |_| {
            let events = events.clone();
            let release_rx = Mutex::new(release_rx);
            Ok(Some(Box::new(move || {
                events.lock().unwrap().push("start");
                started_tx.send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(TIMEOUT)
                    .expect("release teardown");
                events.lock().unwrap().push("end");
            }) as Disposer))
        })
        .expect("create slow effect")
    };

    let first = {
        let handle = handle.clone();
        thread::spawn(move || handle.dispose())
    };
    started_rx.recv_timeout(TIMEOUT).expect("teardown started");

    let (second_done_tx, second_done_rx) = mpsc::channel();
    let second = {
        let handle = handle.clone();
        thread::spawn(move || {
            handle.dispose();
            second_done_tx.send(()).unwrap();
        })
    };
    let premature = second_done_rx.recv_timeout(PREMATURE_WAIT);
    release_tx.send(()).expect("release teardown");

    first.join().expect("join first disposer");
    assert!(
        matches!(premature, Err(RecvTimeoutError::Timeout)),
        "second dispose returned before the first teardown finished"
    );
    second_done_rx
        .recv_timeout(TIMEOUT)
        .expect("second dispose must finish after teardown");
    second.join().expect("join second disposer");
    assert_eq!(*events.lock().unwrap(), ["start", "end"]);
}

#[test]
fn fiber_dispose_waits_for_effect_teardown_in_progress() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let slot: Arc<Mutex<Option<EffectHandle>>> = Arc::default();

    let handle = {
        let slot = slot.clone();
        let release_rx = release_rx.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let started_tx = started_tx.clone();
                let release_rx = release_rx.clone();
                let effect = ctx.effect("slow-effect", move |_| {
                    Ok(Some(Box::new(move || {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release teardown");
                    }) as Disposer))
                })?;
                *slot.lock().unwrap() = Some(effect);
                Ok(())
            },
            json!(null),
        )
        .expect("install owner")
    };

    let effect = slot.lock().unwrap().clone().expect("effect handle");
    let first = thread::spawn(move || effect.dispose());
    started_rx.recv_timeout(TIMEOUT).expect("teardown started");

    let (fiber_done_tx, fiber_done_rx) = mpsc::channel();
    let second = {
        let handle = handle.clone();
        thread::spawn(move || {
            let result = handle.dispose();
            fiber_done_tx.send(result).unwrap();
        })
    };
    let premature = fiber_done_rx.recv_timeout(PREMATURE_WAIT);
    release_tx.send(()).expect("release teardown");

    first.join().expect("join effect disposer");
    assert!(
        matches!(premature, Err(RecvTimeoutError::Timeout)),
        "fiber dispose returned while an effect teardown was still running"
    );
    let disposed = fiber_done_rx
        .recv_timeout(TIMEOUT)
        .expect("fiber dispose must finish after teardown");
    second.join().expect("join fiber disposer");
    assert!(disposed);
    assert_eq!(handle.state(), FiberState::Disposed);
}

#[test]
fn disposer_panics_are_reported() {
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let ctx = Context::new();
    let sink = errors.clone();
    ctx.on_component_error(move |_, fiber, error| {
        sink.lock().unwrap().push(format!(
            "{}: {error}",
            fiber.name().unwrap_or_else(|| "?".into())
        ));
    })
    .expect("register error listener");
    let handle = ctx
        .effect("bad-effect", |_| {
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Some(Box::new(|| -> () {
                panic!("disposer boom")
            }) as Disposer))
        })
        .expect("create effect");
    handle.dispose();

    let messages = errors.lock().unwrap();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("disposers of effect `bad-effect` failed: disposer boom")),
        "{messages:?}"
    );
}

#[test]
fn restart_recovers_failed_fiber_and_rejects_disposed() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(true));
    let handle = {
        let runs = runs.clone();
        let fail = fail.clone();
        ctx.component(
            move |_: &Context, _: &Value| -> ComponentResult {
                runs.fetch_add(1, Ordering::SeqCst);
                if fail.swap(false, Ordering::SeqCst) {
                    Err(ComponentError::new("boom"))
                } else {
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install failing component")
    };
    assert_eq!(handle.state(), FiberState::Failed);
    handle
        .restart()
        .expect("restart must recover the failed fiber");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    handle.dispose();
    assert!(matches!(
        handle.restart(),
        Err(CordisError::InactiveContext { .. })
    ));
    assert_eq!(handle.state(), FiberState::Disposed);
}
