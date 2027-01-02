//! Fiber snapshots, settle waiting and liveness predicates.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);
const FAST: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(2);

type Release = Arc<Mutex<mpsc::Receiver<()>>>;
type MiddlewareObservation = (bool, bool, FiberSnapshot, Value, Option<Value>);

fn wait_until(mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !check() {
        assert!(Instant::now() < deadline, "condition never became true");
        thread::sleep(POLL);
    }
}

fn wait_release(release: &Release) -> Result<(), ComponentError> {
    release
        .lock()
        .unwrap()
        .recv_timeout(TIMEOUT)
        .map_err(|_| ComponentError::new("timed out waiting to release a blocked callback"))
}

fn signal_and_wait_release(started: &mpsc::Sender<()>, release: &Release) -> ComponentResult {
    let _ = started.send(());
    wait_release(release)
}

fn block_teardown(started: &mpsc::Sender<()>, release: &Release) {
    let _ = signal_and_wait_release(started, release);
}

fn blocking_update_gate(ctx: &Context) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    ctx.middleware("internal/update", move |_, config: Value, next| {
        let _ = entered_tx.send(());
        wait_release(&release_rx).map_err(CordisError::ComponentError)?;
        next.call(config)
    })
    .expect("register update middleware");
    (entered_rx, release_tx)
}

struct WithSchema(Schema);

impl Component for WithSchema {
    fn schema(&self) -> Option<Schema> {
        Some(self.0.clone())
    }

    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }
}

#[test]
fn fibers_snapshot_freezes_membership_but_observes_live_state() {
    let root = Context::new();
    assert!(root.fibers().is_empty());
    let pending = root.inject(Inject::required(&["db"]), |_| Ok(())).unwrap();
    let local = root.isolate("db").provide(&["db"], |_| Ok(())).unwrap();
    let failed = root
        .component(
            |_: &Context, _: &Value| Err(ComponentError::new("failed")),
            Value::Null,
        )
        .unwrap();
    let snapshot = root.fibers();
    assert_eq!(
        snapshot.iter().map(FiberHandle::id).collect::<Vec<_>>(),
        [pending.id(), local.id(), failed.id()]
    );
    assert_eq!(snapshot[0].state(), FiberState::Pending);
    assert_eq!(snapshot[2].state(), FiberState::Failed);
    let provider = root.provide(&["db"], |_| Ok(())).unwrap();
    assert!(snapshot[0].is_active());
    assert!(snapshot[1].dispose());
    assert_eq!(snapshot[1].state(), FiberState::Disposed);
    assert_eq!(
        root.fibers()
            .iter()
            .map(FiberHandle::id)
            .collect::<Vec<_>>(),
        [pending.id(), failed.id(), provider.id()]
    );
    drop(root);
    assert!(snapshot.iter().all(|h| h.name().is_none()));
}

#[test]
fn snapshot_missing_tracks_partial_withdrawal_in_declaration_order() {
    let ctx = Context::new();
    let provider_b = ctx
        .provide(&["b"], |ctx| {
            ctx.set("b", Arc::new(1u32))?;
            Ok(())
        })
        .expect("install provider b");
    let provider_a = ctx
        .provide(&["a"], |ctx| {
            ctx.set("a", Arc::new(2u32))?;
            Ok(())
        })
        .expect("install provider a");
    let consumer = ctx
        .inject(Inject::required(&["b", "a", "b"]), |_: &Context| Ok(()))
        .expect("install consumer");
    assert_eq!(consumer.state(), FiberState::Active);
    assert!(consumer.snapshot().missing.is_empty());

    assert!(provider_a.dispose());
    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.missing, ["a"]);
    assert!(snap.is_settled());

    assert!(provider_b.dispose());
    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.missing, ["b", "a"]);
    assert!(snap.is_settled());
}

#[test]
fn settle_waits_for_unload_recheck_and_reports_remaining_missing_dependency() {
    let ctx = Context::new();
    let provider_a = ctx
        .provide(&["a"], |ctx| {
            ctx.set("a", Arc::new(1u32))?;
            Ok(())
        })
        .expect("install provider a");
    let provider_b = ctx
        .provide(&["b"], |ctx| {
            ctx.set("b", Arc::new(2u32))?;
            Ok(())
        })
        .expect("install provider b");
    let consumer = ctx
        .inject(Inject::required(&["a", "b"]), |_: &Context| Ok(()))
        .expect("install consumer");
    assert!(consumer.is_active());
    let id = consumer.id().expect("consumer id");
    let seen: Arc<Mutex<Vec<FiberSnapshot>>> = Arc::default();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    ctx.on("internal/status", {
        let handle = consumer.clone();
        let seen = seen.clone();
        move |_, args: &Value| {
            let summary = &args[0];
            if summary["id"].as_u64() == Some(id)
                && summary["state"].as_str() == Some("pending")
                && args[1].as_str() == Some("unloading")
            {
                seen.lock().unwrap().push(handle.snapshot());
                let _ = entered_tx.send(());
                let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
            }
            None
        }
    })
    .expect("watch status");

    let disposer = thread::spawn(move || provider_a.dispose());
    entered_rx
        .recv_timeout(TIMEOUT)
        .expect("pending status callback entered");
    let observed = seen.lock().unwrap()[0].clone();
    assert_eq!(observed.state, FiberState::Pending);
    assert_eq!(observed.missing, ["a"]);
    assert_eq!(observed.transition, Some(FiberTransition::Unloading));
    assert!(!observed.is_settled());

    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.transition, Some(FiberTransition::Unloading));
    assert!(!snap.is_settled());
    let timed_out = consumer.settle(Duration::from_millis(80));
    assert!(!timed_out.is_settled(), "{timed_out:?}");
    assert_eq!(timed_out.transition, Some(FiberTransition::Unloading));

    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(30));
        let _ = release_tx.send(());
    });
    let settled = consumer.settle(Duration::MAX);
    assert!(settled.is_settled(), "{settled:?}");
    assert_eq!(settled.state, FiberState::Pending);
    assert_eq!(settled.missing, ["a"]);
    assert_eq!(settled.transition, None);
    assert!(provider_b.is_active());
    assert!(disposer.join().expect("join disposer"));
    releaser.join().expect("join releaser");
}

#[test]
fn settle_waits_through_a_queued_reload_after_the_unload_recheck() {
    let ctx = Context::new();
    let provider_a = ctx
        .provide(&["a"], |ctx| {
            ctx.set("a", Arc::new(json!("from-provider")))?;
            Ok(())
        })
        .expect("install provider a");
    let provider_b = ctx
        .provide(&["b"], |ctx| {
            ctx.set("b", Arc::new(2u32))?;
            Ok(())
        })
        .expect("install provider b");
    let consumer = ctx
        .inject(Inject::required(&["a", "b"]), |_: &Context| Ok(()))
        .expect("install consumer");
    assert!(consumer.is_active());
    let id = consumer.id().expect("consumer id");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    ctx.on("internal/status", {
        let handle = consumer.clone();
        move |root, args: &Value| {
            let summary = &args[0];
            if summary["id"].as_u64() == Some(id)
                && summary["state"].as_str() == Some("pending")
                && args[1].as_str() == Some("unloading")
            {
                let snap = handle.snapshot();
                assert_eq!(snap.state, FiberState::Pending);
                assert_eq!(snap.transition, Some(FiberTransition::Unloading));
                assert!(!snap.is_settled());
                root.provide(&["replacement"], |c| {
                    c.set("replacement", Arc::new(json!("ready")))?;
                    Ok(())
                })
                .expect("satisfy new dependency during unload");
                let _ = entered_tx.send(());
                let _ = release_rx.lock().unwrap().recv_timeout(TIMEOUT);
            }
            None
        }
    })
    .expect("watch status");

    // Switch to a missing dependency so the unloading callback can satisfy
    // it without conflicting with the still-active original provider.
    let reconfigure = {
        let handle = consumer.clone();
        thread::spawn(move || handle.set_inject(Inject::required(&["replacement", "b"])))
    };
    entered_rx
        .recv_timeout(TIMEOUT)
        .expect("pending status callback entered");

    let (settle_started_tx, settle_started_rx) = mpsc::channel();
    let waiter = {
        let handle = consumer.clone();
        thread::spawn(move || {
            let _ = settle_started_tx.send(());
            handle.settle(TIMEOUT)
        })
    };
    settle_started_rx
        .recv_timeout(TIMEOUT)
        .expect("settle waiter started");
    thread::sleep(Duration::from_millis(20));
    assert!(
        !waiter.is_finished(),
        "settle returned before the queued reload finished"
    );
    let _ = release_tx.send(());
    let settled = waiter.join().expect("join settle waiter");
    assert!(settled.is_settled(), "{settled:?}");
    assert_eq!(settled.state, FiberState::Active);
    assert!(settled.missing.is_empty());
    assert_eq!(settled.transition, None);
    assert!(provider_b.is_active());
    assert!(provider_a.is_active());
    reconfigure
        .join()
        .expect("join reconfigure")
        .expect("switch dependency");
}

#[test]
fn snapshot_reports_missing_required_services_and_failure_reason() {
    let ctx = Context::new();
    let consumer = ctx
        .inject(Inject::required(&["foo", "bar"]), |_: &Context| Ok(()))
        .expect("install consumer");

    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.missing, ["foo", "bar"]);
    assert_eq!(snap.reason, None);
    assert_eq!(snap.transition, None);
    assert!(snap.is_settled());
    assert!(!consumer.is_live());
    assert!(!consumer.is_ready());
    assert!(!consumer.is_disposed());

    // A pending fiber is settled: settle returns without waiting for the
    // missing services to appear.
    let started = Instant::now();
    let settled = consumer.settle(FAST);
    assert!(
        started.elapsed() < FAST,
        "settle waited for missing services: {:?}",
        started.elapsed()
    );
    assert_eq!(settled, snap);
    assert_eq!(
        consumer.settle(Duration::MAX),
        snap,
        "huge timeouts must not overflow"
    );

    ctx.provide(&["foo"], |c| {
        c.set("foo", Arc::new(1u32))?;
        Ok(())
    })
    .expect("provide foo");
    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.missing, ["bar"]);

    ctx.provide(&["bar"], |c| {
        c.set("bar", Arc::new(2u32))?;
        Ok(())
    })
    .expect("provide bar");
    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Active);
    assert!(snap.missing.is_empty());
    assert!(snap.is_settled());
    assert!(consumer.is_live());
    assert!(consumer.is_ready());
    assert!(!consumer.is_disposed());

    let failed = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("boom")) },
            json!(null),
        )
        .expect("install failing component");
    let snap = failed.snapshot();
    assert_eq!(snap.state, FiberState::Failed);
    assert!(
        snap.reason.as_deref().is_some_and(|r| r.contains("boom")),
        "{snap:?}"
    );
    assert_eq!(snap.transition, None);
    assert!(snap.is_settled());
    assert_eq!(failed.settle(TIMEOUT), snap);
}

#[test]
fn snapshot_reason_reports_config_rejection() {
    let schema = Schema::object().req("count", Schema::integer()).build();
    let ctx = Context::new();
    let raw = json!({ "count": "invalid" });
    let handle = ctx
        .component(WithSchema(schema), raw.clone())
        .expect("install invalid config");
    assert_eq!(handle.state(), FiberState::Failed);
    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Failed);
    assert!(
        snap.reason
            .as_deref()
            .is_some_and(|reason| reason.contains("config rejected") && reason.contains("count")),
        "{snap:?}"
    );
    assert_eq!(snap.reason, handle.error());
    assert_eq!(
        handle.config(),
        Some(raw),
        "the raw config stays inspectable"
    );
    assert!(snap.is_settled());
    assert_eq!(handle.settle(TIMEOUT), snap);
    assert!(!handle.is_live());
    assert!(!handle.is_ready());
}

#[test]
fn handles_keep_their_id_without_keeping_the_fiber_alive() {
    let ctx = Context::new();
    let body_ctx: Arc<Mutex<Option<Context>>> = Arc::default();
    let capture = body_ctx.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| {
                *capture.lock().unwrap() = Some(ctx.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let id = handle.id().expect("installed handle has an id");
    let body_ctx = body_ctx.lock().unwrap().clone().expect("body context");

    assert!(handle.dispose());
    assert!(
        !body_ctx.fiber_alive(),
        "the cached id must not keep the fiber alive"
    );
    assert_eq!(
        body_ctx.fiber().id(),
        Some(id),
        "the captured context keeps the fiber id"
    );
    assert_eq!(handle.id(), Some(id), "id survives disposal");
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.is_disposed());
    assert!(!handle.is_live());
    assert!(!handle.is_ready());

    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Disposed);
    assert!(snap.is_settled());
    assert_eq!(handle.settle(Duration::from_millis(10)), snap);
}

#[test]
fn settle_waits_for_dispose_teardown_and_times_out() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let handle = ctx
        .component(
            {
                let release_rx = release_rx.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let started_tx = started_tx.clone();
                    let release_rx = release_rx.clone();
                    ctx.effect("slow-disposer", move |_| {
                        Ok(Some(Box::new(move || {
                            block_teardown(&started_tx, &release_rx);
                        }) as Disposer))
                    })?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    assert!(handle.is_active());
    assert!(handle.is_live());
    assert!(handle.is_ready());
    assert!(!handle.is_disposed());

    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || handle.dispose())
    };
    started_rx.recv_timeout(TIMEOUT).expect("teardown started");

    // Disposal is visible immediately, while teardown is still in flight.
    assert_eq!(handle.state(), FiberState::Unloading);
    assert!(handle.is_disposed());
    assert!(!handle.is_live());
    assert!(!handle.is_ready());
    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Unloading);
    assert_eq!(snap.transition, Some(FiberTransition::Unloading));
    assert!(!snap.is_settled());

    let wait = Duration::from_millis(80);
    let started = Instant::now();
    let timed_out = handle.settle(wait);
    let waited = started.elapsed();
    assert!(!timed_out.is_settled(), "{timed_out:?}");
    assert_eq!(timed_out.transition, Some(FiberTransition::Unloading));
    assert!(
        waited + Duration::from_millis(5) >= wait,
        "settle returned before the timeout while teardown was blocked: {waited:?}"
    );

    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(30));
        let _ = release_tx.send(());
    });
    let settled = handle.settle(Duration::MAX);
    assert!(settled.is_settled());
    assert_eq!(settled, handle.snapshot());
    assert_eq!(settled.state, FiberState::Disposed);
    releaser.join().expect("join releaser");
    assert!(disposer.join().expect("join disposer"));
}

#[test]
fn settle_waits_for_blocking_load_and_reports_loading() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let block = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let handle = ctx
        .component(
            {
                let runs = runs.clone();
                let block = block.clone();
                move |_: &Context, _: &Value| -> ComponentResult {
                    runs.fetch_add(1, Ordering::SeqCst);
                    if block.swap(false, Ordering::SeqCst) {
                        signal_and_wait_release(&started_tx, &release_rx)?;
                    }
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    assert!(handle.is_active());

    block.store(true, Ordering::SeqCst);
    let restarter = {
        let handle = handle.clone();
        thread::spawn(move || handle.restart())
    };
    started_rx.recv_timeout(TIMEOUT).expect("load started");

    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Loading);
    assert_eq!(snap.transition, Some(FiberTransition::Loading));
    assert!(!snap.is_settled());
    assert!(handle.is_live(), "loading fiber accepts registrations");
    assert!(!handle.is_ready());
    assert!(!handle.is_disposed());

    let timed_out = handle.settle(Duration::from_millis(60));
    assert_eq!(timed_out.transition, Some(FiberTransition::Loading));
    assert!(!timed_out.is_settled());

    let _ = release_tx.send(());
    restarter
        .join()
        .expect("join restarter")
        .expect("restart succeeds");
    let settled = handle.settle(TIMEOUT);
    assert_eq!(settled.state, FiberState::Active);
    assert_eq!(settled.transition, None);
    assert!(settled.is_settled());
}

#[test]
fn settle_on_the_lifecycle_thread_does_not_wait_for_itself() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<FiberHandle>>> = Arc::default();
    let observed: Arc<Mutex<Option<(Duration, FiberSnapshot)>>> = Arc::default();
    let handle = ctx
        .component(
            {
                let slot = slot.clone();
                let observed = observed.clone();
                move |_: &Context, _: &Value| -> ComponentResult {
                    if let Some(handle) = slot.lock().unwrap().clone() {
                        let started = Instant::now();
                        let snap = handle.settle(FAST);
                        *observed.lock().unwrap() = Some((started.elapsed(), snap));
                    }
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    *slot.lock().unwrap() = Some(handle.clone());
    handle.restart().expect("restart");
    assert_eq!(handle.state(), FiberState::Active);

    let (elapsed, snap) = observed.lock().unwrap().clone().expect("body observed");
    assert!(
        elapsed < FAST,
        "settle waited for its own lifecycle thread: {elapsed:?}"
    );
    assert_eq!(snap.transition, Some(FiberTransition::Loading));
    assert!(!snap.is_settled());
}

#[test]
fn dispose_requested_during_load_cleans_up_the_current_round() {
    let ctx = Context::new();
    let captured: Arc<Mutex<Option<Context>>> = Arc::default();
    let signal_slot: Arc<Mutex<Option<CancellationToken>>> = Arc::default();
    let disposed_bodies = Arc::new(AtomicUsize::new(0));
    let disposed_late = Arc::new(AtomicUsize::new(0));
    let block = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let handle = ctx
        .component(
            {
                let captured = captured.clone();
                let signal_slot = signal_slot.clone();
                let disposed_bodies = disposed_bodies.clone();
                let block = block.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    *captured.lock().unwrap() = Some(ctx.clone());
                    *signal_slot.lock().unwrap() = Some(ctx.fiber().signal());
                    let counter = disposed_bodies.clone();
                    ctx.effect("round-body", move |_| {
                        Ok(Some(Box::new(move || {
                            counter.fetch_add(1, Ordering::SeqCst);
                        }) as Disposer))
                    })?;
                    if block.swap(false, Ordering::SeqCst) {
                        signal_and_wait_release(&started_tx, &release_rx)?;
                    }
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    assert!(handle.is_active());

    block.store(true, Ordering::SeqCst);
    let restarter = {
        let handle = handle.clone();
        thread::spawn(move || handle.restart())
    };
    started_rx.recv_timeout(TIMEOUT).expect("load started");

    let (dispose_done_tx, dispose_done_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = dispose_done_tx.send(disposed);
        })
    };
    wait_until(|| handle.is_disposed());
    assert_eq!(handle.state(), FiberState::Loading);
    let snap = handle.snapshot();
    assert_eq!(snap.transition, Some(FiberTransition::Loading));
    assert!(!snap.is_settled());
    assert!(
        handle.is_live(),
        "the current load still accepts registrations"
    );
    assert!(!handle.is_ready());
    assert!(
        dispose_done_rx.try_recv().is_err(),
        "an external dispose must wait for the loading lifecycle gate"
    );

    // Registering during the loading round that is already being disposed
    // must still succeed, and the teardown must revert this registration.
    let captured_ctx = captured.lock().unwrap().clone().expect("captured context");
    let late = disposed_late.clone();
    captured_ctx
        .effect("late-registration", move |_| {
            Ok(Some(Box::new(move || {
                late.fetch_add(1, Ordering::SeqCst);
            }) as Disposer))
        })
        .expect("registration during a disposing load is accepted");

    let _ = release_tx.send(());
    restarter
        .join()
        .expect("join restarter")
        .expect("restart succeeds");
    assert!(
        dispose_done_rx
            .recv_timeout(TIMEOUT)
            .expect("dispose completes")
    );
    disposer.join().expect("join disposer");
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.is_disposed());
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Disposed);
    let signal = signal_slot.lock().unwrap().clone().expect("load signal");
    assert!(
        signal.is_cancelled(),
        "finalizing a disposal from a load cancels the current signal"
    );
    assert_eq!(
        disposed_late.load(Ordering::SeqCst),
        1,
        "the late registration must be reverted by disposal"
    );
    assert_eq!(
        disposed_bodies.load(Ordering::SeqCst),
        2,
        "both body runs' registrations must be reverted"
    );
}

#[test]
fn pending_update_rejects_registration_and_is_not_live_or_ready() {
    let ctx = Context::new();
    let consumer = ctx
        .inject(Inject::required(&["missing"]), |_: &Context| Ok(()))
        .expect("install consumer");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (observed_tx, observed_rx) = mpsc::channel::<(bool, bool)>();
    ctx.middleware("internal/update", move |ctx, config: Value, next| {
        let effect = ctx.effect("rejected-effect", |_| {
            Ok::<Option<Disposer>, Box<dyn std::error::Error + Send + Sync>>(None)
        });
        let listener = ctx.on("rejected-listener", |_, _| None);
        let _ = observed_tx.send((
            matches!(effect, Err(CordisError::InactiveContext { .. })),
            matches!(listener, Err(CordisError::InactiveContext { .. })),
        ));
        let _ = entered_tx.send(());
        wait_release(&release_rx).map_err(CordisError::ComponentError)?;
        next.call(config)
    })
    .expect("register update middleware");

    let updater = {
        let consumer = consumer.clone();
        thread::spawn(move || consumer.update(json!({ "n": 1 })))
    };
    entered_rx.recv_timeout(TIMEOUT).expect("update entered");
    assert_eq!(
        observed_rx
            .recv_timeout(TIMEOUT)
            .expect("registration observed"),
        (true, true),
        "a pending fiber must reject registrations during an update"
    );

    let snap = consumer.snapshot();
    assert_eq!(snap.state, FiberState::Pending);
    assert_eq!(snap.missing, ["missing"]);
    assert_eq!(snap.transition, Some(FiberTransition::Updating));
    assert!(!snap.is_settled());
    assert!(!consumer.is_live());
    assert!(!consumer.is_ready());
    assert!(!consumer.is_disposed());
    let timed_out = consumer.settle(Duration::from_millis(60));
    assert_eq!(timed_out.transition, Some(FiberTransition::Updating));
    assert!(!timed_out.is_settled());

    let _ = release_tx.send(());
    updater
        .join()
        .expect("join updater")
        .expect("update succeeds");
    let settled = consumer.settle(TIMEOUT);
    assert_eq!(settled.state, FiberState::Pending);
    assert_eq!(settled.missing, ["missing"]);
    assert_eq!(settled.transition, None);
    assert!(settled.is_settled());
    assert!(!consumer.is_live());
    assert!(!consumer.is_ready());
}

#[test]
fn disposal_request_wins_over_a_gated_update() {
    let ctx = Context::new();
    let handle = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!({ "n": 0 }),
        )
        .expect("install target");
    let (entered_rx, release_tx) = blocking_update_gate(&ctx);

    let updater = {
        let handle = handle.clone();
        thread::spawn(move || handle.update(json!({ "n": 1 })))
    };
    entered_rx.recv_timeout(TIMEOUT).expect("update entered");

    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || handle.dispose())
    };
    wait_until(|| handle.is_disposed());
    assert_eq!(
        handle.state(),
        FiberState::Updating,
        "an updating active fiber reports Updating while its update chain runs"
    );
    let snap = handle.snapshot();
    assert_eq!(snap.transition, Some(FiberTransition::Updating));
    assert!(
        handle.is_live() && handle.is_ready(),
        "an updating active fiber is still live and ready while its update chain runs"
    );

    let _ = release_tx.send(());
    let update_result = updater.join().expect("join updater");
    assert!(
        matches!(update_result, Err(CordisError::InactiveContext { .. })),
        "an update not yet approved must be rejected after disposal starts: {update_result:?}"
    );
    assert!(disposer.join().expect("join disposer"));
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Disposed);
}

#[test]
fn snapshot_reports_unloading_during_a_keep_alive_restart() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let block_disposer = Arc::new(AtomicBool::new(false));
    let handle = ctx
        .component(
            {
                let block_disposer = block_disposer.clone();
                let release_rx = release_rx.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let block_disposer = block_disposer.clone();
                    let release_rx = release_rx.clone();
                    let started_tx = started_tx.clone();
                    ctx.effect("slow-disposer", move |_| {
                        Ok(Some(Box::new(move || {
                            if block_disposer.swap(false, Ordering::SeqCst) {
                                block_teardown(&started_tx, &release_rx);
                            }
                        }) as Disposer))
                    })?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    assert!(handle.is_active());
    let id = handle.id().expect("fiber id");
    let seen: Arc<Mutex<Vec<FiberSnapshot>>> = Arc::default();
    ctx.on("internal/status", {
        let handle = handle.clone();
        let seen = seen.clone();
        move |_, args: &Value| {
            if args[0]["id"].as_u64() == Some(id) {
                seen.lock().unwrap().push(handle.snapshot());
            }
            None
        }
    })
    .expect("watch status");

    block_disposer.store(true, Ordering::SeqCst);
    let restarter = {
        let handle = handle.clone();
        thread::spawn(move || handle.restart())
    };
    started_rx.recv_timeout(TIMEOUT).expect("teardown started");

    let snap = handle.snapshot();
    assert_eq!(snap.transition, Some(FiberTransition::Unloading));
    assert!(!snap.is_settled());
    assert!(!handle.is_ready());
    assert!(!handle.is_live());
    assert!(!handle.is_disposed());
    let timed_out = handle.settle(Duration::from_millis(60));
    assert_eq!(timed_out.transition, Some(FiberTransition::Unloading));
    assert!(!timed_out.is_settled());

    let _ = release_tx.send(());
    restarter
        .join()
        .expect("join restarter")
        .expect("restart succeeds");
    let settled = handle.settle(TIMEOUT);
    assert_eq!(settled.state, FiberState::Active);
    assert!(settled.is_settled());
    assert!(handle.is_ready());
    let seen = seen.lock().unwrap();
    assert!(
        seen.iter().any(|snapshot| {
            snapshot.state == FiberState::Pending
                && snapshot.transition == Some(FiberTransition::Updating)
                && !snapshot.is_settled()
        }),
        "the intermediate pending window while restarting must stay transitional: {seen:?}"
    );
}

#[test]
fn snapshot_reports_updating_while_update_middleware_blocks() {
    let ctx = Context::new();
    let handle = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!({ "n": 0 }),
        )
        .expect("install target");
    let (entered_rx, release_tx) = blocking_update_gate(&ctx);

    let updater = {
        let handle = handle.clone();
        thread::spawn(move || handle.update(json!({ "n": 1 })))
    };
    entered_rx.recv_timeout(TIMEOUT).expect("update entered");

    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Updating);
    assert_eq!(snap.transition, Some(FiberTransition::Updating));
    assert!(!snap.is_settled());
    assert!(handle.is_live());
    assert!(handle.is_ready());
    assert!(!handle.is_disposed());
    let timed_out = handle.settle(Duration::from_millis(60));
    assert_eq!(timed_out.transition, Some(FiberTransition::Updating));
    assert!(!timed_out.is_settled());

    let _ = release_tx.send(());
    updater
        .join()
        .expect("join updater")
        .expect("update succeeds");
    let settled = handle.settle(TIMEOUT);
    assert_eq!(settled.state, FiberState::Active);
    assert_eq!(settled.transition, None);
    assert!(settled.is_settled());
}

#[test]
fn rejected_schema_update_emits_no_status_event_and_clears_updating() {
    let schema = Schema::object().req("count", Schema::integer()).build();
    let ctx = Context::new();
    let handle = ctx
        .component(WithSchema(schema), json!({ "count": 1 }))
        .expect("install target");
    assert!(handle.is_active());
    let id = handle.id().expect("fiber id");
    let events: Arc<Mutex<Vec<String>>> = Arc::default();
    ctx.on("internal/status", {
        let events = events.clone();
        move |_, args: &Value| {
            if args[0]["id"].as_u64() == Some(id) {
                events.lock().unwrap().push(format!("status:{args}"));
            }
            None
        }
    })
    .expect("watch status");
    ctx.on("internal/fiber", {
        let events = events.clone();
        move |_, args: &Value| {
            if args[0]["id"].as_u64() == Some(id) {
                events.lock().unwrap().push(format!("fiber:{args}"));
            }
            None
        }
    })
    .expect("watch fiber");

    let error = handle
        .update(json!({ "count": "invalid" }))
        .expect_err("schema must reject the update");
    assert!(error.to_string().contains("count"), "{error}");
    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Active);
    assert_eq!(snap.transition, None);
    assert!(snap.is_settled());
    assert!(handle.is_live() && handle.is_ready());
    assert_eq!(handle.settle(TIMEOUT), snap);
    assert!(
        events.lock().unwrap().is_empty(),
        "a rejected validation must not publish lifecycle events: {:?}",
        events.lock().unwrap()
    );
}

#[test]
fn second_self_dispose_in_the_same_load_returns_false() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<FiberHandle>>> = Arc::default();
    let results: Arc<Mutex<Option<(bool, bool)>>> = Arc::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let handle = ctx
        .component(
            {
                let slot = slot.clone();
                let results = results.clone();
                let runs = runs.clone();
                move |_: &Context, _: &Value| -> ComponentResult {
                    runs.fetch_add(1, Ordering::SeqCst);
                    if let Some(handle) = slot.lock().unwrap().clone() {
                        let first = handle.dispose();
                        let second = handle.dispose();
                        *results.lock().unwrap() = Some((first, second));
                    }
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    *slot.lock().unwrap() = Some(handle.clone());
    handle.restart().expect("restart");
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(*results.lock().unwrap(), Some((true, false)));
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.is_disposed());
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Disposed);
}

#[test]
fn self_dispose_during_keep_alive_unload_is_not_swallowed() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<FiberHandle>>> = Arc::default();
    let results: Arc<Mutex<Option<(bool, bool)>>> = Arc::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let handle = ctx
        .component(
            {
                let slot = slot.clone();
                let results = results.clone();
                let runs = runs.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let slot = slot.clone();
                    let results = results.clone();
                    ctx.effect("self-disposer", move |_| {
                        Ok(Some(Box::new(move || {
                            if let Some(handle) = slot.lock().unwrap().clone() {
                                let first = handle.dispose();
                                let second = handle.dispose();
                                *results.lock().unwrap() = Some((first, second));
                            }
                        }) as Disposer))
                    })?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    *slot.lock().unwrap() = Some(handle.clone());
    let result = handle.restart();
    assert!(
        matches!(result, Err(CordisError::InactiveContext { .. })),
        "the permanent disposal request must stop the restart: {result:?}"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the fiber must not reload");
    assert_eq!(*results.lock().unwrap(), Some((true, false)));
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.is_disposed());
    assert!(!handle.is_live());
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Disposed);
}

#[test]
fn completion_callback_settle_and_dispose_during_keep_alive_unload() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (observed_tx, observed_rx) =
        mpsc::channel::<(Duration, FiberSnapshot, bool, bool, bool, bool)>();
    let handle = ctx
        .component(
            {
                let release_rx = release_rx.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let started_tx = started_tx.clone();
                    let release_rx = release_rx.clone();
                    let observed_tx = observed_tx.clone();
                    ctx.run_blocking(
                        "blocked",
                        move |_| {
                            let _ = started_tx.send(());
                            wait_release(&release_rx)?;
                            Ok(json!(null))
                        },
                        move |ctx, _| {
                            let handle = ctx.fiber();
                            let started = Instant::now();
                            let snap = handle.settle(FAST);
                            let elapsed = started.elapsed();
                            let live = handle.is_live();
                            let ready = handle.is_ready();
                            let first = handle.dispose();
                            let second = handle.dispose();
                            let _ = observed_tx.send((elapsed, snap, live, ready, first, second));
                        },
                    )?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install target");
    assert!(handle.is_active());
    started_rx.recv_timeout(TIMEOUT).expect("work started");

    let restarter = {
        let handle = handle.clone();
        thread::spawn(move || handle.restart())
    };
    wait_until(|| handle.snapshot().transition == Some(FiberTransition::Unloading));
    let _ = release_tx.send(());

    let (elapsed, snap, live, ready, first, second) = observed_rx
        .recv_timeout(TIMEOUT)
        .expect("completion callback observed the unload");
    assert!(
        elapsed < FAST,
        "settle in this fiber's completion callback waited for its own drain: {elapsed:?}"
    );
    assert_eq!(snap.state, FiberState::Unloading);
    assert_eq!(snap.transition, Some(FiberTransition::Unloading));
    assert!(!snap.is_settled());
    assert!(!live);
    assert!(!ready);
    assert!(first, "the completion callback's dispose is deferred");
    assert!(!second, "a repeated dispose in the same round is a no-op");

    let result = restarter.join().expect("join restarter");
    assert!(
        matches!(result, Err(CordisError::InactiveContext { .. })),
        "the deferred dispose must stop the keep-alive restart: {result:?}"
    );
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.is_disposed());
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Disposed);
}

#[test]
fn fiber_update_middleware_is_live_ready_and_observes_updating() {
    let ctx = Context::new();
    let observed: Arc<Mutex<Option<MiddlewareObservation>>> = Arc::default();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let handle = ctx
        .component(
            {
                let observed = observed.clone();
                let release_rx = release_rx.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let observed = observed.clone();
                    let release_rx = release_rx.clone();
                    let entered_tx = entered_tx.clone();
                    ctx.fiber_events()
                        .middleware("update", move |ctx, resolved, next| {
                            let handle = ctx.fiber();
                            let snap = handle.snapshot();
                            *observed.lock().unwrap() = Some((
                                handle.is_live(),
                                handle.is_ready(),
                                snap,
                                resolved.clone(),
                                handle.config(),
                            ));
                            let _ = entered_tx.send(());
                            wait_release(&release_rx).map_err(CordisError::ComponentError)?;
                            next.call(resolved)
                        })?;
                    Ok(())
                }
            },
            json!({ "n": 0 }),
        )
        .expect("install target");

    let updater = {
        let handle = handle.clone();
        thread::spawn(move || handle.update(json!({ "n": 1 })))
    };
    entered_rx
        .recv_timeout(TIMEOUT)
        .expect("local update middleware entered");

    let snap = handle.snapshot();
    assert_eq!(snap.state, FiberState::Updating);
    assert_eq!(snap.transition, Some(FiberTransition::Updating));
    assert!(!snap.is_settled());
    assert!(handle.is_live());
    assert!(handle.is_ready());

    let (live, ready, observed_snap, resolved, raw) = observed
        .lock()
        .unwrap()
        .clone()
        .expect("middleware observation");
    assert!(
        live && ready,
        "the active update middleware is live and ready"
    );
    assert_eq!(observed_snap.state, FiberState::Updating);
    assert_eq!(observed_snap.transition, Some(FiberTransition::Updating));
    assert_eq!(resolved, json!({ "n": 1 }));
    assert_eq!(
        raw,
        Some(json!({ "n": 1 })),
        "the accepted raw config is visible while the local chain runs"
    );

    let _ = release_tx.send(());
    updater
        .join()
        .expect("join updater")
        .expect("update succeeds");
    let settled = handle.settle(TIMEOUT);
    assert_eq!(settled.state, FiberState::Active);
    assert_eq!(settled.transition, None);
    assert!(settled.is_settled());
}

#[test]
fn failed_update_is_not_written_back_over_a_newer_update_from_status() {
    let ctx = Context::new();
    let fail = Arc::new(AtomicBool::new(true));
    let handle_slot: Arc<Mutex<Option<FiberHandle>>> = Arc::default();
    let triggered = Arc::new(AtomicBool::new(false));
    let (inner_tx, inner_rx) = mpsc::channel::<bool>();
    let handle = ctx
        .component(
            {
                let fail = fail.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let fail = fail.clone();
                    ctx.fiber_events()
                        .middleware("update", move |_, resolved, next| {
                            if fail.load(Ordering::SeqCst) {
                                Err(CordisError::ComponentError(ComponentError::new(
                                    "handler failed",
                                )))
                            } else {
                                next.call(resolved)
                            }
                        })?;
                    Ok(())
                }
            },
            json!({ "n": 0 }),
        )
        .expect("install target");
    *handle_slot.lock().unwrap() = Some(handle.clone());
    let id = handle.id().expect("fiber id");
    ctx.on("internal/status", {
        let handle_slot = handle_slot.clone();
        let fail = fail.clone();
        let triggered = triggered.clone();
        let inner_tx = inner_tx.clone();
        move |_, args: &Value| {
            let status_id = args
                .get(0)
                .and_then(|summary| summary.get("id"))
                .and_then(Value::as_u64);
            let to_pending = args
                .get(0)
                .and_then(|summary| summary.get("state"))
                .and_then(Value::as_str)
                == Some("pending");
            let from_unloading = args.get(1).and_then(Value::as_str) == Some("unloading");
            if status_id == Some(id)
                && to_pending
                && from_unloading
                && !triggered.swap(true, Ordering::SeqCst)
            {
                fail.store(false, Ordering::SeqCst);
                let handle = handle_slot.lock().unwrap().clone();
                if let Some(handle) = handle {
                    let ok = handle.update(json!({ "n": 2 })).is_ok();
                    let _ = inner_tx.send(ok);
                }
            }
            None
        }
    })
    .expect("watch status");

    let result = handle.update(json!({ "n": 1 }));
    assert!(
        result.is_err(),
        "the failed update chain must report an error: {result:?}"
    );
    assert!(
        inner_rx
            .recv_timeout(TIMEOUT)
            .expect("status callback update ran"),
        "the newer update from the status callback must succeed"
    );
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 2 })));
    assert!(handle.error().is_none(), "{:?}", handle.error());
    assert_eq!(handle.settle(TIMEOUT).state, FiberState::Active);
}
