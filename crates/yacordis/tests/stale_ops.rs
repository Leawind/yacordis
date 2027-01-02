//! Epoch / stale-op semantics: a queued Reload whose premise vanished
//! must never pull a fiber back to Active. That state — active without
//! its dependencies — is the observable stale-replay bug.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use yacordis::prelude::*;

#[test]
fn loading_observer_can_retire_an_execution_before_its_body_starts() {
    for dispose in [false, true] {
        let root = Context::new();
        let runs = Arc::new(AtomicUsize::new(0));
        let consumer = root
            .inject(Inject::required(&["ready"]), {
                let runs = runs.clone();
                move |_| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .unwrap();
        let handle = consumer.clone();
        root.on("internal/status", move |_, args| {
            if args[0]["id"].as_u64() == handle.id() && args[0]["state"] == "loading" {
                if dispose {
                    handle.dispose();
                } else {
                    handle.set_inject(Inject::required(&["other"])).unwrap();
                }
            }
            None
        })
        .unwrap();
        root.provide(&["ready"], |_| Ok(())).unwrap();
        assert_eq!(runs.load(Ordering::SeqCst), 0, "dispose={dispose}");
        if dispose {
            assert_eq!(consumer.state(), FiberState::Disposed);
        } else {
            assert_eq!(consumer.snapshot().missing, ["other"]);
            root.provide(&["other"], |_| Ok(())).unwrap();
            assert!(consumer.is_active());
            assert_eq!(runs.load(Ordering::SeqCst), 1);
        }
        root.dispose_all();
    }
}

#[test]
fn queued_reload_whose_premise_vanished_is_dropped() {
    let ctx = Context::new();
    let body_runs = Arc::new(AtomicUsize::new(0));

    // The wave listener queues a Reload (install p2) then an Unload
    // (dispose p2) on the busy consumer.
    ctx.once("wave", {
        let ctx = ctx.clone();
        move |_, _| {
            let p2 = ctx
                .provide(&["b"], |ctx| {
                    ctx.set("b", Arc::new(json!({ "gen": 2 })))?;
                    Ok(())
                })
                .expect("install p2");
            assert!(p2.is_active());
            p2.dispose();
            None
        }
    })
    .expect("register wave listener");

    let consumer = {
        let body_runs = body_runs.clone();
        ctx.inject(Inject::required(&["a"]), move |ctx: &Context| {
            body_runs.fetch_add(1, Ordering::SeqCst);
            // The disposer runs while the consumer's scheduler is busy,
            // forcing the wave listener's ops onto the deferred queue.
            ctx.effect("wave-trigger", {
                let ctx = ctx.clone();
                move |_| {
                    let ctx = ctx.clone();
                    Ok(Some(Box::new(move || {
                        ctx.emit("wave", &json!(null));
                    }) as Disposer))
                }
            })?;
            Ok(())
        })
    }
    .expect("install consumer");

    let provider = ctx
        .provide(&["a"], |ctx| {
            ctx.set("a", Arc::new(json!({ "gen": 1 })))?;
            Ok(())
        })
        .expect("install provider");
    assert!(consumer.is_active());
    assert_eq!(body_runs.load(Ordering::SeqCst), 1);

    // Switch to an unclaimed name so that a transient provider can load and
    // withdraw during the consumer's cleanup.
    consumer
        .set_inject(Inject::required(&["b"]))
        .expect("switch dependency");
    assert!(provider.dispose());
    assert_eq!(consumer.state(), FiberState::Pending);
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        1,
        "stale Reload must not re-run the body"
    );
    let trace = yacordis::test_support::lifecycle_trace_fiber(consumer.id().expect("live fiber"));
    assert!(
        trace.iter().any(|line| line.contains("STALE")),
        "the queued Reload must be dropped by the stale guard: {trace:?}"
    );

    let handle = ctx
        .provide(&["b"], |ctx: &Context| {
            ctx.set("b", Arc::new(json!({ "gen": 3 })))?;
            Ok(())
        })
        .expect("root provide");
    assert!(consumer.wait_for(FiberState::Active, Duration::from_secs(5)));
    assert_eq!(body_runs.load(Ordering::SeqCst), 2);
    handle.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
}

const CHURN_ROUNDS: usize = 60;
const CONSUMER_THREADS: usize = 4;
const CONSUMER_ROUNDS: usize = 30;
const WATCHDOG: Duration = Duration::from_secs(120);

fn poll_until(mut check: impl FnMut() -> bool, budget: Duration) -> bool {
    let deadline = std::time::Instant::now() + budget;
    while std::time::Instant::now() < deadline {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_micros(200));
    }
    check()
}

#[test]
fn fibers_never_settle_active_without_required_deps() {
    let ctx = Context::new();

    let violations: Arc<Mutex<Vec<String>>> = Arc::default();
    let providers: Arc<Mutex<HashMap<u64, FiberHandle>>> = Arc::default();
    let consumers: Arc<Mutex<Vec<FiberHandle>>> = Arc::default();

    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

    // Churner: after each disposal holds a quiesced no-provider window in
    // which no consumer may be (or remain) Active.
    {
        let ctx = ctx.clone();
        let violations = violations.clone();
        let consumers = consumers.clone();
        let done_tx = done_tx.clone();
        std::thread::spawn(move || {
            for round in 0..CHURN_ROUNDS {
                let providers = providers.clone();
                let provider = ctx
                    .provide(&["database"], move |ctx| {
                        let id = ctx.fiber().id().unwrap_or(u64::MAX);
                        providers.lock().unwrap().insert(id, ctx.fiber());
                        ctx.set("database", Arc::new(json!({ "provider": id })))?;
                        Ok(())
                    })
                    .expect("install provider");
                assert!(
                    provider.wait_for(FiberState::Active, Duration::from_secs(10)),
                    "provider must activate, round {round}"
                );
                std::thread::sleep(Duration::from_millis(2));

                provider.dispose();
                assert!(
                    poll_until(|| !ctx.has("database"), Duration::from_secs(5)),
                    "withdrawal must land, round {round}"
                );
                ctx.quiesce();
                let snapshot = consumers.lock().unwrap().clone();
                for consumer in &snapshot {
                    if consumer.state() == FiberState::Active {
                        violations.lock().unwrap().push(format!(
                            "fiber {} stayed Active while its required dependency was absent (stale replay?), round {round}",
                            consumer.name().unwrap_or_default()
                        ));
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            done_tx.send(()).expect("report done");
        });
    }

    for _ in 0..CONSUMER_THREADS {
        let ctx = ctx.clone();
        let violations = violations.clone();
        let consumers = consumers.clone();
        let done_tx = done_tx.clone();
        std::thread::spawn(move || {
            for _ in 0..CONSUMER_ROUNDS {
                let consumer = ctx
                    .inject(Inject::required(&["database"]), |_ctx: &Context| {
                        // Mid-body absence is a legal race (the provider
                        // may vanish between revalidate and body end);
                        // the queued Unload corrects it. Only a *settled*
                        // Active-without-dependency is a bug.
                        Ok(())
                    })
                    .expect("install consumer");
                consumers.lock().unwrap().push(consumer.clone());
                if !consumer.wait_for(FiberState::Active, Duration::from_secs(10)) {
                    violations
                        .lock()
                        .unwrap()
                        .push("consumer never activated against a churning provider".to_owned());
                } else {
                    // Either the dependency stays present or the cascade demotes us.
                    let ok = poll_until(
                        || ctx.has("database") || consumer.state() == FiberState::Pending,
                        Duration::from_millis(500),
                    );
                    if !ok {
                        violations.lock().unwrap().push(format!(
                            "consumer {} settled Active without its dependency",
                            consumer.name().unwrap_or_default()
                        ));
                    }
                }
                consumer.dispose();
            }
            done_tx.send(()).expect("report done");
        });
    }
    drop(done_tx);

    for _ in 0..(1 + CONSUMER_THREADS) {
        done_rx
            .recv_timeout(WATCHDOG)
            .expect("threads deadlocked or lost wakeups");
    }

    assert!(
        violations.lock().unwrap().is_empty(),
        "{:?}",
        *violations.lock().unwrap()
    );
    ctx.quiesce();
    assert!(!ctx.has("database"));
    assert!(ctx.provided_services().is_empty());
}
