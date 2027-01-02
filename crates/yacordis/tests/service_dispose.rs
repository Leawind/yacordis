//! Provider disposal waits for committed consumers whose cleanup is still
//! running, including a consumer that has already left the registry.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);
const PREMATURE: Duration = Duration::from_millis(100);

#[test]
fn withdraw_waits_for_a_disposing_consumer_that_left_the_registry() {
    let ctx = Context::new();
    let provider_slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let provider = ctx
        .component(
            {
                let slot = provider_slot.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    *slot.lock().unwrap() = Some(ctx.clone());
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("provider");
    let provider_ctx = provider_slot
        .lock()
        .unwrap()
        .clone()
        .expect("provider context");
    let withdraw = provider_ctx
        .provide(&["foo"], |ctx: &Context| {
            ctx.set("foo", Arc::new(json!({ "version": 1 })))?;
            Ok(())
        })
        .expect("provide foo");

    let timeline: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let (cleanup_tx, cleanup_rx) = mpsc::channel::<()>();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let consumer = ctx
        .inject(Inject::required(&["foo"]), {
            let cleanup_tx = cleanup_tx.clone();
            let gate_rx = gate_rx.clone();
            let timeline = timeline.clone();
            move |ctx: &Context| {
                let cleanup_ctx = ctx.clone();
                let cleanup_tx = cleanup_tx.clone();
                let gate_rx = gate_rx.clone();
                let timeline = timeline.clone();
                ctx.effect("consumer cleanup", move |_| {
                    Ok(Some(Box::new(move || {
                        cleanup_tx.send(()).unwrap();
                        gate_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release consumer cleanup");
                        let readable = cleanup_ctx.get::<Value>("foo").is_some();
                        timeline.lock().unwrap().push(if readable {
                            "consumer read: open"
                        } else {
                            "consumer read: closed"
                        });
                        timeline.lock().unwrap().push("consumer finished");
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("consumer");
    assert!(provider.is_active() && consumer.is_active());

    let consumer_thread = thread::spawn(move || consumer.dispose());
    cleanup_rx
        .recv_timeout(TIMEOUT)
        .expect("consumer cleanup started");
    // The consumer has already left the registry and is blocked in cleanup.
    let (withdraw_done_tx, withdraw_done_rx) = mpsc::channel();
    let withdraw_timeline = timeline.clone();
    let withdraw_thread = thread::spawn(move || {
        withdraw.dispose();
        withdraw_timeline.lock().unwrap().push("withdraw completed");
        withdraw_done_tx.send(()).unwrap();
    });
    let premature = withdraw_done_rx.recv_timeout(PREMATURE).is_ok();
    let during_block = timeline.lock().unwrap().clone();

    let _ = gate_tx.send(());
    let _ = consumer_thread.join();
    let completed = withdraw_done_rx.recv_timeout(TIMEOUT).is_ok();
    let _ = withdraw_thread.join();

    assert!(
        !premature,
        "withdraw completed while the disposing consumer's cleanup was blocked"
    );
    assert!(
        !during_block.contains(&"withdraw completed"),
        "withdraw must not complete before consumer cleanup finishes"
    );
    assert!(completed, "withdraw did not finish after release");
    assert!(
        provider.is_active(),
        "disposing the child provider keeps its parent active"
    );
    assert!(!ctx.has("foo"), "withdrawn binding is gone");
    assert_eq!(
        *timeline.lock().unwrap(),
        [
            "consumer read: open",
            "consumer finished",
            "withdraw completed",
        ]
    );
}

#[test]
fn provider_dispose_retains_resources_until_the_consumer_finishes() {
    let ctx = Context::new();
    let closed = Arc::new(AtomicBool::new(false));
    let timeline: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let provider = ctx
        .provide(&["foo"], {
            let closed = closed.clone();
            let timeline = timeline.clone();
            move |ctx| {
                ctx.effect("provider resource", {
                    let closed = closed.clone();
                    let timeline = timeline.clone();
                    move |_| {
                        let closed = closed.clone();
                        let timeline = timeline.clone();
                        Ok(Some(Box::new(move || {
                            closed.store(true, Ordering::SeqCst);
                            timeline.lock().unwrap().push("provider closed");
                        }) as Disposer))
                    }
                })?;
                ctx.set("foo", Arc::new(json!({ "open": true })))?;
                Ok(())
            }
        })
        .expect("provider");

    let (cleanup_tx, cleanup_rx) = mpsc::channel::<()>();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let consumer = ctx
        .inject(Inject::required(&["foo"]), {
            let cleanup_tx = cleanup_tx.clone();
            let gate_rx = gate_rx.clone();
            let timeline = timeline.clone();
            let closed = closed.clone();
            move |ctx: &Context| {
                let cleanup_ctx = ctx.clone();
                let cleanup_tx = cleanup_tx.clone();
                let gate_rx = gate_rx.clone();
                let timeline = timeline.clone();
                let closed = closed.clone();
                ctx.effect("consumer cleanup", move |_| {
                    Ok(Some(Box::new(move || {
                        cleanup_tx.send(()).unwrap();
                        gate_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release consumer cleanup");
                        let readable = cleanup_ctx.get::<Value>("foo").is_some();
                        let closed_now = closed.load(Ordering::SeqCst);
                        timeline.lock().unwrap().push(if readable && !closed_now {
                            "consumer read: open"
                        } else {
                            "consumer read: closed"
                        });
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("consumer");
    assert!(provider.is_active() && consumer.is_active());

    let consumer_thread = thread::spawn(move || consumer.dispose());
    cleanup_rx
        .recv_timeout(TIMEOUT)
        .expect("consumer cleanup started");
    let (dispose_done_tx, dispose_done_rx) = mpsc::channel();
    let provider_thread = thread::spawn(move || {
        provider.dispose();
        dispose_done_tx.send(()).unwrap();
    });
    let premature = dispose_done_rx.recv_timeout(PREMATURE).is_ok();
    let closed_during_drain = closed.load(Ordering::SeqCst);

    let _ = gate_tx.send(());
    let _ = consumer_thread.join();
    let completed = dispose_done_rx.recv_timeout(TIMEOUT).is_ok();
    let _ = provider_thread.join();

    assert!(
        !premature,
        "provider dispose completed while the disposing consumer's cleanup was blocked"
    );
    assert!(
        !closed_during_drain,
        "provider resources were released during consumer cleanup"
    );
    assert!(completed, "provider dispose did not finish after release");
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(
        *timeline.lock().unwrap(),
        ["consumer read: open", "provider closed"]
    );
}

#[test]
fn withdraw_does_not_wait_for_an_unrelated_binding_under_the_same_parent() {
    let ctx = Context::new();
    let provider_slot: Arc<Mutex<Option<Context>>> = Arc::default();
    ctx.component(
        {
            let slot = provider_slot.clone();
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.clone());
                Ok(())
            }
        },
        json!(null),
    )
    .expect("provider");
    let provider_ctx = provider_slot
        .lock()
        .unwrap()
        .clone()
        .expect("provider context");
    let withdraw_foo = provider_ctx
        .provide(&["foo"], |ctx: &Context| {
            ctx.set("foo", Arc::new(json!(1)))?;
            Ok(())
        })
        .expect("foo");
    provider_ctx
        .provide(&["bar"], |ctx: &Context| {
            ctx.set("bar", Arc::new(json!(2)))?;
            Ok(())
        })
        .expect("bar");

    ctx.inject(Inject::required(&["foo"]), |_: &Context| Ok(()))
        .expect("foo consumer");
    let (cleanup_tx, cleanup_rx) = mpsc::channel::<()>();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let bar_consumer = ctx
        .inject(Inject::required(&["bar"]), {
            let cleanup_tx = cleanup_tx.clone();
            let gate_rx = gate_rx.clone();
            move |ctx: &Context| {
                let cleanup_tx = cleanup_tx.clone();
                let gate_rx = gate_rx.clone();
                ctx.effect("bar cleanup", move |_| {
                    Ok(Some(Box::new(move || {
                        cleanup_tx.send(()).unwrap();
                        gate_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release bar cleanup");
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("bar consumer");
    let bar_thread = thread::spawn(move || bar_consumer.dispose());
    cleanup_rx
        .recv_timeout(TIMEOUT)
        .expect("bar cleanup started");

    let (withdraw_done_tx, withdraw_done_rx) = mpsc::channel();
    let withdraw_thread = thread::spawn(move || {
        withdraw_foo.dispose();
        withdraw_done_tx.send(()).unwrap();
    });
    let completed = withdraw_done_rx.recv_timeout(PREMATURE).is_ok();
    let _ = gate_tx.send(());
    let _ = bar_thread.join();
    let _ = withdraw_thread.join();

    assert!(
        completed,
        "withdrawing foo must not wait for a consumer of its sibling service bar"
    );
}

#[test]
fn provider_dispose_from_another_threads_consumer_cleanup_does_not_wait_on_its_gate() {
    let ctx = Context::new();
    let provider = ctx
        .provide(&["foo"], |ctx| {
            ctx.set("foo", Arc::new(json!(1)))?;
            Ok(())
        })
        .expect("provider");
    let (cleanup_tx, cleanup_rx) = mpsc::channel::<()>();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let (result_tx, result_rx) = mpsc::channel::<bool>();
    let provider_for_cleanup = provider.clone();
    let consumer = ctx
        .inject(Inject::required(&["foo"]), move |ctx: &Context| {
            let provider = provider_for_cleanup.clone();
            let cleanup_tx = cleanup_tx.clone();
            let gate_rx = gate_rx.clone();
            let result_tx = result_tx.clone();
            ctx.effect("cleanup", move |_| {
                Ok(Some(Box::new(move || {
                    cleanup_tx.send(()).unwrap();
                    gate_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(TIMEOUT)
                        .expect("release consumer cleanup");
                    let result = provider.dispose();
                    result_tx.send(result).unwrap();
                }) as Disposer))
            })?;
            Ok(())
        })
        .expect("consumer");
    assert!(provider.is_active() && consumer.is_active());

    let consumer_thread = thread::spawn(move || consumer.dispose());
    cleanup_rx
        .recv_timeout(TIMEOUT)
        .expect("consumer cleanup started");
    let provider_snapshot = provider.clone();
    let (provider_done_tx, provider_done_rx) = mpsc::channel();
    let provider_thread = thread::spawn(move || {
        let result = provider.dispose();
        provider_done_tx.send(result).unwrap();
    });
    let deadline = std::time::Instant::now() + TIMEOUT;
    while provider_snapshot.state() != FiberState::Unloading || !provider_snapshot.is_disposed() {
        assert!(
            std::time::Instant::now() < deadline,
            "provider dispose did not reach the waiting phase"
        );
        thread::sleep(Duration::from_millis(2));
    }

    let _ = gate_tx.send(());
    let reentrant_result = result_rx
        .recv_timeout(TIMEOUT)
        .expect("reentrant provider dispose returned");
    let external_result = provider_done_rx
        .recv_timeout(TIMEOUT)
        .expect("external provider dispose returned");
    let _ = consumer_thread.join();
    let _ = provider_thread.join();

    assert!(
        !reentrant_result,
        "a disposal request already running on another thread must return false from cleanup"
    );
    assert!(
        external_result,
        "the external dispose still performs the teardown"
    );
    assert_eq!(provider_snapshot.state(), FiberState::Disposed);
}

#[test]
fn provider_dispose_from_consumer_cleanup_does_not_self_wait() {
    let ctx = Context::new();
    let open = Arc::new(AtomicBool::new(true));
    let (record, events) = mpsc::channel();
    let resource = open.clone();
    let closed = record.clone();
    let provider = ctx
        .provide(&["foo"], move |ctx| {
            ctx.set("foo", resource.clone())?;
            let resource = resource.clone();
            let closed = closed.clone();
            ctx.effect("close", move |_| {
                Ok(Box::new(move || {
                    let _ = closed.send(("provider", resource.swap(false, Ordering::SeqCst)));
                }) as Disposer)
            })?;
            Ok(())
        })
        .expect("provider");
    let provider_for_cleanup = provider.clone();
    let consumer = ctx
        .inject(Inject::required(&["foo"]), move |ctx: &Context| {
            let view = ctx.clone();
            let last = record.clone();
            ctx.effect("last", move |_| {
                Ok(Box::new(move || {
                    let live = view
                        .get::<AtomicBool>("foo")
                        .is_some_and(|v| v.load(Ordering::SeqCst));
                    let _ = last.send(("last", live));
                }) as Disposer)
            })?;
            let provider = provider_for_cleanup.clone();
            let record = record.clone();
            let open = open.clone();
            ctx.effect("cleanup", move |_| {
                Ok(Some(Box::new(move || {
                    let accepted = provider.dispose();
                    let _ = record.send(("requested", accepted && open.load(Ordering::SeqCst)));
                }) as Disposer))
            })?;
            Ok(())
        })
        .expect("consumer");
    assert!(consumer.is_active());

    let (done_tx, done_rx) = mpsc::channel();
    let thread = thread::spawn(move || {
        consumer.dispose();
        done_tx.send(()).unwrap();
    });
    let completed = done_rx.recv_timeout(TIMEOUT).is_ok();
    if completed {
        let _ = thread.join();
    }
    assert!(
        completed,
        "provider.dispose called from the consumer's cleanup must not wait on that same cleanup"
    );
    assert_eq!(provider.state(), FiberState::Disposed);
    assert_eq!(provider.settle(TIMEOUT).state, FiberState::Disposed);
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [("requested", true), ("last", true), ("provider", true)]
    );
}
