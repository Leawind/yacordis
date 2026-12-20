//! Execution-time cancellation signal (upstream cordis #441/#480) and
//! work-registration lifecycle interactions.

use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn root_is_active_and_non_live_fibers_return_cancelled() {
    let ctx = Context::new();
    let root = ctx.fiber().signal();
    assert!(!root.is_cancelled(), "root starts active");

    let pending = ctx
        .inject(Inject::required(&["missing"]), |_: &Context| Ok(()))
        .expect("install pending");
    assert_eq!(pending.state(), FiberState::Pending);
    assert!(pending.signal().is_cancelled());

    let failed = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("boom")) },
            json!(null),
        )
        .expect("install failed");
    assert_eq!(failed.state(), FiberState::Failed);
    assert!(failed.signal().is_cancelled());

    let active = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!(null),
        )
        .expect("install active");
    let signal = active.signal();
    assert!(!signal.is_cancelled());
    active.dispose();
    assert!(
        signal.is_cancelled(),
        "dispose cancels the current execution signal"
    );
    assert!(active.signal().is_cancelled());
}

#[test]
fn each_load_gets_a_fresh_signal() {
    let ctx = Context::new();
    let seen = Arc::new(Mutex::new(Vec::<CancellationToken>::new()));
    let seen_body = seen.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                seen_body.lock().unwrap().push(ctx.fiber().signal());
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let first = seen.lock().unwrap()[0].clone();
    assert!(!first.is_cancelled());
    assert!(!handle.signal().is_cancelled());

    handle.restart().expect("restart");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let second = seen[1].clone();
    assert!(
        first.is_cancelled(),
        "the previous load's token is cancelled"
    );
    assert!(!second.is_cancelled(), "a new load gets a fresh token");
    assert!(!handle.signal().is_cancelled());
    drop(seen);

    handle.dispose();
    assert!(second.is_cancelled());
}

#[test]
fn unload_and_failed_rollback_cancel_before_rollback() {
    let ctx = Context::new();
    let observed = Arc::new(Mutex::new(Vec::<(&'static str, bool)>::new()));
    let token_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let token_body = token_slot.clone();
    let observed_body = observed.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let signal = ctx.fiber().signal();
                *token_body.lock().unwrap() = Some(signal.clone());
                let observed = observed_body.clone();
                ctx.effect("probe", move |_| {
                    let observed = observed.clone();
                    let signal = signal.clone();
                    Ok(Some(Box::new(move || {
                        observed
                            .lock()
                            .unwrap()
                            .push(("dispose", signal.is_cancelled()));
                    }) as Disposer))
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let signal = token_slot.lock().unwrap().clone().expect("signal");
    assert!(!signal.is_cancelled());
    handle.dispose();
    assert!(signal.is_cancelled());
    assert_eq!(*observed.lock().unwrap(), vec![("dispose", true)]);

    let failed_observed = Arc::new(Mutex::new(Vec::<bool>::new()));
    let failed_token = Arc::new(Mutex::new(None::<CancellationToken>));
    let token_body = failed_token.clone();
    let observed_body = failed_observed.clone();
    let failed = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let signal = ctx.fiber().signal();
                *token_body.lock().unwrap() = Some(signal.clone());
                let observed = observed_body.clone();
                ctx.effect("probe", move |_| {
                    let observed = observed.clone();
                    let signal = signal.clone();
                    Ok(Some(Box::new(move || {
                        observed.lock().unwrap().push(signal.is_cancelled());
                    }) as Disposer))
                })?;
                Err(ComponentError::new("boom"))
            },
            json!(null),
        )
        .expect("install failing");
    assert_eq!(failed.state(), FiberState::Failed);
    let signal = failed_token.lock().unwrap().clone().expect("signal");
    assert!(signal.is_cancelled(), "failure rollback cancels first");
    assert_eq!(*failed_observed.lock().unwrap(), vec![true]);
    assert!(failed.signal().is_cancelled());
}

#[test]
fn unload_cancels_signal_before_draining_work() {
    let ctx = Context::new();
    let token_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let token_body = token_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *token_body.lock().unwrap() = Some(ctx.fiber().signal());
                let release_rx = release_rx.clone();
                let started_tx = started_tx.clone();
                ctx.run_blocking(
                    "blocked",
                    move |_| {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work");
                        Ok(json!(null))
                    },
                    |_, _| {},
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work started");
    let signal = token_slot.lock().unwrap().clone().expect("signal");
    assert!(!signal.is_cancelled());

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must cancel the signal");
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        disposed_rx.try_recv().is_err(),
        "unload waits for the in-flight work before rolling back"
    );
    release_tx.send(()).expect("release work");
    assert!(disposed_rx.recv_timeout(TIMEOUT).expect("dispose finished"));
    disposer.join().expect("join disposer");
    assert_eq!(handle.state(), FiberState::Disposed);
}

#[test]
fn manual_work_cancel_is_isolated() {
    let ctx = Context::new();
    let handles: Arc<Mutex<Vec<WorkHandle>>> = Arc::default();
    let (out1_tx, out1_rx) = mpsc::channel::<&'static str>();
    let (out2_tx, out2_rx) = mpsc::channel::<&'static str>();
    let (release2_tx, release2_rx) = mpsc::channel::<()>();
    let release2_rx = Arc::new(Mutex::new(release2_rx));
    let handles_body = handles.clone();
    let fiber = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let out1_tx = out1_tx.clone();
                let h1 = ctx.run_blocking(
                    "one",
                    |token| {
                        while !token.is_cancelled() {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = out1_tx.send(match outcome {
                            WorkOutcome::Cancelled => "cancelled",
                            _ => "other",
                        });
                    },
                )?;
                let release2_rx = release2_rx.clone();
                let out2_tx = out2_tx.clone();
                let h2 = ctx.run_blocking(
                    "two",
                    move |_| {
                        release2_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work two");
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = out2_tx.send(match outcome {
                            WorkOutcome::Done(_) => "done",
                            _ => "other",
                        });
                    },
                )?;
                let mut handles = handles_body.lock().unwrap();
                handles.push(h1);
                handles.push(h2);
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    let signal = fiber.signal();
    assert!(!signal.is_cancelled());

    handles.lock().unwrap()[0].cancel();
    assert_eq!(
        out1_rx.recv_timeout(TIMEOUT).expect("work one cancelled"),
        "cancelled"
    );
    assert!(
        !signal.is_cancelled(),
        "cancelling one work must not cancel the fiber signal"
    );
    assert!(out2_rx.try_recv().is_err(), "work two is still running");
    release2_tx.send(()).expect("release work two");
    assert_eq!(
        out2_rx.recv_timeout(TIMEOUT).expect("work two done"),
        "done"
    );
    assert!(!signal.is_cancelled());
    fiber.dispose();
}

#[test]
fn completion_callback_can_dispose_during_unload_without_deadlock() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (cb_tx, cb_rx) = mpsc::channel::<&'static str>();
    let signal_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let slot = signal_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.fiber().signal());
                let release_rx = release_rx.clone();
                let started_tx = started_tx.clone();
                let cb_tx = cb_tx.clone();
                ctx.run_blocking(
                    "blocked",
                    move |_| {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(TIMEOUT)
                            .expect("release work");
                        Ok(json!(null))
                    },
                    move |ctx, _| {
                        cb_tx.send("callback-start").unwrap();
                        // The cross-thread unload is waiting for this
                        // callback while holding the lifecycle gate; these
                        // calls must not deadlock or nest the drain yield.
                        let _ = ctx.fiber().dispose();
                        let _ = ctx.fiber().dispose();
                        assert!(matches!(
                            ctx.fiber().restart(),
                            Err(CordisError::InactiveContext { .. })
                        ));
                        cb_tx.send("callback-end").unwrap();
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work started");
    let signal = signal_slot.lock().unwrap().clone().expect("signal");

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must start");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).expect("release work");
    assert_eq!(
        cb_rx.recv_timeout(TIMEOUT).expect("callback start"),
        "callback-start"
    );
    assert_eq!(
        cb_rx.recv_timeout(TIMEOUT).expect("callback end"),
        "callback-end"
    );
    assert!(
        disposed_rx
            .recv_timeout(TIMEOUT)
            .expect("dispose completes")
    );
    disposer.join().expect("join disposer");
}

#[test]
fn parallel_completion_callbacks_can_use_lifecycle_during_unload() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (cb_tx, cb_rx) = mpsc::channel::<&'static str>();
    let signal_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let slot = signal_slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot.lock().unwrap() = Some(ctx.fiber().signal());
                for _ in 0..2 {
                    let started_tx = started_tx.clone();
                    let release_rx = release_rx.clone();
                    let cb_tx = cb_tx.clone();
                    ctx.run_blocking(
                        "parallel",
                        move |_| {
                            started_tx.send(()).unwrap();
                            release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(TIMEOUT)
                                .expect("release work");
                            Ok(json!(null))
                        },
                        move |ctx, _| {
                            // Both callbacks race for the yielded lifecycle
                            // gate; a missed wake would hang the unload.
                            let _ = ctx.fiber().dispose();
                            cb_tx.send("callback").unwrap();
                        },
                    )?;
                }
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    started_rx.recv_timeout(TIMEOUT).expect("work 1 started");
    started_rx.recv_timeout(TIMEOUT).expect("work 2 started");
    let signal = signal_slot.lock().unwrap().clone().expect("signal");

    let (disposed_tx, disposed_rx) = mpsc::channel();
    let disposer = {
        let handle = handle.clone();
        thread::spawn(move || {
            let disposed = handle.dispose();
            let _ = disposed_tx.send(disposed);
        })
    };
    let deadline = Instant::now() + TIMEOUT;
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "unload must start");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).expect("release work 1");
    release_tx.send(()).expect("release work 2");
    assert_eq!(cb_rx.recv_timeout(TIMEOUT).expect("callback 1"), "callback");
    assert_eq!(cb_rx.recv_timeout(TIMEOUT).expect("callback 2"), "callback");
    assert!(
        disposed_rx
            .recv_timeout(TIMEOUT)
            .expect("dispose completes")
    );
    disposer.join().expect("join disposer");
}
