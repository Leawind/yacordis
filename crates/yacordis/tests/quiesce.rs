//! The host-side quiescence primitives: process-global `quiesce` and the
//! `executing_lifecycle_op` guard that keeps it from waiting for itself.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

#[test]
fn component_bodies_run_inside_a_lifecycle_op() {
    let ctx = Context::new();
    let observed = Arc::new(Mutex::new(None));
    let observed_for_body = observed.clone();
    let handle = ctx
        .component(
            move |_: &Context, _: &Value| -> ComponentResult {
                *observed_for_body.lock().unwrap() = Some(yacordis::executing_lifecycle_op());
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    assert!(handle.is_active());
    assert_eq!(
        observed.lock().unwrap().take(),
        Some(true),
        "apply runs inside a lifecycle op"
    );
    assert!(
        !yacordis::executing_lifecycle_op(),
        "the install call itself is not an op"
    );
}

#[test]
fn quiesce_settles_concurrent_lifecycle_churn() {
    let ctx = Arc::new(Context::new());
    let provider = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.provide("q", Arc::new(json!(1)))?;
                Ok(())
            },
            json!(null),
        )
        .expect("install provider");

    // Concurrent churn: consumers install and dispose against the provider.
    let ctx_for_churn = ctx.clone();
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let ctx = ctx_for_churn.clone();
                scope.spawn(move || {
                    for _ in 0..25 {
                        let consumer = ctx
                            .inject(Inject::required(&["q"]), |_: &Context| Ok(()))
                            .expect("install consumer");
                        assert!(consumer.is_active());
                        consumer.dispose();
                    }
                })
            })
            .collect();
        threads
            .into_iter()
            .for_each(|thread| thread.join().expect("churn"));
    });
    provider.dispose();

    yacordis::quiesce();
    assert_eq!(yacordis::test_support::pending_ops(), 0);
}

#[test]
fn quiesce_is_isolated_per_runtime() {
    use std::sync::mpsc;
    use std::time::Duration;

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));

    let runtime_a = Context::new();
    let blocker_thread = {
        let runtime_a = runtime_a.clone();
        let release_rx = release_rx.clone();
        std::thread::spawn(move || {
            let handle = runtime_a
                .component(
                    move |_: &Context, _: &Value| -> ComponentResult {
                        let _ = entered_tx.send(());
                        let _ = release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5));
                        Ok(())
                    },
                    json!(null),
                )
                .expect("install blocker on runtime A");
            handle.dispose();
        })
    };

    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("runtime A entered lifecycle op");
    assert!(yacordis::test_support::pending_ops() > 0);

    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime_b = Context::new();
        let handle = runtime_b
            .component(
                |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
                json!(null),
            )
            .expect("install on runtime B");
        handle.dispose();
        let _ = done_tx.send(());
    });

    let b_finished = done_rx.recv_timeout(Duration::from_millis(500));
    let _ = release_tx.send(());
    blocker_thread.join().expect("join runtime A blocker");
    assert_eq!(
        b_finished,
        Ok(()),
        "runtime B must not wait on runtime A's in-flight lifecycle op"
    );
}
