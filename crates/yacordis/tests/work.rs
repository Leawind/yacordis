//! Framework-mediated concurrency (I1, single scheduling domain): work units are framework
//! plumbing — registered as effects, drained (cancel + join) before
//! rollback, completion delivered as framework-initiated calls.

mod support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context as TaskContext, Poll, Waker};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

fn outcome_tag(outcome: &WorkOutcome) -> &'static str {
    match outcome {
        WorkOutcome::Done(_) => "done",
        WorkOutcome::Cancelled => "cancelled",
        WorkOutcome::Failed(_) => "failed",
        WorkOutcome::Panicked(_) => "panicked",
    }
}

#[test]
fn expired_context_isolates_callback_capture_drop_panic() {
    check_expired_completion(true, false);
}

#[test]
fn expired_context_isolates_result_drop_panic() {
    check_expired_completion(false, true);
}

#[test]
fn expired_context_isolates_both_completion_drop_panics() {
    if support::in_panic_subprocess("expired_context_isolates_both_completion_drop_panics") {
        check_expired_completion(true, true);
    }
}

fn check_expired_completion(callback_panics: bool, result_panics: bool) {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::OnceLock;

    // Hold both kinds of work until their context is gone. Run each task
    // directly so the default executor cannot mask an escaping panic.
    struct Host(mpsc::Sender<Box<dyn FnOnce() + Send>>);
    impl WorkExecutor for Host {
        fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>) -> std::io::Result<()> {
            self.0.send(task).unwrap();
            Ok(())
        }
        fn spawn_future(
            &self,
            _: u64,
            _: Arc<AtomicBool>,
            mut task: BoxFuture<'static, ()>,
        ) -> std::io::Result<()> {
            self.spawn_blocking(Box::new(move || {
                assert!(
                    task.as_mut()
                        .poll(&mut TaskContext::from_waker(Waker::noop()))
                        .is_ready()
                );
            }))
        }
    }

    struct Probe {
        name: &'static str,
        panics: bool,
        handle: Arc<OnceLock<WorkHandle>>,
        trace: mpsc::Sender<(&'static str, bool, bool)>,
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            let finished = self.handle.get().unwrap().is_finished();
            let _ = self.trace.send((self.name, finished, thread::panicking()));
            if self.panics {
                panic!("{} drop failed", self.name);
            }
        }
    }

    let (queue, tasks) = mpsc::channel();
    let host = Arc::new(Host(queue));
    for asynchronous in [true, false] {
        let ctx = Context::with_executor(host.clone());
        let owner = ctx.fiber();
        let handle = Arc::new(OnceLock::new());
        let (trace, steps) = mpsc::channel();
        let probe = |name, panics| Probe {
            name,
            panics,
            handle: handle.clone(),
            trace: trace.clone(),
        };
        let capture = probe("callback", callback_panics);
        let result = probe("result", result_panics);
        let callback = move |_: &Context, _: WorkOutcome<Probe>| {
            trace.send(("invoked", false, false)).unwrap();
            drop(capture);
        };
        let work = if asynchronous {
            ctx.spawn_future_typed("async", async move { Ok(result) }, callback)
        } else {
            ctx.run_blocking_typed("blocking", move |_| Ok(result), callback)
        }
        .unwrap();
        assert!(handle.set(work).is_ok());
        let task = tasks.try_recv().unwrap();
        drop(ctx);
        assert!(owner.is_disposed());
        assert!(!handle.get().unwrap().is_finished());

        let completion = catch_unwind(AssertUnwindSafe(task));
        assert!(
            handle.get().unwrap().is_finished(),
            "unfinished work, async = {asynchronous}"
        );
        assert!(
            completion.is_ok(),
            "panic reached the executor, async = {asynchronous}"
        );
        assert_eq!(
            steps.try_iter().collect::<Vec<_>>(),
            [("callback", false, false), ("result", false, false)],
            "discard each value once, before completion and outside unwinding"
        );
    }

    let live = Context::with_executor(host);
    let (send, delivered) = mpsc::channel();
    let next = live
        .spawn_future_typed("next", std::future::ready(Ok(7u32)), move |_, outcome| {
            send.send(outcome).unwrap();
        })
        .unwrap();
    tasks.try_recv().unwrap()();
    assert!(matches!(delivered.try_recv(), Ok(WorkOutcome::Done(7))));
    assert!(next.is_finished());
}

#[test]
fn work_completion_preserves_its_caller_and_open_effect_scope() {
    let root = Context::new();
    let caller = root.isolate("marker");
    caller
        .provide(&["marker"], |c| {
            c.set("marker", Arc::new(7u32))?;
            Ok(())
        })
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let mut seen = None;
    let scope = root
        .effect("collect work completion", |ctx| {
            ctx.with_caller(caller.clone()).run_blocking(
                "complete during setup",
                |_| Ok(Value::Null),
                move |done, _| {
                    done.on("nested", |_, _| Some(json!(true))).unwrap();
                    let marker = done
                        .caller()
                        .and_then(|c| c.get::<u32>("marker"))
                        .map(|v| *v);
                    tx.send(marker).unwrap();
                },
            )?;
            // Keep setup open until the worker has registered the listener.
            seen = rx.recv_timeout(Duration::from_secs(2)).unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(root.bail("nested", &Value::Null), Some(json!(true)));
    scope.dispose();
    assert_eq!((seen, root.bail("nested", &Value::Null)), (Some(7), None));
}

#[test]
fn blocking_work_completes_and_delivers() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<String>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.run_blocking(
                    "adder",
                    |_| Ok(json!(21)),
                    move |_, outcome| {
                        let _ = tx.send(outcome_tag(&outcome).to_owned());
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    let tag = rx.recv_timeout(Duration::from_secs(2)).expect("completion");
    assert_eq!(tag, "done");
    worker.dispose();
}

#[test]
fn completion_callback_can_use_the_framework() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<Value>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.on("work/done", {
                    let tx = tx.clone();
                    move |_, args: &Value| {
                        let _ = tx.send(args.clone());
                        None
                    }
                })?;
                ctx.run_blocking(
                    "announce",
                    |_| Ok(json!("payload")),
                    move |ctx, outcome| {
                        if let WorkOutcome::Done(value) = outcome {
                            ctx.emit("work/done", &json!({ "result": value }));
                        }
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    let event = rx.recv_timeout(Duration::from_secs(2)).expect("event");
    assert_eq!(event, json!({ "result": "payload" }));
    worker.dispose();
}

#[test]
fn unload_joins_in_flight_work_before_rollback() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    let finished = Arc::new(AtomicBool::new(false));
    let finished_worker = finished.clone();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                let entered_tx = entered_tx.clone();
                let release_rx = release_rx.clone();
                let finished_worker = finished_worker.clone();
                ctx.run_blocking(
                    "stubborn",
                    move |_| {
                        let _ = entered_tx.send(());
                        if let Some(rx) = release_rx.lock().unwrap().take() {
                            let _ = rx.recv();
                        }
                        finished_worker.store(true, Ordering::SeqCst);
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = tx.send(outcome_tag(&outcome));
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("worker entered");
    let (done_tx, done_rx) = mpsc::channel::<bool>();
    thread::spawn(move || {
        let _ = done_tx.send(worker.dispose());
    });
    assert!(
        done_rx.recv_timeout(Duration::from_millis(50)).is_err(),
        "dispose must block while the work unit is in flight"
    );
    assert!(!finished.load(Ordering::SeqCst));
    release_tx.send(()).expect("release worker");
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)), Ok(true));
    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("cancelled"));
}

#[test]
fn work_from_a_failing_body_is_drained() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.run_blocking(
                    "doomed",
                    |_| {
                        thread::sleep(Duration::from_millis(40));
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = tx.send(outcome_tag(&outcome));
                    },
                )?;
                // Drain must run before the eager rollback, fiber still alive.
                Err(ComponentError::new("body fails"))
            },
            json!(null),
        )
        .expect("install worker");

    assert_eq!(worker.state(), FiberState::Failed);
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("cancelled"));
}

#[test]
fn explicit_cancel_is_cooperative() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                let handle = ctx.run_blocking(
                    "cooperative",
                    |token| {
                        while !token.is_cancelled() {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Ok(json!(null))
                    },
                    move |_, outcome| {
                        let _ = tx.send(outcome_tag(&outcome));
                    },
                )?;
                handle.cancel();
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("cancelled"));
    worker.dispose();
}

#[test]
fn future_completes_on_the_executor() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<Value>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.spawn_future(
                    "ready",
                    async { Ok(json!("from future")) },
                    move |_, outcome| {
                        if let WorkOutcome::Done(value) = outcome {
                            let _ = tx.send(value);
                        }
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    let value = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("future value");
    assert_eq!(value, json!("from future"));
    worker.dispose();
}

#[test]
fn future_progresses_via_waker() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<Value>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let (waker_tx, waker_rx) = mpsc::channel::<Waker>();
                let polls = Arc::new(AtomicUsize::new(0));
                let polls_for_future = polls.clone();

                let fut = std::future::poll_fn(move |cx: &mut TaskContext<'_>| {
                    let n = polls_for_future.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        let _ = waker_tx.send(cx.waker().clone());
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(json!("woken")))
                    }
                });

                thread::spawn(move || {
                    let waker = waker_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("waker");
                    thread::sleep(Duration::from_millis(30));
                    waker.wake();
                });

                let tx = tx.clone();
                ctx.spawn_future("waker", fut, move |_, outcome| {
                    if let WorkOutcome::Done(value) = outcome {
                        let _ = tx.send(value);
                    }
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    let value = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("woken value");
    assert_eq!(value, json!("woken"));
    worker.dispose();
}

#[test]
fn unload_aborts_a_pending_future() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.spawn_future(
                    "never",
                    std::future::pending::<Result<Value, ComponentError>>(),
                    move |_, outcome| {
                        let _ = tx.send(outcome_tag(&outcome));
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    worker.dispose();
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("cancelled"));
}

#[test]
fn on_done_disposing_its_own_fiber_does_not_deadlock() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.run_blocking(
                    "self-dispose",
                    |_| Ok(json!(null)),
                    move |ctx, _| {
                        let _ = tx.send("in-callback");
                        // The join must skip the unit executing on this
                        // thread instead of waiting for itself.
                        ctx.dispose_all();
                        let _ = tx.send("disposed");
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("in-callback"));
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)), Ok("disposed"));
    assert_eq!(worker.state(), FiberState::Disposed);
}

#[test]
fn double_wake_delivers_exactly_one_completion() {
    use std::sync::atomic::AtomicUsize;

    let ctx = Context::new();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let (waker_tx, waker_rx) = mpsc::channel::<Waker>();
                let polls = Arc::new(AtomicUsize::new(0));
                let polls_for_future = polls.clone();

                let fut = std::future::poll_fn(move |cx: &mut TaskContext<'_>| {
                    let n = polls_for_future.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        let _ = waker_tx.send(cx.waker().clone());
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(json!("ready")))
                    }
                });

                let tx = tx.clone();
                ctx.spawn_future("double-wake", fut, move |_, outcome| {
                    let _ = tx.send(outcome_tag(&outcome));
                })?;

                // The second wake polls a consumed future and must be a no-op.
                thread::spawn(move || {
                    let waker = waker_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("waker");
                    thread::sleep(Duration::from_millis(20));
                    waker.wake_by_ref();
                    waker.wake();
                });
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok("done"));
    // Allow any stray duplicate delivery to surface.
    thread::sleep(Duration::from_millis(100));
    assert!(
        rx.try_recv().is_err(),
        "no duplicate completion after a double wake"
    );
    worker.dispose();
}

struct PanickingDrop;
impl Drop for PanickingDrop {
    fn drop(&mut self) {
        panic!("task drop failed");
    }
}

#[test]
fn abort_before_first_poll_never_runs_the_future() {
    let ctx = Context::new();
    // Hold the default single-threaded executor until the second future has
    // been queued and cancelled. This exercises its real pre-poll abort path.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    ctx.spawn_future(
        "hold executor",
        async move {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(Value::Null)
        },
        |_, _| {},
    )
    .expect("occupy executor");
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let (tx, rx) = mpsc::channel();
    let polls = Arc::new(AtomicUsize::new(0));

    let worker = ctx
        .component(
            {
                let polls_body = polls.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let polls_for_future = polls_body.clone();
                    let tx = tx.clone();
                    let guard = PanickingDrop;
                    let fut = std::future::poll_fn(move |_: &mut TaskContext<'_>| {
                        let _keep_alive = &guard;
                        polls_for_future.fetch_add(1, Ordering::SeqCst);
                        Poll::Pending::<Result<Value, ComponentError>>
                    });
                    let handle = ctx.spawn_future("never-polled", fut, move |_, outcome| {
                        let _ = tx.send((outcome_tag(&outcome), thread::panicking()));
                    })?;
                    handle.cancel();
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install worker");

    release_tx.send(()).unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)),
        Ok(("cancelled", false))
    );
    assert_eq!(
        polls.load(Ordering::SeqCst),
        0,
        "an aborted-before-first-poll future must never run"
    );
    worker.dispose();
}

#[test]
fn spawn_isolates_a_task_that_panics_in_poll_and_drop() {
    if !support::in_panic_subprocess("spawn_isolates_a_task_that_panics_in_poll_and_drop") {
        return;
    }

    let ctx = Context::new();
    let guard = PanickingDrop;
    let task = std::future::poll_fn(move |_| {
        let _keep_alive = &guard;
        panic!("task poll failed");
    });
    let handle = ctx.spawn("broken task", task).unwrap();
    // The default executor runs queued futures on one thread.
    let (send, done) = mpsc::channel();
    ctx.spawn("next task", async move { send.send(()).unwrap() })
        .unwrap();
    done.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(handle.is_finished());
}

#[test]
fn panicking_future_does_not_kill_executor_or_deadlock_unload() {
    let ctx = Context::new();
    let (panic_tx, panic_rx) = mpsc::channel::<Result<String, &'static str>>();
    let (alive_tx, alive_rx) = mpsc::channel::<String>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let panic_tx = panic_tx.clone();
                let bad = std::future::poll_fn(
                    |_: &mut TaskContext<'_>| -> Poll<Result<Value, ComponentError>> {
                        panic!("future boom")
                    },
                );
                ctx.spawn_future("panicking", bad, move |_, outcome| {
                    let msg = match outcome {
                        WorkOutcome::Panicked(message) => Ok(message),
                        other => Err(outcome_tag(&other)),
                    };
                    let _ = panic_tx.send(msg);
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install panicking future worker");

    let reported = panic_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("panicking future must deliver completion instead of killing executor")
        .expect("expected WorkOutcome::Panicked");
    assert!(reported.contains("future boom"), "{reported}");

    let survivor = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let alive_tx = alive_tx.clone();
                ctx.spawn_future(
                    "survivor",
                    async { Ok(json!("alive")) },
                    move |_, outcome| {
                        let msg = match outcome {
                            WorkOutcome::Done(value) => value.to_string(),
                            other => outcome_tag(&other).to_owned(),
                        };
                        let _ = alive_tx.send(msg);
                    },
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install survivor worker");

    assert_eq!(
        alive_rx.recv_timeout(Duration::from_secs(2)),
        Ok(json!("alive").to_string()),
        "executor must keep serving futures after one panicked"
    );

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        survivor.dispose();
        worker.dispose();
        let _ = done_tx.send(());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "disposing fibers after a panicking future must not deadlock"
    );
}

#[test]
fn failed_body_rolls_back_effects_registered_by_completed_work() {
    let ctx = Context::new();
    let disposed = Arc::new(AtomicUsize::new(0));
    let disposed_for_body = disposed.clone();
    let (child_tx, child_rx) = mpsc::channel();

    let handle = ctx
        .provide(&["leaked-svc"], move |ctx| {
            let (tx, rx) = mpsc::channel();
            let disposed = disposed_for_body.clone();
            let child_tx = child_tx.clone();
            ctx.run_blocking(
                "side-effects",
                |_| Ok(json!(null)),
                move |ctx, _| {
                    ctx.set("leaked-svc", Arc::new(json!(true)))
                        .expect("completion publishes the owner's service");
                    // The parent is still loading and waits for this callback.
                    // Installing a child must not wait for parent quiescence.
                    let child = ctx
                        .provide(&["child-svc"], |c| {
                            c.set("child-svc", Arc::new(1u32))?;
                            Ok(())
                        })
                        .expect("completion installs child provider");
                    ctx.quiesce();
                    child_tx.send((child.state(), child)).unwrap();
                    let _ = ctx.on("leaked-evt", |_, _| Some(json!(1)));
                    let disposed = disposed.clone();
                    let _ = ctx.effect("leaked-effect", move |_| {
                        Ok(Some(Box::new(move || {
                            disposed.fetch_add(1, Ordering::SeqCst);
                        }) as Disposer))
                    });
                    let _ = tx.send(());
                },
            )?;
            rx.recv_timeout(Duration::from_secs(2))
                .map_err(|e| ComponentError::new(e.to_string()))?;
            assert!(ctx.has("leaked-svc"));
            Err(ComponentError::new("body fails"))
        })
        .expect("install failing component");

    assert_eq!(handle.state(), FiberState::Failed);
    assert!(handle.error().unwrap().contains("body fails"));
    let (initial, child) = child_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(initial, FiberState::Active);
    assert_eq!(child.state(), FiberState::Disposed);
    assert!(!ctx.has("child-svc"));
    assert!(
        !ctx.has("leaked-svc"),
        "failed fiber must not keep service provided by its work completion"
    );
    assert!(
        ctx.bail("leaked-evt", &json!(null)).is_none(),
        "failed fiber must not keep listener registered by its work completion"
    );
    assert_eq!(
        disposed.load(Ordering::SeqCst),
        1,
        "failed fiber must revert effect registered by its work completion"
    );
}
