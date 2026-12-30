use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_timer::{CancelHandle, SleepOutcome, TimerComponent, TimerContextExt};

fn install_timer() -> (Context, yacordis::FiberHandle) {
    let ctx = Context::new();
    let handle = ctx
        .component(TimerComponent, json!(null))
        .expect("install timer");
    (ctx, handle)
}

/// Poll `check` until it returns true so timing assertions stay robust on slow machines.
fn wait_until(budget: Duration, mut check: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < budget {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    check()
}

#[test]
fn timeout_fires_once() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.set_timeout(Duration::from_millis(30), move || {
                    tx.send("fired").unwrap();
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok("fired"));
    worker.dispose();
    timer_fiber.dispose();
}

#[test]
fn unloading_the_fiber_cancels_pending_timeouts() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                ctx.set_timeout(Duration::from_millis(500), move || {
                    tx.send("must not fire").unwrap();
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    worker.dispose();
    assert!(!wait_until(Duration::from_millis(900), || rx
        .try_recv()
        .is_ok()));
    timer_fiber.dispose();
}

#[test]
fn manual_cancel_works() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel::<&'static str>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                let handle = ctx
                    .set_timeout(Duration::from_millis(400), move || {
                        tx.send("fired").unwrap();
                    })
                    .map_err(ComponentError::new)?;
                handle.cancel();
                assert!(!handle.is_pending());
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    worker.dispose();
    assert!(!wait_until(Duration::from_millis(700), || rx
        .try_recv()
        .is_ok()));
    timer_fiber.dispose();
}

#[test]
fn interval_fires_repeatedly_until_cancelled() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel::<u32>();

    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                let counter_for_callback = Arc::new(std::sync::atomic::AtomicU32::new(0));
                // A deadline-based check races wheel tick drift (Windows timer coalescing);
                // cancelling inside the tick that reaches the count is deterministic.
                let slot: Arc<Mutex<Option<CancelHandle>>> = Arc::default();
                let slot_for_callback = Arc::clone(&slot);
                let handle = ctx
                    .set_interval(Duration::from_millis(20), move || {
                        let n =
                            counter_for_callback.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        tx.send(n).unwrap();
                        if n + 1 >= 3 {
                            if let Some(stopper) = slot_for_callback.lock().unwrap().as_ref() {
                                stopper.cancel();
                            }
                        }
                    })
                    .map_err(ComponentError::new)?;
                *slot.lock().unwrap() = Some(handle);
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");

    let mut ticks = 0;
    while ticks < 3 {
        rx.recv_timeout(Duration::from_secs(2)).expect("tick");
        ticks += 1;
    }
    assert!(!wait_until(Duration::from_millis(300), || rx
        .try_recv()
        .is_ok()));
    worker.dispose();
    timer_fiber.dispose();
}

#[test]
fn sleep_elapses_and_unload_wakes_it_early() {
    let (ctx, timer_fiber) = install_timer();

    let start = Instant::now();
    let outcome = ctx.sleep(Duration::from_millis(40)).expect("sleep");
    assert_eq!(outcome, SleepOutcome::Elapsed);
    assert!(start.elapsed() >= Duration::from_millis(35));

    let (tx, rx) = mpsc::channel::<SleepOutcome>();
    let sleeper = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let ctx = ctx.clone();
                let tx = tx.clone();
                std::thread::spawn(move || {
                    let outcome = ctx.sleep(Duration::from_secs(30)).expect("sleep");
                    tx.send(outcome).expect("report outcome");
                });
                Ok(())
            },
            json!(null),
        )
        .expect("install sleeper");

    std::thread::sleep(Duration::from_millis(80));
    let start = Instant::now();
    sleeper.dispose();
    let outcome = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("sleep woke up");
    assert_eq!(
        outcome,
        SleepOutcome::Cancelled,
        "unload woke the sleeper early"
    );
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "wakeup must be prompt"
    );
    timer_fiber.dispose();
}

#[test]
fn disposing_the_timer_component_shuts_the_wheel_down() {
    let (ctx, timer_fiber) = install_timer();
    assert!(ctx.has(yacordis_timer::TIMER_SERVICE));
    timer_fiber.dispose();
    assert!(!ctx.has(yacordis_timer::TIMER_SERVICE));
    assert!(ctx.set_timeout(Duration::from_millis(1), || {}).is_err());
}

#[test]
fn effect_failure_leaves_nothing_scheduled() {
    let (ctx, timer_fiber) = install_timer();

    // A disposer runs while its own fiber is unloading: the timer service
    // is reachable, but registering an effect there fails. Scheduling must
    // not have happened either, so nothing fires afterwards.
    let (tx, rx) = mpsc::channel::<&'static str>();
    let victim = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let ctx = ctx.clone();
                let tx = tx.clone();
                let ctx_for_disposer = ctx.clone();
                ctx.effect("victim", move |_| {
                    let disposer: Disposer = Box::new(move || {
                        let _ =
                            ctx_for_disposer.set_timeout(Duration::from_millis(50), move || {
                                let _ = tx.send("orphan fired");
                            });
                    });
                    Ok(Some(disposer))
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install victim");

    victim.dispose();
    assert!(!wait_until(Duration::from_millis(400), || rx
        .try_recv()
        .is_ok()));
    timer_fiber.dispose();
}

#[test]
fn unload_waits_for_an_inflight_callback_before_rollback() {
    let (ctx, timer_fiber) = install_timer();

    let started = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let rollback_ran = Arc::new(AtomicBool::new(false));

    let started_for_body = started.clone();
    let started_for_callback = started.clone();
    let finished_for_callback = finished.clone();
    let rollback_for_body = rollback_ran.clone();

    let victim = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                // Registered first: its disposer runs after the timer's
                // during the reverse-order rollback.
                let flag = rollback_for_body.clone();
                ctx.effect("rollback-marker", move |_| {
                    let disposer: Disposer = Box::new(move || {
                        flag.store(true, Ordering::SeqCst);
                    });
                    Ok(Some(disposer))
                })
                .map_err(ComponentError::new)?;
                let started_cb = started_for_callback.clone();
                let finished_cb = finished_for_callback.clone();
                let started_body = started_for_body.clone();
                ctx.set_interval(Duration::from_millis(20), move || {
                    if !started_cb.swap(true, Ordering::SeqCst) {
                        // First tick: stay in flight for a bit.
                        std::thread::sleep(Duration::from_millis(150));
                        finished_cb.store(true, Ordering::SeqCst);
                    }
                    let _ = started_body.load(Ordering::SeqCst);
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install victim");

    // Precondition: the callback is executing right now.
    assert!(
        wait_until(Duration::from_secs(2), || started.load(Ordering::SeqCst)),
        "callback should be in flight"
    );

    let dispose_started = Instant::now();
    victim.dispose();
    let dispose_elapsed = dispose_started.elapsed();

    assert!(
        finished.load(Ordering::SeqCst),
        "dispose must wait for the in-flight callback to return"
    );
    assert!(
        rollback_ran.load(Ordering::SeqCst),
        "rollback ran after the callback finished"
    );
    assert!(
        dispose_elapsed >= Duration::from_millis(100),
        "dispose blocked until the callback finished ({dispose_elapsed:?})"
    );
    timer_fiber.dispose();
}

#[test]
fn a_panicking_callback_neither_kills_the_wheel_nor_wedges_unload() {
    let (ctx, timer_fiber) = install_timer();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();

    let victim = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let entered = entered_tx.clone();
                ctx.set_timeout(Duration::from_millis(10), move || {
                    let _ = entered.send(());
                    panic!("timer callback boom");
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install victim");

    assert_eq!(
        entered_rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "the panicking callback should have run"
    );
    // Let the unwind finish before unloading: the regression was that a
    // panicked callback left both its mutex poisoned and the in-flight
    // flag set.
    std::thread::sleep(Duration::from_millis(50));

    // The wheel thread survived: timers registered afterwards still fire.
    let (tx, rx) = mpsc::channel::<()>();
    ctx.set_timeout(Duration::from_millis(20), move || {
        let _ = tx.send(());
    })
    .expect("schedule after the panic");
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "the wheel thread died with the panicking callback"
    );

    // Unloading the fiber that owned the panic must not hang on a stuck
    // in-flight flag.
    let (done_tx, done_rx) = mpsc::channel::<bool>();
    std::thread::spawn(move || {
        let _ = done_tx.send(victim.dispose());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(5)),
        Ok(true),
        "dispose hung on a panicked callback"
    );
    timer_fiber.dispose();
}

#[test]
fn fired_timeout_is_no_longer_pending_and_leaves_no_batch_residue() {
    let (ctx, timer_fiber) = install_timer();
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let slot_for_body = slot.clone();
    let worker = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot_for_body.lock().unwrap() = Some(ctx.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");
    let worker_ctx = slot.lock().unwrap().clone().expect("worker ctx");

    let (tx, rx) = mpsc::channel();
    let handle = worker_ctx
        .set_timeout(Duration::from_millis(10), move || {
            let _ = tx.send(());
        })
        .expect("set_timeout");
    rx.recv_timeout(Duration::from_secs(2)).expect("fired");
    assert!(
        wait_until(Duration::from_secs(1), || !handle.is_pending()),
        "a fired one-shot timeout must not report pending"
    );

    for _ in 0..20 {
        let (tx, rx) = mpsc::channel();
        worker_ctx
            .set_timeout(Duration::from_millis(5), move || {
                let _ = tx.send(());
            })
            .expect("set_timeout");
        rx.recv_timeout(Duration::from_secs(2)).expect("fired");
    }
    for _ in 0..10 {
        assert_eq!(
            worker_ctx.sleep(Duration::from_millis(5)).expect("sleep"),
            SleepOutcome::Elapsed
        );
    }

    // The fiber retains its body batch plus at most one spent slot until the
    // next `push_effect_batch` lazily prunes it (O(1) across all 31 timers).
    assert!(
        wait_until(Duration::from_secs(1), || {
            yacordis::test_support::fiber_residue(&worker).0 <= 2
        }),
        "fired timeouts and finished sleeps must not accumulate batches: {:?}",
        yacordis::test_support::fiber_residue(&worker)
    );
    drop(worker_ctx);
    worker.dispose();
    timer_fiber.dispose();
}

#[test]
fn zero_period_interval_cancels_and_shuts_down_without_livelock() {
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (ctx, timer_fiber) = install_timer();
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (tick_tx, tick_rx) = mpsc::channel();
        let slot: Arc<Mutex<Option<CancelHandle>>> = Arc::default();
        let worker = ctx
            .component(
                {
                    let ticks = ticks.clone();
                    let slot = slot.clone();
                    move |ctx: &Context, _: &Value| -> ComponentResult {
                        let ticks = ticks.clone();
                        let tick_tx = tick_tx.clone();
                        let slot_cb = slot.clone();
                        let handle = ctx
                            .set_interval(Duration::ZERO, move || {
                                let n = ticks.fetch_add(1, Ordering::SeqCst) + 1;
                                if n >= 3 {
                                    if let Some(stopper) = slot_cb.lock().unwrap().as_ref() {
                                        stopper.cancel();
                                    }
                                    let _ = tick_tx.send(n);
                                }
                            })
                            .map_err(ComponentError::new)?;
                        *slot.lock().unwrap() = Some(handle);
                        Ok(())
                    }
                },
                json!(null),
            )
            .expect("install worker");
        let _ = tick_rx.recv_timeout(Duration::from_secs(2));
        worker.dispose();
        timer_fiber.dispose();
        let _ = done_tx.send(());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "zero-period interval livelocked the timer wheel"
    );
}

#[test]
fn sleep_async_completes_and_cancels_on_fiber_unload() {
    use std::future::Future;
    use std::task::{Context as TaskContext, Poll, Wake, Waker};

    struct ParkWaker(std::thread::Thread);
    impl Wake for ParkWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    fn block_on<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let waker = Waker::from(Arc::new(ParkWaker(std::thread::current())));
        let mut cx = TaskContext::from_waker(&waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(v) => return v,
                Poll::Pending => std::thread::park(),
            }
        }
    }

    let (ctx, timer_fiber) = install_timer();

    // 1. Normal completion returns true.
    assert!(block_on(ctx.sleep_async(Duration::from_millis(20))));

    // 2. Disposing the owning fiber wakes sleep_async immediately with false.
    let (tx, rx) = mpsc::channel::<bool>();
    let sleeper = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let c2 = c.clone();
                let tx = tx.clone();
                c.spawn("sleep-async", async move {
                    let elapsed = c2.sleep_async(Duration::from_secs(30)).await;
                    let _ = tx.send(elapsed);
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install sleeper");

    std::thread::sleep(Duration::from_millis(20));
    let started = Instant::now();
    block_on(sleeper.dispose_async());
    assert!(started.elapsed() < Duration::from_secs(2));
    // Either cancelled via wake (`false`) or dropped before sending.
    if let Ok(elapsed) = rx.try_recv() {
        assert!(!elapsed);
    }

    timer_fiber.dispose();
}

fn block_on_timer<F: std::future::Future>(fut: F) -> F::Output {
    use std::task::{Context as TaskContext, Poll, Wake, Waker};

    struct ParkWaker(std::thread::Thread);
    impl Wake for ParkWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::from(Arc::new(ParkWaker(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending => std::thread::park(),
        }
    }
}

#[test]
fn self_cancelling_interval_and_concurrent_dispose_do_not_deadlock() {
    let (ctx, timer_fiber) = install_timer();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let slot: Arc<Mutex<Option<CancelHandle>>> = Arc::default();
    let fired = Arc::new(AtomicBool::new(false));

    let worker = ctx
        .component(
            {
                let slot = slot.clone();
                let fired = fired.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    let entered_tx = entered_tx.clone();
                    let release_rx = release_rx.clone();
                    let slot_cb = slot.clone();
                    let fired_cb = fired.clone();
                    let handle = ctx
                        .set_interval(Duration::from_millis(10), move || {
                            if !fired_cb.swap(true, Ordering::SeqCst) {
                                let _ = entered_tx.send(());
                                let _ = release_rx.lock().unwrap().recv();
                                if let Some(stopper) = slot_cb.lock().unwrap().as_ref() {
                                    stopper.cancel();
                                }
                            }
                        })
                        .map_err(ComponentError::new)?;
                    *slot.lock().unwrap() = Some(handle);
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install worker");

    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("callback entered");
    let (done_tx, done_rx) = mpsc::channel::<bool>();
    std::thread::spawn(move || {
        let _ = done_tx.send(worker.dispose());
    });
    std::thread::sleep(Duration::from_millis(30));
    let _ = release_tx.send(());
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(3)),
        Ok(true),
        "self-cancelling callback deadlocked against concurrent dispose"
    );
    let handle = slot.lock().unwrap().clone().expect("handle");
    assert!(!handle.is_pending());
    timer_fiber.dispose();
}

#[test]
fn sleep_async_returns_false_when_timer_component_disposes() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel::<bool>();
    let fut = ctx.sleep_async(Duration::from_secs(60));
    let waiter = std::thread::spawn(move || {
        let _ = tx.send(block_on_timer(fut));
    });
    std::thread::sleep(Duration::from_millis(30));
    timer_fiber.dispose();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)),
        Ok(false),
        "sleep_async must wake with false when TimerWheel shuts down"
    );
    waiter.join().expect("waiter joined");
}

#[test]
fn huge_and_zero_durations_do_not_panic_or_poison_wheel() {
    let (ctx, timer_fiber) = install_timer();

    let h1 = ctx
        .set_timeout(Duration::MAX, || {})
        .expect("set_timeout Duration::MAX");
    let h2 = ctx
        .set_interval(Duration::MAX, || {})
        .expect("set_interval Duration::MAX");
    let fut = ctx.sleep_async(Duration::MAX);
    drop(fut);
    h1.cancel();
    h2.cancel();

    let (tx, rx) = mpsc::channel();
    ctx.set_timeout(Duration::ZERO, move || {
        let _ = tx.send(());
    })
    .expect("set_timeout Duration::ZERO");
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok(()));
    assert_eq!(
        ctx.sleep(Duration::ZERO).expect("sleep Duration::ZERO"),
        SleepOutcome::Elapsed
    );
    assert!(block_on_timer(ctx.sleep_async(Duration::ZERO)));

    let (sleep_tx, sleep_rx) = mpsc::channel();
    let sleep_ctx = ctx.clone();
    let sleeper = std::thread::spawn(move || {
        let _ = sleep_tx.send(sleep_ctx.sleep(Duration::MAX));
    });
    std::thread::sleep(Duration::from_millis(20));
    timer_fiber.dispose();
    assert_eq!(
        sleep_rx.recv_timeout(Duration::from_secs(2)),
        Ok(Ok(SleepOutcome::Cancelled))
    );
    sleeper.join().expect("sleeper joined");
}

#[test]
fn sleep_inside_timer_callback_returns_err_instead_of_deadlocking() {
    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel::<Result<SleepOutcome, String>>();
    let cb_ctx = ctx.clone();
    ctx.set_timeout(Duration::from_millis(10), move || {
        let _ = tx.send(cb_ctx.sleep(Duration::from_millis(10)));
    })
    .expect("schedule");
    let res = rx.recv_timeout(Duration::from_secs(2)).expect("result");
    assert!(res.is_err(), "expected Err when sleeping inside callback");
    timer_fiber.dispose();
}

#[test]
fn cancelled_long_timeout_drops_captured_resources_promptly() {
    let (ctx, timer_fiber) = install_timer();
    let token = Arc::new(());
    let weak = Arc::downgrade(&token);
    let handle = ctx
        .set_timeout(Duration::from_secs(3600), move || {
            let _keep = token;
        })
        .expect("schedule");
    assert!(weak.upgrade().is_some());
    handle.cancel();
    assert!(
        weak.upgrade().is_none(),
        "cancelling a timer must immediately release captured resources"
    );
    timer_fiber.dispose();
}

#[test]
fn panicking_interval_and_dropping_callback_do_not_kill_wheel() {
    struct PanicOnDrop(Arc<AtomicBool>);
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            if self.0.swap(true, Ordering::SeqCst) {
                panic!("drop boom");
            }
        }
    }

    let (ctx, timer_fiber) = install_timer();
    let (tx, rx) = mpsc::channel();
    let worker = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                let tx = tx.clone();
                c.set_interval(Duration::from_millis(10), move || {
                    let _ = tx.send(());
                    panic!("interval boom");
                })
                .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");
    rx.recv_timeout(Duration::from_secs(2)).expect("first tick");
    assert!(!wait_until(Duration::from_millis(120), || rx
        .try_recv()
        .is_ok()));
    worker.dispose();

    let armed = Arc::new(AtomicBool::new(true));
    let guard = PanicOnDrop(armed);
    let (done_tx, done_rx) = mpsc::channel();
    ctx.set_timeout(Duration::from_millis(10), move || {
        let _ = &guard;
        let _ = done_tx.send(());
    })
    .expect("schedule panic-on-drop");
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)), Ok(()));

    let (ok_tx, ok_rx) = mpsc::channel();
    ctx.set_timeout(Duration::from_millis(10), move || {
        let _ = ok_tx.send(());
    })
    .expect("schedule after panic-on-drop");
    assert_eq!(ok_rx.recv_timeout(Duration::from_secs(2)), Ok(()));
    timer_fiber.dispose();
}

#[test]
fn dropping_context_without_disposing_timer_component_reclaims_wheel() {
    let ctx = Context::new();
    let wheel = {
        ctx.component(TimerComponent, json!(null))
            .expect("install timer");
        Arc::downgrade(&ctx.timer_wheel().expect("wheel"))
    };
    assert!(wheel.upgrade().is_some());
    drop(ctx);
    assert!(
        wheel.upgrade().is_none(),
        "TimerWheel must not hold a strong self-cycle through its background thread"
    );
}

#[test]
fn early_dropped_sleep_async_leaves_no_effect_residue_and_missing_service_returns_false() {
    let bare = Context::new();
    assert!(!block_on_timer(bare.sleep_async(Duration::from_millis(10))));

    let (ctx, timer_fiber) = install_timer();
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let slot_body = slot.clone();
    let worker = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                *slot_body.lock().unwrap() = Some(c.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");
    let worker_ctx = slot.lock().unwrap().clone().expect("worker ctx");
    for _ in 0..20 {
        let fut = worker_ctx.sleep_async(Duration::from_secs(60));
        drop(fut);
    }
    assert!(
        yacordis::test_support::fiber_residue(&worker).0 <= 2,
        "dropped sleep_async futures leaked effect batches: {:?}",
        yacordis::test_support::fiber_residue(&worker)
    );
    drop(worker_ctx);
    worker.dispose();
    timer_fiber.dispose();
}
