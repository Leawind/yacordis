//! Scope-released timers for cordis (`std:timer`).
//!
//! Install [`TimerComponent`] once; every context that resolves the `timer`
//! service can then create timers that are **effects of the calling
//! fiber**: unloading the fiber cancels them automatically.
//!
//! ```no_run
//! use yacordis::{Context, Disposer, Component, ComponentError, ComponentResult};
//! use yacordis_timer::{TimerContextExt, TimerComponent};
//! use serde_json::json;
//!
//! let ctx = Context::new();
//! ctx.component(TimerComponent, json!(null)).unwrap();
//!
//! struct Worker;
//! impl Component for Worker {
//!     fn name(&self) -> Option<&str> { Some("worker") }
//!     fn apply(&self, ctx: &Context, _: &serde_json::Value) -> yacordis::ComponentResult {
//!         // Cancelled automatically when this fiber unloads.
//!         ctx.set_timeout(
//!             std::time::Duration::from_millis(100),
//!             || println!("late"),
//!         ).map_err(yacordis::ComponentError::new)?;
//!         Ok(())
//!     }
//! }
//! # let _ = ctx.component(Worker, json!(null)).unwrap();
//! ```
//!
//! The wheel runs on one background thread created at install time and
//! shut down when the `TimerComponent` fiber is disposed or the last
//! [`TimerWheel`] handle is dropped.

#![deny(missing_docs)]

use std::any::TypeId;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::{Duration, Instant};

use serde_json::Value;
use yacordis::{
    BoxFuture, Component, ComponentError, ComponentIdentity, ComponentResult, Context, Disposer,
};

/// The name under which [`TimerComponent`] provides [`TimerWheel`].
pub const TIMER_SERVICE: &str = "timer";

/// Cap single `wait_timeout` sleeps so OS condition variables never overflow
/// on far-future deadlines.
const MAX_WAIT_SLICE: Duration = Duration::from_secs(3600);

impl yacordis::ServiceSpec for TimerWheel {
    const NAME: &'static str = TIMER_SERVICE;
    type Value = TimerWheel;
}

static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);

/// Extract the message from a caught panic payload.
fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

/// Compute a deadline without panicking on `Instant` overflow for huge delays.
fn safe_deadline(now: Instant, delay: Duration) -> Instant {
    if let Some(deadline) = now.checked_add(delay) {
        return deadline;
    }
    for secs in [1u64 << 35, 1u64 << 30, 1u64 << 25] {
        if let Some(deadline) = now.checked_add(Duration::from_secs(secs)) {
            return deadline;
        }
    }
    now
}

fn drop_callback_guarded(callback: Option<Box<dyn FnMut() + Send>>) {
    if let Some(cb) = callback {
        let _ = catch_unwind(AssertUnwindSafe(move || drop(cb)));
    }
}

thread_local! {
    /// Id of the timer callback executing on this thread, if any. A drain
    /// targeting the task running on the calling thread must skip waiting
    /// (an unload triggered from inside a callback would wait for itself).
    static TIMER_CURRENT: Cell<Option<u64>> = const { Cell::new(None) };
}

struct SleepWaiter {
    done: Option<bool>,
    waker: Option<Waker>,
}

impl SleepWaiter {
    fn take_completion_waker(&mut self, elapsed: bool) -> Option<Waker> {
        if self.done.is_none() {
            self.done = Some(elapsed);
            self.waker.take()
        } else {
            None
        }
    }
}

fn complete_sleep_waiter(waiter: &Mutex<SleepWaiter>, elapsed: bool) {
    let waker = waiter.lock().unwrap().take_completion_waker(elapsed);
    // Wake outside the waiter lock so a re-entrant poll never deadlocks.
    if let Some(waker) = waker {
        waker.wake();
    }
}

type QueueKey = (Instant, u64);

struct Registration {
    wheel: Weak<TimerWheelInner>,
    key: QueueKey,
}

struct Task {
    id: u64,
    cancelled: AtomicBool,
    finished: AtomicBool,
    registration: Mutex<Option<Registration>>,
    callback: Mutex<Option<Box<dyn FnMut() + Send>>>,
    interval: Option<Duration>,
    done: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    sleep_waiter: Mutex<Option<Arc<Mutex<SleepWaiter>>>>,
    /// Scope effect handle, retired when the task finishes or is cancelled
    /// so long-lived fibers do not accumulate spent batches.
    effect: Mutex<Option<yacordis::EffectHandle>>,
    /// Whether the callback is executing on the wheel thread right now.
    /// Unload waits for it to return before rolling back
    /// (drain-before-rollback), so component code never runs
    /// concurrently with disposers.
    inflight: Mutex<bool>,
    inflight_signal: Condvar,
}

impl Task {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        // Enqueue holds the wheel lock before the registration lock. Release
        // the latter before removing the entry or running any user code.
        let registration = self.registration.lock().unwrap().take();
        if let Some(registration) = registration {
            if let Some(wheel) = registration.wheel.upgrade() {
                wheel.remove(registration.key);
            }
        }
        let sender = self.done.lock().unwrap().take();
        let waiter = self.sleep_waiter.lock().unwrap().take();
        // The driver takes the callback out of the slot before invoking it.
        // A callback already back in the slot belongs to the next tick.
        let callback = self.callback.lock().unwrap().take();
        drop(sender);
        if let Some(waiter) = waiter {
            complete_sleep_waiter(&waiter, false);
        }
        drop_callback_guarded(callback);
    }

    fn cancel_and_retire(&self) {
        self.cancel();
        // A concurrent disposer may already be waiting for this callback.
        // Let the driver retire the effect after it drops the in-flight guard.
        if !self.is_inflight() {
            self.retire_effect();
        }
    }

    fn retire_effect(&self) {
        let effect = self.effect.lock().unwrap().take();
        if let Some(effect) = effect {
            effect.dispose();
        }
    }

    fn is_inflight(&self) -> bool {
        *self.inflight.lock().unwrap()
    }

    /// Wait until this task's callback is no longer executing. Skipped
    /// when the callback runs on the calling thread itself.
    fn drain(&self) {
        if TIMER_CURRENT.with(|cell| cell.get()) == Some(self.id) {
            return;
        }
        let mut inflight = self.inflight.lock().unwrap();
        while *inflight {
            inflight = self.inflight_signal.wait(inflight).unwrap();
        }
    }
}

struct InflightGuard<'a> {
    task: &'a Task,
    prev_current: Option<u64>,
}

impl<'a> InflightGuard<'a> {
    fn enter(task: &'a Task) -> Self {
        let prev_current = TIMER_CURRENT.with(|cell| cell.replace(Some(task.id)));
        *task.inflight.lock().unwrap() = true;
        Self { task, prev_current }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        *self.task.inflight.lock().unwrap() = false;
        self.task.inflight_signal.notify_all();
        TIMER_CURRENT.with(|cell| cell.set(self.prev_current));
    }
}

struct WheelState {
    // The sequence preserves FIFO order for equal deadlines and gives each
    // arm of an interval a distinct key for O(log n) cancellation.
    queue: BTreeMap<QueueKey, Arc<Task>>,
    seq: u64,
    shutdown: bool,
}

impl WheelState {
    fn first_key(&self) -> Option<QueueKey> {
        self.queue.first_key_value().map(|(&key, _)| key)
    }
}

struct TimerWheelInner {
    state: Mutex<WheelState>,
    signal: Condvar,
    shutdown: AtomicBool,
}

impl TimerWheelInner {
    fn enqueue(self: &Arc<Self>, delay: Duration, task: &Arc<Task>) -> bool {
        let mut state = self.state.lock().unwrap();
        let mut registration = task.registration.lock().unwrap();
        // A cancellation racing initial scheduling or an interval re-arm
        // either wins this check or takes the key published below.
        if state.shutdown || task.cancelled.load(Ordering::SeqCst) {
            return false;
        }
        let key = (safe_deadline(Instant::now(), delay), state.seq);
        state.seq = state.seq.wrapping_add(1);
        *registration = Some(Registration {
            wheel: Arc::downgrade(self),
            key,
        });
        state.queue.insert(key, task.clone());
        if state.first_key() == Some(key) {
            self.signal.notify_one();
        }
        true
    }

    fn remove(&self, key: QueueKey) {
        // Shutdown takes the entire queue before cancelling its contents.
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        let mut state = self.state.lock().unwrap();
        let first = state.first_key() == Some(key);
        state.queue.remove(&key);
        if first {
            self.signal.notify_one();
        }
    }

    fn drive(self: &Arc<Self>) {
        let mut due: Vec<Arc<Task>> = Vec::new();
        loop {
            {
                let mut state = self.state.lock().unwrap();
                loop {
                    if state.shutdown {
                        return;
                    }
                    match state.first_key() {
                        None => {
                            state = self.signal.wait(state).unwrap();
                        }
                        Some((deadline, _)) => {
                            let now = Instant::now();
                            if deadline <= now {
                                break;
                            }
                            let wait_dur =
                                deadline.saturating_duration_since(now).min(MAX_WAIT_SLICE);
                            let (guard, _wait_result) =
                                self.signal.wait_timeout(state, wait_dur).unwrap();
                            state = guard;
                        }
                    }
                }
                let now = Instant::now();
                while let Some(entry) = state.queue.first_entry() {
                    if entry.key().0 > now {
                        break;
                    }
                    let task = entry.remove();
                    task.registration.lock().unwrap().take();
                    if !task.cancelled.load(Ordering::SeqCst) {
                        due.push(task);
                    }
                }
            }
            // User code runs outside the lock, accounted as in flight so
            // unload can drain it before rolling back.
            for task in due.drain(..) {
                if self.shutdown.load(Ordering::Acquire) {
                    task.cancel();
                    task.retire_effect();
                    continue;
                }
                if task.cancelled.load(Ordering::SeqCst) {
                    continue;
                }
                let (callback_to_drop, done_sender, sleep_waiter) = {
                    let _guard = InflightGuard::enter(&task);
                    // User code runs with no framework lock held: a callback
                    // that panics must not poison the callback slot, and a
                    // callback that unloads its own fiber must not deadlock
                    // against `drain`. Panics are contained here — an escaped
                    // one would kill the wheel thread and silence every timer.
                    let mut callback = task.callback.lock().unwrap().take();
                    if let Some(cb) = callback.as_mut() {
                        let caught = catch_unwind(AssertUnwindSafe(&mut *cb));
                        if let Err(payload) = caught {
                            task.cancelled.store(true, Ordering::SeqCst);
                            eprintln!(
                                "[yacordis-timer] timer callback panicked: {}",
                                panic_message(&payload)
                            );
                        }
                    }
                    let mut done_sender = None;
                    let mut sleep_waiter = None;
                    if let Some(period) = task.interval {
                        if !task.cancelled.load(Ordering::SeqCst) {
                            *task.callback.lock().unwrap() = callback.take();
                            if !self.enqueue(period, &task) {
                                task.cancelled.store(true, Ordering::SeqCst);
                                callback = task.callback.lock().unwrap().take();
                            }
                        }
                    } else {
                        task.finished.store(true, Ordering::SeqCst);
                        done_sender = task.done.lock().unwrap().take();
                        sleep_waiter = task.sleep_waiter.lock().unwrap().take();
                    }
                    (callback, done_sender, sleep_waiter)
                };
                drop_callback_guarded(callback_to_drop);
                if let Some(sender) = done_sender {
                    let _ = sender.send(());
                }
                if let Some(waiter) = sleep_waiter {
                    complete_sleep_waiter(&waiter, true);
                }
                // A concurrent cancel may have removed the next tick while
                // the guard was still active and left retirement to us.
                if task.interval.is_none() || task.cancelled.load(Ordering::SeqCst) {
                    task.retire_effect();
                }
            }
        }
    }

    fn signal_shutdown(&self) -> BTreeMap<QueueKey, Arc<Task>> {
        self.shutdown.store(true, Ordering::Release);
        let mut state = self.state.lock().unwrap();
        state.shutdown = true;
        self.signal.notify_all();
        std::mem::take(&mut state.queue)
    }
}

/// The timer wheel: one background thread drives every registered timer.
///
/// Dropping the last handle signals shutdown and joins the background thread
/// automatically (unless dropped from inside a timer callback on that thread).
pub struct TimerWheel {
    inner: Arc<TimerWheelInner>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl TimerWheel {
    fn new() -> Arc<Self> {
        let inner = Arc::new(TimerWheelInner {
            state: Mutex::new(WheelState {
                queue: BTreeMap::new(),
                seq: 0,
                shutdown: false,
            }),
            signal: Condvar::new(),
            shutdown: AtomicBool::new(false),
        });
        let thread_inner = inner.clone();
        let handle = std::thread::Builder::new()
            .name("yacordis-timer".into())
            .spawn(move || thread_inner.drive())
            .expect("yacordis-timer: spawn wheel thread");
        Arc::new(Self {
            inner,
            thread: Mutex::new(Some(handle)),
        })
    }

    fn schedule(&self, delay: Duration, task: &Arc<Task>) {
        if !self.inner.enqueue(delay, task) {
            task.cancel();
            task.retire_effect();
        }
    }

    fn shutdown(&self) {
        let cancelled = self.inner.signal_shutdown();
        for task in cancelled.into_values() {
            task.cancel_and_retire();
        }
        let handle = self.thread.lock().unwrap().take();
        if let Some(handle) = handle {
            if std::thread::current().id() != handle.thread().id() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for TimerWheel {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Handle that cancels a timer before it fires (idempotent).
#[derive(Clone)]
pub struct CancelHandle {
    task: Arc<Task>,
}

impl CancelHandle {
    /// Cancel the timer. Already-fired or cancelled timers ignore this.
    pub fn cancel(&self) {
        self.task.cancel_and_retire();
    }

    /// Whether the timer has not fired and was not cancelled.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        !self.task.cancelled.load(Ordering::SeqCst) && !self.task.finished.load(Ordering::SeqCst)
    }
}

/// Why a [`TimerContextExt::sleep`] returned early.
#[derive(Debug, PartialEq, Eq)]
pub enum SleepOutcome {
    /// The delay elapsed fully.
    Elapsed,
    /// The sleep was cancelled (fiber unload or explicit cancel).
    Cancelled,
}

/// Timer helpers for any context that can resolve the `timer` service.
pub trait TimerContextExt {
    /// The timer wheel, when [`TimerComponent`] is installed and active.
    fn timer_wheel(&self) -> Option<Arc<TimerWheel>>;

    /// Run `callback` once after `delay`; cancelled when the current
    /// fiber unloads. Unloading waits for an in-flight callback to
    /// return before rolling back, so the callback must not block
    /// indefinitely. Returns a manual cancel handle.
    fn set_timeout<F: FnOnce() + Send + 'static>(
        &self,
        delay: Duration,
        callback: F,
    ) -> Result<CancelHandle, String>;

    /// Run `callback` every `period` until cancelled or the current
    /// fiber unloads. Unloading waits for an in-flight callback to
    /// return before rolling back, so the callback must not block
    /// indefinitely.
    fn set_interval<F: Fn() + Send + Sync + 'static>(
        &self,
        period: Duration,
        callback: F,
    ) -> Result<CancelHandle, String>;

    /// Block the current thread for `delay`; returns early with
    /// [`SleepOutcome::Cancelled`] when the current fiber unloads.
    ///
    /// This blocks the *calling* thread — call it from worker threads,
    /// not from a component body on the install path or inside a timer
    /// callback. The sleep is an effect of the context's fiber, so it also
    /// wakes (as [`SleepOutcome::Cancelled`]) when that fiber is disposed.
    fn sleep(&self, delay: Duration) -> Result<SleepOutcome, String>;

    /// Non-blocking async sleep scoped to the current fiber.
    ///
    /// Resolves to `true` when `delay` elapses, or `false` if the timer
    /// service is unavailable, the wheel shuts down, or the owning fiber
    /// unloads before `delay` elapses.
    fn sleep_async(&self, delay: Duration) -> BoxFuture<'static, bool>;
}

struct AsyncSleepFuture {
    waiter: Arc<Mutex<SleepWaiter>>,
    task: Arc<Task>,
    effect: Option<yacordis::EffectHandle>,
}

impl Future for AsyncSleepFuture {
    type Output = bool;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<bool> {
        let mut waiter = self.waiter.lock().unwrap();
        if let Some(elapsed) = waiter.done {
            waiter.waker = None;
            drop(waiter);
            if let Some(effect) = self.effect.take() {
                effect.dispose();
            }
            return Poll::Ready(elapsed);
        }
        if self.task.cancelled.load(Ordering::SeqCst) {
            waiter.done = Some(false);
            waiter.waker = None;
            drop(waiter);
            if let Some(effect) = self.effect.take() {
                effect.dispose();
            }
            return Poll::Ready(false);
        }
        waiter.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for AsyncSleepFuture {
    fn drop(&mut self) {
        self.waiter.lock().unwrap().waker = None;
        self.task.cancel();
        if let Some(effect) = self.effect.take() {
            effect.dispose();
        }
    }
}

impl TimerWheel {
    /// Non-blocking async sleep scoped to `ctx`'s fiber.
    ///
    /// Resolves to `true` when `delay` elapses, or `false` if the owning
    /// fiber unloads or the wheel shuts down before `delay` elapses.
    pub fn sleep_async(&self, ctx: &Context, delay: Duration) -> BoxFuture<'static, bool> {
        let waiter = Arc::new(Mutex::new(SleepWaiter {
            done: None,
            waker: None,
        }));
        let cb_waiter = Arc::clone(&waiter);
        let task = Arc::new(Task {
            id: NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed),
            cancelled: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            registration: Mutex::new(None),
            callback: Mutex::new(Some(Box::new(move || {
                complete_sleep_waiter(&cb_waiter, true);
            }))),
            interval: None,
            done: Mutex::new(None),
            sleep_waiter: Mutex::new(Some(Arc::clone(&waiter))),
            effect: Mutex::new(None),
            inflight: Mutex::new(false),
            inflight_signal: Condvar::new(),
        });
        let cancel_waiter = Arc::clone(&waiter);
        let effect_task = Arc::clone(&task);
        let handle = match ctx.effect("timer/sleep_async", move |_| {
            let disposer: Disposer = Box::new(move || {
                effect_task.cancel();
                complete_sleep_waiter(&cancel_waiter, false);
                let _ = effect_task.effect.lock().unwrap().take();
            });
            Ok(Some(disposer))
        }) {
            Ok(handle) => handle,
            Err(_) => return Box::pin(async { false }),
        };
        *task.effect.lock().unwrap() = Some(handle.clone());
        self.schedule(delay, &task);
        if task.cancelled.load(Ordering::SeqCst) {
            complete_sleep_waiter(&waiter, false);
            task.retire_effect();
        }
        Box::pin(AsyncSleepFuture {
            waiter,
            task,
            effect: Some(handle),
        })
    }
}

impl TimerContextExt for Context {
    fn timer_wheel(&self) -> Option<Arc<TimerWheel>> {
        self.get::<TimerWheel>(TIMER_SERVICE)
    }

    fn set_timeout<F: FnOnce() + Send + 'static>(
        &self,
        delay: Duration,
        callback: F,
    ) -> Result<CancelHandle, String> {
        let Some(wheel) = self.timer_wheel() else {
            return Err("yacordis-timer: timer service not available".into());
        };
        let mut callback = Some(callback);
        let task = Arc::new(Task {
            id: NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed),
            cancelled: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            registration: Mutex::new(None),
            callback: Mutex::new(Some(Box::new(move || {
                if let Some(callback) = callback.take() {
                    callback();
                }
            }))),
            interval: None,
            done: Mutex::new(None),
            sleep_waiter: Mutex::new(None),
            effect: Mutex::new(None),
            inflight: Mutex::new(false),
            inflight_signal: Condvar::new(),
        });
        // The effect comes first: a failing registration (the fiber going
        // away) leaves nothing scheduled. The disposer cancels pending
        // firings and waits for an in-flight callback to return before the
        // rollback continues — no component code runs concurrently with
        // disposers.
        let effect_task = task.clone();
        let handle = self
            .effect("timer/timeout", move |_| {
                let disposer: Disposer = Box::new(move || {
                    effect_task.cancel();
                    effect_task.drain();
                    let _ = effect_task.effect.lock().unwrap().take();
                });
                Ok(Some(disposer))
            })
            .map_err(|e| e.to_string())?;
        *task.effect.lock().unwrap() = Some(handle);
        wheel.schedule(delay, &task);
        if (task.cancelled.load(Ordering::SeqCst) || task.finished.load(Ordering::SeqCst))
            && TIMER_CURRENT.with(|cell| cell.get()) != Some(task.id)
            && !task.is_inflight()
        {
            task.retire_effect();
        }
        Ok(CancelHandle { task })
    }

    fn set_interval<F: Fn() + Send + Sync + 'static>(
        &self,
        period: Duration,
        callback: F,
    ) -> Result<CancelHandle, String> {
        let Some(wheel) = self.timer_wheel() else {
            return Err("yacordis-timer: timer service not available".into());
        };
        let task = Arc::new(Task {
            id: NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed),
            cancelled: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            registration: Mutex::new(None),
            callback: Mutex::new(Some(Box::new(callback))),
            interval: Some(period),
            done: Mutex::new(None),
            sleep_waiter: Mutex::new(None),
            effect: Mutex::new(None),
            inflight: Mutex::new(false),
            inflight_signal: Condvar::new(),
        });
        // Same discipline as `set_timeout`: effect first, schedule after.
        let effect_task = task.clone();
        let handle = self
            .effect("timer/interval", move |_| {
                let disposer: Disposer = Box::new(move || {
                    effect_task.cancel();
                    effect_task.drain();
                    let _ = effect_task.effect.lock().unwrap().take();
                });
                Ok(Some(disposer))
            })
            .map_err(|e| e.to_string())?;
        *task.effect.lock().unwrap() = Some(handle);
        wheel.schedule(period, &task);
        if (task.cancelled.load(Ordering::SeqCst) || task.finished.load(Ordering::SeqCst))
            && TIMER_CURRENT.with(|cell| cell.get()) != Some(task.id)
            && !task.is_inflight()
        {
            task.retire_effect();
        }
        Ok(CancelHandle { task })
    }

    fn sleep(&self, delay: Duration) -> Result<SleepOutcome, String> {
        if TIMER_CURRENT.with(|cell| cell.get().is_some()) {
            return Err(
                "yacordis-timer: cannot call blocking sleep() inside a timer callback".into(),
            );
        }
        let Some(wheel) = self.timer_wheel() else {
            return Err("yacordis-timer: timer service not available".into());
        };
        let (sender, receiver) = std::sync::mpsc::channel::<()>();
        let task = Arc::new(Task {
            id: NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed),
            cancelled: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            registration: Mutex::new(None),
            callback: Mutex::new(None),
            interval: None,
            done: Mutex::new(Some(sender)),
            sleep_waiter: Mutex::new(None),
            effect: Mutex::new(None),
            inflight: Mutex::new(false),
            inflight_signal: Condvar::new(),
        });
        // Tie the sleep to this fiber as an effect: unloading the fiber
        // cancels the task, dropping the sender, which wakes the blocked
        // thread with [`SleepOutcome::Cancelled`]. Same discipline as the
        // other two forms: effect first, schedule after, so a failing
        // registration leaves nothing pending on the wheel.
        let effect_task = task.clone();
        let handle = self
            .effect("timer/sleep", move |_| {
                let effect_task = effect_task.clone();
                let disposer: Disposer = Box::new(move || effect_task.cancel());
                Ok(Some(disposer))
            })
            .map_err(|e| e.to_string())?;
        wheel.schedule(delay, &task);
        let outcome = receiver
            .recv()
            .map(|_| SleepOutcome::Elapsed)
            .unwrap_or(SleepOutcome::Cancelled);
        handle.dispose();
        Ok(outcome)
    }

    fn sleep_async(&self, delay: Duration) -> BoxFuture<'static, bool> {
        let Some(wheel) = self.timer_wheel() else {
            return Box::pin(async { false });
        };
        wheel.sleep_async(self, delay)
    }
}

/// Installs the timer wheel and provides it as the `timer` service.
pub struct TimerComponent;

impl Component for TimerComponent {
    fn name(&self) -> Option<&str> {
        Some("timer")
    }

    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Type(TypeId::of::<Self>())
    }

    fn provides(&self) -> Vec<String> {
        vec![TIMER_SERVICE.to_owned()]
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        let wheel = TimerWheel::new();
        ctx.set(TIMER_SERVICE, wheel.clone())
            .map_err(ComponentError::new)?;
        // Shut the wheel thread down when this fiber unloads.
        ctx.effect("timer/wheel", move |_| {
            let disposer: Disposer = Box::new(move || wheel.shutdown());
            Ok(Some(disposer))
        })
        .map_err(ComponentError::new)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COUNT: usize = 256;

    fn wheel_with_earlier_timer() -> (Context, Arc<TimerWheel>, CancelHandle) {
        let ctx = Context::new();
        ctx.component(TimerComponent, Value::Null).unwrap();
        let wheel = ctx.timer_wheel().unwrap();
        // The driver cannot reclaim later entries by popping the queue head.
        let earlier = ctx.set_timeout(Duration::from_secs(3600), || {}).unwrap();
        (ctx, wheel, earlier)
    }

    fn queued(wheel: &TimerWheel) -> usize {
        wheel.inner.state.lock().unwrap().queue.len()
    }

    #[test]
    fn cancelling_later_timeouts_releases_the_queued_tasks() {
        let (ctx, wheel, earlier) = wheel_with_earlier_timer();
        let mut tasks = Vec::new();
        for _ in 0..COUNT {
            let handle = ctx.set_timeout(Duration::MAX, || {}).unwrap();
            tasks.push(Arc::downgrade(&handle.task));
            handle.cancel();
            handle.cancel();
        }
        assert_eq!(queued(&wheel), 1);
        assert!(tasks.iter().all(|task| task.upgrade().is_none()));
        assert!(earlier.is_pending());
        earlier.cancel();
        assert_eq!(queued(&wheel), 0);
    }

    #[test]
    fn dropping_later_sleeps_removes_their_deadlines() {
        let (ctx, wheel, earlier) = wheel_with_earlier_timer();
        let sleeps: Vec<_> = (0..COUNT).map(|_| ctx.sleep_async(Duration::MAX)).collect();
        assert_eq!(queued(&wheel), COUNT + 1);
        drop(sleeps);
        assert_eq!(queued(&wheel), 1);
        assert!(earlier.is_pending());
    }

    #[test]
    fn cancelling_a_running_interval_retires_it_after_the_tick() {
        use std::sync::mpsc;

        let (ctx, wheel, earlier) = wheel_with_earlier_timer();
        let (entered, tick) = mpsc::channel();
        let (resume, released) = mpsc::channel();
        let released = Mutex::new(released);
        let interval = ctx
            .set_interval(Duration::ZERO, move || {
                entered.send(()).unwrap();
                let _ = released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5));
            })
            .unwrap();
        tick.recv_timeout(Duration::from_secs(2)).unwrap();
        resume.send(()).unwrap();
        tick.recv_timeout(Duration::from_secs(2)).unwrap();
        let task = Arc::downgrade(&interval.task);
        interval.cancel();
        drop(interval);

        // This marker runs on the same driver after the second tick exits.
        let (finished, marker) = mpsc::channel();
        ctx.set_timeout(Duration::ZERO, move || finished.send(()).unwrap())
            .unwrap();
        resume.send(()).unwrap();
        marker.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(task.upgrade().is_none());
        assert_eq!(queued(&wheel), 1);
        assert!(earlier.is_pending());
    }

    #[test]
    fn wheel_shutdown_releases_tasks_owned_by_a_surviving_scope() {
        let ctx = Context::new();
        let timer = ctx.component(TimerComponent, Value::Null).unwrap();
        let handle = ctx.set_interval(Duration::MAX, || {}).unwrap();
        let task = Arc::downgrade(&handle.task);
        drop(handle);
        assert!(timer.dispose());
        assert!(!ctx.has(TIMER_SERVICE));
        assert!(task.upgrade().is_none());
    }

    #[test]
    fn disposing_a_scope_removes_its_timers_even_with_live_sleep_futures() {
        let (ctx, wheel, earlier) = wheel_with_earlier_timer();
        let mut sleeps = Vec::new();
        let scope = ctx
            .effect("timers", |scope| {
                for _ in 0..COUNT {
                    scope.set_timeout(Duration::MAX, || {})?;
                    scope.set_interval(Duration::MAX, || {})?;
                    sleeps.push(scope.sleep_async(Duration::MAX));
                }
                Ok(yacordis::EffectOutcome::None)
            })
            .unwrap();
        assert_eq!(queued(&wheel), COUNT * 3 + 1);
        scope.dispose();
        assert_eq!(queued(&wheel), 1);
        assert!(earlier.is_pending());
        let mut cx = TaskContext::from_waker(Waker::noop());
        for mut sleep in sleeps {
            assert_eq!(sleep.as_mut().poll(&mut cx), Poll::Ready(false));
        }
    }
}
