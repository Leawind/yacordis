//! Framework-mediated concurrency (I1, single scheduling domain: async as
//! plumbing, never a second scheduling domain).
//!
//! Two work-unit forms, both fully owned by the framework:
//!
//! - [`Context::run_blocking`] / [`Context::run_blocking_typed`]: `work` runs
//!   on the [`WorkExecutor`]'s blocking pool (by default an elastic cached
//!   thread pool). It receives no `Context` — mid-flight framework mutation
//!   would race rollback — only a cooperative [`CancellationToken`].
//! - [`Context::spawn_future`] / [`Context::spawn_future_typed`]: the future
//!   is polled on the [`WorkExecutor`]'s async executor (by default a lazy
//!   per-`Core` single-threaded executor with an O(1) cancellation queue);
//!   abort takes effect at the next await point.
//!
//! Completion is delivered by invoking `on_done(&Context, outcome)` on the
//! thread that finished the work. That call is framework-initiated, so it may
//! use the full context API (emit, provide, install...) — the same reentrancy
//! contract as FFI callbacks. If the fiber is already gone, completion is
//! dropped.
//!
//! Lifecycle integration is the drain-before-rollback protocol: every work
//! unit is registered both as an effect of its fiber (scope lifetime) and in
//! the fiber's work list. `unload` (and failed-body rollback) first cancels
//! and joins every in-flight unit, then disposes effects — no component code
//! runs concurrently with rollback. `join` skips the unit executing on the
//! current thread, so an `on_done` that disposes its own fiber cannot
//! self-deadlock.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use serde_json::Value;

use crate::async_rt::{AsyncSignal, MaybeAsync, catch_future_panic};
use crate::context::{Context, WeakContext};
use crate::effect::{EffectHandle, attach_effect_ctx};
use crate::error::{ComponentError, CordisError};
use crate::fiber::Fiber;

/// A work-completion callback: invoked by the framework with the
/// outcome once the unit finished (or was cancelled).
pub type CompletionCallback<T = Value> = Box<dyn FnOnce(&Context, WorkOutcome<T>) + Send>;
/// The blocking work itself: pure computation against a cancel token.
pub type WorkClosure<T = Value> =
    Box<dyn FnOnce(&CancellationToken) -> Result<T, ComponentError> + Send>;

/// Pluggable execution backend for [`Context::run_blocking`] and
/// [`Context::spawn_future`] (and their typed counterparts).
///
/// Hosts that already run an async runtime (for example Tokio) can supply a
/// custom implementation via [`Context::with_executor`]. The default executor
/// uses an elastic cached blocking thread pool and a lazy single-threaded
/// future executor with zero external runtime dependencies.
pub trait WorkExecutor: Send + Sync + 'static {
    /// Execute a blocking work unit on a worker thread.
    fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), std::io::Error>;

    /// Poll a future to completion on the executor. Implementations should
    /// stop polling once `cancelled` becomes `true` (or [`abort_future`](WorkExecutor::abort_future)
    /// is called) and drop the future promptly.
    fn spawn_future(
        &self,
        id: u64,
        cancelled: Arc<AtomicBool>,
        future: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Result<(), std::io::Error>;

    /// Hint that future `id` has been cancelled.
    fn abort_future(&self, _id: u64) {}

    /// Whether the calling OS thread is currently executing a future on this
    /// executor. Blocking APIs (`quiesce`, `settle`) skip blocking waits on
    /// executor threads to prevent self-deadlock.
    fn is_executor_thread(&self) -> bool {
        false
    }
}

/// Cooperative cancellation token handed to a blocking work unit and
/// returned by [`crate::FiberHandle::signal`]. The unit must poll it for
/// timely unloads; a unit that ignores it holds the unloading fiber until
/// it returns. Cloneable so hosts can keep registry copies (the FFI bridge
/// exposes one handle per clone).
#[derive(Clone)]
pub struct CancellationToken(Arc<AtomicBool>);

impl CancellationToken {
    pub(crate) fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    pub(crate) fn cancelled() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }

    pub(crate) fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Whether unload or an explicit cancel has requested this unit to
    /// stop.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Outcome of a work unit, delivered to the completion callback.
pub enum WorkOutcome<T = Value> {
    /// The work returned a value.
    Done(T),
    /// Cancelled by unload/dispose (or explicit cancel) before
    /// finishing.
    Cancelled,
    /// The work returned an error.
    Failed(ComponentError),
    /// The work panicked; the payload message is carried as an error.
    Panicked(String),
}

/// Handle for a registered work unit. Cancel is idempotent; the unit
/// also cancels when its fiber unloads or its enclosing effect is
/// disposed.
pub struct WorkHandle {
    unit: Arc<WorkUnit>,
}

impl WorkHandle {
    /// Request cancellation. Blocking work observes it through its
    /// token; futures are dropped at their next await point.
    pub fn cancel(&self) {
        self.unit.cancel();
    }

    /// Whether the unit has finished (including its completion
    /// callback).
    pub fn is_finished(&self) -> bool {
        self.unit.is_finished()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DoneState {
    Pending,
    Delivering,
    Done,
}

pub(crate) struct WorkUnit {
    pub id: u64,
    label: String,
    ctx: WeakContext,
    cancelled: Arc<AtomicBool>,
    /// `join` waits for `Done`, which is set only after the completion
    /// callback (and any error reporting it triggered) returned.
    done: Mutex<DoneState>,
    signal: AsyncSignal,
    /// The scope effect tracking this unit, retired on completion so
    /// long-lived fibers do not accumulate spent batches.
    effect: Mutex<Option<EffectHandle>>,
    /// Executor to notify on future cancellation. Held weakly so dropping
    /// `Core` breaks any cycle.
    abort_target: Option<Weak<dyn WorkExecutor>>,
}

impl WorkUnit {
    pub(crate) fn is_finished(&self) -> bool {
        *self.done.lock().unwrap() == DoneState::Done
    }

    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(exec) = self.abort_target.as_ref().and_then(Weak::upgrade) {
            exec.abort_future(self.id);
        }
    }

    /// Complete a unit that was registered but never started (for example
    /// when submitting to the executor failed), without running the callback.
    fn finish_without_delivery(&self) {
        let effect = self.effect.lock().unwrap().take();
        drop(effect);
        let notify = {
            let mut done = self.done.lock().unwrap();
            if *done == DoneState::Pending {
                *done = DoneState::Done;
                true
            } else {
                false
            }
        };
        if notify {
            self.signal.notify_all();
        }
    }

    /// Wait until the unit finished (completion callback included).
    /// Skipped for the unit currently executing on this thread (an
    /// `on_done` disposing its own fiber would otherwise wait for
    /// itself).
    pub(crate) fn join(&self) {
        if WORK_CURRENT.with(|c| c.get()) == Some(self.id) {
            return;
        }
        // Executor callers use join_async. A timeout is never evidence that
        // a blocking worker has stopped touching component resources.
        debug_assert!(
            !self
                .ctx
                .core
                .upgrade()
                .is_some_and(|core| core.must_yield())
        );
        let _ = self.signal.wait_sync_until(
            || (*self.done.lock().unwrap() == DoneState::Done).then_some(()),
            Duration::MAX,
        );
    }

    /// Asynchronously wait until this unit has finished (completion callback
    /// included).
    pub(crate) async fn join_async(&self) {
        if WORK_CURRENT.with(|c| c.get()) == Some(self.id) {
            return;
        }
        self.signal
            .wait_async_until(|| (*self.done.lock().unwrap() == DoneState::Done).then_some(()))
            .await;
    }
}

thread_local! {
    /// Id of the work unit whose completion callback is executing on this
    /// thread, if any.
    static WORK_CURRENT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// Fiber owning the work unit whose completion callback is executing
    /// on this thread, if any.
    static WORK_CURRENT_FIBER: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Whether this thread is running a work-completion callback. A drain
/// yields the lifecycle gate to such threads so a callback touching the
/// lifecycle cannot deadlock against the unload waiting for it.
pub(crate) fn in_completion_callback() -> bool {
    WORK_CURRENT.with(|c| c.get().is_some())
}

/// Whether this thread is running a completion callback for `fiber_id`.
/// Its own drain may be waiting for this callback, so `settle` must not
/// wait for that drain to finish.
pub(crate) fn in_completion_callback_of(fiber_id: u64) -> bool {
    WORK_CURRENT.with(|c| c.get().is_some())
        && WORK_CURRENT_FIBER.with(|c| c.get() == Some(fiber_id))
}

struct WorkCurrentGuard(Option<u64>, Option<u64>);

impl WorkCurrentGuard {
    fn enter(id: u64, fiber_id: u64) -> Self {
        let previous_unit = WORK_CURRENT.with(|c| c.replace(Some(id)));
        let previous_fiber = WORK_CURRENT_FIBER.with(|c| c.replace(Some(fiber_id)));
        Self(previous_unit, previous_fiber)
    }
}

impl Drop for WorkCurrentGuard {
    fn drop(&mut self) {
        WORK_CURRENT.with(|c| c.set(self.0));
        WORK_CURRENT_FIBER.with(|c| c.set(self.1));
    }
}

/// Run one completion step: build the context (dropping completion when
/// the fiber is gone), invoke the callback outside panics, then mark
/// done. Concurrent `join`s wait for the callback (and its error
/// reporting) to finish; double delivery is impossible.
fn deliver<T>(unit: &Arc<WorkUnit>, callback: CompletionCallback<T>, outcome: WorkOutcome<T>) {
    {
        let mut done = unit.done.lock().unwrap();
        if *done != DoneState::Pending {
            return;
        }
        *done = DoneState::Delivering;
    }
    if let (Some(fiber), Some(ctx)) = (unit.ctx.fiber.upgrade(), unit.ctx.upgrade()) {
        let _current = WorkCurrentGuard::enter(unit.id, fiber.id);
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| callback(&ctx, outcome))) {
            let message = crate::effect::panic_message(&payload);
            crate::registry::report_error(
                &ctx.core,
                &fiber,
                format!("work completion for `{}` panicked: {message}", unit.label),
            );
        }
    } else {
        // No owner remains to receive completion. Both the captures and the
        // result may run user destructors. Finish each unwind separately
        // before marking the unit done or waking its joiners.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(callback)));
        let _ = catch_unwind(AssertUnwindSafe(|| drop(outcome)));
    }
    {
        let mut done = unit.done.lock().unwrap();
        *done = DoneState::Done;
    }
    // Wake outside `unit.done` so a waker that polls inline or checks
    // `is_finished()` cannot self-deadlock.
    unit.signal.notify_all();
    // Retire the finished unit and its scope effect so long-lived fibers
    // do not retain completed work entries or spent batches.
    fiber_remove_work(unit);
    let effect = unit.effect.lock().unwrap().take();
    if let Some(effect) = effect {
        effect.dispose();
    }
    if let Some(fiber) = unit.ctx.fiber.upgrade() {
        fiber.prune_finished_batches();
    }
}

fn run_worker<T: Send + 'static>(
    unit: Arc<WorkUnit>,
    work: WorkClosure<T>,
    on_done: CompletionCallback<T>,
) {
    let token = CancellationToken(unit.cancelled.clone());
    let outcome = match catch_unwind(AssertUnwindSafe(|| work(&token))) {
        Ok(Ok(value)) => {
            if unit.cancelled.load(Ordering::Acquire) {
                WorkOutcome::Cancelled
            } else {
                WorkOutcome::Done(value)
            }
        }
        Ok(Err(err)) => WorkOutcome::Failed(err),
        Err(payload) => WorkOutcome::Panicked(crate::effect::panic_message(&payload)),
    };
    deliver(&unit, on_done, outcome);
}

struct FutureCancelGuard<T: Send + 'static> {
    unit: Arc<WorkUnit>,
    on_done: Option<CompletionCallback<T>>,
}

impl<T: Send + 'static> FutureCancelGuard<T> {
    fn finish(&mut self, outcome: WorkOutcome<T>) {
        if let Some(on_done) = self.on_done.take() {
            deliver(&self.unit, on_done, outcome);
        }
    }
}

impl<T: Send + 'static> Drop for FutureCancelGuard<T> {
    fn drop(&mut self) {
        self.finish(WorkOutcome::Cancelled);
    }
}

impl Context {
    /// Run `work` on the executor's blocking thread pool. The unit is an
    /// effect of the current fiber: unload cancels and joins it before
    /// rolling back. `on_done` runs on the worker thread as a
    /// framework-initiated call; it is dropped when the fiber is already
    /// disposed. The completion context preserves this view's isolation and
    /// caller, and joins the original effect while it is still collecting.
    pub fn run_blocking<W, D>(
        &self,
        label: impl Into<String>,
        work: W,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        W: FnOnce(&CancellationToken) -> Result<Value, ComponentError> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<Value>) + Send + 'static,
    {
        self.run_blocking_typed(label, work, on_done)
    }

    /// Strongly-typed counterpart of [`Context::run_blocking`] returning any
    /// `T: Send + 'static` without JSON serialization.
    pub fn run_blocking_typed<T, W, D>(
        &self,
        label: impl Into<String>,
        work: W,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        T: Send + 'static,
        W: FnOnce(&CancellationToken) -> Result<T, ComponentError> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<T>) + Send + 'static,
    {
        let fiber = self.active_fiber("start blocking work")?;
        self.start_blocking_work(fiber, label.into(), work, on_done)
    }

    /// Access the runtime's pluggable [`WorkExecutor`].
    #[must_use]
    pub fn work_executor(&self) -> Arc<dyn WorkExecutor> {
        self.core.work.executor()
    }

    /// Spawn a fiber-scoped async task on the runtime's [`WorkExecutor`].
    ///
    /// The future is cancelled and dropped when this fiber unloads or the
    /// returned [`WorkHandle`] is cancelled.
    pub fn spawn<Fut>(
        &self,
        label: impl Into<String>,
        future: Fut,
    ) -> Result<WorkHandle, CordisError>
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let fiber = self.active_fiber("spawn a future")?;
        self.start_future(fiber, label.into(), future, WorkOutcome::Done, |_, _| {})
    }

    /// Spawn a future on the framework's [`WorkExecutor`]. The unit is an
    /// effect of the current fiber with the same drain semantics as
    /// [`Context::run_blocking`]; abort drops the future at its next await
    /// point.
    pub fn spawn_future<Fut, D>(
        &self,
        label: impl Into<String>,
        future: Fut,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        Fut: Future<Output = Result<Value, ComponentError>> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<Value>) + Send + 'static,
    {
        self.spawn_future_typed(label, future, on_done)
    }

    /// Strongly-typed counterpart of [`Context::spawn_future`] returning any
    /// `T: Send + 'static` without JSON serialization.
    pub fn spawn_future_typed<T, Fut, D>(
        &self,
        label: impl Into<String>,
        future: Fut,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        T: Send + 'static,
        Fut: Future<Output = Result<T, ComponentError>> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<T>) + Send + 'static,
    {
        let fiber = self.active_fiber("spawn a future")?;
        self.start_future(
            fiber,
            label.into(),
            future,
            |result| result.map_or_else(WorkOutcome::Failed, WorkOutcome::Done),
            on_done,
        )
    }

    fn start_blocking_work<T, W, D>(
        &self,
        fiber: Arc<Fiber>,
        label: String,
        work: W,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        T: Send + 'static,
        W: FnOnce(&CancellationToken) -> Result<T, ComponentError> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<T>) + Send + 'static,
    {
        let exec = self.core.work.executor();
        let unit = self.new_work_unit(label, None);
        self.register_work(&fiber, &unit, "start blocking work")?;
        let worker_unit = unit.clone();
        let work_box: WorkClosure<T> = Box::new(work);
        let done_box: CompletionCallback<T> = Box::new(on_done);
        let spawned = exec.spawn_blocking(Box::new(move || {
            run_worker(worker_unit, work_box, done_box);
        }));
        if let Err(err) = spawned {
            unit.finish_without_delivery();
            fiber_remove_work(&unit);
            return Err(CordisError::ComponentError(ComponentError::new(err)));
        }
        self.attach_work_effect(&fiber, unit.clone());
        Ok(WorkHandle { unit })
    }

    fn start_future<T, Fut, D>(
        &self,
        fiber: Arc<Fiber>,
        label: String,
        future: Fut,
        map_output: impl FnOnce(Fut::Output) -> WorkOutcome<T> + Send + 'static,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        T: Send + 'static,
        Fut: Future + Send + 'static,
        D: FnOnce(&Context, WorkOutcome<T>) + Send + 'static,
    {
        // Own the original task before adapting its output. Its destructor
        // must finish before we decide between completion and cancellation.
        let future = catch_future_panic(future);
        let exec = self.core.work.executor();
        let unit = self.new_work_unit(label, Some(Arc::downgrade(&exec)));
        self.register_work(&fiber, &unit, "spawn a future")?;
        let cancelled = unit.cancelled.clone();
        let mut cancel_guard = FutureCancelGuard {
            unit: unit.clone(),
            on_done: Some(Box::new(on_done)),
        };
        let wrapped = async move {
            let outcome = match future.await {
                _ if cancel_guard.unit.cancelled.load(Ordering::Acquire) => WorkOutcome::Cancelled,
                Ok(value) => map_output(value),
                Err(failure) => {
                    WorkOutcome::Panicked(crate::effect::panic_message(&failure.payload))
                }
            };
            cancel_guard.finish(outcome);
        };
        let spawned = exec.spawn_future(unit.id, cancelled, Box::pin(wrapped));
        if let Err(err) = spawned {
            unit.finish_without_delivery();
            fiber_remove_work(&unit);
            return Err(CordisError::ComponentError(ComponentError::new(err)));
        }
        self.attach_work_effect(&fiber, unit.clone());
        Ok(WorkHandle { unit })
    }

    fn new_work_unit(
        &self,
        label: String,
        abort_target: Option<Weak<dyn WorkExecutor>>,
    ) -> Arc<WorkUnit> {
        Arc::new(WorkUnit {
            id: self.core.work.next_work_id(),
            label,
            ctx: self.downgrade(),
            cancelled: Arc::new(AtomicBool::new(false)),
            done: Mutex::new(DoneState::Pending),
            signal: AsyncSignal::new(),
            effect: Mutex::new(None),
            abort_target,
        })
    }

    /// Atomically validate liveness and publish the unit to the drain list.
    /// The worker/task is started only after this lock is released.
    fn register_work(
        &self,
        fiber: &Arc<Fiber>,
        unit: &Arc<WorkUnit>,
        action: &'static str,
    ) -> Result<(), CordisError> {
        let mut inner = fiber.lock_inner();
        if !inner.is_live() || self.setup_cancelled() {
            return Err(CordisError::InactiveContext {
                action,
                fiber: Some(fiber.name.clone()),
            });
        }
        inner.works.push(unit.clone());
        Ok(())
    }

    /// Scope lifetime: an effect so enclosing batches (and the plain fiber
    /// unload) dispose it like any other registration. Called after the
    /// worker/task started, so an unload disposing the effect synchronously
    /// can join a unit that actually starts.
    fn attach_work_effect(&self, fiber: &Arc<Fiber>, unit: Arc<WorkUnit>) {
        if unit.is_finished() || unit.cancelled.load(Ordering::Acquire) {
            return;
        }
        let handle = EffectHandle::new(format!("work/{}", unit.label), fiber);
        let dispose_unit = unit.clone();
        handle.push_maybe_async(Box::new(move || {
            if dispose_unit.is_finished() {
                return MaybeAsync::Ready(());
            }
            dispose_unit.cancel();
            MaybeAsync::Pending(Box::pin(async move {
                dispose_unit.join_async().await;
                fiber_remove_work(&dispose_unit);
                let _ = dispose_unit.effect.lock().unwrap().take();
            }))
        }));
        *unit.effect.lock().unwrap() = Some(handle.clone());
        attach_effect_ctx(self, fiber, handle.clone());
        if unit.is_finished() || unit.cancelled.load(Ordering::Acquire) {
            let target = unit.effect.lock().unwrap().take().unwrap_or(handle);
            target.dispose();
            fiber.prune_finished_batches();
        }
    }
}

fn fiber_remove_work(unit: &Arc<WorkUnit>) {
    if let Some(fiber) = unit.ctx.fiber.upgrade() {
        let mut inner = fiber.lock_inner();
        inner.works.retain(|entry| entry.id != unit.id);
    }
}

// ---------------------------------------------------------------------
// Fiber integration points (called from fiber.rs)
// ---------------------------------------------------------------------

/// Drain-before-rollback: cancel and join every in-flight work unit of
/// the fiber. Skips the unit running on the current thread.
pub(crate) fn drain_fiber_works(fiber: &Fiber) {
    let units: Vec<Arc<WorkUnit>> = {
        let mut inner = fiber.lock_inner();
        std::mem::take(&mut inner.works)
    };
    for unit in &units {
        unit.cancel();
    }
    for unit in units {
        unit.join();
    }
}

/// Asynchronous drain-before-rollback: cancel and await every in-flight work
/// unit of the fiber without blocking the calling thread.
pub(crate) async fn drain_fiber_works_async(fiber: &Fiber) {
    let units: Vec<Arc<WorkUnit>> = {
        let mut inner = fiber.lock_inner();
        std::mem::take(&mut inner.works)
    };
    for unit in &units {
        unit.cancel();
    }
    for unit in units {
        unit.join_async().await;
    }
}

// ---------------------------------------------------------------------
// Default executor: elastic cached BlockingPool + O(1) cancel-queue FutureExecutor
// ---------------------------------------------------------------------

const BLOCKING_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

struct PoolState {
    queue: VecDeque<Box<dyn FnOnce() + Send>>,
    idle: usize,
    shutdown: bool,
}

struct BlockingPool {
    state: Mutex<PoolState>,
    signal: Condvar,
    next_worker_id: AtomicU64,
}

impl BlockingPool {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PoolState {
                queue: VecDeque::new(),
                idle: 0,
                shutdown: false,
            }),
            signal: Condvar::new(),
            next_worker_id: AtomicU64::new(1),
        })
    }

    #[cfg(test)]
    fn idle_count(&self) -> usize {
        self.state.lock().unwrap().idle
    }

    fn spawn(self: &Arc<Self>, task: Box<dyn FnOnce() + Send>) -> Result<(), std::io::Error> {
        let mut state = self.state.lock().unwrap();
        if state.shutdown {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "blocking pool is shutting down",
            ));
        }
        if state.idle > state.queue.len() {
            state.queue.push_back(task);
            self.signal.notify_one();
            return Ok(());
        }
        drop(state);
        let pool = self.clone();
        let id = self.next_worker_id.fetch_add(1, Ordering::Relaxed);
        thread::Builder::new()
            .name(format!("yacordis-work-{id}"))
            .spawn(move || pool.worker_loop(task))?;
        Ok(())
    }

    fn worker_loop(&self, initial: Box<dyn FnOnce() + Send>) {
        let mut current = Some(initial);
        loop {
            if let Some(task) = current.take() {
                let _ = catch_unwind(AssertUnwindSafe(task));
            }
            let mut state = self.state.lock().unwrap();
            if let Some(task) = state.queue.pop_front() {
                current = Some(task);
                continue;
            }
            if state.shutdown {
                return;
            }
            state.idle += 1;
            let (guard, timeout) = self
                .signal
                .wait_timeout(state, BLOCKING_IDLE_TIMEOUT)
                .unwrap();
            state = guard;
            state.idle -= 1;
            // Always check queue BEFORE timeout so a job pushed concurrently
            // with timeout expiration is never stranded.
            if let Some(task) = state.queue.pop_front() {
                current = Some(task);
                continue;
            }
            if state.shutdown || timeout.timed_out() {
                return;
            }
        }
    }

    fn shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.shutdown = true;
        self.signal.notify_all();
    }
}

type FutureBox = Pin<Box<dyn Future<Output = ()> + Send>>;

struct ExecTask {
    id: u64,
    cancelled: Arc<AtomicBool>,
    future: Mutex<Option<FutureBox>>,
    queued: AtomicBool,
    exec: Weak<FutureExecInner>,
}

impl Wake for ExecTask {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let Some(exec) = self.exec.upgrade() else {
            return;
        };
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut g = exec.ready.lock().unwrap();
        g.queue.push_back(self.clone());
        exec.signal.notify_one();
    }
}

struct ExecState {
    queue: VecDeque<Arc<ExecTask>>,
    aborted: VecDeque<u64>,
    inflight: HashMap<u64, Arc<ExecTask>>,
    shutdown: bool,
}

struct FutureExecInner {
    ready: Mutex<ExecState>,
    signal: Condvar,
}

impl FutureExecInner {
    fn submit(&self, task: Arc<ExecTask>) {
        if task.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut g = self.ready.lock().unwrap();
        g.queue.push_back(task);
        self.signal.notify_one();
    }

    fn abort(&self, id: u64) {
        let mut g = self.ready.lock().unwrap();
        g.aborted.push_back(id);
        self.signal.notify_one();
    }

    fn shutdown(&self) {
        let mut g = self.ready.lock().unwrap();
        g.shutdown = true;
        self.signal.notify_all();
    }
}

struct FutureExecutor {
    inner: Mutex<Option<Arc<FutureExecInner>>>,
}

impl FutureExecutor {
    fn new() -> Self {
        Self {
            inner: Mutex::new(None),
        }
    }

    fn get_or_start(&self) -> Result<Arc<FutureExecInner>, std::io::Error> {
        let mut slot = self.inner.lock().unwrap();
        if let Some(exec) = slot.as_ref() {
            return Ok(exec.clone());
        }
        let inner = Arc::new(FutureExecInner {
            ready: Mutex::new(ExecState {
                queue: VecDeque::new(),
                aborted: VecDeque::new(),
                inflight: HashMap::new(),
                shutdown: false,
            }),
            signal: Condvar::new(),
        });
        let thread_inner = Arc::downgrade(&inner);
        thread::Builder::new()
            .name("yacordis-executor".into())
            .spawn(move || executor_loop(thread_inner))?;
        *slot = Some(inner.clone());
        Ok(inner)
    }

    fn abort(&self, id: u64) {
        let exec = self.inner.lock().unwrap().clone();
        if let Some(exec) = exec {
            exec.abort(id);
        }
    }

    fn shutdown(&self) {
        let exec = self.inner.lock().unwrap().take();
        if let Some(exec) = exec {
            exec.shutdown();
        }
    }
}

fn drop_future(future: Option<FutureBox>) {
    if let Some(future) = future {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(future)));
    }
}

thread_local! {
    static IN_DEFAULT_EXECUTOR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct ExecutorThreadGuard(bool);

impl ExecutorThreadGuard {
    fn enter() -> Self {
        Self(IN_DEFAULT_EXECUTOR.with(|c| c.replace(true)))
    }
}

impl Drop for ExecutorThreadGuard {
    fn drop(&mut self) {
        IN_DEFAULT_EXECUTOR.with(|c| c.set(self.0));
    }
}

fn executor_loop(exec: Weak<FutureExecInner>) {
    let _exec_guard = ExecutorThreadGuard::enter();
    loop {
        let Some(exec) = exec.upgrade() else {
            return;
        };
        // 1. O(1) drain of explicitly aborted tasks (no scan of `inflight`).
        let aborted: Vec<Arc<ExecTask>> = {
            let mut g = exec.ready.lock().unwrap();
            let mut out = Vec::new();
            while let Some(id) = g.aborted.pop_front() {
                if let Some(task) = g.inflight.remove(&id) {
                    out.push(task);
                }
            }
            out
        };
        for task in aborted {
            let future = task.future.lock().unwrap().take();
            drop_future(future);
        }

        // 2. Poll the next queued task, if any.
        let task = {
            let mut g = exec.ready.lock().unwrap();
            g.queue.pop_front()
        };
        if let Some(task) = task {
            task.queued.store(false, Ordering::Release);
            if task.cancelled.load(Ordering::Acquire) {
                {
                    let mut g = exec.ready.lock().unwrap();
                    g.inflight.remove(&task.id);
                }
                let future = task.future.lock().unwrap().take();
                drop_future(future);
                continue;
            }
            let Some(mut future) = task.future.lock().unwrap().take() else {
                continue;
            };
            let waker = Waker::from(task.clone());
            let mut cx = TaskContext::from_waker(&waker);
            let poll = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
            match poll {
                Ok(Poll::Ready(())) => {
                    drop_future(Some(future));
                    let mut g = exec.ready.lock().unwrap();
                    g.inflight.remove(&task.id);
                }
                Ok(Poll::Pending) => {
                    if task.cancelled.load(Ordering::Acquire) {
                        drop_future(Some(future));
                        let mut g = exec.ready.lock().unwrap();
                        g.inflight.remove(&task.id);
                    } else {
                        *task.future.lock().unwrap() = Some(future);
                        let mut g = exec.ready.lock().unwrap();
                        g.inflight.insert(task.id, task);
                    }
                }
                Err(_payload) => {
                    drop_future(Some(future));
                    let mut g = exec.ready.lock().unwrap();
                    g.inflight.remove(&task.id);
                }
            }
            continue;
        }

        // 3. Park until work arrives, an abort is queued, or shutdown runs.
        let g = exec.ready.lock().unwrap();
        if g.shutdown {
            return;
        }
        if g.queue.is_empty() && g.aborted.is_empty() {
            let (waited, _) = exec
                .signal
                .wait_timeout(g, Duration::from_millis(500))
                .unwrap();
            drop(waited);
        }
    }
}

pub(crate) struct DefaultWorkExecutor {
    blocking: Arc<BlockingPool>,
    futures: FutureExecutor,
}

impl DefaultWorkExecutor {
    pub(crate) fn new() -> Self {
        Self {
            blocking: BlockingPool::new(),
            futures: FutureExecutor::new(),
        }
    }
}

impl Drop for DefaultWorkExecutor {
    fn drop(&mut self) {
        self.blocking.shutdown();
        self.futures.shutdown();
    }
}

impl WorkExecutor for DefaultWorkExecutor {
    fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), std::io::Error> {
        self.blocking.spawn(task)
    }

    fn spawn_future(
        &self,
        id: u64,
        cancelled: Arc<AtomicBool>,
        future: FutureBox,
    ) -> Result<(), std::io::Error> {
        let exec = self.futures.get_or_start()?;
        let task = Arc::new(ExecTask {
            id,
            cancelled,
            future: Mutex::new(Some(future)),
            queued: AtomicBool::new(false),
            exec: Arc::downgrade(&exec),
        });
        exec.submit(task);
        Ok(())
    }

    fn abort_future(&self, id: u64) {
        self.futures.abort(id);
    }

    fn is_executor_thread(&self) -> bool {
        IN_DEFAULT_EXECUTOR.with(|c| c.get())
    }
}

// ---------------------------------------------------------------------
// Core wiring
// ---------------------------------------------------------------------

pub(crate) struct WorkRegistry {
    exec: Mutex<Option<Arc<dyn WorkExecutor>>>,
}

impl Default for WorkRegistry {
    fn default() -> Self {
        Self {
            exec: Mutex::new(None),
        }
    }
}

impl WorkRegistry {
    pub(crate) fn with_executor(executor: Arc<dyn WorkExecutor>) -> Self {
        Self {
            exec: Mutex::new(Some(executor)),
        }
    }

    pub fn next_work_id(&self) -> u64 {
        // Multiple roots may share a host executor and its cancellation map.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn executor(&self) -> Arc<dyn WorkExecutor> {
        let mut slot = self.exec.lock().unwrap();
        if let Some(exec) = slot.as_ref() {
            return exec.clone();
        }
        let exec: Arc<dyn WorkExecutor> = Arc::new(DefaultWorkExecutor::new());
        *slot = Some(exec.clone());
        exec
    }

    /// Check whether the current thread is an executor thread without lazily
    /// starting the default executor.
    pub(crate) fn is_executor_thread(&self) -> bool {
        let slot = self.exec.lock().unwrap();
        slot.as_ref().is_some_and(|exec| exec.is_executor_thread())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use serde_json::json;

    fn active_context() -> (
        Context,
        crate::context::FiberHandle,
        Arc<Mutex<Option<Context>>>,
    ) {
        let ctx = Context::new();
        let slot: Arc<Mutex<Option<Context>>> = Arc::default();
        let slot_body = slot.clone();
        let handle = ctx
            .component(
                move |ctx: &Context, _: &Value| -> Result<(), ComponentError> {
                    *slot_body.lock().unwrap() = Some(ctx.clone());
                    Ok(())
                },
                json!(null),
            )
            .expect("install");
        (ctx, handle, slot)
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn registration_rejected_after_unload_started_never_starts_worker() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        fiber.lock_inner().unloading = true;
        let ran = Arc::new(AtomicBool::new(false));
        let ran_work = ran.clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_guard = DropFlag(dropped.clone());
        let (tx, rx) = mpsc::channel::<&'static str>();
        let result = ctx.start_blocking_work(
            fiber.clone(),
            "raced".into(),
            move |_| {
                let _drop_guard = drop_guard;
                ran_work.store(true, Ordering::SeqCst);
                Ok(json!(null))
            },
            move |_, _| {
                let _ = tx.send("done");
            },
        );
        assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        assert!(!ran.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        assert!(fiber.inner.lock().unwrap().works.is_empty());
        fiber.lock_inner().unloading = false;
        handle.dispose();
    }

    #[test]
    fn registration_rejected_after_unload_started_drops_future_synchronously() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        fiber.lock_inner().unloading = true;
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_guard = DropFlag(dropped.clone());
        let result = ctx.start_future(
            fiber.clone(),
            "raced-future".into(),
            async move {
                let _drop_guard = drop_guard;
            },
            WorkOutcome::Done,
            |_, _| {},
        );
        assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(fiber.inner.lock().unwrap().works.is_empty());
        fiber.lock_inner().unloading = false;
        handle.dispose();
    }

    #[test]
    fn drain_waits_for_registered_worker_to_start() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        let started = Arc::new(AtomicUsize::new(0));
        let started_work = started.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let work_handle = ctx
            .run_blocking(
                "slow-start",
                move |_| {
                    started_work.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(30));
                    Ok(json!(1))
                },
                move |_, _| {
                    let _ = done_tx.send(());
                },
            )
            .expect("run_blocking");
        drain_fiber_works(&fiber);
        assert!(work_handle.is_finished());
        assert!(done_rx.try_recv().is_ok());
        handle.dispose();
    }

    #[test]
    fn typed_future_drop_panics_preserve_completion_and_join_semantics() {
        #[derive(Clone, Copy, Debug)]
        enum Mode {
            Ready,
            Panic,
            Cancel,
            Failed,
        }

        struct FragileTask {
            mode: Mode,
            polled: mpsc::Sender<()>,
            trace: mpsc::Sender<&'static str>,
        }
        impl Future for FragileTask {
            type Output = Result<u32, ComponentError>;

            fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Self::Output> {
                self.polled.send(()).unwrap();
                match self.mode {
                    Mode::Ready => Poll::Ready(Ok(42)),
                    Mode::Panic => panic!("task poll failed"),
                    Mode::Cancel => Poll::Pending,
                    Mode::Failed => Poll::Ready(Err(ComponentError::new("task failed"))),
                }
            }
        }
        impl Drop for FragileTask {
            fn drop(&mut self) {
                let _ = self.trace.send("drop");
                if !matches!(self.mode, Mode::Failed) {
                    panic!("task drop failed");
                }
            }
        }

        for mode in [Mode::Ready, Mode::Panic, Mode::Cancel, Mode::Failed] {
            let (_root, owner, slot) = active_context();
            let ctx = slot.lock().unwrap().clone().unwrap();
            let (trace, steps) = mpsc::channel();
            let (polled, started) = mpsc::channel();
            let (report, outcomes) = mpsc::channel();
            let (release, wait) = mpsc::channel();
            let timeout = Duration::from_secs(3);
            let mut work = None;
            let scope = ctx
                .effect("work scope", |ctx| {
                    let rollback = trace.clone();
                    ctx.effect("resource", |_| {
                        Ok(Box::new(move || rollback.send("rollback").unwrap()) as crate::Disposer)
                    })?;
                    let task = FragileTask {
                        mode,
                        polled,
                        trace: trace.clone(),
                    };
                    work = Some(ctx.spawn_future_typed("typed", task, move |_, outcome| {
                        report.send((outcome, thread::panicking())).unwrap();
                        let _ = wait.recv_timeout(timeout);
                        trace.send("callback finished").unwrap();
                    })?);
                    Ok(())
                })
                .unwrap();
            let work = work.unwrap();
            started.recv_timeout(timeout).unwrap();
            if matches!(mode, Mode::Cancel) {
                work.cancel();
            }
            let (outcome, unwinding) = outcomes.recv_timeout(timeout).unwrap();
            assert!(!work.is_finished());
            let mut disposal = scope.dispose_async();
            assert!(
                disposal
                    .as_mut()
                    .poll(&mut TaskContext::from_waker(Waker::noop()))
                    .is_pending()
            );
            let (done, joined) = mpsc::channel();
            let unit = work.unit.clone();
            thread::spawn(move || {
                unit.join();
                let finished = unit.is_finished();
                crate::async_rt::block_on_local(disposal);
                owner.dispose();
                done.send(finished).unwrap();
            });
            release.send(()).unwrap();
            assert_eq!(
                joined.recv_timeout(timeout),
                Ok(true),
                "join and teardown must complete"
            );
            assert!(work.is_finished());
            assert_eq!(
                steps.try_iter().collect::<Vec<_>>(),
                ["drop", "callback finished", "rollback"]
            );
            assert!(outcomes.try_recv().is_err());
            match (mode, outcome) {
                (Mode::Ready, WorkOutcome::Panicked(message)) => {
                    assert_eq!(message, "task drop failed")
                }
                (Mode::Panic, WorkOutcome::Panicked(message)) => {
                    assert_eq!(message, "task poll failed")
                }
                (Mode::Cancel, WorkOutcome::Cancelled) => {}
                (Mode::Failed, WorkOutcome::Failed(error)) => {
                    assert_eq!(error.to_string(), "task failed")
                }
                (_, WorkOutcome::Cancelled) => panic!("{mode:?} misreported as Cancelled"),
                _ => panic!("wrong outcome for {mode:?}"),
            }
            assert!(!unwinding, "{mode:?} delivered during unwind");
        }
    }

    #[test]
    fn future_cancelled_before_task_submission_is_not_lost() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let (tx, rx) = mpsc::channel();
        let work = ctx
            .spawn_future(
                "cancel-now",
                std::future::pending::<Result<Value, ComponentError>>(),
                move |_, outcome| {
                    let _ = tx.send(matches!(outcome, WorkOutcome::Cancelled));
                },
            )
            .expect("spawn_future");
        work.cancel();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if let Ok(cancelled) = rx.try_recv() {
                assert!(cancelled);
                handle.dispose();
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("cancelled future did not deliver Cancelled outcome");
    }

    #[test]
    fn blocking_pool_reuses_idle_worker_threads() {
        let pool = BlockingPool::new();
        let mut threads = std::collections::HashSet::new();
        for _ in 0..8 {
            let (tx, rx) = mpsc::channel();
            pool.spawn(Box::new(move || {
                let _ = tx.send(thread::current().id());
            }))
            .expect("spawn");
            threads.insert(rx.recv_timeout(Duration::from_secs(2)).expect("tid"));
            let deadline = Instant::now() + Duration::from_millis(500);
            while pool.idle_count() == 0 && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                pool.idle_count() > 0,
                "worker thread did not return to idle pool in time"
            );
        }
        pool.shutdown();
        assert_eq!(
            threads.len(),
            1,
            "expected idle blocking pool thread to be reused, saw {}",
            threads.len()
        );
    }

    struct FailingExecutor;

    impl WorkExecutor for FailingExecutor {
        fn spawn_blocking(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), std::io::Error> {
            Err(std::io::Error::other("rejected"))
        }

        fn spawn_future(
            &self,
            _id: u64,
            _cancelled: Arc<AtomicBool>,
            _future: Pin<Box<dyn Future<Output = ()> + Send>>,
        ) -> Result<(), std::io::Error> {
            Err(std::io::Error::other("rejected"))
        }
    }

    #[test]
    fn executor_submission_errors_leave_no_leaked_works_or_effects() {
        let root = Context::with_executor(Arc::new(FailingExecutor));
        let slot: Arc<Mutex<Option<Context>>> = Arc::default();
        let slot_body = slot.clone();
        let handle = root
            .component(
                move |ctx: &Context, _: &Value| -> Result<(), ComponentError> {
                    *slot_body.lock().unwrap() = Some(ctx.clone());
                    Ok(())
                },
                json!(null),
            )
            .expect("install");
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");

        assert!(matches!(
            ctx.run_blocking("fail-b", |_| Ok(json!(null)), |_, _| {}),
            Err(CordisError::ComponentError(_))
        ));
        assert!(matches!(
            ctx.spawn_future("fail-f", async { Ok(json!(null)) }, |_, _| {}),
            Err(CordisError::ComponentError(_))
        ));
        assert!(fiber.inner.lock().unwrap().works.is_empty());
        handle.dispose();
    }

    #[test]
    fn work_ids_are_distinct_across_roots_sharing_an_executor() {
        let executor = Arc::new(DefaultWorkExecutor::new());
        let a = WorkRegistry::with_executor(executor.clone());
        let b = WorkRegistry::with_executor(executor);
        assert_ne!(a.next_work_id(), b.next_work_id());
    }
}
