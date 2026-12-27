//! Framework-mediated concurrency (I1, single scheduling domain: async as
//! plumbing, never a second scheduling domain).
//!
//! Two work-unit forms, both fully owned by the framework:
//!
//! - [`Context::run_blocking`]: `work` runs on a dedicated framework
//!   thread. It receives no `Context` — mid-flight framework mutation
//!   would race rollback — only a cooperative [`CancellationToken`].
//! - [`Context::spawn_future`]: the future is polled on the framework's
//!   per-`Core` executor thread; abort takes effect at the next await
//!   point (a poll that never yields cannot be interrupted — the same
//!   honesty as `run_blocking` ignoring its token).
//!
//! Completion is delivered by invoking `on_done(&Context, outcome)` on
//! the thread that finished the work (worker or executor). That call is
//! framework-initiated, so it may use the full context API (emit,
//! provide, install...) — the same reentrancy contract as FFI
//! callbacks. If the fiber is already gone, completion is dropped.
//!
//! Lifecycle integration is the drain-before-rollback protocol: every
//! work unit is registered both as an effect of its fiber (scope
//! lifetime) and in the fiber's work list. `unload` (and the
//! failed-body rollback) first cancels and joins every in-flight unit,
//! then disposes effects — no component code runs concurrently with
//! rollback. `join` skips the unit executing on the current thread, so
//! an `on_done` that disposes its own fiber cannot self-deadlock.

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

use crate::context::{Context, Core, IsolateMap};
use crate::effect::{EffectHandle, attach_effect};
use crate::error::{ComponentError, CordisError};
use crate::fiber::Fiber;

/// A work-completion callback: invoked by the framework with the
/// outcome once the unit finished (or was cancelled).
pub type CompletionCallback = Box<dyn FnOnce(&Context, WorkOutcome) + Send>;
/// The blocking work itself: pure computation against a cancel token.
pub type WorkClosure = Box<dyn FnOnce(&CancellationToken) -> Result<Value, ComponentError> + Send>;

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
pub enum WorkOutcome {
    /// The work returned a value.
    Done(Value),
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
        *self.unit.done.lock().unwrap() == DoneState::Done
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
    fiber: Weak<Fiber>,
    core: Weak<Core>,
    isolate: Arc<IsolateMap>,
    cancelled: Arc<AtomicBool>,
    /// `join` waits for `Done`, which is set only after the completion
    /// callback (and any error reporting it triggered) returned.
    done: Mutex<DoneState>,
    signal: Condvar,
    on_done: Mutex<Option<CompletionCallback>>,
    /// The scope effect tracking this unit, retired on completion so
    /// long-lived fibers do not accumulate spent batches.
    effect: Mutex<Option<EffectHandle>>,
    /// Executor plumbing for futures: weakly held so `Executor` owns the
    /// sole strong reference and dropping `Core` breaks any cycle.
    exec: Option<Weak<ExecInner>>,
}

impl WorkUnit {
    pub(crate) fn is_finished(&self) -> bool {
        *self.done.lock().unwrap() == DoneState::Done
    }

    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(exec) = self.exec.as_ref().and_then(Weak::upgrade) {
            exec.abort();
        }
    }

    /// Complete a unit that was registered but never started (for example
    /// when spawning its worker failed), without running the callback.
    fn finish_without_delivery(&self) {
        let callback = self.on_done.lock().unwrap().take();
        drop(callback);
        let effect = self.effect.lock().unwrap().take();
        drop(effect);
        let mut done = self.done.lock().unwrap();
        if *done == DoneState::Pending {
            *done = DoneState::Done;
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
        let mut done = self.done.lock().unwrap();
        while *done != DoneState::Done {
            done = self.signal.wait(done).unwrap();
        }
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
/// reporting) to finish; double delivery is impossible. Runs on the
/// worker/executor thread.
fn deliver(unit: &Arc<WorkUnit>, outcome: WorkOutcome) {
    {
        let mut done = unit.done.lock().unwrap();
        if *done != DoneState::Pending {
            return;
        }
        *done = DoneState::Delivering;
    }
    let callback = unit.on_done.lock().unwrap().take();
    let mut report = None;
    if let (Some(fiber), Some(core)) = (unit.fiber.upgrade(), unit.core.upgrade()) {
        if let Some(callback) = callback {
            let ctx = Context {
                core: core.clone(),
                fiber: unit.fiber.clone(),
                fiber_id: fiber.id,
                isolate: unit.isolate.clone(),
            };
            let _current = WorkCurrentGuard::enter(unit.id, fiber.id);
            let result = catch_unwind(AssertUnwindSafe(|| callback(&ctx, outcome)));
            if let Err(payload) = result {
                let message = crate::effect::panic_message(&payload);
                report = Some((
                    fiber.clone(),
                    format!("work completion for `{}` panicked: {message}", unit.label),
                ));
            }
            if let Some((fiber, message)) = report.take() {
                crate::registry::report_error(&core, &fiber, message);
            }
            // Keep the fiber alive until the callback has finished.
            drop(fiber);
        }
    }
    {
        let mut done = unit.done.lock().unwrap();
        *done = DoneState::Done;
        unit.signal.notify_all();
    }
    // Retire the finished unit and its scope effect so long-lived fibers
    // do not retain completed work entries or spent batches.
    fiber_remove_work(unit);
    let effect = unit.effect.lock().unwrap().take();
    if let Some(effect) = effect {
        effect.dispose();
    }
    if let Some(fiber) = unit.fiber.upgrade() {
        fiber.prune_finished_batches();
    }
}

fn run_worker(unit: Arc<WorkUnit>, work: WorkClosure) {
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
    deliver(&unit, outcome);
}

impl Context {
    /// Run `work` on a dedicated framework thread. The unit is an effect
    /// of the current fiber: unload cancels and joins it before rolling
    /// back. `on_done` runs on the worker thread as a framework-initiated
    /// call; it is dropped when the fiber is already disposed.
    pub fn run_blocking<W, D>(
        &self,
        label: impl Into<String>,
        work: W,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        W: FnOnce(&CancellationToken) -> Result<Value, ComponentError> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome) + Send + 'static,
    {
        let fiber = self.active_fiber("start blocking work")?;
        self.start_blocking_work(fiber, label.into(), work, on_done)
    }

    /// Spawn a future on the framework's executor thread (one per
    /// `Core`, started lazily; the thread retires shortly after the
    /// runtime is dropped). The unit is an
    /// effect of the current fiber with the same drain semantics as
    /// [`Context::run_blocking`]; abort drops the future at its next
    /// await point.
    pub fn spawn_future<Fut, D>(
        &self,
        label: impl Into<String>,
        future: Fut,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        Fut: Future<Output = Result<Value, ComponentError>> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome) + Send + 'static,
    {
        let fiber = self.active_fiber("spawn a future")?;
        self.start_future(fiber, label.into(), future, on_done)
    }

    fn start_blocking_work<W, D>(
        &self,
        fiber: Arc<Fiber>,
        label: String,
        work: W,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        W: FnOnce(&CancellationToken) -> Result<Value, ComponentError> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome) + Send + 'static,
    {
        let unit = self.new_work_unit(label, &fiber, on_done, None);
        self.register_work(&fiber, &unit, "start blocking work")?;
        let worker_unit = unit.clone();
        let spawned = thread::Builder::new()
            .name(format!("yacordis-work-{}", unit.id))
            .spawn(move || run_worker(worker_unit, Box::new(work)));
        if let Err(err) = spawned {
            // No worker exists to complete the unit; retire it synchronously
            // so a concurrent drain cannot wait on it and the caller can
            // reclaim its resources as soon as Err is observed.
            unit.finish_without_delivery();
            fiber_remove_work(&unit);
            return Err(CordisError::ComponentError(ComponentError::new(err)));
        }
        self.attach_work_effect(&fiber, unit.clone());
        Ok(WorkHandle { unit })
    }

    fn start_future<Fut, D>(
        &self,
        fiber: Arc<Fiber>,
        label: String,
        future: Fut,
        on_done: D,
    ) -> Result<WorkHandle, CordisError>
    where
        Fut: Future<Output = Result<Value, ComponentError>> + Send + 'static,
        D: FnOnce(&Context, WorkOutcome) + Send + 'static,
    {
        let exec = self.core.work.executor()?;
        let unit = self.new_work_unit(label, &fiber, on_done, Some(Arc::downgrade(&exec)));
        self.register_work(&fiber, &unit, "spawn a future")?;
        let task = ExecTask::new(future, unit.clone());
        exec.submit(task);
        self.attach_work_effect(&fiber, unit.clone());
        Ok(WorkHandle { unit })
    }

    fn new_work_unit<D>(
        &self,
        label: String,
        fiber: &Arc<Fiber>,
        on_done: D,
        exec: Option<Weak<ExecInner>>,
    ) -> Arc<WorkUnit>
    where
        D: FnOnce(&Context, WorkOutcome) + Send + 'static,
    {
        Arc::new(WorkUnit {
            id: self.core.work.next_work_id(),
            label,
            fiber: Arc::downgrade(fiber),
            core: Arc::downgrade(&self.core),
            isolate: self.isolate.clone(),
            cancelled: Arc::new(AtomicBool::new(false)),
            done: Mutex::new(DoneState::Pending),
            signal: Condvar::new(),
            on_done: Mutex::new(Some(Box::new(on_done))),
            effect: Mutex::new(None),
            exec,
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
        let mut inner = fiber.inner.lock().unwrap();
        if !inner.is_live() {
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
            // Unload already drained and cancelled the unit, or it finished
            // before attachment; no effect is needed.
            return;
        }
        let handle = EffectHandle::new(format!("work/{}", unit.label), fiber);
        let dispose_unit = unit.clone();
        handle.push(Box::new(move || {
            if !dispose_unit.is_finished() {
                dispose_unit.cancel();
                dispose_unit.join();
            }
            fiber_remove_work(&dispose_unit);
            let _ = dispose_unit.effect.lock().unwrap().take();
        }));
        *unit.effect.lock().unwrap() = Some(handle.clone());
        attach_effect(fiber, handle.clone());
        if unit.is_finished() || unit.cancelled.load(Ordering::Acquire) {
            // Unload or completion raced attachment; retire the effect now.
            let target = unit.effect.lock().unwrap().take().unwrap_or(handle);
            target.dispose();
            fiber.prune_finished_batches();
        }
    }
}

fn fiber_remove_work(unit: &Arc<WorkUnit>) {
    if let Some(fiber) = unit.fiber.upgrade() {
        let mut inner = fiber.inner.lock().unwrap();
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
        let mut inner = fiber.inner.lock().unwrap();
        std::mem::take(&mut inner.works)
    };
    for unit in units {
        unit.cancel();
        unit.join();
    }
}

// ---------------------------------------------------------------------
// Single-threaded executor for spawned futures
// ---------------------------------------------------------------------

type FutureBox = Pin<Box<dyn Future<Output = Result<Value, ComponentError>> + Send>>;

struct ExecTask {
    future: Mutex<Option<FutureBox>>,
    queued: AtomicBool,
    unit: Arc<WorkUnit>,
}

impl ExecTask {
    fn new(
        future: impl Future<Output = Result<Value, ComponentError>> + Send + 'static,
        unit: Arc<WorkUnit>,
    ) -> Arc<ExecTask> {
        Arc::new(ExecTask {
            future: Mutex::new(Some(Box::pin(future))),
            queued: AtomicBool::new(false),
            unit,
        })
    }
}

impl Wake for ExecTask {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let Some(exec) = self.unit.exec.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut g = exec.ready.lock().unwrap();
        g.queue.push_back(self.clone());
        exec.signal.notify_all();
    }
}

pub(crate) struct ExecInner {
    ready: Mutex<ExecState>,
    signal: Condvar,
}

struct ExecState {
    queue: VecDeque<Arc<ExecTask>>,
    /// Tasks that yielded `Pending`: parked until their waker re-queues
    /// them, and reachable by the abort path (a queued task can be
    /// checked when popped, but a parked one would otherwise vanish
    /// from the executor's view).
    inflight: HashMap<u64, Arc<ExecTask>>,
}

impl ExecInner {
    fn submit(&self, task: Arc<ExecTask>) {
        if task.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut g = self.ready.lock().unwrap();
        g.queue.push_back(task);
        self.signal.notify_all();
    }

    /// Signal an abort; the executor drops the future at the task's next
    /// scheduling point (a poll in progress cannot be interrupted).
    fn abort(&self) {
        let _g = self.ready.lock().unwrap();
        self.signal.notify_all();
    }
}

pub(crate) struct Executor {
    inner: Arc<ExecInner>,
}

impl Drop for Executor {
    fn drop(&mut self) {
        // Wake the executor thread so it notices the sole strong owner is
        // going away instead of waiting for the idle timeout.
        self.inner.abort();
    }
}

impl Executor {
    /// Start the executor thread. It holds the executor state weakly: a
    /// runtime that is dropped lets the thread retire immediately instead
    /// of pinning the core until process exit.
    fn start() -> Result<Executor, std::io::Error> {
        let inner = Arc::new(ExecInner {
            ready: Mutex::new(ExecState {
                queue: VecDeque::new(),
                inflight: HashMap::new(),
            }),
            signal: Condvar::new(),
        });
        let thread_inner = Arc::downgrade(&inner);
        thread::Builder::new()
            .name("yacordis-executor".into())
            .spawn(move || executor_loop(thread_inner))?;
        Ok(Executor { inner })
    }
}

fn drop_future(future: Option<FutureBox>) {
    if let Some(future) = future {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(future)));
    }
}

fn executor_loop(exec: Weak<ExecInner>) {
    loop {
        // The state dies with the runtime's executor. Nothing can submit
        // again once it is gone, so the thread retires.
        let Some(exec) = exec.upgrade() else {
            return;
        };
        // 1. Finish cancelled parked tasks (callbacks run outside locks).
        let aborted: Vec<Arc<ExecTask>> = {
            let mut g = exec.ready.lock().unwrap();
            let keys: Vec<u64> = g
                .inflight
                .iter()
                .filter(|(_, t)| t.unit.cancelled.load(Ordering::Acquire))
                .map(|(id, _)| *id)
                .collect();
            keys.into_iter()
                .filter_map(|id| g.inflight.remove(&id))
                .collect()
        };
        for task in aborted {
            finish_aborted(&task);
        }

        // 2. Poll the next queued task, if any.
        let task = {
            let mut g = exec.ready.lock().unwrap();
            g.queue.pop_front()
        };
        if let Some(task) = task {
            task.queued.store(false, Ordering::Release);
            if task.unit.cancelled.load(Ordering::Acquire) {
                {
                    let mut g = exec.ready.lock().unwrap();
                    g.inflight.remove(&task.unit.id);
                }
                finish_aborted(&task);
                continue;
            }
            let Some(mut future) = task.future.lock().unwrap().take() else {
                continue;
            };
            let waker = Waker::from(task.clone());
            let mut cx = TaskContext::from_waker(&waker);
            let poll = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
            match poll {
                Ok(Poll::Ready(outcome)) => {
                    drop_future(Some(future));
                    {
                        let mut g = exec.ready.lock().unwrap();
                        g.inflight.remove(&task.unit.id);
                    }
                    let outcome = if task.unit.cancelled.load(Ordering::Acquire) {
                        WorkOutcome::Cancelled
                    } else {
                        match outcome {
                            Ok(value) => WorkOutcome::Done(value),
                            Err(err) => WorkOutcome::Failed(err),
                        }
                    };
                    deliver(&task.unit, outcome);
                }
                Ok(Poll::Pending) => {
                    if task.unit.cancelled.load(Ordering::Acquire) {
                        drop_future(Some(future));
                        {
                            let mut g = exec.ready.lock().unwrap();
                            g.inflight.remove(&task.unit.id);
                        }
                        deliver(&task.unit, WorkOutcome::Cancelled);
                    } else {
                        *task.future.lock().unwrap() = Some(future);
                        let mut g = exec.ready.lock().unwrap();
                        g.inflight.insert(task.unit.id, task);
                    }
                }
                Err(payload) => {
                    drop_future(Some(future));
                    {
                        let mut g = exec.ready.lock().unwrap();
                        g.inflight.remove(&task.unit.id);
                    }
                    let outcome = if task.unit.cancelled.load(Ordering::Acquire) {
                        WorkOutcome::Cancelled
                    } else {
                        WorkOutcome::Panicked(crate::effect::panic_message(&payload))
                    };
                    deliver(&task.unit, outcome);
                }
            }
            continue;
        }

        // 3. Park until a waker or submitter wakes us, with a timeout so
        // a dropped runtime is noticed even without a final wake. The
        // state guard releases at iteration end, and the strong handle
        // with it — a retired runtime is observed on the next upgrade.
        let g = exec.ready.lock().unwrap();
        if g.queue.is_empty()
            && !g
                .inflight
                .values()
                .any(|t| t.unit.cancelled.load(Ordering::Acquire))
        {
            let (waited, _) = exec
                .signal
                .wait_timeout(g, Duration::from_millis(500))
                .unwrap();
            drop(waited);
        }
    }
}

fn finish_aborted(task: &Arc<ExecTask>) {
    // Dropping the future releases its resources outside locks; the unit's
    // completion callback observes the cancellation.
    let future = task.future.lock().unwrap().take();
    drop_future(future);
    deliver(&task.unit, WorkOutcome::Cancelled);
}

// ---------------------------------------------------------------------
// Core wiring
// ---------------------------------------------------------------------

#[derive(Default)]
pub(crate) struct WorkRegistry {
    pub sn: AtomicU64,
    exec: Mutex<Option<Executor>>,
}

impl WorkRegistry {
    pub fn next_work_id(&self) -> u64 {
        self.sn.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn executor(&self) -> Result<Arc<ExecInner>, CordisError> {
        let mut slot = self.exec.lock().unwrap();
        if let Some(exec) = slot.as_ref() {
            return Ok(exec.inner.clone());
        }
        let exec = Executor::start()
            .map_err(|err| CordisError::ComponentError(ComponentError::new(err)))?;
        let inner = exec.inner.clone();
        *slot = Some(exec);
        Ok(inner)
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
        // Simulate unload starting after active_fiber() passed and before
        // register_work committed.
        fiber.inner.lock().unwrap().unloading = true;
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
            move |_, outcome| {
                let _ = tx.send(match outcome {
                    WorkOutcome::Cancelled => "cancelled",
                    _ => "other",
                });
            },
        );
        assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        assert!(
            dropped.load(Ordering::SeqCst),
            "rejected work must be released before Err returns"
        );
        assert!(!ran.load(Ordering::SeqCst));
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "a rejected registration must not deliver a completion"
        );
        fiber.inner.lock().unwrap().unloading = false;
        handle.dispose();
    }

    #[test]
    fn registration_rejected_after_unload_started_drops_future_synchronously() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        fiber.inner.lock().unwrap().unloading = true;
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_future = polls.clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_guard = DropFlag(dropped.clone());
        let (tx, rx) = mpsc::channel::<&'static str>();
        let future = std::future::poll_fn(move |_| {
            let _drop_guard = &drop_guard;
            polls_future.fetch_add(1, Ordering::SeqCst);
            std::task::Poll::Ready(Ok(json!("ran")))
        });
        let result = ctx.start_future(
            fiber.clone(),
            "raced-future".into(),
            future,
            move |_, outcome| {
                let _ = tx.send(match outcome {
                    WorkOutcome::Cancelled => "cancelled",
                    _ => "other",
                });
            },
        );
        assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        assert!(
            dropped.load(Ordering::SeqCst),
            "rejected future must be released before Err returns"
        );
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        fiber.inner.lock().unwrap().unloading = false;
        handle.dispose();
    }

    #[test]
    fn drain_waits_for_registered_worker_to_start() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        let (tx, rx) = mpsc::channel::<&'static str>();
        let unit = ctx.new_work_unit(
            "late-start".into(),
            &fiber,
            move |_, outcome| {
                let _ = tx.send(match outcome {
                    WorkOutcome::Cancelled => "cancelled",
                    _ => "other",
                });
            },
            None,
        );
        ctx.register_work(&fiber, &unit, "test").expect("register");
        let drain_fiber = fiber.clone();
        let drain = thread::spawn(move || drain_fiber_works(&drain_fiber));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !unit.cancelled.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "drain must cancel the registered unit"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let ran = Arc::new(AtomicBool::new(false));
        let ran_work = ran.clone();
        let worker_unit = unit.clone();
        thread::spawn(move || {
            run_worker(
                worker_unit,
                Box::new(move |token| {
                    assert!(token.is_cancelled());
                    ran_work.store(true, Ordering::SeqCst);
                    Ok(json!(null))
                }),
            );
        });
        drain.join().expect("drain completes");
        assert!(ran.load(Ordering::SeqCst));
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).expect("outcome"),
            "cancelled"
        );
        unit.join();
        handle.dispose();
    }

    #[test]
    fn future_cancelled_before_task_submission_is_not_lost() {
        let (_ctx, handle, slot) = active_context();
        let ctx = slot.lock().unwrap().clone().expect("ctx");
        let fiber = ctx.fiber().upgrade().expect("fiber");
        let exec = ctx.core.work.executor().expect("start executor");
        let (tx, rx) = mpsc::channel::<&'static str>();
        let unit = ctx.new_work_unit(
            "raced-future".into(),
            &fiber,
            move |_, outcome| {
                let _ = tx.send(match outcome {
                    WorkOutcome::Cancelled => "cancelled",
                    _ => "other",
                });
            },
            Some(Arc::downgrade(&exec)),
        );
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_future = polls.clone();
        let future = std::future::poll_fn(move |_| {
            polls_future.fetch_add(1, Ordering::SeqCst);
            std::task::Poll::Ready(Ok(json!("ran")))
        });
        let task = ExecTask::new(future, unit.clone());
        unit.cancel();
        exec.submit(task);
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).expect("outcome"),
            "cancelled"
        );
        unit.join();
        assert_eq!(
            polls.load(Ordering::SeqCst),
            0,
            "a future cancelled before task submission must never be polled"
        );
        assert!(matches!(*unit.done.lock().unwrap(), DoneState::Done));
        handle.dispose();
    }
}
