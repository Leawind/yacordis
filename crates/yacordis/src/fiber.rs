//! Fibers: the lifecycle of one installed component instance.
//!
//! Mirrors cordis v4's `Fiber`: a fiber owns the effects created by its
//! component body. Service reservations belong to the installation. Each
//! execution commits a dependency view and a configuration revision, and
//! releases its effects before another execution starts.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{Future, poll_fn};
use std::ops::{Deref, DerefMut};
use std::panic::{AssertUnwindSafe, Location, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use serde_json::{Value, json};

use crate::async_rt::{AsyncSignal, BoxFuture, MaybeAsync, catch_future_panic};
use crate::component::{Component, Inject};
use crate::context::{Context, Core};
use crate::deps::{CommittedMap, DependencyState, Epoch};
use crate::effect::{EffectHandle, ScopeGuard, panic_message};
use crate::error::{ComponentError, ComponentFrame, CordisError};
use crate::events;
use crate::isolate::{IsolateLabel, IsolateMap, ServiceKey, ServiceKeyRef, ServiceLookup};
use crate::work::{CancellationToken, WorkExecutor};

/// Lifecycle state of a fiber (Cordis v4 eight-state model).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiberState {
    /// Waiting for required services or for contested service names.
    Pending,
    /// Waiting for asynchronous configuration validation before loading.
    Validating,
    /// Executing the component body (synchronous or asynchronous).
    Loading,
    /// The component body ran and its effects are live.
    Active,
    /// Validating or applying a configuration update while continuing to
    /// provide services.
    Updating,
    /// Draining dependents and active tasks, and reverting registered effects.
    Unloading,
    /// The component body or config validation failed; effects were rolled
    /// back. A valid `update()` or component replacement recovers it; body
    /// failures are also recoverable through `restart()`.
    Failed,
    /// Disposed: effects reverted, deregistered from the registry.
    Disposed,
}

impl FiberState {
    /// Lowercase name used in `internal/status` payloads.
    pub fn as_str(&self) -> &'static str {
        match self {
            FiberState::Pending => "pending",
            FiberState::Validating => "validating",
            FiberState::Loading => "loading",
            FiberState::Active => "active",
            FiberState::Updating => "updating",
            FiberState::Unloading => "unloading",
            FiberState::Failed => "failed",
            FiberState::Disposed => "disposed",
        }
    }

    /// Whether this state is one of the four settled states (`Pending`,
    /// `Active`, `Failed`, `Disposed`).
    #[must_use]
    pub fn is_settled(&self) -> bool {
        matches!(
            self,
            FiberState::Pending | FiberState::Active | FiberState::Failed | FiberState::Disposed
        )
    }
}

/// Lifecycle phase still in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiberTransition {
    /// Asynchronous configuration validation is in flight.
    Validating,
    /// A component body is running or its outcome is being published.
    Loading,
    /// Effects are being torn down, including a disposal whose teardown
    /// has not finished.
    Unloading,
    /// A configuration update or restart is in flight.
    Updating,
}

/// Point-in-time lifecycle view of a fiber.
///
/// The snapshot reports the visible state, blockers and any phase in flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiberSnapshot {
    /// Externally visible lifecycle state.
    pub state: FiberState,
    /// Required service names currently unavailable, in declaration order.
    pub missing: Vec<String>,
    /// Declared service names held by another provider while pending.
    pub conflicts: Vec<String>,
    /// Failure reason when the fiber is failed.
    pub reason: Option<String>,
    /// Phase in flight, if any.
    pub transition: Option<FiberTransition>,
}

impl FiberSnapshot {
    /// Whether no lifecycle work is in flight. A pending fiber waiting for
    /// services is settled.
    pub fn is_settled(&self) -> bool {
        self.transition.is_none()
    }

    pub(crate) fn disposed() -> Self {
        Self {
            state: FiberState::Disposed,
            missing: Vec::new(),
            conflicts: Vec::new(),
            reason: None,
            transition: None,
        }
    }
}

/// Per-fiber lifecycle tracing for post-mortem diagnostics (stress
/// tests). Disabled in release builds unless `YACORDIS_LIFECYCLE_TRACE`
/// is set: the ring retains one bucket per fiber id, so a long-lived
/// release process would pay for traces nobody reads.
/// Lock discipline: this module never locks `Fiber::inner` — callers may
/// already hold it, and the mutex is not re-entrant.
pub(crate) mod lifecycle_trace {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    const CAP_PER_FIBER: usize = 64;
    const MAX_FIBERS: usize = 4096;

    type Ring = Mutex<(HashMap<u64, Vec<String>>, usize)>;

    fn enabled() -> bool {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(|| {
            cfg!(debug_assertions) || std::env::var_os("YACORDIS_LIFECYCLE_TRACE").is_some()
        })
    }

    fn ring() -> &'static Ring {
        static RING: OnceLock<Ring> = OnceLock::new();
        RING.get_or_init(|| Mutex::new((HashMap::new(), 0)))
    }

    pub(crate) fn trace(event: impl std::fmt::Display, fiber: &super::Fiber) {
        if !enabled() {
            return;
        }
        let tid = std::thread::current().id();
        let line = format!("T{tid:?} {event}");
        let mut guard = ring().lock().unwrap();
        let (map, total) = &mut *guard;
        if *total >= MAX_FIBERS * 2 {
            return; // saturated; post-mortem covers the earliest fibers only
        }
        let entry = map.entry(fiber.id).or_default();
        if entry.len() >= CAP_PER_FIBER {
            entry.remove(0);
        }
        entry.push(line);
        *total += 1;
    }

    pub(crate) fn dump_fiber(id: u64) -> Vec<String> {
        ring()
            .lock()
            .unwrap()
            .0
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }
}

/// A service implementation registered by a fiber.
pub(crate) struct ServiceImpl {
    pub uid: u64,
    pub name: String,
    pub value: ArcSwapOption<crate::reflect::Publication>,
    pub check: OnceLock<crate::service::ServiceCheck>,
    /// Invalidates an in-flight readiness check when a value or its
    /// readiness changes during a user callback.
    pub check_revision: AtomicU64,
    pub owner: Weak<Fiber>,
    pub owner_id: u64,
    pub owner_name: String,
    pub label: IsolateLabel,
    /// Fibers whose committed execution holds this implementation.
    pub(crate) dependents: Mutex<HashSet<u64>>,
    pub(crate) dependents_signal: AsyncSignal,
}

pub(crate) fn next_service_uid() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl ServiceImpl {
    pub fn get_value(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.value
            .load()
            .as_ref()
            .map(|publication| publication.data.clone())
    }

    pub(crate) fn add_dependent(&self, fiber_id: u64) {
        self.dependents.lock().unwrap().insert(fiber_id);
    }

    pub(crate) fn remove_dependent(&self, fiber_id: u64) {
        let removed = self.dependents.lock().unwrap().remove(&fiber_id);
        if removed {
            self.dependents_signal.notify_all();
        }
    }

    fn released(&self) -> Option<()> {
        self.dependents.lock().unwrap().is_empty().then_some(())
    }

    fn wait_for_dependents(&self) {
        let _ = self
            .dependents_signal
            .wait_sync_until(|| self.released(), Duration::MAX);
    }

    async fn wait_for_dependents_async(&self) {
        self.dependents_signal
            .wait_async_until(|| self.released())
            .await;
    }
}

/// Handle for cancelling an in-flight asynchronous validation or load task.
pub(crate) struct InFlightTask {
    pub(crate) id: u64,
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) exec: Weak<dyn WorkExecutor>,
}

impl InFlightTask {
    pub(crate) fn abort(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(exec) = self.exec.upgrade() {
            exec.abort_future(self.id);
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum PublicationPhase {
    #[default]
    Hidden,
    /// The body returned inside another notification batch.
    Queued,
    /// Status listeners can invalidate the execution before any announcement.
    Activating,
    /// Service listeners and subscribers are still being notified.
    Publishing,
    Published,
}

impl PublicationPhase {
    fn pending(self) -> bool {
        matches!(self, Self::Queued | Self::Activating | Self::Publishing)
    }

    fn announced(self) -> bool {
        matches!(self, Self::Publishing | Self::Published)
    }
}

pub(crate) struct FiberInner {
    pub state: FiberState,
    /// The raw config source retained for this fiber, after
    /// `internal/update` transformation and before schema defaults.
    pub config: Value,
    /// Config resolved through the current component's schema. `None` when
    /// validation has not run or was rejected.
    pub resolved_config: Option<Value>,
    /// Optional strongly-typed config cached by `Component::resolve_config`.
    pub parsed_config: Option<Arc<dyn Any + Send + Sync>>,
    /// Validation rejection for `config` under the current component schema.
    pub config_error: Option<ComponentError>,
    /// Changes whenever `config` or the component is replaced, so a
    /// validation result can detect that it went stale before committing.
    pub config_revision: u64,
    /// Newest validated update waiting for the current load to publish.
    pending_update: Option<Box<PendingUpdate>>,
    /// Sorted required binding identities, or `None` if one is missing.
    pub epoch: Option<Epoch>,
    pub error: Option<ComponentError>,
    /// The component this fiber runs. Held under the inner lock so
    /// `replace_component` can swap it against concurrent `reload` reads.
    pub component: Option<Arc<dyn Component>>,
    // Unlike config_revision this changes only when the component changes.
    pub(crate) component_generation: u64,
    pub(crate) owner: Option<crate::ComponentOwner>,
    /// Declared dependencies and the staged/committed service views.
    pub deps: DependencyState,
    /// Declared names and their reservation across executions.
    pub provides: Vec<String>,
    pub claims: crate::provision::Claims,
    /// The execution retains its publications throughout dependent and local cleanup.
    pub provisions: Vec<Arc<ServiceImpl>>,
    publication: PublicationPhase,
    /// Effects owned by this fiber, disposed in reverse order.
    pub batches: Vec<EffectHandle>,
    /// The effect that installs this fiber into its parent's cascade;
    /// retired when the fiber disposes so the parent does not accumulate
    /// spent entries.
    pub disposal: Option<EffectHandle>,
    /// In-flight framework work units (`run_blocking`/`spawn_future`);
    /// cancelled and joined before effects are rolled back.
    pub works: Vec<Arc<crate::work::WorkUnit>>,
    /// Cancellation token for the current execution (loading or active);
    /// replaced on every load and cancelled when unloading starts.
    pub signal: Option<CancellationToken>,
    /// Asynchronous config validation is currently in flight.
    pub validating: bool,
    pub in_flight_validation: Option<InFlightTask>,
    pub loading: bool,
    pub in_flight_load: Option<InFlightTask>,
    pub load_generation: u64,
    pub unloading: bool,
    pub disposed: bool,
    /// A disposal call has arrived, possibly still waiting for the
    /// lifecycle gate.
    pub dispose_requested: bool,
    /// A disposer asked its own fiber to dispose during loading or an
    /// unload; the owning lifecycle operation performs the teardown.
    pub deferred_dispose: bool,
    /// Depth of in-flight update/restart operations.
    pub updating: usize,
    /// A keep-alive unload cleared the execution and still has to re-stage
    /// dependencies and run any follow-up transition.
    pub rechecking: bool,
    /// Accounting flags mirrored to `Core` atomic fast-path counters.
    counted_pending_req: bool,
    counted_provides: bool,
    counted_committed: bool,
}

impl FiberInner {
    /// Signal invalidation now; invoke the host's cancellation hook unlocked.
    fn invalidate_load(&mut self) -> Option<InFlightTask> {
        if let Some(signal) = &self.signal {
            signal.cancel();
        }
        self.in_flight_load.take()
    }

    pub(crate) fn is_disposing(&self) -> bool {
        self.disposed || self.dispose_requested || self.unloading
    }

    /// Whether disposal was requested or has completed, excluding a
    /// keep-alive unload that may still be restarted.
    pub(crate) fn is_dispose_requested(&self) -> bool {
        self.disposed || self.dispose_requested
    }

    pub(crate) fn is_live(&self) -> bool {
        if self.unloading || self.disposed || self.validating {
            return false;
        }
        if self.loading {
            return true;
        }
        self.state == FiberState::Active && (self.updating > 0 || !self.dispose_requested)
    }

    pub(crate) fn is_ready(&self) -> bool {
        if self.loading
            || self.publication == PublicationPhase::Queued
            || self.unloading
            || self.disposed
            || self.validating
        {
            return false;
        }
        self.state == FiberState::Active && (self.updating > 0 || !self.dispose_requested)
    }

    /// Live externally-visible 8-state Cordis v4 [`FiberState`].
    pub(crate) fn effective_state(&self) -> FiberState {
        if self.disposed && !self.unloading {
            return FiberState::Disposed;
        }
        if self.unloading {
            return FiberState::Unloading;
        }
        if self.validating {
            return FiberState::Validating;
        }
        if self.loading || self.publication == PublicationPhase::Queued {
            return FiberState::Loading;
        }
        if self.updating > 0 && self.state == FiberState::Active {
            return FiberState::Updating;
        }
        self.state
    }

    fn is_settled(&self) -> bool {
        !self.validating
            && !self.loading
            && !self.publication.pending()
            && self.pending_update.is_none()
            && !self.unloading
            && self.updating == 0
            && !(self.dispose_requested && !self.disposed)
            && !(self.rechecking && self.state == FiberState::Pending)
    }

    fn snapshot(&self, fiber: &Fiber) -> FiberSnapshot {
        let state = self.effective_state();
        let missing = if self.state == FiberState::Pending && !self.disposed {
            self.deps.missing()
        } else {
            Vec::new()
        };
        let reason = if self.state == FiberState::Failed {
            self.error
                .as_ref()
                .or(self.config_error.as_ref())
                .map(ToString::to_string)
        } else {
            None
        };
        let transition = if self.validating {
            Some(FiberTransition::Validating)
        } else if self.unloading {
            Some(FiberTransition::Unloading)
        } else if self.loading || self.publication.pending() {
            Some(FiberTransition::Loading)
        } else if self.updating > 0 || self.pending_update.is_some() {
            Some(FiberTransition::Updating)
        } else if (self.dispose_requested && !self.disposed)
            || (self.rechecking && self.state == FiberState::Pending)
        {
            Some(FiberTransition::Unloading)
        } else {
            None
        };
        FiberSnapshot {
            state,
            missing,
            conflicts: if state == FiberState::Pending {
                self.claims.conflicts(fiber)
            } else {
                Vec::new()
            },
            reason,
            transition,
        }
    }
}

/// Lock-free-fast-path counter for pending lifecycle operations, supporting
/// both blocking and non-blocking async waiters.
pub(crate) struct QuiesceCounter {
    count: AtomicI64,
    signal: AsyncSignal,
}

impl QuiesceCounter {
    pub(crate) fn new() -> Self {
        Self {
            count: AtomicI64::new(0),
            signal: AsyncSignal::new(),
        }
    }

    pub(crate) fn load(&self) -> i64 {
        self.count.load(Ordering::SeqCst)
    }

    pub(crate) fn inc(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn dec(&self) {
        if self.count.fetch_sub(1, Ordering::SeqCst) <= 1 {
            self.signal.notify_all();
        }
    }

    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        if self.count.load(Ordering::SeqCst) <= 0 {
            return true;
        }
        self.signal
            .wait_sync_until(
                || (self.count.load(Ordering::SeqCst) <= 0).then_some(()),
                timeout,
            )
            .is_some()
    }

    pub(crate) async fn wait_async(&self) {
        if self.count.load(Ordering::SeqCst) <= 0 {
            return;
        }
        self.signal
            .wait_async_until(|| (self.count.load(Ordering::SeqCst) <= 0).then_some(()))
            .await;
    }
}

pub(crate) fn global_pending_ops() -> &'static QuiesceCounter {
    static PENDING_OPS: OnceLock<QuiesceCounter> = OnceLock::new();
    PENDING_OPS.get_or_init(QuiesceCounter::new)
}

pub(crate) fn global_async_pending_ops() -> &'static QuiesceCounter {
    static ASYNC_PENDING_OPS: OnceLock<QuiesceCounter> = OnceLock::new();
    ASYNC_PENDING_OPS.get_or_init(QuiesceCounter::new)
}

pub(crate) fn pending_ops() -> i64 {
    global_pending_ops().load() + global_async_pending_ops().load()
}

/// How long a quiesce wait blocks before giving up. An op that never
/// completes is a deadlock in user code (a body or disposer blocking
/// forever); waiting without a bound would hide it behind a hung host.
pub(crate) const QUIESCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Wait until no lifecycle op (sync or async) is pending anywhere in the
/// process, giving up after `timeout`.
pub(crate) fn wait_until_quiescent(timeout: std::time::Duration) -> bool {
    let started = Instant::now();
    loop {
        if global_pending_ops().load() <= 0 && global_async_pending_ops().load() <= 0 {
            return true;
        }
        let elapsed = started.elapsed();
        if elapsed >= timeout {
            return false;
        }
        let remaining = timeout.saturating_sub(elapsed);
        if global_pending_ops().load() > 0 && !global_pending_ops().wait(remaining) {
            return false;
        }
        let elapsed = started.elapsed();
        if elapsed >= timeout {
            return global_pending_ops().load() <= 0 && global_async_pending_ops().load() <= 0;
        }
        let remaining = timeout.saturating_sub(elapsed);
        if global_async_pending_ops().load() > 0 && !global_async_pending_ops().wait(remaining) {
            return false;
        }
    }
}

/// Asynchronously wait until no lifecycle op (sync or async) is pending
/// anywhere in the process.
pub(crate) async fn wait_until_quiescent_async() {
    loop {
        if global_pending_ops().load() <= 0 && global_async_pending_ops().load() <= 0 {
            return;
        }
        if global_pending_ops().load() > 0 {
            global_pending_ops().wait_async().await;
        }
        if global_async_pending_ops().load() > 0 {
            global_async_pending_ops().wait_async().await;
        }
    }
}

/// RAII accounting token for one pending lifecycle operation, tracked in
/// both the process-global counter and (when attached) its runtime counter.
/// Scheduled ops participate in implicit synchronous waits. Async work and
/// direct caller-driven transitions participate in explicit quiescence only,
/// so installing an unrelated component cannot deadlock a worker being drained.
pub(crate) struct PendingOp {
    core: Option<Weak<Core>>,
    is_async: bool,
}

impl PendingOp {
    pub(crate) fn new(core: Option<&Arc<Core>>) -> Self {
        global_pending_ops().inc();
        if let Some(core) = core {
            core.pending_ops.inc();
        }
        Self {
            core: core.map(Arc::downgrade),
            is_async: false,
        }
    }

    pub(crate) fn new_async(core: Option<&Arc<Core>>) -> Self {
        global_async_pending_ops().inc();
        if let Some(core) = core {
            core.async_pending_ops.inc();
        }
        Self {
            core: core.map(Arc::downgrade),
            is_async: true,
        }
    }

    fn direct(core: &Arc<Core>) -> Self {
        Self::new_async(Some(core))
    }
}

impl Drop for PendingOp {
    fn drop(&mut self) {
        if self.is_async {
            if let Some(core) = self.core.as_ref().and_then(Weak::upgrade) {
                core.async_pending_ops.dec();
            }
            global_async_pending_ops().dec();
        } else {
            if let Some(core) = self.core.as_ref().and_then(Weak::upgrade) {
                core.pending_ops.dec();
            }
            global_pending_ops().dec();
        }
    }
}

/// Wraps a spawned async lifecycle future so its [`PendingOp`] token drops
/// strictly after the inner future (and all `Arc<Fiber>` / `Arc<Core>`
/// captures inside it) has been dropped by the executor.
struct PendingOpFuture<F> {
    fut: F,
    _pending: PendingOp,
}

impl<F: std::future::Future + Unpin> std::future::Future for PendingOpFuture<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.fut).poll(cx)
    }
}

/// Per-`Core` non-blocking FIFO mailbox serializing cross-thread lifecycle
/// transition micro-steps while keeping re-entrant calls on the active driver
/// thread inline and never holding the lock across user callbacks.
#[derive(Default)]
struct MailboxInner {
    owner: Option<ThreadId>,
    queue: VecDeque<Box<dyn FnOnce() + Send>>,
}

#[derive(Default)]
pub(crate) struct LifecycleMailbox {
    inner: Mutex<MailboxInner>,
}

impl LifecycleMailbox {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Run `step` inline if the mailbox is uncontended or owned by the
    /// current thread; otherwise enqueue FIFO for the active owner to drain.
    pub(crate) fn submit(&self, mut step: Box<dyn FnOnce() + Send>) {
        let me = std::thread::current().id();
        {
            let mut inner = self.inner.lock().unwrap();
            match inner.owner {
                Some(owner) if owner == me => {
                    drop(inner);
                    step();
                    return;
                }
                Some(_) => {
                    inner.queue.push_back(step);
                    return;
                }
                None => inner.owner = Some(me),
            }
        }
        // Other submitters have already returned. Finish their callbacks
        // before propagating a panic to the driver.
        let mut failure = None;
        loop {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(step)) {
                failure.get_or_insert(payload);
            }
            let mut inner = self.inner.lock().unwrap();
            let Some(next) = inner.queue.pop_front() else {
                // Publish idle under the same lock that observed an empty queue.
                inner.owner = None;
                break;
            };
            step = next;
        }
        if let Some(payload) = failure {
            std::panic::resume_unwind(payload);
        }
    }
}

#[derive(Clone)]
pub(crate) enum InterceptValue {
    Json(Value),
    Typed(Arc<dyn Any + Send + Sync>),
}

type InterceptStacks = HashMap<ServiceKey, Vec<(u64, InterceptValue)>>;
type InterceptSnap = HashMap<ServiceKey, InterceptValue>;

pub(crate) struct InterceptTable {
    stacks: Mutex<InterceptStacks>,
    snap: ArcSwap<InterceptSnap>,
    entry_count: AtomicUsize,
}

impl Default for InterceptTable {
    fn default() -> Self {
        Self {
            stacks: Mutex::new(HashMap::new()),
            snap: ArcSwap::from_pointee(HashMap::new()),
            entry_count: AtomicUsize::new(0),
        }
    }
}

impl InterceptTable {
    fn push(&self, key: ServiceKey, id: u64, value: InterceptValue) {
        let mut stacks = self.stacks.lock().unwrap();
        stacks
            .entry(key.clone())
            .or_default()
            .push((id, value.clone()));
        let mut next = (**self.snap.load()).clone();
        next.insert(key, value);
        self.snap.store(Arc::new(next));
        self.entry_count.fetch_add(1, Ordering::AcqRel);
    }

    fn remove(&self, key: &ServiceKey, id: u64) -> bool {
        let mut stacks = self.stacks.lock().unwrap();
        let Some(stack) = stacks.get_mut(key) else {
            return false;
        };
        let Some(index) = stack.iter().position(|(entry_id, _)| *entry_id == id) else {
            return false;
        };
        let removed = stack.remove(index);
        if index == stack.len() {
            let mut next = (**self.snap.load()).clone();
            if let Some((_, top)) = stack.last() {
                next.insert(key.clone(), top.clone());
            } else {
                next.remove(key);
                stacks.remove(key);
            }
            self.snap.store(Arc::new(next));
        }
        self.entry_count.fetch_sub(1, Ordering::AcqRel);
        drop(stacks);
        drop(removed);
        true
    }

    fn get_top(&self, name: &str, label: IsolateLabel) -> Option<InterceptValue> {
        self.snap
            .load()
            .get(&ServiceLookup(name, label) as &dyn ServiceKeyRef)
            .cloned()
    }
}

const BIT_STATE_MASK: u32 = 0b111;
const BIT_READY: u32 = 1 << 3;
const BIT_LIVE: u32 = 1 << 4;
const BIT_DISPOSE_REQUESTED: u32 = 1 << 5;
const BIT_HAS_PROVISIONS: u32 = 1 << 6;
const BIT_HAS_COMMITTED: u32 = 1 << 7;
const BIT_PENDING_UPDATE: u32 = 1 << 8;

fn pack_state_bits(inner: &FiberInner) -> u32 {
    let state = match inner.effective_state() {
        FiberState::Pending => 0,
        FiberState::Validating => 1,
        FiberState::Loading => 2,
        FiberState::Active => 3,
        FiberState::Updating => 4,
        FiberState::Unloading => 5,
        FiberState::Failed => 6,
        FiberState::Disposed => 7,
    };
    let mut bits = state;
    if inner.is_ready() {
        bits |= BIT_READY;
    }
    if inner.pending_update.is_some() {
        bits |= BIT_PENDING_UPDATE;
    }
    if inner.is_live() {
        bits |= BIT_LIVE;
    }
    if inner.is_dispose_requested() {
        bits |= BIT_DISPOSE_REQUESTED;
    }
    if !inner.provisions.is_empty() {
        bits |= BIT_HAS_PROVISIONS;
    }
    if inner
        .deps
        .committed
        .as_ref()
        .is_some_and(|map| !map.is_empty())
    {
        bits |= BIT_HAS_COMMITTED;
    }
    bits
}

fn unpack_state(bits: u32) -> FiberState {
    match bits & BIT_STATE_MASK {
        0 => FiberState::Pending,
        1 => FiberState::Validating,
        2 => FiberState::Loading,
        3 => FiberState::Active,
        4 => FiberState::Updating,
        5 => FiberState::Unloading,
        6 => FiberState::Failed,
        _ => FiberState::Disposed,
    }
}

pub(crate) struct FiberInnerGuard<'a> {
    fiber: &'a Fiber,
    guard: Option<MutexGuard<'a, FiberInner>>,
}

impl Deref for FiberInnerGuard<'_> {
    type Target = FiberInner;

    fn deref(&self) -> &Self::Target {
        self.guard.as_deref().expect("guard alive")
    }
}

impl DerefMut for FiberInnerGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_deref_mut().expect("guard alive")
    }
}

impl Drop for FiberInnerGuard<'_> {
    fn drop(&mut self) {
        let Some(mut guard) = self.guard.take() else {
            return;
        };
        let has_nonempty_committed = guard
            .deps
            .committed
            .as_ref()
            .is_some_and(|map| !map.is_empty());
        let old_committed = if guard.deps.take_committed_dirty() {
            let next = if has_nonempty_committed {
                guard.deps.committed.clone().map(Arc::new)
            } else {
                None
            };
            self.fiber.committed.swap(next)
        } else {
            None
        };
        let bits = pack_state_bits(&guard);
        self.fiber.state_bits.store(bits, Ordering::Release);

        let want_pending_req = guard.state == FiberState::Pending && guard.deps.has_required();
        let want_provides = !guard.disposed && !guard.provides.is_empty();
        let want_committed = has_nonempty_committed;

        let pending_delta = want_pending_req as isize - guard.counted_pending_req as isize;
        let provides_delta = want_provides as isize - guard.counted_provides as isize;
        let committed_delta = want_committed as isize - guard.counted_committed as isize;
        guard.counted_pending_req = want_pending_req;
        guard.counted_provides = want_provides;
        guard.counted_committed = want_committed;

        drop(guard);
        drop(old_committed);

        if pending_delta != 0 || provides_delta != 0 || committed_delta != 0 {
            if let Some(core) = self.fiber.core.get().and_then(Weak::upgrade) {
                adjust_counter(&core.pending_required_fibers, pending_delta);
                adjust_counter(&core.declared_provides_fibers, provides_delta);
                adjust_counter(&core.active_committed_fibers, committed_delta);
            }
        }
    }
}

fn adjust_counter(counter: &AtomicUsize, delta: isize) {
    if delta > 0 {
        counter.fetch_add(delta as usize, Ordering::AcqRel);
    } else if delta < 0 {
        counter.fetch_sub((-delta) as usize, Ordering::AcqRel);
    }
}

pub(crate) struct Fiber {
    pub id: u64,
    pub name: String,
    /// Caller location captured via `#[track_caller]` at install time.
    pub installed_at: &'static Location<'static>,
    /// Optional external source location (FFI/IPC component metadata).
    pub external_location: Option<String>,
    pub parent: Option<Weak<Fiber>>,
    /// The registry owns the members. Backlinks must not retain the group.
    pub runtime: RwLock<Weak<crate::registry::Runtime>>,
    pub self_weak: OnceLock<Weak<Fiber>>,
    /// The runtime this fiber belongs to, weakly: a fiber must never keep
    /// its `Core` alive (the core owns the root fiber, so a strong link
    /// here would form a cycle no `Arc` can collect).
    pub core: OnceLock<Weak<Core>>,
    pub inner: Mutex<FiberInner>,
    /// Lock-free projection of `FiberInner` state flags, kept in sync by
    /// `FiberInnerGuard::drop`.
    state_bits: AtomicU32,
    /// Lock-free projection of `FiberInner::deps.committed`.
    committed: ArcSwapOption<CommittedMap>,
    /// Serializes lifecycle ops on this fiber. `busy` + the deferred queue
    /// live under one lock so a racer can never push an op after the
    /// holder released the flag without it being drained (lost wakeup).
    schedule: Mutex<ScheduleState>,
    /// Mirrors the schedule lock's `busy` flag for lock-free checks while
    /// holding `inner` (never acquire the schedule lock under `inner`).
    scheduling: AtomicBool,
    /// Serializes top-level lifecycle calls across threads (reload/update/
    /// restart/dispose). Re-entrant on the owning thread.
    lifecycle: LifecycleGate,
    /// Waiters can retain the signal without owning the execution or its resources.
    settle_signal: OnceLock<Arc<AsyncSignal>>,
    /// The isolation group map this fiber was installed under.
    pub(crate) isolate: IsolateMap,
    /// Lazily-allocated intercept table for JSON and typed service overrides.
    intercepts: OnceLock<InterceptTable>,
    /// Lazily-allocated per-fiber event source carrying its `update` chain.
    events: OnceLock<Arc<events::EventBus>>,
    /// Set when any effect owned by this fiber finishes early so the next
    /// push prunes spent entries in O(1) amortized time.
    batches_dirty: AtomicBool,
}

struct QueuedOp {
    op: Op,
    pending: PendingOp,
}

#[derive(Default)]
struct ScheduleState {
    busy: bool,
    queue: Vec<QueuedOp>,
}

#[derive(Default)]
struct GateStatus {
    owner: Option<ThreadId>,
    depth: usize,
    /// Set while the owner is waiting for in-flight work callbacks during
    /// a drain. Only work-completion threads may enter the gate in this
    /// state, so a callback touching the lifecycle cannot deadlock
    /// against the unload waiting for it.
    draining: bool,
}

struct LifecycleGate {
    status: Mutex<GateStatus>,
    signal: Condvar,
}

impl LifecycleGate {
    fn new() -> Self {
        Self {
            status: Mutex::new(GateStatus::default()),
            signal: Condvar::new(),
        }
    }

    fn enter(&self) -> LifecycleGuard<'_> {
        let me = std::thread::current().id();
        let callback = crate::work::in_completion_callback();
        let mut status = self.status.lock().unwrap();
        loop {
            match status.owner {
                Some(owner) if owner == me => {
                    status.depth += 1;
                    return LifecycleGuard { gate: self };
                }
                Some(_) => {
                    status = self.signal.wait(status).unwrap();
                }
                None => {
                    if !status.draining || callback {
                        status.owner = Some(me);
                        status.depth = 1;
                        return LifecycleGuard { gate: self };
                    }
                    status = self.signal.wait(status).unwrap();
                }
            }
        }
    }

    fn owner_is_current(&self) -> bool {
        let status = self.status.lock().unwrap();
        status.owner == Some(std::thread::current().id())
    }

    fn yield_for_drain(&self) -> DrainGuard<'_> {
        let me = std::thread::current().id();
        let mut status = self.status.lock().unwrap();
        // A drain can be reached again from a completion callback that
        // already runs inside a yielded gate. Never yield twice: the outer
        // drain owns the saved ownership and must restore it.
        if status.draining || status.owner != Some(me) {
            debug_assert_eq!(
                status.owner,
                Some(me),
                "drain yield requires gate ownership"
            );
            return DrainGuard {
                gate: self,
                saved: None,
            };
        }
        let depth = std::mem::replace(&mut status.depth, 0);
        status.owner = None;
        status.draining = true;
        self.signal.notify_all();
        DrainGuard {
            gate: self,
            saved: Some((me, depth)),
        }
    }
}

struct DrainGuard<'a> {
    gate: &'a LifecycleGate,
    saved: Option<(ThreadId, usize)>,
}

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        let Some((owner, depth)) = self.saved else {
            return;
        };
        let mut status = self.gate.status.lock().unwrap();
        while status.owner.is_some() {
            status = self.gate.signal.wait(status).unwrap();
        }
        status.owner = Some(owner);
        status.depth = depth;
        status.draining = false;
        self.gate.signal.notify_all();
    }
}

struct LifecycleGuard<'a> {
    gate: &'a LifecycleGate,
}

impl Drop for LifecycleGuard<'_> {
    fn drop(&mut self) {
        let mut status = self.gate.status.lock().unwrap();
        status.depth -= 1;
        if status.depth == 0 {
            status.owner = None;
            self.gate.signal.notify_all();
        }
    }
}

enum AcceptedUpdate {
    Restart,
    Queued(Arc<UpdateResult>),
    Notify(u64),
}

struct PendingUpdate {
    revision: u64,
    config: Value,
    resolved: crate::component::ResolvedConfig,
    result: Arc<UpdateResult>,
}

#[derive(Default)]
struct UpdateResult {
    result: Mutex<Option<Result<(), CordisError>>>,
    signal: AsyncSignal,
}

impl UpdateResult {
    fn complete(&self, result: Result<(), CordisError>) {
        *self.result.lock().unwrap() = Some(result);
        self.signal.notify_all();
    }

    async fn wait(&self) -> Result<(), CordisError> {
        self.signal
            .wait_async_until(|| self.result.lock().unwrap().take())
            .await
    }
}

enum RestartAction {
    Blocked,
    AbortLoad(Option<InFlightTask>),
    Unload,
    Activate,
}

/// Marks an update/restart as in flight for its whole scope;
/// clearing the mark wakes `settle` waiters and executes any deferred disposal.
struct UpdateGuard {
    fiber: Arc<Fiber>,
}

impl UpdateGuard {
    fn acquire(mut inner: FiberInnerGuard<'_>) -> Self {
        let entering = inner.effective_state() == FiberState::Active;
        inner.updating += 1;
        let guard = Self {
            fiber: inner.fiber.strong(),
        };
        drop(inner);
        if entering {
            guard.fiber.notify_waiters();
        }
        guard
    }
}

impl Drop for UpdateGuard {
    fn drop(&mut self) {
        let (dispose, resume) = {
            let mut inner = self.fiber.lock_inner();
            inner.updating = inner.updating.saturating_sub(1);
            let idle = inner.updating == 0 && !inner.loading && !inner.unloading && !inner.disposed;
            let dispose = idle && inner.deferred_dispose;
            if dispose {
                // Keep `is_settled() == false` across the handoff into
                // `begin_dispose` without emitting a premature wakeup.
                inner.rechecking = true;
            }
            (dispose, idle && inner.pending_update.is_some())
        };
        if dispose || resume {
            if let Some(core) = self.fiber.core.get().and_then(Weak::upgrade) {
                if dispose {
                    self.fiber.finalize_dispose(&core);
                    return;
                }
                self.fiber.resume_pending_update(&core);
            }
        }
        self.fiber.notify_waiters();
    }
}

#[derive(Clone, Copy)]
struct LoadStamp {
    generation: u64,
    revision: u64,
}

impl LoadStamp {
    fn current(self, inner: &FiberInner) -> bool {
        inner.loading
            && !inner.is_disposing()
            && inner.load_generation == self.generation
            && inner.config_revision == self.revision
            && inner
                .signal
                .as_ref()
                .is_some_and(|signal| !signal.is_cancelled())
    }
}

pub(crate) struct ExecOpGuard;

impl Drop for ExecOpGuard {
    fn drop(&mut self) {
        EXECUTING_OPS.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

thread_local! {
    static EXECUTING_OPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static ACTIVE_FIBER_LIFECYCLES: RefCell<Vec<Weak<Fiber>>> = const { RefCell::new(Vec::new()) };
}

/// A callback cannot join teardown that needs this callback to return.
pub(crate) struct FiberActivityGuard(usize);

impl FiberActivityGuard {
    fn enter(fiber: &Fiber) -> Self {
        let weak = fiber.self_weak.get().expect("live fiber");
        Self::inherit(std::slice::from_ref(weak))
    }

    pub(crate) fn inherit(fibers: &[Weak<Fiber>]) -> Self {
        if !fibers.is_empty() {
            ACTIVE_FIBER_LIFECYCLES.with(|stack| stack.borrow_mut().extend_from_slice(fibers));
        }
        Self(fibers.len())
    }
}

impl Drop for FiberActivityGuard {
    fn drop(&mut self) {
        if self.0 == 0 {
            return;
        }
        let outermost = ACTIVE_FIBER_LIFECYCLES.with(|stack| {
            let mut stack = stack.borrow_mut();
            let len = stack.len() - self.0;
            stack.truncate(len);
            stack.is_empty()
        });
        if outermost {
            crate::lifecycle::resume_deferred();
        }
    }
}

pub(crate) fn active_fiber_lifecycles() -> Vec<Weak<Fiber>> {
    ACTIVE_FIBER_LIFECYCLES.with(|stack| stack.borrow().clone())
}

pub(crate) fn in_fiber_lifecycle() -> bool {
    ACTIVE_FIBER_LIFECYCLES.with(|stack| !stack.borrow().is_empty())
}

/// Whether this thread is currently inside a lifecycle op. A `quiesce`
/// called from within an op (cascading dispose inside a disposer) would
/// wait for itself — callers skip it in that case; the outer op's
/// completion is what makes the cascade observable.
pub(crate) fn executing_op_on_this_thread() -> bool {
    EXECUTING_OPS.with(|c| c.get() > 0)
}

#[derive(Debug)]
pub(crate) enum Op {
    Reload { epoch: Epoch },
    Unload { generation: u64 },
}

enum UnloadReason {
    Explicit,
    DependencyLoss(u64),
}

fn fresh_inner(
    fiber_id: u64,
    state: FiberState,
    config: Value,
    component: Option<Arc<dyn Component>>,
    inject: Inject,
    provides: Vec<String>,
) -> FiberInner {
    let resolved_config = if component.is_none() {
        Some(config.clone())
    } else {
        None
    };
    FiberInner {
        state,
        config,
        resolved_config,
        parsed_config: None,
        config_error: None,
        config_revision: 0,
        pending_update: None,
        epoch: if matches!(state, FiberState::Active) {
            Some(Vec::new())
        } else {
            None
        },
        error: None,
        component,
        component_generation: 0,
        owner: None,
        deps: DependencyState::new(inject, fiber_id),
        claims: crate::provision::Claims::new(!provides.is_empty()),
        provides,
        provisions: Vec::new(),
        publication: PublicationPhase::Hidden,
        batches: Vec::new(),
        disposal: None,
        works: Vec::new(),
        signal: matches!(state, FiberState::Active).then(CancellationToken::new),
        validating: false,
        in_flight_validation: None,
        loading: false,
        in_flight_load: None,
        load_generation: 0,
        unloading: false,
        disposed: false,
        dispose_requested: false,
        deferred_dispose: false,
        updating: 0,
        rechecking: false,
        counted_pending_req: false,
        counted_provides: false,
        counted_committed: false,
    }
}

fn update_superseded_error() -> CordisError {
    CordisError::ComponentError(ComponentError(
        "update superseded before it was accepted".into(),
    ))
}

fn resolve_component_config_async(
    component: &Arc<dyn Component>,
    raw: &Value,
) -> MaybeAsync<'static, Result<crate::component::ResolvedConfig, String>> {
    let failed = |payload| {
        Err(format!(
            "config validation panicked: {}",
            panic_message(&payload)
        ))
    };
    match catch_unwind(AssertUnwindSafe(|| component.resolve_config_async(raw))) {
        Ok(MaybeAsync::Ready(res)) => MaybeAsync::Ready(res),
        Ok(MaybeAsync::Pending(fut)) => {
            let guarded = catch_future_panic(fut);
            MaybeAsync::Pending(Box::pin(async move {
                guarded.await.unwrap_or_else(|err| failed(err.payload))
            }))
        }
        Err(payload) => MaybeAsync::Ready(failed(payload)),
    }
}

/// Live `Fiber` allocations: residue tests assert this returns to its
/// baseline after a lifecycle. The steady-state cost is one relaxed
/// atomic increment and one decrement per fiber.
pub(crate) static LIVE_FIBERS: AtomicUsize = AtomicUsize::new(0);

impl Drop for Fiber {
    fn drop(&mut self) {
        self.committed.store(None);
        // A whole context can go away without an explicit dispose.
        let inner = self.inner.get_mut().unwrap();
        if let Some(signal) = inner.signal.take() {
            signal.cancel();
        }
        if let Some(owner) = inner.owner.take() {
            owner.unbind(self.id, inner.component_generation);
        }
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            if inner.counted_pending_req {
                core.pending_required_fibers.fetch_sub(1, Ordering::AcqRel);
            }
            if inner.counted_provides {
                core.declared_provides_fibers.fetch_sub(1, Ordering::AcqRel);
            }
            if inner.counted_committed {
                core.active_committed_fibers.fetch_sub(1, Ordering::AcqRel);
            }
            if let Some(table) = self.intercepts.get() {
                let remaining = table.entry_count.swap(0, Ordering::AcqRel);
                if remaining > 0 {
                    core.active_intercept_entries
                        .fetch_sub(remaining, Ordering::AcqRel);
                }
            }
        }
        LIVE_FIBERS.fetch_sub(1, Ordering::Relaxed);
        self.notify_waiters();
    }
}

impl Fiber {
    #[track_caller]
    pub(crate) fn new_root() -> Arc<Fiber> {
        let installed_at = Location::caller();
        LIVE_FIBERS.fetch_add(1, Ordering::Relaxed);
        let inner = fresh_inner(
            0,
            FiberState::Active,
            Value::Null,
            None,
            Inject::none(),
            Vec::new(),
        );
        let bits = pack_state_bits(&inner);
        Arc::new_cyclic(|weak| Fiber {
            id: 0,
            name: "root".into(),
            installed_at,
            external_location: None,
            parent: None,
            runtime: RwLock::new(Weak::new()),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(inner),
            state_bits: AtomicU32::new(bits),
            committed: ArcSwapOption::from(None),
            schedule: Mutex::new(ScheduleState::default()),
            scheduling: AtomicBool::new(false),
            lifecycle: LifecycleGate::new(),
            settle_signal: OnceLock::new(),
            isolate: IsolateMap::default(),
            intercepts: OnceLock::new(),
            events: OnceLock::new(),
            batches_dirty: AtomicBool::new(false),
        })
    }

    pub(crate) fn install(
        core: &Arc<Core>,
        isolate: IsolateMap,
        parent: Weak<Fiber>,
        component: Arc<dyn Component>,
        config: Value,
        name: String,
        installed_at: &'static Location<'static>,
    ) -> Result<Arc<Fiber>, CordisError> {
        let inject = component.inject();
        let provides = component.provides();
        crate::provision::validate(&inject, &provides)?;
        let id = core.next_fiber_id();
        LIVE_FIBERS.fetch_add(1, Ordering::Relaxed);
        let mut inner = fresh_inner(
            id,
            FiberState::Pending,
            config,
            Some(component),
            inject,
            provides,
        );
        let bits = pack_state_bits(&inner);
        if inner.state == FiberState::Pending && inner.deps.has_required() {
            inner.counted_pending_req = true;
            core.pending_required_fibers.fetch_add(1, Ordering::AcqRel);
        }
        if !inner.provides.is_empty() {
            inner.counted_provides = true;
            core.declared_provides_fibers.fetch_add(1, Ordering::AcqRel);
        }
        let fiber = Arc::new_cyclic(|weak| Fiber {
            id,
            name,
            installed_at,
            external_location: None,
            parent: Some(parent),
            runtime: RwLock::new(Weak::new()),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(inner),
            state_bits: AtomicU32::new(bits),
            committed: ArcSwapOption::from(None),
            schedule: Mutex::new(ScheduleState::default()),
            scheduling: AtomicBool::new(false),
            lifecycle: LifecycleGate::new(),
            settle_signal: OnceLock::new(),
            isolate,
            intercepts: OnceLock::new(),
            events: OnceLock::new(),
            batches_dirty: AtomicBool::new(false),
        });
        let _ = fiber.core.set(Arc::downgrade(core));
        Ok(fiber)
    }

    /// Walk this fiber and its ancestor chain up to (excluding) the root fiber,
    /// producing a logical component installation stack that survives `.await`.
    pub(crate) fn component_stack(&self) -> Vec<ComponentFrame> {
        let mut frames = Vec::new();
        if self.id != 0 {
            let location = self
                .external_location
                .clone()
                .unwrap_or_else(|| self.installed_at.to_string());
            frames.push(ComponentFrame {
                fiber_id: self.id,
                name: self.name.clone(),
                location,
            });
        }
        let mut current = self.parent.as_ref().and_then(Weak::upgrade);
        let mut hops = 0;
        while let Some(fiber) = current {
            if fiber.id == 0 {
                break;
            }
            let location = fiber
                .external_location
                .clone()
                .unwrap_or_else(|| fiber.installed_at.to_string());
            frames.push(ComponentFrame {
                fiber_id: fiber.id,
                name: fiber.name.clone(),
                location,
            });
            current = fiber.parent.as_ref().and_then(Weak::upgrade);
            hops += 1;
            if hops > 4096 {
                break;
            }
        }
        frames
    }

    pub(crate) fn lock_inner(&self) -> FiberInnerGuard<'_> {
        FiberInnerGuard {
            fiber: self,
            guard: Some(self.inner.lock().unwrap()),
        }
    }

    pub(crate) fn events(&self) -> Arc<events::EventBus> {
        self.events.get_or_init(events::EventBus::new).clone()
    }

    pub(crate) fn events_if_init(&self) -> Option<&Arc<events::EventBus>> {
        self.events.get()
    }

    pub(crate) fn push_intercept(
        &self,
        core: &Arc<Core>,
        key: ServiceKey,
        id: u64,
        value: InterceptValue,
    ) {
        let table = self.intercepts.get_or_init(InterceptTable::default);
        table.push(key, id, value);
        core.active_intercept_entries.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn remove_intercept(&self, core: Option<&Core>, key: &ServiceKey, id: u64) {
        let Some(table) = self.intercepts.get() else {
            return;
        };
        if table.remove(key, id) {
            if let Some(core) = core {
                core.active_intercept_entries.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    pub(crate) fn get_intercept(&self, name: &str, label: IsolateLabel) -> Option<InterceptValue> {
        self.intercepts.get()?.get_top(name, label)
    }

    pub(crate) fn has_provisions(&self) -> bool {
        (self.state_bits.load(Ordering::Acquire) & BIT_HAS_PROVISIONS) != 0
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    #[allow(dead_code)] // used by diagnostics and tests
    pub fn name(&self) -> &str {
        &self.name
    }

    /// A context scoped to this fiber.
    ///
    /// Built on demand: storing one would keep the `Core` alive from the
    /// fiber, and the core owns the root fiber — an `Arc` cycle.
    pub(crate) fn ctx(&self) -> Context {
        let core = self
            .core
            .get()
            .and_then(Weak::upgrade)
            .expect("a live fiber has its runtime");
        Context {
            core,
            fiber: self
                .self_weak
                .get()
                .cloned()
                .expect("a live fiber carries its own weak handle"),
            fiber_id: self.id,
            isolate: self.isolate.clone(),
            registry_view: false,
            scope: None,
            caller: None,
        }
    }

    pub(crate) fn strong(&self) -> Arc<Fiber> {
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .expect("fiber Arc alive while operating on it")
    }

    // Scope activity to each poll, including the construction of nested
    // disposers. The continuation may resume on a different executor thread.
    fn with_activity<F: Future>(&self, task: F) -> impl Future<Output = F::Output> + use<F> {
        let weak = self.self_weak.get().expect("live fiber").clone();
        async move {
            let mut task = std::pin::pin!(task);
            poll_fn(|cx| {
                let _activity = FiberActivityGuard::inherit(std::slice::from_ref(&weak));
                task.as_mut().poll(cx)
            })
            .await
        }
    }

    fn active_here(&self) -> bool {
        ACTIVE_FIBER_LIFECYCLES.with(|stack| {
            stack
                .borrow()
                .iter()
                .any(|weak| std::ptr::eq(weak.as_ptr(), self))
        })
    }

    // Follow committed bindings, even if set_inject has already changed the
    // subscriptions or the consumer has left the registry during cleanup.
    fn has_active_dependent(&self) -> bool {
        if !self.has_provisions() || !in_fiber_lifecycle() {
            return false;
        }
        let mut stack = active_fiber_lifecycles();
        let mut seen = HashSet::new();
        while let Some(weak) = stack.pop() {
            if !seen.insert(weak.as_ptr()) {
                continue;
            }
            if let Some(bindings) = weak.upgrade().and_then(|fiber| fiber.committed.load_full()) {
                for service in bindings.values() {
                    if std::ptr::eq(service.owner.as_ptr(), self) {
                        return true;
                    }
                    stack.push(service.owner.clone());
                }
            }
        }
        false
    }

    pub(crate) fn runtime(&self) -> Option<Arc<crate::registry::Runtime>> {
        self.runtime.read().unwrap().upgrade()
    }

    pub(crate) fn state(&self) -> FiberState {
        unpack_state(self.state_bits.load(Ordering::Acquire))
    }

    /// Whether this fiber accepts new effects and tasks.
    pub(crate) fn is_live(&self) -> bool {
        (self.state_bits.load(Ordering::Acquire) & BIT_LIVE) != 0
    }

    /// Whether this fiber currently provides its services.
    pub(crate) fn is_ready(&self) -> bool {
        (self.state_bits.load(Ordering::Acquire) & BIT_READY) != 0
    }

    /// Whether disposal has been requested or performed.
    pub(crate) fn is_disposed(&self) -> bool {
        (self.state_bits.load(Ordering::Acquire) & BIT_DISPOSE_REQUESTED) != 0
    }

    /// Current lifecycle snapshot.
    pub(crate) fn snapshot(&self) -> FiberSnapshot {
        self.inner.lock().unwrap().snapshot(self)
    }

    fn wait_signal(&self) -> &Arc<AsyncSignal> {
        if let Some(signal) = self.settle_signal.get() {
            return signal;
        }
        // Serialize first registration with state publication. Either the
        // notifier sees this signal or the waiter's first check sees its state.
        let _inner = self.inner.lock().unwrap();
        self.settle_signal.get_or_init(Default::default)
    }

    fn notify_waiters(&self) {
        if let Some(signal) = self.settle_signal.get() {
            signal.notify_all();
        }
    }

    /// Wait until this fiber's in-flight load, unload or disposal finishes,
    /// or `timeout` elapses, then return its snapshot. A pending fiber is
    /// already settled. Called from this fiber's own lifecycle thread or an
    /// executor thread, it returns the current snapshot instead of deadlocking.
    pub(crate) fn settle(&self, timeout: Duration) -> FiberSnapshot {
        self.settle_generation(None, timeout)
    }

    pub(crate) fn settle_generation(
        &self,
        generation: Option<u64>,
        timeout: Duration,
    ) -> FiberSnapshot {
        if self.lifecycle.owner_is_current()
            || crate::work::in_completion_callback_of(self.id)
            || self
                .core
                .get()
                .and_then(Weak::upgrade)
                .is_some_and(|c| c.must_yield() || crate::reflect::in_batch(&c))
        {
            return self.snapshot();
        }
        self.wait_signal()
            .wait_sync_until(
                || {
                    let inner = self.inner.lock().unwrap();
                    (inner.is_settled()
                        || generation.is_some_and(|g| g != inner.component_generation))
                    .then(|| inner.snapshot(self))
                },
                timeout,
            )
            .unwrap_or_else(|| self.snapshot())
    }

    /// Non-blocking async counterpart of [`Fiber::settle`].
    pub(crate) fn settled(self: &Arc<Fiber>) -> BoxFuture<'static, FiberSnapshot> {
        self.settled_generation(None)
    }

    pub(crate) fn settled_generation(
        self: &Arc<Fiber>,
        generation: Option<u64>,
    ) -> BoxFuture<'static, FiberSnapshot> {
        let fiber = Arc::downgrade(self);
        let signal = self.wait_signal().clone();
        Box::pin(async move {
            signal
                .wait_async_until(|| {
                    let Some(fiber) = fiber.upgrade() else {
                        return Some(FiberSnapshot::disposed());
                    };
                    let inner = fiber.inner.lock().unwrap();
                    (inner.is_settled()
                        || generation.is_some_and(|g| g != inner.component_generation))
                    .then(|| inner.snapshot(&fiber))
                })
                .await
        })
    }

    // Disposal is terminal even when an operation still holds the allocation.
    fn wait_for_result(fiber: &Weak<Fiber>, target: FiberState) -> Option<bool> {
        let state = fiber.upgrade().map_or(FiberState::Disposed, |f| f.state());
        if state == target {
            Some(true)
        } else if state == FiberState::Disposed {
            Some(false)
        } else {
            None
        }
    }

    /// Wait until the fiber reaches `target`, is disposed, or times out.
    pub(crate) fn wait_for(self: Arc<Self>, target: FiberState, timeout: Duration) -> bool {
        if self
            .core
            .get()
            .and_then(Weak::upgrade)
            .is_some_and(|c| c.must_yield() || crate::reflect::in_batch(&c))
        {
            return self.state() == target;
        }
        let fiber = Arc::downgrade(&self);
        let signal = self.wait_signal().clone();
        drop(self);
        signal
            .wait_sync_until(|| Self::wait_for_result(&fiber, target), timeout)
            .unwrap_or(false)
    }

    /// Non-blocking async counterpart of [`Fiber::wait_for`].
    pub(crate) fn wait_for_async(
        self: &Arc<Fiber>,
        target: FiberState,
    ) -> BoxFuture<'static, bool> {
        let fiber = Arc::downgrade(self);
        let signal = self.wait_signal().clone();
        Box::pin(async move {
            signal
                .wait_async_until(|| Self::wait_for_result(&fiber, target))
                .await
        })
    }

    /// Mark an in-flight update/restart until the guard drops.
    fn begin_update(&self) -> UpdateGuard {
        UpdateGuard::acquire(self.lock_inner())
    }

    fn clear_rechecking(&self) {
        if self.scheduling.load(Ordering::Acquire) {
            return;
        }
        let cleared = {
            let mut inner = self.lock_inner();
            if inner.rechecking {
                inner.rechecking = false;
                true
            } else {
                false
            }
        };
        if cleared {
            self.notify_waiters();
        }
    }

    /// A provider can still read its own publication after withdrawal.
    /// Explicitly rejoining its label keeps access to this publication.
    pub(crate) fn resolve_own_impl(
        &self,
        name: &str,
        label: IsolateLabel,
    ) -> Option<Arc<ServiceImpl>> {
        self.inner
            .lock()
            .unwrap()
            .provisions
            .iter()
            .rev()
            .find(|impl_| impl_.name == name && impl_.label == label)
            .cloned()
    }

    /// An explicit isolation boundary cuts off the inherited execution view,
    /// even when the derived context rejoins the same service label.
    pub(crate) fn resolve_committed_impl(
        &self,
        name: &str,
        scope: &IsolateMap,
    ) -> Option<Arc<ServiceImpl>> {
        if self.state_bits.load(Ordering::Acquire) & BIT_HAS_COMMITTED == 0 {
            return None;
        }
        let committed = self.committed.load();
        let map = committed.as_ref()?;
        let impl_ = map.get(name)?;
        scope.same_scope(&self.isolate, name).then(|| impl_.clone())
    }

    pub(crate) fn refresh_ops(&self) -> Vec<(Arc<Fiber>, Op)> {
        self.refresh()
    }

    pub(crate) fn summary(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        json!({ "id": self.id, "name": self.name, "state": inner.effective_state().as_str() })
    }

    /// Append an effect batch to this fiber's effect list. If the fiber is
    /// going away, the effect is reverted immediately.
    pub(crate) fn mark_batches_dirty(&self) {
        self.batches_dirty.store(true, Ordering::Release);
    }

    pub(crate) fn push_effect_batch(&self, handle: EffectHandle) {
        {
            let mut inner = self.lock_inner();
            if inner.is_live() {
                self.append_effect_batch(&mut inner, handle);
                return;
            }
        }
        handle.dispose();
    }

    pub(crate) fn append_effect_batch(&self, inner: &mut FiberInner, handle: EffectHandle) {
        if self.batches_dirty.swap(false, Ordering::AcqRel) {
            inner.batches.retain(|batched| !batched.is_finished());
        }
        inner.batches.push(handle);
    }

    pub(crate) fn prune_finished_batches(&self) {
        if !self.batches_dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        let mut inner = self.lock_inner();
        inner.batches.retain(|batched| !batched.is_finished());
    }

    fn stage_all_services(&self, core: &Arc<Core>) -> bool {
        let names = self.inner.lock().unwrap().deps.inject_names();
        self.stage_services(core, &names)
    }

    fn lifecycle_blocked(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.is_disposing()
    }

    fn config_is_current(&self, revision: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        !inner.is_disposing() && inner.config_revision == revision
    }

    /// Commit a validated config result if the fiber is still alive and the
    /// config/component revision it was computed for is current.
    fn record_config_valid(
        &self,
        revision: u64,
        resolved: Value,
        parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> bool {
        let mut inner = self.lock_inner();
        if inner.is_disposing() || inner.config_revision != revision {
            return false;
        }
        inner.resolved_config = Some(resolved);
        inner.parsed_config = parsed;
        inner.config_error = None;
        inner.error = None;
        true
    }

    /// Report and record a schema rejection. Returns false without touching
    /// the fiber when it was disposed or its config changed during reporting.
    fn reject_config(&self, core: &Arc<Core>, revision: u64, message: &str) -> bool {
        if !self.config_is_current(revision) {
            return false;
        }
        let full = format!("config rejected: {message}");
        crate::registry::report_error(core, &self.strong(), full.clone());
        let needs_unload = {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() || inner.config_revision != revision {
                return false;
            }
            inner.state == FiberState::Active || !inner.batches.is_empty()
        };
        if needs_unload {
            self.unload(core, UnloadReason::Explicit);
        }
        let (old_state, old_staged) = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return false;
            }
            if inner.config_revision != revision {
                drop(inner);
                self.clear_rechecking();
                return false;
            }
            inner.resolved_config = None;
            inner.parsed_config = None;
            inner.config_error = Some(ComponentError::new(full));
            inner.epoch = None;
            let old = inner.effective_state();
            inner.validating = false;
            inner.state = FiberState::Failed;
            (old, inner.deps.take_staged())
        };
        drop(old_staged);
        if old_state != FiberState::Failed {
            self.notify_waiters();
            events::emit_status(core, self, old_state);
        }
        self.clear_rechecking();
        true
    }

    /// Drain in-flight work before rollback, yielding this fiber's lifecycle
    /// gate only when this thread owns it and there is work to drain.
    fn drain_works(&self) {
        let has_works = !self.inner.lock().unwrap().works.is_empty();
        if !has_works {
            return;
        }
        let _yield = if self.lifecycle.owner_is_current() {
            Some(self.lifecycle.yield_for_drain())
        } else {
            None
        };
        crate::work::drain_fiber_works(self);
    }

    /// Replace this fiber's declared dependencies. Active executions keep
    /// running when every required name in the new declaration still resolves
    /// to the implementation the execution already holds; removed names drop
    /// out of the committed view without a reload. Otherwise the old execution
    /// unloads first and a new one commits once all required services are
    /// available. A failed fiber stays failed; a disposed fiber is rejected.
    pub(crate) fn set_inject(&self, core: &Arc<Core>, inject: Inject) -> Result<(), CordisError> {
        let _activity = FiberActivityGuard::enter(self);
        let _lifecycle = self.lifecycle.enter();
        let (new_names, old_staged) = {
            let mut registry = core.registry.lock().unwrap();
            let mut inner = self.lock_inner();
            if inner.disposed {
                return Err(CordisError::InactiveContext {
                    action: "set inject on a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            crate::provision::validate(&inject, &inner.provides)?;
            let old_names = inner.deps.inject_names();
            let old_staged = inner.deps.replace_inject(inject);
            let new_names = inner.deps.inject_names();
            registry.replace_declarations(&self.strong(), &inner, &old_names, &new_names);
            (new_names, old_staged)
        };
        drop(old_staged);
        let _ = self.stage_services(core, &new_names);
        let deferred = {
            let inner = self.inner.lock().unwrap();
            inner.unloading || (inner.loading && inner.in_flight_load.is_none())
        };
        if !deferred {
            let ops = self.refresh();
            drive_ops(ops);
        }
        crate::diagnose::report_cycles(core);
        Ok(())
    }

    /// Recompute the lifecycle target from the staged/committed views. Returns
    /// ops to drive when a transition is due.
    fn refresh(&self) -> Vec<(Arc<Fiber>, Op)> {
        let mut deferred: Vec<CommittedMap> = Vec::new();
        let mut inner = self.lock_inner();
        if inner.is_dispose_requested()
            || !inner.claims.granted()
            || inner.error.is_some()
            || inner.config_error.is_some()
            || inner.resolved_config.is_none()
            || inner.validating
        {
            return Vec::new();
        }
        if inner.loading {
            // Synchronous setup can edit its declaration more than once.
            // Commit against the final view when the body returns.
            if inner.in_flight_load.is_none() {
                return Vec::new();
            }
            // A provider can be waiting for this suspended consumer to let
            // go of a binding. Waiting for apply to finish could block both.
            match inner.deps.try_commit_active() {
                Ok(Some(previous)) => deferred.push(previous),
                Ok(None) => {}
                Err(()) => {
                    let task = inner.invalidate_load();
                    drop(inner);
                    if let Some(task) = task {
                        task.abort();
                    }
                }
            }
            return Vec::new();
        }
        if inner.unloading {
            let new_epoch = inner.deps.staged_epoch();
            if new_epoch == inner.epoch {
                return Vec::new();
            }
            if let Some(epoch) = new_epoch {
                // Only advance `inner.epoch` to `Some(epoch)` when we actually
                // queue a matching `Op::Reload` into an active `schedule()` loop.
                // When unloading directly (e.g. `restart` / `restart_async`),
                // leaving `inner.epoch` unset lets the post-unload `refresh()`
                // observe the pending transition and trigger reload.
                if !self.scheduling.load(Ordering::Acquire) {
                    return Vec::new();
                }
                let old_epoch = inner.epoch.replace(epoch.clone());
                lifecycle_trace::trace(
                    format_args!("refresh(unloading) {old_epoch:?} -> Some({epoch:?})"),
                    self,
                );
                return vec![(self.strong(), Op::Reload { epoch })];
            }
            let old_epoch = inner.epoch.take();
            lifecycle_trace::trace(
                format_args!("refresh(unloading) {old_epoch:?} -> None"),
                self,
            );
            return Vec::new();
        }
        if inner.deps.committed.is_some() {
            let committed = match inner.deps.try_commit_active() {
                Ok(replaced) => {
                    if let Some(replaced) = replaced {
                        deferred.push(replaced);
                    }
                    true
                }
                Err(()) => false,
            };
            if committed {
                let new_epoch = inner.deps.committed_epoch();
                if new_epoch != inner.epoch {
                    lifecycle_trace::trace(
                        format_args!("refresh(keep) {:?} -> {new_epoch:?}", inner.epoch),
                        self,
                    );
                    inner.epoch = new_epoch;
                }
                return Vec::new();
            }
            let old_epoch = inner.epoch.take();
            if old_epoch.is_some() {
                lifecycle_trace::trace(format_args!("refresh(unload) {old_epoch:?} -> None"), self);
                return vec![(
                    self.strong(),
                    Op::Unload {
                        generation: inner.load_generation,
                    },
                )];
            }
            return Vec::new();
        }
        let new_epoch = inner.deps.staged_epoch();
        if new_epoch == inner.epoch {
            return Vec::new();
        }
        let old_epoch = std::mem::replace(&mut inner.epoch, new_epoch.clone());
        lifecycle_trace::trace(
            format_args!("refresh {old_epoch:?} -> {new_epoch:?} changed=true"),
            self,
        );
        match new_epoch {
            Some(epoch) => vec![(self.strong(), Op::Reload { epoch })],
            None => Vec::new(),
        }
    }

    /// The install-time effect body: announce, validate (sync or async),
    /// stage deps, and activate when possible. The fiber must already be
    /// registered in its runtime.
    pub(crate) fn run_install_effect(&self, core: &Arc<Core>) {
        if self.is_disposed() {
            return;
        }
        crate::provision::reconcile(core, self);
        events::emit_fiber(core, self);
        let (revision, component, raw) = {
            let inner = self.inner.lock().unwrap();
            // An install observer may already have replaced, updated or
            // disposed this member. That operation owns its own validation.
            if inner.config_revision != 0 || inner.is_disposing() {
                return;
            }
            (
                inner.config_revision,
                inner.component.clone(),
                inner.config.clone(),
            )
        };
        if let Some(component) = component {
            match resolve_component_config_async(&component, &raw) {
                MaybeAsync::Ready(Ok((resolved, parsed))) => {
                    if !self.record_config_valid(revision, resolved, parsed) {
                        return;
                    }
                }
                MaybeAsync::Ready(Err(message)) => {
                    self.reject_config(core, revision, &message);
                    return;
                }
                MaybeAsync::Pending(fut) => {
                    self.start_async_validation(core, revision, fut);
                    crate::diagnose::report_cycles(core);
                    return;
                }
            }
        }
        self.reconcile_dependencies(core);
        // Wait only for synchronous cross-thread lifecycle ops — never block
        // implicitly on unrelated in-flight async component loads.
        core.quiesce_sync_only();
        crate::diagnose::report_cycles(core);
    }

    fn start_async_validation(
        &self,
        core: &Arc<Core>,
        revision: u64,
        fut: BoxFuture<'static, Result<crate::component::ResolvedConfig, String>>,
    ) {
        let exec = core.work.executor();
        let task_id = core.work.next_work_id();
        let cancelled = Arc::new(AtomicBool::new(false));
        let prev_task = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() || inner.config_revision != revision {
                return;
            }
            let old_state = inner.effective_state();
            // A replacement cleared the old errors. Its validator may
            // succeed while dependencies or reservations are still missing.
            if inner.state == FiberState::Failed {
                inner.state = FiberState::Pending;
            }
            inner.validating = true;
            let prev = inner.in_flight_validation.replace(InFlightTask {
                id: task_id,
                cancelled: Arc::clone(&cancelled),
                exec: Arc::downgrade(&exec),
            });
            (old_state, prev)
        };
        let (old_state, prev) = prev_task;
        if let Some(prev) = prev {
            prev.abort();
        }
        self.notify_waiters();
        if old_state != FiberState::Validating {
            events::emit_status(core, self, old_state);
        }
        if cancelled.load(Ordering::Acquire) {
            return;
        }

        let fiber = self.strong();
        let core_clone = Arc::clone(core);
        let pending = PendingOp::new_async(Some(core));
        let task_cancelled = Arc::clone(&cancelled);
        let spawn_res = exec.spawn_future(
            task_id,
            cancelled,
            Box::pin(PendingOpFuture {
                fut: Box::pin(async move {
                    // resolve_component_config_async has already isolated the validator.
                    let result = fut.await;
                    if task_cancelled.load(Ordering::Acquire) {
                        return;
                    }
                    let core_for_mail = Arc::clone(&core_clone);
                    core_clone.mailbox.submit(Box::new(move || {
                        fiber.finish_validation(&core_for_mail, revision, task_id, result);
                    }));
                }),
                _pending: pending,
            }),
        );
        if let Err(err) = spawn_res {
            self.finish_validation(
                core,
                revision,
                task_id,
                Err(format!("validation executor failed: {err}")),
            );
        }
    }

    fn finish_validation(
        &self,
        core: &Arc<Core>,
        revision: u64,
        task_id: u64,
        result: Result<crate::component::ResolvedConfig, String>,
    ) {
        // Both the executor's submission hook and the mailbox can outlive
        // the binding that started this validation.
        {
            let mut inner = self.lock_inner();
            if inner.config_revision != revision
                || inner.is_disposing()
                || inner.in_flight_validation.as_ref().map(|t| t.id) != Some(task_id)
            {
                return;
            }
            inner.in_flight_validation = None;
            // A rejection transitions directly from Validating to Failed.
            // Keep that state visible across the error callbacks in reject_config.
            if result.is_ok() {
                inner.validating = false;
                inner.rechecking = true;
            }
        }
        match result {
            Ok((resolved, parsed)) => {
                if !self.record_config_valid(revision, resolved, parsed) {
                    self.clear_rechecking();
                    return;
                }
                events::emit_status(core, self, FiberState::Validating);
                self.reconcile_dependencies(core);
                self.clear_rechecking();
                crate::diagnose::report_cycles(core);
            }
            Err(message) => {
                self.reject_config(core, revision, &message);
            }
        }
    }

    fn reload(&self, core: &Arc<Core>) {
        self.revalidate(core);
        lifecycle_trace::trace("reload-enter", self);
        let fiber_arc = self.strong();
        let (component, config, parsed, old_state, stamp) = {
            let mut inner = self.lock_inner();
            if inner.is_disposing()
                || inner.error.is_some()
                || inner.config_error.is_some()
                || inner.validating
                || inner.epoch.is_none()
                || inner.deps.committed.is_some()
            {
                return;
            }
            let (Some(component), Some(config)) =
                (inner.component.clone(), inner.resolved_config.clone())
            else {
                return;
            };
            if !inner.claims.granted() || !inner.deps.try_commit_inactive() {
                inner.epoch = None;
                return;
            }
            if let Some(previous) = inner.signal.replace(CancellationToken::new()) {
                previous.cancel();
            }
            let old = inner.effective_state();
            inner.loading = true;
            inner.provisions =
                crate::reflect::install_slots(core, &fiber_arc, inner.claims.granted_keys());
            inner.load_generation = inner.load_generation.wrapping_add(1);
            let stamp = LoadStamp {
                generation: inner.load_generation,
                revision: inner.config_revision,
            };
            (component, config, inner.parsed_config.clone(), old, stamp)
        };
        let _activity = FiberActivityGuard::enter(self);
        if old_state != FiberState::Loading {
            self.notify_waiters();
            events::emit_status(core, self, old_state);
        }

        let batch = EffectHandle::new_open("component body", &fiber_arc);
        if !self.resume_load(stamp, None) {
            self.finish_load(core, batch, stamp, None, false);
            return;
        }
        let body_ctx = self.ctx().with_scope(batch.clone());
        let apply_result = ScopeGuard::collect_into(&fiber_arc, &batch, || {
            catch_unwind(AssertUnwindSafe(|| {
                component.apply_async(body_ctx, config, parsed)
            }))
        });

        match apply_result {
            Ok(MaybeAsync::Ready(result)) => {
                self.finish_load(core, batch, stamp, Some(result), false)
            }
            Err(payload) => {
                let err =
                    ComponentError::new(format!("component panicked: {}", panic_message(&payload)));
                self.finish_load(core, batch, stamp, Some(Err(err)), false);
            }
            Ok(MaybeAsync::Pending(fut)) => self.spawn_async_load(core, batch, stamp, fut),
        }
    }

    /// Status observers and synchronous setup can invalidate the execution
    /// before its body starts or before its future is submitted. Commit the
    /// view and make the task abortable under the same lock.
    fn resume_load(&self, stamp: LoadStamp, task: Option<InFlightTask>) -> bool {
        let mut inner = self.lock_inner();
        if !stamp.current(&inner) {
            return false;
        }
        let Ok(previous) = inner.deps.try_commit_active() else {
            inner.invalidate_load();
            return false;
        };
        inner.in_flight_load = task;
        drop(inner);
        drop(previous);
        true
    }

    fn spawn_async_load(
        &self,
        core: &Arc<Core>,
        batch: EffectHandle,
        stamp: LoadStamp,
        fut: BoxFuture<'static, Result<(), ComponentError>>,
    ) {
        // An aborted task can be discarded without ever being polled. Queue
        // rollback outside the executor's drop stack and account for it before
        // the original PendingOp is released.
        struct LoadGuard {
            core: Arc<Core>,
            fiber: Arc<Fiber>,
            batch: Option<EffectHandle>,
            cancelled: Arc<AtomicBool>,
            stamp: LoadStamp,
        }

        impl Drop for LoadGuard {
            fn drop(&mut self) {
                if !self.cancelled.load(Ordering::Acquire) {
                    return;
                }
                let Some(batch) = self.batch.take() else {
                    return;
                };
                let core = self.core.clone();
                let fiber = self.fiber.clone();
                let stamp = self.stamp;
                let pending = PendingOp::new_async(Some(&core));
                crate::lifecycle::submit(
                    Some(&self.core),
                    Box::pin(async move {
                        let _pending = pending;
                        fiber.finish_load(&core, batch, stamp, None, true);
                    }),
                );
            }
        }

        let exec = core.work.executor();
        let task_id = core.work.next_work_id();
        let cancelled = Arc::new(AtomicBool::new(false));
        let task = InFlightTask {
            id: task_id,
            cancelled: cancelled.clone(),
            exec: Arc::downgrade(&exec),
        };
        // Superseded loads and rejected submissions can drop the body before
        // its first poll. Keep that cleanup isolated from the batch rollback.
        let fut = catch_future_panic(fut);
        if !self.resume_load(stamp, Some(task)) {
            drop(fut);
            self.finish_load(core, batch, stamp, None, false);
            return;
        }

        let mut guard = LoadGuard {
            core: core.clone(),
            fiber: self.strong(),
            batch: Some(batch.clone()),
            cancelled: cancelled.clone(),
            stamp,
        };
        let spawned = exec.spawn_future(
            task_id,
            cancelled,
            Box::pin(PendingOpFuture {
                fut: Box::pin(self.with_activity(async move {
                    let result = match fut.await {
                        Ok(res) => res,
                        Err(failure) => Err(ComponentError::new(format!(
                            "component panicked: {}",
                            panic_message(&failure.payload)
                        ))),
                    };
                    let batch = guard.batch.take().expect("load completes only once");
                    guard
                        .fiber
                        .finish_load(&guard.core, batch, stamp, Some(result), true);
                })),
                _pending: PendingOp::new_async(Some(core)),
            }),
        );
        if let Err(err) = spawned {
            let err = ComponentError::new(format!("async load executor failed: {err}"));
            self.finish_load(core, batch, stamp, Some(Err(err)), false);
        }
    }

    /// Both body forms commit under the same lock. A superseded execution
    /// owns its partial registrations until the drain finishes; its successor
    /// cannot run against those registrations.
    fn finish_load(
        &self,
        core: &Arc<Core>,
        batch: EffectHandle,
        stamp: LoadStamp,
        result: Option<Result<(), ComponentError>>,
        asynchronous: bool,
    ) {
        batch.close_collection();
        if matches!(result, Some(Ok(()))) {
            self.stage_all_services(core);
        }
        let mut inner = self.lock_inner();
        if inner.load_generation != stamp.generation || !inner.loading {
            drop(inner);
            batch.dispose();
            return;
        }
        let current = stamp.current(&inner);
        inner.loading = false;
        inner.in_flight_load = None;
        // Out-of-scope registrations made by callbacks during setup came
        // after the body started and must be reverted before its batch.
        inner.batches.insert(0, batch);
        if current && matches!(result, Some(Ok(()))) {
            if let Ok(previous) = inner.deps.try_commit_active() {
                inner.epoch = inner.deps.committed_epoch();
                inner.state = FiberState::Active;
                let queued = crate::reflect::queue_activation(core, self, stamp.generation);
                let deferred = queued || inner.claims.has_pending_withdrawal();
                inner.publication = if deferred {
                    PublicationPhase::Queued
                } else {
                    PublicationPhase::Activating
                };
                drop(inner);
                drop(previous);
                if !deferred {
                    self.publish(core, stamp.generation);
                } else if !queued {
                    self.publish_queued(core, stamp.generation);
                }
                return;
            }
        }
        inner.unloading = true;
        inner.epoch = None;
        if let Some(signal) = inner.signal.take() {
            signal.cancel();
        }
        let batches = std::mem::take(&mut inner.batches);
        drop(inner);
        self.notify_waiters();
        events::emit_status(core, self, FiberState::Loading);
        let error = result.and_then(Result::err).filter(|_| current);
        if asynchronous || core.must_yield() {
            let fiber = self.strong();
            let owner = core.clone();
            drop(crate::lifecycle::drive(
                Some(core),
                Box::pin(async move {
                    fiber.drain_execution_async(&owner, batches).await;
                    fiber.after_load_rollback(&owner, error);
                }),
            ));
        } else {
            self.drain_execution(core, batches, move |fiber, core| {
                fiber.after_load_rollback(core, error);
            });
        }
    }

    pub(crate) fn publish_queued(&self, core: &Arc<Core>, generation: u64) {
        let _activity = FiberActivityGuard::enter(self);
        let mut inner = self.lock_inner();
        loop {
            if inner.load_generation != generation
                || inner.publication != PublicationPhase::Queued
                || inner.is_disposing()
            {
                return;
            }
            // Preserve withdrawal-before-activation without waiting on the
            // other thread. A listener can invalidate this execution again.
            let Some(withdrawal) = inner.claims.take_withdrawal(core) else {
                break;
            };
            drop(inner);
            withdrawal.announce();
            drop(withdrawal);
            inner = self.lock_inner();
        }
        // A dependency may have entered Unloading since this body returned.
        let Ok(previous) = inner.deps.try_commit_active() else {
            drop(inner);
            drive_ops(self.refresh());
            return;
        };
        inner.publication = PublicationPhase::Activating;
        drop(inner);
        drop(previous);
        self.publish(core, generation);
    }

    fn publish(&self, core: &Arc<Core>, generation: u64) {
        self.notify_waiters();
        events::emit_status(core, self, FiberState::Loading);
        if self.has_provisions() {
            // A status listener can dispose or restart this execution.
            let mut inner = self.inner.lock().unwrap();
            if !inner.is_ready() || inner.load_generation != generation {
                return;
            }
            inner.publication = PublicationPhase::Publishing;
            let provided: Vec<_> = inner
                .provisions
                .iter()
                .map(|binding| (binding.name.clone(), binding.label))
                .collect();
            drop(inner);
            crate::reflect::notify_publications(&self.ctx(), &provided);
        }
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.load_generation != generation
                || inner.is_disposing()
                || !inner.publication.pending()
            {
                return;
            }
            inner.publication = PublicationPhase::Published;
        }
        self.notify_waiters();
        drive_ops(self.refresh());
        self.resume_pending_update(core);
    }

    fn after_load_rollback(&self, core: &Arc<Core>, error: Option<ComponentError>) {
        if let Some(err) = error {
            crate::registry::report_error(core, &self.strong(), format!("component failed: {err}"));
            self.lock_inner().error = Some(err);
        }
        self.complete_unload(core, true);
        self.finish_deferred_dispose(core);
        if !self.lifecycle_blocked() {
            self.reconcile_dependencies(core);
            self.clear_rechecking();
        }
    }

    /// Execute a disposal requested by the fiber's own disposer or update
    /// scope once the owning operation is no longer unwinding.
    fn finish_deferred_dispose(&self, core: &Arc<Core>) {
        if self.take_deferred_dispose() {
            self.finalize_dispose(core);
        }
    }

    fn take_deferred_dispose(&self) -> bool {
        let mut inner = self.lock_inner();
        !inner.disposed && std::mem::take(&mut inner.deferred_dispose)
    }

    /// Whether no lifecycle op is queued or running on this fiber.
    pub(crate) fn schedule_debug_idle(&self) -> bool {
        let state = self.schedule.lock().unwrap();
        !state.busy && state.queue.is_empty()
    }

    /// Re-read dependencies and recompute the epoch, driving any
    /// follow-up transitions, so stale queued ops self-correct.
    fn revalidate(&self, core: &Arc<Core>) {
        if self.stage_all_services(core) {
            drive_ops(self.refresh());
        }
    }

    /// Validation and teardown can unblock a load even if no binding changed.
    fn reconcile_dependencies(&self, core: &Arc<Core>) {
        self.stage_all_services(core);
        drive_ops(self.refresh());
    }

    fn begin_unload(&self, core: &Arc<Core>, reason: &UnloadReason) -> Option<Vec<EffectHandle>> {
        let (batches, old_state) = {
            let mut inner = self.lock_inner();
            // Only the load completion path may unwind an open body batch.
            // A queued unload can have been superseded before taking the gate.
            if inner.is_disposing() || inner.loading || inner.validating {
                return None;
            }
            // An earlier subscriber may have restored readiness or replaced
            // this execution. Check and claim teardown in one critical section.
            if let UnloadReason::DependencyLoss(generation) = reason {
                if inner.load_generation != *generation
                    || inner.epoch.is_some()
                    || inner.deps.committed.is_none()
                {
                    lifecycle_trace::trace("run_op(STALE, dropped)", self);
                    return None;
                }
            }
            let old = inner.effective_state();
            inner.unloading = true;
            if let Some(signal) = inner.signal.take() {
                signal.cancel();
            }
            (std::mem::take(&mut inner.batches), old)
        };
        self.notify_waiters();
        if old_state != FiberState::Unloading {
            events::emit_status(core, self, old_state);
        }
        Some(batches)
    }

    fn unload(&self, core: &Arc<Core>, reason: UnloadReason) {
        let _activity = FiberActivityGuard::enter(self);
        let Some(batches) = self.begin_unload(core, &reason) else {
            return;
        };
        self.drain_execution(core, batches, move |fiber, core| {
            fiber.complete_unload(core, true);
            fiber.finish_deferred_dispose(core);
            if matches!(reason, UnloadReason::DependencyLoss(_)) && !fiber.lifecycle_blocked() {
                fiber.reconcile_dependencies(core);
                fiber.clear_rechecking();
            }
        });
    }

    async fn unload_async(&self, core: &Arc<Core>, reason: UnloadReason) {
        let Some(batches) = self.begin_unload(core, &reason) else {
            return;
        };
        self.drain_execution_async(core, batches).await;
        self.complete_unload(core, true);
        if self.take_deferred_dispose() {
            self.finalize_dispose_async(core).await;
        }
        if matches!(reason, UnloadReason::DependencyLoss(_)) && !self.lifecycle_blocked() {
            self.reconcile_dependencies(core);
            self.clear_rechecking();
        }
    }

    fn withdraw_services(&self, core: &Arc<Core>) -> Vec<Arc<ServiceImpl>> {
        let (provisions, published) = {
            let mut inner = self.inner.lock().unwrap();
            (
                inner.provisions.clone(),
                std::mem::take(&mut inner.publication).announced(),
            )
        };
        let touched = crate::reflect::withdraw_provisions(core, &provisions);
        if !touched.is_empty() {
            if published {
                crate::reflect::notify_withdrawal(core, self, touched);
            } else {
                // A status callback could already have installed a consumer.
                // Release its binding without announcing a phantom withdrawal.
                crate::reflect::refresh_subscribers(core, &touched);
            }
        }
        provisions
    }

    async fn drain_execution_async(&self, core: &Arc<Core>, batches: Vec<EffectHandle>) {
        crate::work::drain_fiber_works_async(self).await;
        let provisions = self.withdraw_services(core);
        self.rollback_async(provisions, batches).await;
    }

    async fn rollback_async(&self, provisions: Vec<Arc<ServiceImpl>>, batches: Vec<EffectHandle>) {
        for provision in &provisions {
            provision.wait_for_dependents_async().await;
        }
        self.with_activity(async move {
            for batch in batches.into_iter().rev() {
                batch.dispose_async().await;
            }
        })
        .await;
    }

    fn drain_execution(
        &self,
        core: &Arc<Core>,
        batches: Vec<EffectHandle>,
        finish: impl FnOnce(&Fiber, &Arc<Core>) + Send + 'static,
    ) {
        // Drain-before-rollback (I1, single scheduling domain): no component code may run
        // concurrently with the disposers below.
        self.drain_works();
        lifecycle_trace::trace("unload-enter", self);
        // Leave the ready set first: withdraw bindings from the store and let
        // every dependent unload while this fiber's own effects are still
        // alive. Dependents read the old implementations from their committed
        // views, and the provider's disposers run only after that cleanup.
        let provisions = self.withdraw_services(core);
        // Ordinary cascades have already drained every consumer. Only look
        // for a reentrant wait if a binding actually survived withdrawal.
        if provisions
            .iter()
            .any(|binding| binding.released().is_none())
        {
            if self.has_active_dependent() {
                let fiber = self.strong();
                let owner = core.clone();
                crate::lifecycle::start(
                    core,
                    Box::pin(async move {
                        fiber.rollback_async(provisions, batches).await;
                        finish(&fiber, &owner);
                    }),
                );
                return;
            }
            for provision in &provisions {
                provision.wait_for_dependents();
            }
        }
        // Global reverse-registration order: batches are appended over
        // time (body runs first, then out-of-scope registrations from
        // listeners), so later batches must dispose before earlier ones
        // — the cascade fired by an earlier batch (service withdrawal,
        // dependent deactivation) must not observe still-live later
        // registrations. Within each batch, EffectHandle::dispose
        // reverses again.
        for batch in batches.into_iter().rev() {
            batch.dispose();
        }
        finish(self, core);
    }

    fn complete_unload(&self, core: &Arc<Core>, keep_alive: bool) {
        let (old_state, new_state) = {
            let mut deferred_provisions: Vec<Arc<ServiceImpl>> = Vec::new();
            let mut deferred_views = Vec::new();
            let mut deferred_component: Option<Arc<dyn Component>> = None;
            let mut deferred_parsed: Option<Arc<dyn Any + Send + Sync>> = None;
            let result = {
                let mut inner = self.lock_inner();
                let old = inner.effective_state();
                inner.unloading = false;
                deferred_provisions.append(&mut inner.provisions);
                if let Some(old_exec) = inner.deps.clear_execution() {
                    deferred_views.push(old_exec);
                }
                let new_state = if inner.disposed || !keep_alive {
                    FiberState::Disposed
                } else if inner.error.is_some() || inner.config_error.is_some() {
                    FiberState::Failed
                } else {
                    FiberState::Pending
                };
                if new_state == FiberState::Disposed || inner.disposed {
                    inner.epoch = None;
                    if let Some(owner) = inner.owner.take() {
                        owner.unbind(self.id, inner.component_generation);
                    }
                    deferred_component = inner.component.take();
                    deferred_parsed = inner.parsed_config.take();
                }
                let keep_staged_for_recheck = new_state == FiberState::Pending;
                if !keep_staged_for_recheck {
                    deferred_views.push(inner.deps.take_staged());
                }
                if keep_staged_for_recheck && !self.scheduling.load(Ordering::Acquire) {
                    inner.epoch = None;
                }
                inner.rechecking = keep_staged_for_recheck;
                inner.state = new_state;
                (old, new_state)
            };
            drop(deferred_provisions);
            drop(deferred_views);
            drop(deferred_component);
            drop(deferred_parsed);
            result
        };
        crate::provision::reconcile(core, self);
        self.notify_waiters();
        if old_state != new_state {
            events::emit_status(core, self, old_state);
        }
        if keep_alive {
            self.resume_pending_update(core);
        } else {
            crate::diagnose::report_cycles(core);
        }
    }

    /// Exactly one caller claims disposal. An open load batch, an unload, or
    /// an active update middleware chain owns the handoff to final teardown.
    fn request_dispose(&self, generation: Option<u64>) -> Option<bool> {
        let (deferred, validation, load, pending) = {
            let mut inner = self.lock_inner();
            if inner.is_dispose_requested()
                || generation.is_some_and(|g| g != inner.component_generation)
            {
                return None;
            }
            inner.dispose_requested = true;
            inner.deferred_dispose = inner.loading || inner.unloading || inner.updating > 0;
            inner.validating = false;
            let validation = inner.in_flight_validation.take();
            let load = if inner.loading {
                inner.invalidate_load()
            } else {
                None
            };
            (
                inner.deferred_dispose,
                validation,
                load,
                inner.pending_update.take(),
            )
        };
        if let Some(pending) = pending {
            pending.result.complete(Err(CordisError::InactiveContext {
                action: "update a fiber",
                fiber: Some(self.name.clone()),
            }));
        }
        if let Some(task) = validation {
            task.abort();
        }
        if let Some(task) = load {
            task.abort();
        }
        self.notify_waiters();
        Some(deferred)
    }

    pub(crate) fn dispose(self: &Arc<Fiber>, core: &Arc<Core>) -> bool {
        self.dispose_if_current(core, None)
    }

    pub(crate) fn dispose_generation(self: &Arc<Fiber>, generation: u64) -> bool {
        let Some(core) = self.core.get().and_then(Weak::upgrade) else {
            return false;
        };
        self.dispose_if_current(&core, Some(generation))
    }

    fn dispose_if_current(self: &Arc<Fiber>, core: &Arc<Core>, generation: Option<u64>) -> bool {
        let _pending = PendingOp::direct(core);
        let Some(deferred) = self.request_dispose(generation) else {
            return false;
        };
        if deferred {
            // An external synchronous caller waits for a running synchronous
            // body to leave its gate. A callback inside the cascade cannot
            // wait on the very operation it must return to.
            if !core.must_yield()
                && !crate::work::in_completion_callback_of(self.id)
                && !self.lifecycle.owner_is_current()
                && !in_fiber_lifecycle()
            {
                drop(self.lifecycle.enter());
            }
            return true;
        }
        let _lifecycle = self.lifecycle.enter();
        self.finalize_dispose(core)
    }

    pub(crate) fn dispose_async(self: &Arc<Fiber>, core: &Arc<Core>) -> BoxFuture<'static, bool> {
        let fiber = Arc::clone(self);
        let owner = Arc::clone(core);
        Box::pin(async move {
            let reentrant = fiber.active_here() || fiber.has_active_dependent();
            let core_ref = Arc::clone(&owner);
            let result = crate::lifecycle::drive(
                Some(&core_ref),
                Box::pin(async move {
                    match fiber.request_dispose(None) {
                        Some(false) => fiber.finalize_dispose_async(&owner).await,
                        request if reentrant => request.is_some(),
                        request => {
                            fiber.settled().await;
                            request.is_some()
                        }
                    }
                }),
            );
            match result {
                MaybeAsync::Pending(_) if reentrant => true,
                other => other.resolve().await,
            }
        })
    }

    async fn finalize_dispose_async(&self, core: &Arc<Core>) -> bool {
        let Some((disposal, batches)) = self.begin_dispose(core) else {
            return false;
        };
        if let Some(handle) = disposal {
            handle.dispose_async().await;
            if let Some(parent) = self.parent.as_ref().and_then(Weak::upgrade) {
                parent.prune_finished_batches();
            }
        }
        lifecycle_trace::trace("dispose-async", self);
        crate::registry::remove_fiber(core, &self.strong());
        events::emit_fiber(core, self);
        self.drain_execution_async(core, batches).await;
        self.complete_unload(core, false);
        true
    }

    fn begin_dispose(&self, core: &Arc<Core>) -> Option<(Option<EffectHandle>, Vec<EffectHandle>)> {
        let (disposal, old_state, batches) = {
            let mut inner = self.lock_inner();
            if inner.disposed || inner.unloading {
                return None;
            }
            let old = inner.effective_state();
            inner.disposed = true;
            inner.dispose_requested = true;
            inner.deferred_dispose = false;
            inner.rechecking = false;
            inner.validating = false;
            // Mark the teardown as in flight before publishing DISPOSED so
            // `settle` cannot mistake the pre-disposer window for stability.
            inner.unloading = true;
            if let Some(signal) = inner.signal.take() {
                signal.cancel();
            }
            inner.error = None;
            inner.config_error = None;
            inner.state = FiberState::Disposed;
            (
                inner.disposal.take(),
                old,
                std::mem::take(&mut inner.batches),
            )
        };
        self.notify_waiters();
        if old_state != FiberState::Unloading {
            events::emit_status(core, self, old_state);
        }
        Some((disposal, batches))
    }

    fn finalize_dispose(&self, core: &Arc<Core>) -> bool {
        if core.must_yield() || self.has_active_dependent() {
            let fiber = self.strong();
            let owned = core.clone();
            return crate::lifecycle::start(
                core,
                Box::pin(async move { fiber.finalize_dispose_async(&owned).await }),
            )
            .unwrap_or(true);
        }
        let _activity = FiberActivityGuard::enter(self);
        let Some((disposal, batches)) = self.begin_dispose(core) else {
            return false;
        };
        // Retire the parent's cascade entry now: the parent would otherwise
        // hold this fiber's disposal effect until it unloads, leaking one
        // entry per install/dispose cycle. The disposer re-enters dispose,
        // which returns early above.
        if let Some(handle) = disposal {
            handle.dispose();
            if let Some(parent) = self.parent.as_ref().and_then(Weak::upgrade) {
                parent.prune_finished_batches();
            }
        }
        lifecycle_trace::trace("dispose", self);
        crate::registry::remove_fiber(core, &self.strong());
        events::emit_fiber(core, self);
        self.drain_execution(core, batches, |fiber, core| {
            fiber.complete_unload(core, false)
        });
        true
    }

    /// Decide once for both restart entry points. In particular a suspended
    /// body still owns its *open* effect batch, which is not in batches yet.
    /// Only the load's completion / cancellation path may roll that batch back.
    fn prepare_restart(&self, core: &Arc<Core>) -> Result<RestartAction, CordisError> {
        let mut inner = self.lock_inner();
        if inner.is_disposing() {
            return Err(CordisError::InactiveContext {
                action: "restart a fiber",
                fiber: Some(self.name.clone()),
            });
        }
        if inner.config_error.is_some() || inner.resolved_config.is_none() {
            return Ok(RestartAction::Blocked);
        }
        inner.error = None;
        inner.epoch = None;
        if inner.loading {
            return Ok(RestartAction::AbortLoad(inner.invalidate_load()));
        }
        if inner.state == FiberState::Active || !inner.batches.is_empty() {
            return Ok(RestartAction::Unload);
        }
        if inner.state == FiberState::Failed {
            inner.state = FiberState::Pending;
            drop(inner);
            self.notify_waiters();
            events::emit_status(core, self, FiberState::Failed);
        }
        Ok(RestartAction::Activate)
    }

    fn resume_restart(&self, core: &Arc<Core>) -> Result<(), CordisError> {
        if self.lifecycle_blocked() {
            return Err(CordisError::InactiveContext {
                action: "restart a fiber",
                fiber: Some(self.name.clone()),
            });
        }
        if self.id == 0 {
            let mut inner = self.lock_inner();
            inner.state = FiberState::Active;
            inner.epoch = Some(Vec::new());
            drop(inner);
            self.notify_waiters();
            return Ok(());
        }
        self.reconcile_dependencies(core);
        self.clear_rechecking();
        self.check_failed()
    }

    pub(crate) fn restart(&self, core: &Arc<Core>) -> Result<(), CordisError> {
        let _pending = PendingOp::direct(core);
        let _lifecycle = self.lifecycle.enter();
        let _update = self.begin_update();
        match self.prepare_restart(core)? {
            RestartAction::Blocked => return self.check_failed(),
            RestartAction::AbortLoad(task) => {
                if let Some(task) = task {
                    task.abort();
                }
                return Ok(());
            }
            RestartAction::Unload if core.must_yield() || self.has_active_dependent() => {
                let fiber = self.strong();
                let owner = core.clone();
                return crate::lifecycle::start(
                    core,
                    Box::pin(async move {
                        fiber.unload_async(&owner, UnloadReason::Explicit).await;
                        fiber.resume_restart(&owner)
                    }),
                )
                .unwrap_or(Ok(()));
            }
            RestartAction::Unload => self.unload(core, UnloadReason::Explicit),
            RestartAction::Activate => {}
        }
        self.resume_restart(core)
    }

    /// The update hook ran on an active execution. Keep its failure local
    /// until teardown completes, since a status callback may supersede it.
    fn fail_update_execution(
        &self,
        core: &Arc<Core>,
        error: &CordisError,
        accepted_revision: u64,
        asynchronous: bool,
    ) -> MaybeAsync<'static, Result<(), CordisError>> {
        let message = match error {
            CordisError::ComponentError(err) => err.to_string(),
            other => other.to_string(),
        };
        if asynchronous || core.must_yield() || self.has_active_dependent() {
            let fiber = self.strong();
            let owner = core.clone();
            return crate::lifecycle::drive(
                Some(core),
                Box::pin(async move {
                    fiber.unload_async(&owner, UnloadReason::Explicit).await;
                    fiber.record_update_failure(&owner, message, accepted_revision)
                }),
            );
        }
        self.unload(core, UnloadReason::Explicit);
        MaybeAsync::Ready(self.record_update_failure(core, message, accepted_revision))
    }

    fn record_update_failure(
        &self,
        core: &Arc<Core>,
        message: String,
        accepted_revision: u64,
    ) -> Result<(), CordisError> {
        let (old_state, old_staged) = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            // A status callback from the unload above may have accepted a
            // newer update or restarted this fiber; never overwrite it.
            if inner.config_revision != accepted_revision || inner.state == FiberState::Active {
                drop(inner);
                self.clear_rechecking();
                return Err(update_superseded_error());
            }
            inner.error = Some(ComponentError::new(message));
            inner.epoch = None;
            let old = inner.state;
            inner.state = FiberState::Failed;
            (old, inner.deps.take_staged())
        };
        drop(old_staged);
        if old_state != FiberState::Failed {
            self.notify_waiters();
            events::emit_status(core, self, old_state);
        }
        self.clear_rechecking();
        Ok(())
    }

    fn update_revision(&self, inner: &FiberInner) -> Result<u64, CordisError> {
        if inner.is_disposing() {
            return Err(CordisError::InactiveContext {
                action: "update a fiber",
                fiber: Some(self.name.clone()),
            });
        }
        Ok(inner.config_revision)
    }

    fn validate_update(
        &self,
        revision: u64,
        config: &Value,
    ) -> Result<MaybeAsync<'static, Result<crate::component::ResolvedConfig, String>>, CordisError>
    {
        // Middleware can replace this fiber. Check and snapshot its validator
        // together, then invoke component code outside the lock.
        let component = {
            let inner = self.inner.lock().unwrap();
            if self.update_revision(&inner)? != revision {
                return Err(update_superseded_error());
            }
            inner.component.clone()
        };
        Ok(match component {
            Some(component) => resolve_component_config_async(&component, config),
            None => MaybeAsync::Ready(Ok((config.clone(), None))),
        })
    }

    /// Validate immediately, then let a loading execution publish its own
    /// configuration before dispatching the newest successful request.
    fn accept_update(
        &self,
        revision: u64,
        config: Value,
        resolved: &Value,
        parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Result<AcceptedUpdate, CordisError> {
        let (was_validating, action) = {
            let mut inner = self.lock_inner();
            if self.update_revision(&inner)? != revision {
                return Err(update_superseded_error());
            }
            if inner.loading || inner.publication.pending() || inner.pending_update.is_some() {
                let result = Arc::new(UpdateResult::default());
                let earlier = inner.pending_update.replace(Box::new(PendingUpdate {
                    revision,
                    config,
                    resolved: (resolved.clone(), parsed),
                    result: result.clone(),
                }));
                drop(inner);
                if let Some(earlier) = earlier {
                    earlier.result.complete(Err(update_superseded_error()));
                }
                return Ok(AcceptedUpdate::Queued(result));
            }
            let validation = inner.in_flight_validation.take();
            let was_validating = std::mem::replace(&mut inner.validating, false);
            inner.config = config;
            inner.resolved_config = Some(resolved.clone());
            let old = std::mem::replace(&mut inner.parsed_config, parsed);
            let errors = (inner.config_error.take(), inner.error.take());
            inner.config_revision = inner.config_revision.wrapping_add(1);
            let action = if inner.state == FiberState::Active {
                AcceptedUpdate::Notify(inner.config_revision)
            } else {
                AcceptedUpdate::Restart
            };
            drop(inner);
            if let Some(task) = validation {
                task.abort();
            }
            drop((old, errors));
            (was_validating, action)
        };
        if was_validating {
            self.notify_waiters();
            events::emit_status(&self.ctx().core, self, FiberState::Validating);
        }
        Ok(action)
    }

    fn check_update(&self, revision: u64) -> Result<(), CordisError> {
        let inner = self.inner.lock().unwrap();
        if self.update_revision(&inner)? != revision || inner.state != FiberState::Active {
            return Err(update_superseded_error());
        }
        Ok(())
    }

    /// Apply a config update through the global preprocessing chain,
    /// schema validation, and the active execution's own update chain.
    /// Serialized with every other lifecycle operation on this fiber.
    pub(crate) fn update_config(&self, config: Value) -> Result<(), CordisError> {
        let ctx = self.ctx();
        let _pending = PendingOp::direct(&ctx.core);
        let _activity = FiberActivityGuard::enter(self);
        EXECUTING_OPS.with(|c| c.set(c.get() + 1));
        let _exec_guard = ExecOpGuard;
        let _lifecycle = self.lifecycle.enter();
        self.update_revision(&self.inner.lock().unwrap())?;
        let _update = self.begin_update();
        let revision = self.update_revision(&self.inner.lock().unwrap())?;
        // Rust's `internal/update` chain is the global pre-validation
        // transformation, not the per-fiber accepted-update notification.
        let config = events::waterfall(
            &ctx.core,
            &ctx,
            events::INTERNAL_UPDATE,
            config,
            Box::new(std::convert::identity),
        )?;
        let (resolved, parsed) = match self.validate_update(revision, &config)? {
            MaybeAsync::Ready(result) => result,
            MaybeAsync::Pending(fut) => {
                if ctx.core.must_yield() {
                    return Err(CordisError::ComponentError(ComponentError::new(
                        "async config validation requires update_async() on executor threads",
                    )));
                }
                crate::async_rt::block_on_local(fut)
            }
        }
        .map_err(ComponentError::new)?;
        let accepted_revision = match self.accept_update(revision, config, &resolved, parsed)? {
            AcceptedUpdate::Restart => return self.restart(&ctx.core),
            AcceptedUpdate::Queued(_) => return Ok(()),
            AcceptedUpdate::Notify(revision) => revision,
        };
        let chain_result = events::accepted_update(&ctx, resolved);
        self.check_update(accepted_revision)?;
        match chain_result {
            Ok(true) => self.restart(&ctx.core),
            Ok(false) => Ok(()),
            Err(error) => {
                if let MaybeAsync::Ready(result) =
                    self.fail_update_execution(&ctx.core, &error, accepted_revision, false)
                {
                    result?;
                }
                Err(error)
            }
        }
    }

    async fn begin_update_async(&self, action: &'static str) -> Result<UpdateGuard, CordisError> {
        self.wait_signal()
            .wait_async_until(|| {
                let inner = self.lock_inner();
                if inner.is_dispose_requested() {
                    return Some(Err(CordisError::InactiveContext {
                        action,
                        fiber: Some(self.name.clone()),
                    }));
                }
                if inner.unloading || inner.updating > 0 {
                    return None;
                }
                Some(Ok(UpdateGuard::acquire(inner)))
            })
            .await
    }

    /// Non-blocking counterpart of [`Fiber::update_config`] that awaits
    /// middleware, validation and any triggered restart.
    pub(crate) fn update_config_async(
        self: &Arc<Fiber>,
        config: Value,
    ) -> BoxFuture<'static, Result<(), CordisError>> {
        let fiber = Arc::clone(self);
        let ctx = self.ctx();
        crate::lifecycle::owned(
            &ctx.core.clone(),
            Box::pin(async move {
                // Detect the caller on the first poll, before entering this update.
                let reentrant = fiber.active_here();
                fiber
                    .with_activity(async {
                        let update = fiber.begin_update_async("update a fiber").await?;
                        let revision = fiber.update_revision(&fiber.inner.lock().unwrap())?;
                        let config = events::waterfall_async(
                            &ctx.core,
                            &ctx,
                            events::INTERNAL_UPDATE,
                            config,
                            std::convert::identity,
                        )
                        .await?;
                        let (resolved, parsed) = fiber
                            .validate_update(revision, &config)?
                            .resolve()
                            .await
                            .map_err(ComponentError::new)?;
                        let action = fiber.accept_update(revision, config, &resolved, parsed)?;
                        // An apply awaiting its own update must return to publish the
                        // current execution before the queued request can run.
                        if reentrant && matches!(action, AcceptedUpdate::Queued(_)) {
                            return Ok(());
                        }
                        fiber.dispatch_update(&ctx, update, action, resolved).await
                    })
                    .await
            }),
        )
    }

    fn resume_pending_update(&self, core: &Arc<Core>) {
        if self.state_bits.load(Ordering::Acquire) & BIT_PENDING_UPDATE == 0 {
            return;
        }
        let mut inner = self.lock_inner();
        // A newer validation may still replace the queued request. Its guard
        // resumes the winner even when validation fails.
        if inner.loading
            || inner.publication.pending()
            || inner.updating > 0
            || inner.is_disposing()
        {
            return;
        }
        let Some(pending) = inner.pending_update.take() else {
            return;
        };
        let guard = UpdateGuard::acquire(inner);
        let PendingUpdate {
            revision,
            config,
            resolved: (resolved, parsed),
            result,
        } = *pending;
        let fiber = self.strong();
        let ctx = self.ctx();
        drop(crate::lifecycle::drive(
            Some(core),
            Box::pin(self.with_activity(async move {
                let outcome = match fiber.accept_update(revision, config, &resolved, parsed) {
                    Ok(action) => fiber.dispatch_update(&ctx, guard, action, resolved).await,
                    Err(error) => Err(error),
                };
                result.complete(outcome);
            })),
        ));
    }

    async fn dispatch_update(
        self: &Arc<Fiber>,
        ctx: &Context,
        update: UpdateGuard,
        action: AcceptedUpdate,
        resolved: Value,
    ) -> Result<(), CordisError> {
        let revision = match action {
            AcceptedUpdate::Restart => {
                return self.restart_async_with_guard(&ctx.core, update).await;
            }
            AcceptedUpdate::Queued(result) => {
                drop(update);
                return result.wait().await;
            }
            AcceptedUpdate::Notify(revision) => revision,
        };
        let chain_result = events::accepted_update_maybe_async(ctx, resolved)
            .resolve()
            .await;
        self.check_update(revision)?;
        match chain_result {
            Ok(true) => self.restart_async_with_guard(&ctx.core, update).await,
            Ok(false) => Ok(()),
            Err(error) => {
                self.fail_update_execution(&ctx.core, &error, revision, true)
                    .resolve()
                    .await?;
                Err(error)
            }
        }
    }

    async fn restart_async_with_guard(
        self: &Arc<Fiber>,
        core: &Arc<Core>,
        update: UpdateGuard,
    ) -> Result<(), CordisError> {
        match self.prepare_restart(core)? {
            RestartAction::Blocked => return self.check_failed(),
            RestartAction::AbortLoad(task) => {
                if let Some(task) = task {
                    task.abort();
                }
            }
            action => {
                if matches!(action, RestartAction::Unload) {
                    self.unload_async(core, UnloadReason::Explicit).await;
                }
                self.resume_restart(core)?;
            }
        }
        drop(update);
        self.settled().await;
        self.check_failed()
    }

    pub(crate) fn restart_async(
        self: &Arc<Fiber>,
        core: &Arc<Core>,
    ) -> BoxFuture<'static, Result<(), CordisError>> {
        let fiber = self.clone();
        let owner = core.clone();
        crate::lifecycle::owned(
            core,
            Box::pin(async move {
                let update = fiber.begin_update_async("restart a fiber").await?;
                fiber.restart_async_with_guard(&owner, update).await
            }),
        )
    }

    pub(crate) fn set_inject_async(
        self: &Arc<Fiber>,
        core: &Arc<Core>,
        inject: Inject,
    ) -> BoxFuture<'static, Result<(), CordisError>> {
        let fiber = Arc::clone(self);
        let owner = Arc::clone(core);
        crate::lifecycle::owned(
            core,
            Box::pin(async move {
                fiber.set_inject(&owner, inject)?;
                fiber.settled().await;
                Ok(())
            }),
        )
    }

    pub(crate) fn check_replacement(&self, generation: u64) -> Result<(), CordisError> {
        let inner = self.inner.lock().unwrap();
        if inner.component_generation != generation || inner.is_dispose_requested() {
            return Err(CordisError::ComponentError(ComponentError::new(
                "component replacement superseded or disposed before completion",
            )));
        }
        self.check_failed_inner(&inner)
    }

    /// Swap the component in place (upstream `registry.replace` /
    /// `fiber._replace`): the fiber keeps its identity — id, parent,
    /// config — and the new body re-runs through the normal
    /// unload/reload cascade, so dependents observe the service change.
    /// A previous failure is cleared, letting `replace` recover a
    /// `Failed` fiber. Check the original key after acquiring the gate:
    /// another replacement may have moved a member since the snapshot.
    pub(crate) fn replace_component(
        self: &Arc<Fiber>,
        core: &Arc<Core>,
        old_key: &crate::registry::ComponentKey,
        expected_generation: u64,
        new: Arc<dyn Component>,
    ) -> Result<u64, CordisError> {
        let _pending = PendingOp::direct(core);
        let _lifecycle = self.lifecycle.enter();
        let _activity = FiberActivityGuard::enter(self);
        let (before_component, before_revision) = {
            let inner = self.inner.lock().unwrap();
            if inner.component_generation != expected_generation {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: source binding superseded before replacement",
                )));
            }
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "replace a disposed fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            (inner.component.clone(), inner.config_revision)
        };
        let new_key = crate::registry::component_key(&new);
        let new_name = new.name().unwrap_or("anonymous").to_owned();
        {
            let mut registry = core.registry.lock().unwrap();
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "replace a disposed fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            let unchanged = match (&inner.component, &before_component) {
                (Some(current), Some(previous)) => Arc::ptr_eq(current, previous),
                (None, None) => true,
                _ => false,
            };
            if !unchanged
                || inner.config_revision != before_revision
                || !registry.propose(self, old_key, &new_key)
            {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: fiber changed during component callbacks",
                )));
            }
        }
        // Component metadata callbacks run outside every lock; a callback may
        // dispose or replace this fiber, which the recheck below detects.
        let declarations = catch_unwind(AssertUnwindSafe(|| {
            (new.inject(), new.provides(), new.fiber_owner())
        }))
        .map_err(|payload| {
            CordisError::ComponentError(ComponentError::new(format!(
                "replacement metadata panicked: {}",
                panic_message(&payload)
            )))
        })
        .and_then(|(inject, provides, owner)| {
            crate::provision::validate(&inject, &provides)?;
            Ok((inject, provides, owner))
        });
        let old_staged;
        let generation;
        let (new_names, old_component, old_parsed, old_errors, validation, revision, pending) = {
            let mut registry = core.registry.lock().unwrap();
            registry.finish_proposal(self);
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "replace a disposed fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            let unchanged = match (&inner.component, &before_component) {
                (Some(current), Some(previous)) => Arc::ptr_eq(current, previous),
                (None, None) => true,
                _ => false,
            };
            if !unchanged || inner.config_revision != before_revision {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: fiber changed during component callbacks",
                )));
            }
            let (new_inject, new_provides, owner) = declarations?;
            // Admission is the last fallible step. The same critical section
            // changes the registry identity and invalidates prior snapshots.
            // No caller or future owns a deferred transfer after this point.
            generation = inner.component_generation.wrapping_add(1);
            if let Some(target) = &owner {
                target.bind(self, generation)?;
            }
            if let Some(previous) = inner.owner.take() {
                previous.unbind(self.id, inner.component_generation);
            }
            inner.owner = owner;
            inner.component_generation = generation;
            registry.move_fiber(self, new_key, &new_name);
            let old_names = inner.deps.inject_names();
            let old_component = inner.component.replace(new.clone());
            old_staged = inner.deps.replace_inject(new_inject);
            inner.provides = new_provides;
            inner.claims.invalidate();
            let old_errors = (inner.error.take(), inner.config_error.take());
            inner.resolved_config = None;
            let old_parsed = inner.parsed_config.take();
            inner.epoch = None;
            inner.config_revision = inner.config_revision.wrapping_add(1);
            let new_names = inner.deps.inject_names();
            registry.replace_declarations(self, &inner, &old_names, &new_names);
            inner.validating = false;
            (
                new_names,
                old_component,
                old_parsed,
                old_errors,
                inner.in_flight_validation.take(),
                inner.config_revision,
                inner.pending_update.take(),
            )
        };
        if let Some(pending) = pending {
            pending.result.complete(Err(update_superseded_error()));
        }
        self.notify_waiters();
        if let Some(task) = validation {
            task.abort();
        }
        drop(old_staged);
        drop(before_component);
        drop(old_parsed);
        drop(old_errors);
        let _ = crate::provision::reconcile(core, self);
        let _ = self.stage_services(core, &new_names);
        crate::diagnose::report_cycles(core);
        drop(old_component);
        events::emit_replace(core, self);
        let (loading, active, task) = {
            let mut inner = self.lock_inner();
            if inner.config_revision != revision {
                return Err(update_superseded_error());
            }
            let task = if inner.loading {
                inner.invalidate_load()
            } else {
                None
            };
            (
                inner.loading || inner.unloading,
                inner.state == FiberState::Active,
                task,
            )
        };
        if loading || (active && (core.must_yield() || self.has_active_dependent())) {
            // The old load still owns its open batch. Do not publish a new
            // validator until the rollback has handed back that execution.
            let fiber = self.clone();
            let owner = core.clone();
            return match crate::lifecycle::drive(
                Some(core),
                Box::pin(async move {
                    let _update = fiber.begin_update();
                    if let Some(task) = task {
                        task.abort();
                    }
                    if loading {
                        fiber
                            .wait_signal()
                            .wait_async_until(|| {
                                let inner = fiber.inner.lock().unwrap();
                                (!inner.loading && !inner.unloading).then_some(())
                            })
                            .await;
                    } else {
                        fiber.unload_async(&owner, UnloadReason::Explicit).await;
                    }
                    fiber.resolve_replacement(&owner, revision)
                }),
            ) {
                MaybeAsync::Ready(result) => result.map(|()| generation),
                MaybeAsync::Pending(_) => Ok(generation),
            };
        }
        self.resolve_replacement(core, revision)
            .map(|()| generation)
    }

    fn resolve_replacement(&self, core: &Arc<Core>, revision: u64) -> Result<(), CordisError> {
        let (component, raw) = {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "replace a disposed fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            if inner.config_revision != revision {
                return Err(update_superseded_error());
            }
            (inner.component.clone(), inner.config.clone())
        };
        let Some(component) = component else {
            return self.check_failed();
        };
        // Revalidate the retained raw config against the replacement's
        // schema; resolved defaults from the old schema are never reused.
        match resolve_component_config_async(&component, &raw) {
            MaybeAsync::Ready(Ok((resolved, parsed))) => {
                if !self.record_config_valid(revision, resolved, parsed) {
                    if self.lifecycle_blocked() {
                        return Err(CordisError::InactiveContext {
                            action: "replace a disposed fiber",
                            fiber: Some(self.name.clone()),
                        });
                    }
                    return self.check_failed();
                }
                self.restart(core)
            }
            MaybeAsync::Ready(Err(message)) => {
                if !self.reject_config(core, revision, &message) && self.lifecycle_blocked() {
                    return Err(CordisError::InactiveContext {
                        action: "replace a disposed fiber",
                        fiber: Some(self.name.clone()),
                    });
                }
                self.check_failed()
            }
            MaybeAsync::Pending(fut) => {
                let active = {
                    let inner = self.inner.lock().unwrap();
                    inner.state == FiberState::Active || !inner.batches.is_empty()
                };
                if active {
                    self.unload(core, UnloadReason::Explicit);
                }
                self.start_async_validation(core, revision, fut);
                Ok(())
            }
        }
    }

    pub(crate) fn check_failed(&self) -> Result<(), CordisError> {
        let inner = self.inner.lock().unwrap();
        self.check_failed_inner(&inner)
    }

    fn check_failed_inner(&self, inner: &FiberInner) -> Result<(), CordisError> {
        match inner.error.as_ref().or(inner.config_error.as_ref()) {
            Some(e) => Err(CordisError::ComponentError(ComponentError(
                format!("fiber `{}` failed: {}", self.name, e).into(),
            ))),
            None => Ok(()),
        }
    }

    // -----------------------------------------------------------------
    // Op scheduling
    // -----------------------------------------------------------------

    fn schedule(&self, op: Op) {
        let pending = PendingOp::new(self.core.get().and_then(Weak::upgrade).as_ref());
        lifecycle_trace::trace(format_args!("schedule({op:?})"), self);
        // Push and busy-check share one lock: a racer either observes
        // `busy == false` and drives the op itself, or queues under the
        // same lock the holder drains from. No lost-wakeup window.
        let mut state = self.schedule.lock().unwrap();
        state.queue.push(QueuedOp { op, pending });
        if state.busy {
            return;
        }
        drop(state);
        // Wait for the lifecycle gate before claiming the driver role: a
        // lifecycle call holding the gate may still enqueue its own ops
        // from this same fiber and must be the one to drain them inline.
        let _lifecycle = self.lifecycle.enter();
        let mut state = self.schedule.lock().unwrap();
        if state.busy {
            return;
        }
        struct ScheduleGuard<'a> {
            fiber: &'a Fiber,
            done: bool,
        }
        impl Drop for ScheduleGuard<'_> {
            fn drop(&mut self) {
                if !self.done {
                    let mut state = self.fiber.schedule.lock().unwrap();
                    state.busy = false;
                    self.fiber.scheduling.store(false, Ordering::Release);
                    drop(state);
                    self.fiber.clear_rechecking();
                }
            }
        }
        state.busy = true;
        self.scheduling.store(true, Ordering::Release);
        let mut guard = ScheduleGuard {
            fiber: self,
            done: false,
        };
        loop {
            let queue = std::mem::take(&mut state.queue);
            drop(state);
            for queued in queue {
                self.run_op(queued);
            }
            state = self.schedule.lock().unwrap();
            if state.queue.is_empty() {
                state.busy = false;
                self.scheduling.store(false, Ordering::Release);
                guard.done = true;
                drop(state);
                self.clear_rechecking();
                return;
            }
        }
    }

    fn run_op(&self, queued: QueuedOp) {
        let _pending = queued.pending;
        let op = queued.op;
        EXECUTING_OPS.with(|c| c.set(c.get() + 1));
        let _exec_guard = ExecOpGuard;
        let core = self.ctx().core.clone();
        match op {
            Op::Reload { epoch } => {
                if self.inner.lock().unwrap().epoch.as_ref() != Some(&epoch) {
                    lifecycle_trace::trace("run_op(STALE, dropped)", self);
                    return;
                }
                self.reload(&core);
            }
            Op::Unload { generation } if core.must_yield() => {
                let fiber = self.strong();
                let owner = core.clone();
                crate::lifecycle::start(
                    &core,
                    Box::pin(async move {
                        fiber
                            .unload_async(&owner, UnloadReason::DependencyLoss(generation))
                            .await;
                    }),
                );
            }
            Op::Unload { generation } => {
                self.unload(&core, UnloadReason::DependencyLoss(generation));
            }
        }
    }
}

/// Execute pending epoch transitions outside of any lock.
pub(crate) fn drive_ops(ops: Vec<(Arc<Fiber>, Op)>) {
    for (fiber, op) in ops {
        fiber.schedule(op);
    }
}

pub(crate) fn disposal_disposer(fiber: &Arc<Fiber>) -> crate::effect::MaybeAsyncDisposer {
    let core = Arc::downgrade(&fiber.ctx().core);
    let fiber = Arc::downgrade(fiber);
    Box::new(move || {
        let (Some(fiber), Some(core)) = (fiber.upgrade(), core.upgrade()) else {
            return MaybeAsync::Ready(());
        };
        // Direct child disposal has already taken this link. Conversely,
        // when the parent owns it the child must never await this effect.
        if fiber.lock_inner().disposal.take().is_none() {
            return MaybeAsync::Ready(());
        }
        if fiber.lifecycle.owner_is_current() || crate::work::in_completion_callback_of(fiber.id) {
            fiber.dispose(&core);
            return MaybeAsync::Ready(());
        }
        MaybeAsync::Pending(Box::pin(async move {
            fiber.dispose_async(&core).await;
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ComponentResult;

    #[test]
    fn blocking_wait_does_not_pin_the_fiber_after_runtime_drop() {
        let root = Context::new();
        let handle = root.provide(&[], |_| Ok(())).unwrap();
        let fiber = handle.upgrade().unwrap();
        let waiter = std::thread::spawn(move || {
            fiber.wait_for(FiberState::Disposed, Duration::from_secs(3))
        });
        drop(root);
        assert!(waiter.join().unwrap());
        assert!(handle.upgrade().is_none());
    }

    #[test]
    fn lifecycle_calls_require_the_runtime_even_if_a_reader_still_holds_the_fiber() {
        use crate::async_rt::block_on_local;

        let root = Context::new();
        let handle = root.provide(&[], |_| Ok(())).unwrap();
        let reader = handle.upgrade().unwrap();
        drop(root);
        assert!(!handle.dispose());
        assert!(matches!(
            handle.restart(),
            Err(CordisError::InactiveContext { .. })
        ));
        assert!(matches!(
            handle.update(Value::Null),
            Err(CordisError::InactiveContext { .. })
        ));
        assert!(matches!(
            handle.set_inject(Inject::none()),
            Err(CordisError::InactiveContext { .. })
        ));
        assert!(!block_on_local(handle.dispose_async()));
        for result in [
            block_on_local(handle.restart_async()),
            block_on_local(handle.update_async(Value::Null)),
            block_on_local(handle.set_inject_async(Inject::none())),
        ] {
            assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        }
        drop(reader);
    }

    #[test]
    fn validation_mailbox_drains_accepted_steps_even_if_the_driver_panics() {
        let mailbox = Arc::new(LifecycleMailbox::new());
        let (tx, rx) = std::sync::mpsc::channel();
        let driver = mailbox.clone();
        let result = catch_unwind(AssertUnwindSafe(|| {
            mailbox.submit(Box::new(move || {
                let sender = driver.clone();
                let queued = tx.clone();
                std::thread::spawn(move || {
                    for n in 1..=2 {
                        let queued = queued.clone();
                        sender.submit(Box::new(move || queued.send(n).unwrap()));
                    }
                })
                .join()
                .unwrap();
                driver.submit(Box::new(move || tx.send(0).unwrap()));
                panic!("driver unwound");
            }));
        }));
        assert!(result.is_err());
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [0, 1, 2]);
        assert!(mailbox.inner.lock().unwrap().owner.is_none());
    }

    struct Injected(Inject);

    impl Component for Injected {
        fn inject(&self) -> Inject {
            self.0.clone()
        }
        fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
            Ok(())
        }
    }

    fn injector_count(ctx: &Context, name: &str) -> usize {
        ctx.core
            .registry
            .lock()
            .unwrap()
            .injectors_of(name, ctx.isolate_label(name))
            .count()
    }

    #[test]
    fn same_named_injectors_are_indexed_only_under_their_isolation_label() {
        let root = Context::new();
        let target = root.isolate("db");
        let consumer = target
            .inject(Inject::new().req("db").opt("db"), |_| Ok(()))
            .unwrap();
        for _ in 0..128 {
            root.isolate("db")
                .inject(Inject::required(&["db"]), |_| Ok(()))
                .unwrap();
        }
        assert_eq!(injector_count(&root, "db"), 0);
        assert_eq!(injector_count(&target, "db"), 1);
        consumer.set_inject(Inject::new().opt("other")).unwrap();
        assert_eq!(injector_count(&target, "db"), 0);
        assert_eq!(injector_count(&root, "other"), 1);
        consumer.dispose();
        assert_eq!(injector_count(&root, "other"), 0);
        root.dispose_all();
        assert!(root.core.registry.lock().unwrap().all_fibers().is_empty());
    }

    #[test]
    fn declarations_keep_the_inject_index_in_sync() {
        let ctx = Context::new();
        let old_component: Arc<dyn Component> = Arc::new(Injected(Inject::required(&["old-name"])));
        let handle = ctx
            .component_dyn(old_component.clone(), json!(null))
            .expect("install");
        assert_eq!(injector_count(&ctx, "old-name"), 1);
        assert_eq!(injector_count(&ctx, "new-name"), 0);

        handle
            .set_inject(Inject::required(&["new-name"]))
            .expect("set inject");
        assert_eq!(injector_count(&ctx, "old-name"), 0);
        assert_eq!(injector_count(&ctx, "new-name"), 1);

        handle
            .set_inject(Inject::required(&["old-name"]))
            .expect("restore inject");
        let next_component: Arc<dyn Component> =
            Arc::new(Injected(Inject::required(&["replacement-name"])));
        ctx.replace_component(old_component, next_component)
            .expect("replace");
        assert_eq!(injector_count(&ctx, "old-name"), 0);
        assert_eq!(injector_count(&ctx, "replacement-name"), 1);
    }

    #[test]
    fn the_quiesce_wait_gives_up_when_an_op_never_completes() {
        assert!(
            wait_until_quiescent(std::time::Duration::from_millis(10)),
            "an idle process is quiescent immediately"
        );
        // Simulate an op that never finishes. The wait must be bounded so
        // a stuck body or disposer surfaces instead of wedging the caller.
        let pending = PendingOp::new(None);
        let started = std::time::Instant::now();
        let quiescent = wait_until_quiescent(std::time::Duration::from_millis(30));
        let waited = started.elapsed();
        drop(pending);
        assert!(!quiescent, "a pending op must time out");
        assert!(waited >= std::time::Duration::from_millis(30));
        assert!(
            waited < std::time::Duration::from_secs(5),
            "gave up far too late ({waited:?})"
        );
    }

    #[test]
    fn update_guard_drop_refreshes_state_bits_when_dispose_was_requested() {
        let ctx = Context::new();
        let handle = ctx
            .component(|_ctx: &Context, _: &Value| Ok(()), json!(null))
            .expect("install");
        let fiber = handle.upgrade().expect("fiber");
        assert!(fiber.is_ready());
        assert!(fiber.is_live());

        let guard = fiber.begin_update();
        fiber.lock_inner().dispose_requested = true;
        // While an update is in flight, `is_ready`/`is_live` stay true even
        // when disposal was requested.
        assert!(fiber.is_ready());
        assert!(fiber.is_live());

        drop(guard);
        // Lock-free `state_bits` must reflect `updating == 0` immediately.
        assert!(!fiber.is_ready());
        assert!(!fiber.is_live());

        fiber.lock_inner().dispose_requested = false;
        handle.dispose();
    }

    struct NamedProvides {
        inject: Inject,
        provides: Vec<String>,
        fail: bool,
        schema: Option<crate::schema::Schema>,
    }

    impl Component for NamedProvides {
        fn inject(&self) -> Inject {
            self.inject.clone()
        }
        fn provides(&self) -> Vec<String> {
            self.provides.clone()
        }
        fn schema(&self) -> Option<crate::schema::Schema> {
            self.schema.clone()
        }
        fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
            if self.fail {
                Err(ComponentError::new("boom"))
            } else {
                Ok(())
            }
        }
    }

    struct TestInterceptSvc;

    impl crate::service::ServiceSpec for TestInterceptSvc {
        const NAME: &'static str = "typed-intercept-counter";
        type Value = ();
    }

    impl crate::service::InterceptableService for TestInterceptSvc {
        type Intercept = u32;
        fn merge_intercept(layers: &[&Self::Intercept]) -> Self::Intercept {
            layers.last().copied().copied().unwrap_or(0)
        }
    }

    fn counters(ctx: &Context) -> (usize, usize, usize, usize, bool) {
        (
            ctx.core.active_committed_fibers.load(Ordering::Acquire),
            ctx.core.active_intercept_entries.load(Ordering::Acquire),
            ctx.core.declared_provides_fibers.load(Ordering::Acquire),
            ctx.core.pending_required_fibers.load(Ordering::Acquire),
            ctx.core.has_reported_cycles.load(Ordering::Acquire),
        )
    }

    #[test]
    fn core_fast_path_counters_return_to_zero_across_all_transitions() {
        let ctx = Context::new();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 1. Provider + required consumer activation and teardown.
        let provider = ctx
            .provide(&["svc"], |c| {
                c.set("svc", Arc::new(json!(1)))?;
                Ok(())
            })
            .expect("provider");
        let consumer = ctx
            .inject(Inject::required(&["svc"]), |_c: &Context| Ok(()))
            .expect("consumer");
        assert_eq!(consumer.state(), FiberState::Active);
        assert_eq!(counters(&ctx), (1, 0, 1, 0, false));
        provider.dispose();
        assert_eq!(consumer.state(), FiberState::Pending);
        assert_eq!(counters(&ctx), (0, 0, 0, 1, false));
        consumer.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 2. Body failure and schema validation failure.
        let failed = ctx
            .component_dyn(
                Arc::new(NamedProvides {
                    inject: Inject::none(),
                    provides: vec!["x".into()],
                    fail: true,
                    schema: None,
                }),
                json!(null),
            )
            .expect("failed body");
        assert_eq!(failed.state(), FiberState::Failed);
        assert_eq!(counters(&ctx), (0, 0, 1, 0, false));
        failed.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        let bad_schema = ctx
            .component_dyn(
                Arc::new(NamedProvides {
                    inject: Inject::none(),
                    provides: vec!["y".into()],
                    fail: false,
                    schema: Some(
                        crate::schema::Schema::object()
                            .req("k", crate::schema::Schema::string())
                            .build(),
                    ),
                }),
                json!({}),
            )
            .expect("schema failure");
        assert_eq!(bad_schema.state(), FiberState::Failed);
        bad_schema.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 3. `replace_component` changing `provides` from non-empty -> empty -> non-empty.
        let with_prov: Arc<dyn Component> = Arc::new(NamedProvides {
            inject: Inject::none(),
            provides: vec!["svc".into()],
            fail: false,
            schema: None,
        });
        let without_prov: Arc<dyn Component> = Arc::new(NamedProvides {
            inject: Inject::none(),
            provides: Vec::new(),
            fail: false,
            schema: None,
        });
        let with_prov_again: Arc<dyn Component> = Arc::new(NamedProvides {
            inject: Inject::none(),
            provides: vec!["svc".into()],
            fail: false,
            schema: None,
        });
        let rep = ctx
            .component_dyn(with_prov.clone(), json!(null))
            .expect("install with provides");
        assert_eq!(counters(&ctx).2, 1);
        ctx.replace_component(with_prov, without_prov.clone())
            .expect("replace to empty provides");
        assert_eq!(counters(&ctx).2, 0);
        ctx.replace_component(without_prov, with_prov_again)
            .expect("replace back to provides");
        assert_eq!(counters(&ctx).2, 1);
        rep.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 4. Dynamic `set_inject` switching pending_required_fibers 0 -> 1 -> 0.
        let dyn_fib = ctx
            .component(|_c: &Context, _: &Value| Ok(()), json!(null))
            .expect("dyn fiber");
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));
        dyn_fib
            .set_inject(Inject::required(&["missing"]))
            .expect("require missing");
        assert_eq!(counters(&ctx), (0, 0, 0, 1, false));
        dyn_fib.set_inject(Inject::none()).expect("clear inject");
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));
        dyn_fib.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 5. Dependency cycle sets and clears `has_reported_cycles`.
        let cyc_a = ctx
            .component_dyn(
                Arc::new(NamedProvides {
                    inject: Inject::required(&["b"]),
                    provides: vec!["a".into()],
                    fail: false,
                    schema: None,
                }),
                json!(null),
            )
            .expect("cycle a");
        let cyc_b = ctx
            .component_dyn(
                Arc::new(NamedProvides {
                    inject: Inject::required(&["a"]),
                    provides: vec!["b".into()],
                    fail: false,
                    schema: None,
                }),
                json!(null),
            )
            .expect("cycle b");
        assert_eq!(counters(&ctx), (0, 0, 2, 2, true));
        cyc_a.dispose();
        // `reported_cycles` is pruned on the next `report_cycles` pass (install / notify).
        crate::diagnose::report_cycles(&ctx.core);
        assert_eq!(counters(&ctx), (0, 0, 1, 1, false));
        cyc_b.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));

        // 6. Parent + child JSON and typed intercepts.
        let parent_intercept = ctx
            .component(
                |c: &Context, _: &Value| -> ComponentResult {
                    c.intercept("cfg", json!({ "a": 1 }))
                        .map_err(ComponentError::new)?;
                    c.component(
                        |child: &Context, _: &Value| -> ComponentResult {
                            child
                                .intercept_service::<TestInterceptSvc>(42)
                                .map_err(ComponentError::new)?;
                            Ok(())
                        },
                        json!(null),
                    )
                    .map_err(ComponentError::new)?;
                    Ok(())
                },
                json!(null),
            )
            .expect("intercept parent");
        assert_eq!(counters(&ctx), (0, 2, 0, 0, false));
        parent_intercept.dispose();
        assert_eq!(counters(&ctx), (0, 0, 0, 0, false));
    }
}
