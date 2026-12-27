//! Fibers: the lifecycle of one installed component instance.
//!
//! Mirrors cordis v4's `Fiber`: a fiber owns the effects created by its
//! component body, tracks its required dependencies, and derives an epoch
//! (the list of dependency-owner fiber ids) that drives automatic
//! activation and deactivation. With a synchronous core the v4
//! LOADING/UNLOADING states collapse into direct transitions between
//! `Pending`, `Active`, `Failed` and `Disposed`.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use serde_json::{Value, json};

use crate::component::{Component, Inject};
use crate::context::{Context, Core, IsolateLabel, IsolateMap};
use crate::deps::{CommittedMap, DependencyState};
use crate::effect::{EffectHandle, ScopeGuard, run_component_apply};
use crate::error::{ComponentError, CordisError};
use crate::events;
use crate::work::CancellationToken;

/// Lifecycle state of a fiber.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiberState {
    /// Installed but not running: some required service is missing.
    Pending,
    /// The component body ran and its effects are live.
    Active,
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
            FiberState::Active => "active",
            FiberState::Failed => "failed",
            FiberState::Disposed => "disposed",
        }
    }
}

/// Lifecycle phase still in flight, distinct from the four externally
/// visible [`FiberState`] values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiberTransition {
    /// A component body is running or its outcome is being published.
    Loading,
    /// Effects are being torn down, including a disposal whose teardown
    /// has not finished.
    Unloading,
    /// A synchronous configuration update or restart is in flight.
    Updating,
}

/// Point-in-time lifecycle view of a fiber.
///
/// [`FiberState`] keeps its synchronous four-state contract; the snapshot
/// reports the associated data and any phase in flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiberSnapshot {
    /// Externally visible lifecycle state.
    pub state: FiberState,
    /// Required service names currently unavailable, in declaration order.
    pub missing: Vec<String>,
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

    pub(crate) fn trace(event: &str, fiber: &super::Fiber) {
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
    pub value: ArcSwap<Arc<dyn Any + Send + Sync>>,
    pub owner: Weak<Fiber>,
    pub owner_id: u64,
    pub owner_name: String,
    pub label: IsolateLabel,
    /// Fibers whose committed execution holds this implementation.
    pub(crate) dependents: Mutex<HashSet<u64>>,
    pub(crate) dependents_signal: Condvar,
}

pub(crate) fn next_service_uid() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl ServiceImpl {
    pub fn get_value(&self) -> Arc<dyn Any + Send + Sync> {
        Arc::clone(&**self.value.load())
    }

    pub fn set_value(&self, value: Arc<dyn Any + Send + Sync>) {
        self.value.store(Arc::new(value));
    }

    pub(crate) fn add_dependent(&self, fiber_id: u64) {
        self.dependents.lock().unwrap().insert(fiber_id);
    }

    pub(crate) fn remove_dependent(&self, fiber_id: u64) {
        let mut dependents = self.dependents.lock().unwrap();
        if dependents.remove(&fiber_id) {
            self.dependents_signal.notify_all();
        }
    }

    /// Block until no committed execution outside the calling thread's active
    /// lifecycle stack still holds this implementation. A dependent active on
    /// this thread is not awaited: waiting for it would recurse into cleanup
    /// already running on this stack.
    pub(crate) fn wait_for_dependents(&self, active_on_thread: &[u64]) {
        let mut dependents = self.dependents.lock().unwrap();
        loop {
            let waits_for_other_thread = dependents.iter().any(|id| !active_on_thread.contains(id));
            if !waits_for_other_thread {
                return;
            }
            dependents = self.dependents_signal.wait(dependents).unwrap();
        }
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
    /// Dependency signature: `(owner fiber id, implementation uid)` of each
    /// required dep sorted by name, or `None` when a required dep is missing.
    pub epoch: Option<Vec<u64>>,
    pub error: Option<ComponentError>,
    /// The component this fiber runs. Held under the inner lock so
    /// `replace_component` can swap it against concurrent `reload` reads.
    pub component: Option<Arc<dyn Component>>,
    /// Declared dependencies and the staged/committed service views.
    pub deps: DependencyState,
    /// Declared provides (`Component::provides`), used by dependency-cycle
    /// diagnostics (re-cached by `replace_component`).
    pub provides: Vec<String>,
    /// Live service registrations provided by this fiber, retained until the
    /// provide disposer runs so the provider itself can still read them during
    /// teardown.
    pub provisions: Vec<Arc<ServiceImpl>>,
    /// Effects owned by this fiber, disposed in reverse order.
    pub batches: Vec<EffectHandle>,
    /// The effect that installs this fiber into its parent's cascade;
    /// retired when the fiber disposes so the parent does not accumulate
    /// spent entries.
    pub disposal: Option<EffectHandle>,
    /// Services provided during the current body run, notified on
    /// activation.
    pub provided: Vec<(String, crate::context::IsolateLabel)>,
    /// In-flight framework work units (`run_blocking`/`spawn_future`);
    /// cancelled and joined before effects are rolled back.
    pub works: Vec<Arc<crate::work::WorkUnit>>,
    /// Cancellation token for the current execution (loading or active);
    /// replaced on every load and cancelled when unloading starts.
    pub signal: Option<CancellationToken>,
    pub loading: bool,
    /// The body returned; its outcome is still being published.
    pub finishing: bool,
    pub unloading: bool,
    pub disposed: bool,
    /// A disposal call has arrived, possibly still waiting for the
    /// lifecycle gate.
    pub dispose_requested: bool,
    /// A disposer asked its own fiber to dispose during loading or an
    /// unload; the owning lifecycle operation performs the teardown.
    pub deferred_dispose: bool,
    /// Depth of in-flight synchronous update/restart operations.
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
    pub(crate) fn is_disposing(&self) -> bool {
        self.disposed || self.dispose_requested || self.unloading
    }

    /// Whether disposal was requested or has completed, excluding a
    /// keep-alive unload that may still be restarted.
    pub(crate) fn is_dispose_requested(&self) -> bool {
        self.disposed || self.dispose_requested
    }

    pub(crate) fn is_live(&self) -> bool {
        if self.unloading || self.disposed || self.finishing {
            return false;
        }
        if self.loading {
            return true;
        }
        self.state == FiberState::Active && (self.updating > 0 || !self.dispose_requested)
    }

    pub(crate) fn is_ready(&self) -> bool {
        if self.loading || self.unloading || self.disposed || self.finishing {
            return false;
        }
        self.state == FiberState::Active && (self.updating > 0 || !self.dispose_requested)
    }

    fn is_settled(&self) -> bool {
        !self.loading
            && !self.finishing
            && !self.unloading
            && self.updating == 0
            && !(self.dispose_requested && !self.disposed)
            && !(self.rechecking && self.state == FiberState::Pending)
    }

    fn snapshot(&self) -> FiberSnapshot {
        let state = self.state;
        let missing = if state == FiberState::Pending {
            let mut missing = Vec::new();
            for (name, required) in self.deps.inject.iter() {
                if !required || self.deps.staged.contains_key(name) {
                    continue;
                }
                if !missing.iter().any(|seen: &String| seen == name) {
                    missing.push(name.to_owned());
                }
            }
            missing
        } else {
            Vec::new()
        };
        let reason = if state == FiberState::Failed {
            self.error
                .as_ref()
                .or(self.config_error.as_ref())
                .map(ToString::to_string)
        } else {
            None
        };
        let transition = if self.loading || self.finishing {
            Some(FiberTransition::Loading)
        } else if self.unloading {
            Some(FiberTransition::Unloading)
        } else if self.updating > 0 {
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
            reason,
            transition,
        }
    }
}

/// Lock-free-fast-path counter for pending lifecycle operations.
pub(crate) struct QuiesceCounter {
    count: AtomicI64,
    waiters: AtomicUsize,
    wait_lock: Mutex<()>,
    signal: Condvar,
}

struct WaiterGuard<'a>(&'a AtomicUsize);

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl QuiesceCounter {
    pub(crate) fn new() -> Self {
        Self {
            count: AtomicI64::new(0),
            waiters: AtomicUsize::new(0),
            wait_lock: Mutex::new(()),
            signal: Condvar::new(),
        }
    }

    pub(crate) fn load(&self) -> i64 {
        self.count.load(Ordering::SeqCst)
    }

    pub(crate) fn inc(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn dec(&self) {
        if self.count.fetch_sub(1, Ordering::SeqCst) <= 1 && self.waiters.load(Ordering::SeqCst) > 0
        {
            let _guard = self.wait_lock.lock().unwrap();
            self.signal.notify_all();
        }
    }

    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        if self.count.load(Ordering::SeqCst) <= 0 {
            return true;
        }
        let started = Instant::now();
        let mut guard = self.wait_lock.lock().unwrap();
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiter = WaiterGuard(&self.waiters);
        loop {
            if self.count.load(Ordering::SeqCst) <= 0 {
                return true;
            }
            let elapsed = started.elapsed();
            if elapsed >= timeout {
                return false;
            }
            let remaining = timeout
                .saturating_sub(elapsed)
                .min(Duration::from_secs(3600));
            let (next, _) = self.signal.wait_timeout(guard, remaining).unwrap();
            guard = next;
        }
    }
}

pub(crate) fn global_pending_ops() -> &'static QuiesceCounter {
    static PENDING_OPS: OnceLock<QuiesceCounter> = OnceLock::new();
    PENDING_OPS.get_or_init(QuiesceCounter::new)
}

pub(crate) fn pending_ops() -> i64 {
    global_pending_ops().load()
}

/// How long a quiesce wait blocks before giving up. An op that never
/// completes is a deadlock in user code (a body or disposer blocking
/// forever); waiting without a bound would hide it behind a hung host.
pub(crate) const QUIESCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Wait until no lifecycle op is pending anywhere in the process, giving
/// up after `timeout`. Returns `false` on timeout; reporting that is left
/// to the per-runtime caller.
pub(crate) fn wait_until_quiescent(timeout: std::time::Duration) -> bool {
    global_pending_ops().wait(timeout)
}

/// RAII accounting token for one pending lifecycle operation, tracked in
/// both the process-global counter and (when attached) its runtime counter.
pub(crate) struct PendingOp {
    core: Option<Weak<Core>>,
}

impl PendingOp {
    pub(crate) fn new(core: Option<&Arc<Core>>) -> Self {
        global_pending_ops().inc();
        if let Some(core) = core {
            core.pending_ops.inc();
        }
        Self {
            core: core.map(Arc::downgrade),
        }
    }
}

impl Drop for PendingOp {
    fn drop(&mut self) {
        if let Some(core) = self.core.as_ref().and_then(Weak::upgrade) {
            core.pending_ops.dec();
        }
        global_pending_ops().dec();
    }
}

#[derive(Clone)]
pub(crate) enum InterceptValue {
    Json(Value),
    Typed(Arc<dyn Any + Send + Sync>),
}

type InterceptStacks = HashMap<Arc<str>, Vec<(u64, InterceptValue)>>;
type InterceptSnap = HashMap<Arc<str>, InterceptValue>;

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
    fn push(&self, name: Arc<str>, id: u64, value: InterceptValue) {
        let mut stacks = self.stacks.lock().unwrap();
        stacks
            .entry(name.clone())
            .or_default()
            .push((id, value.clone()));
        let mut next = (**self.snap.load()).clone();
        next.insert(name, value);
        self.snap.store(Arc::new(next));
        self.entry_count.fetch_add(1, Ordering::AcqRel);
    }

    fn remove(&self, name: &str, id: u64) -> bool {
        let mut stacks = self.stacks.lock().unwrap();
        let Some(stack) = stacks.get_mut(name) else {
            return false;
        };
        let before = stack.len();
        stack.retain(|(entry_id, _)| *entry_id != id);
        if stack.len() == before {
            return false;
        }
        let mut next = (**self.snap.load()).clone();
        if let Some((_, top)) = stack.last() {
            next.insert(Arc::from(name), top.clone());
        } else {
            next.remove(name);
            stacks.remove(name);
        }
        self.snap.store(Arc::new(next));
        self.entry_count.fetch_sub(1, Ordering::AcqRel);
        true
    }

    fn get_top(&self, name: &str) -> Option<InterceptValue> {
        self.snap.load().get(name).cloned()
    }
}

const BIT_STATE_MASK: u32 = 0b11;
const BIT_READY: u32 = 1 << 2;
const BIT_LIVE: u32 = 1 << 3;
const BIT_DISPOSE_REQUESTED: u32 = 1 << 4;
const BIT_HAS_PROVISIONS: u32 = 1 << 5;
const BIT_HAS_COMMITTED: u32 = 1 << 6;

fn pack_state_bits(inner: &FiberInner) -> u32 {
    let state = match inner.state {
        FiberState::Pending => 0,
        FiberState::Active => 1,
        FiberState::Failed => 2,
        FiberState::Disposed => 3,
    };
    let mut bits = state;
    if inner.is_ready() {
        bits |= BIT_READY;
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
        1 => FiberState::Active,
        2 => FiberState::Failed,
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
    #[allow(dead_code)] // parent link used by future scope introspection
    pub parent: Option<Weak<Fiber>>,
    pub runtime: RwLock<Option<Arc<crate::registry::Runtime>>>,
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
    /// Wakes `settle` waiters when a lifecycle phase ends or disposal
    /// completes.
    settle_signal: Condvar,
    /// The isolation group map this fiber was installed under.
    pub(crate) isolate: IsolateMap,
    /// Lazily-allocated intercept table for JSON and typed service overrides.
    intercepts: OnceLock<InterceptTable>,
    has_intercepts: AtomicBool,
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

/// Marks a synchronous update/restart as in flight for its whole scope;
/// clearing the mark wakes `settle` waiters.
struct UpdateGuard<'a> {
    fiber: &'a Fiber,
}

impl Drop for UpdateGuard<'_> {
    fn drop(&mut self) {
        {
            let mut inner = self.fiber.lock_inner();
            inner.updating = inner.updating.saturating_sub(1);
        }
        self.fiber.settle_signal.notify_all();
    }
}

/// Clears the post-body `finishing` phase even if publishing the outcome
/// unwinds, so `settle` can never wait on a phase nobody owns anymore.
struct FinishGuard<'a> {
    fiber: &'a Fiber,
    armed: bool,
}

impl<'a> FinishGuard<'a> {
    fn new(fiber: &'a Fiber) -> Self {
        Self { fiber, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for FinishGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        {
            let mut inner = self.fiber.lock_inner();
            inner.finishing = false;
        }
        self.fiber.settle_signal.notify_all();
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
    static ACTIVE_FIBER_LIFECYCLES: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

/// Marks component lifecycle code of one fiber as active on this thread so a
/// synchronous provider wait never blocks on the fiber it is called from.
pub(crate) struct FiberActivityGuard;

impl FiberActivityGuard {
    pub(crate) fn enter(fiber_id: u64) -> Self {
        ACTIVE_FIBER_LIFECYCLES.with(|stack| stack.borrow_mut().push(fiber_id));
        Self
    }
}

impl Drop for FiberActivityGuard {
    fn drop(&mut self) {
        ACTIVE_FIBER_LIFECYCLES.with(|stack| {
            stack.borrow_mut().pop();
        });
    }
}

pub(crate) fn active_fiber_lifecycles() -> Vec<u64> {
    ACTIVE_FIBER_LIFECYCLES.with(|stack| stack.borrow().clone())
}

/// Whether this thread is currently inside a lifecycle op. A `quiesce`
/// called from within an op (cascading dispose inside a disposer) would
/// wait for itself — callers skip it in that case; the outer op's
/// completion is what makes the cascade observable.
pub(crate) fn executing_op_on_this_thread() -> bool {
    EXECUTING_OPS.with(|c| c.get() > 0)
}

fn op_epoch(op: &Op) -> &Option<Vec<u64>> {
    match op {
        Op::Reload { epoch } => epoch,
        Op::Unload { epoch, .. } => epoch,
    }
}

pub(crate) enum Op {
    Reload {
        /// The epoch this op was scheduled against; dropped as stale when
        /// the fiber's epoch has moved on by the time the op runs.
        epoch: Option<Vec<u64>>,
    },
    Unload {
        keep_alive: bool,
        /// See `Reload::epoch`.
        epoch: Option<Vec<u64>>,
    },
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
        epoch: if matches!(state, FiberState::Active) {
            Some(Vec::new())
        } else {
            None
        },
        error: None,
        component,
        deps: DependencyState::new(inject, fiber_id),
        provides,
        provisions: Vec::new(),
        batches: Vec::new(),
        disposal: None,
        provided: Vec::new(),
        works: Vec::new(),
        signal: matches!(state, FiberState::Active).then(CancellationToken::new),
        loading: false,
        finishing: false,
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

fn resolve_component_config(
    component: &Arc<dyn Component>,
    raw: &Value,
) -> Result<(Value, Option<Arc<dyn Any + Send + Sync>>), String> {
    component.resolve_config(raw)
}

/// Live `Fiber` allocations: residue tests assert this returns to its
/// baseline after a lifecycle. The steady-state cost is one relaxed
/// atomic increment and one decrement per fiber.
pub(crate) static LIVE_FIBERS: AtomicUsize = AtomicUsize::new(0);

impl Drop for Fiber {
    fn drop(&mut self) {
        self.committed.store(None);
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            let inner = self.inner.get_mut().unwrap();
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
    }
}

impl Fiber {
    pub(crate) fn new_root() -> Arc<Fiber> {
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
            parent: None,
            runtime: RwLock::new(None),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(inner),
            state_bits: AtomicU32::new(bits),
            committed: ArcSwapOption::from(None),
            schedule: Mutex::new(ScheduleState::default()),
            scheduling: AtomicBool::new(false),
            lifecycle: LifecycleGate::new(),
            settle_signal: Condvar::new(),
            isolate: IsolateMap::default(),
            intercepts: OnceLock::new(),
            has_intercepts: AtomicBool::new(false),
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
    ) -> Arc<Fiber> {
        let inject = component.inject();
        let provides = component.provides();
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
            parent: Some(parent),
            runtime: RwLock::new(None),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(inner),
            state_bits: AtomicU32::new(bits),
            committed: ArcSwapOption::from(None),
            schedule: Mutex::new(ScheduleState::default()),
            scheduling: AtomicBool::new(false),
            lifecycle: LifecycleGate::new(),
            settle_signal: Condvar::new(),
            isolate,
            intercepts: OnceLock::new(),
            has_intercepts: AtomicBool::new(false),
            events: OnceLock::new(),
            batches_dirty: AtomicBool::new(false),
        });
        let _ = fiber.core.set(Arc::downgrade(core));
        fiber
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
        name: Arc<str>,
        id: u64,
        value: InterceptValue,
    ) {
        let table = self.intercepts.get_or_init(InterceptTable::default);
        table.push(name, id, value);
        self.has_intercepts.store(true, Ordering::Release);
        core.active_intercept_entries.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn remove_intercept(&self, core: Option<&Core>, name: &str, id: u64) {
        let Some(table) = self.intercepts.get() else {
            return;
        };
        if table.remove(name, id) {
            if table.entry_count.load(Ordering::Acquire) == 0 {
                self.has_intercepts.store(false, Ordering::Release);
            }
            if let Some(core) = core {
                core.active_intercept_entries.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    pub(crate) fn get_intercept(&self, name: &str) -> Option<InterceptValue> {
        if !self.has_intercepts.load(Ordering::Acquire) {
            return None;
        }
        self.intercepts.get()?.get_top(name)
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
        }
    }

    pub(crate) fn strong(&self) -> Arc<Fiber> {
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .expect("fiber Arc alive while operating on it")
    }

    pub(crate) fn runtime(&self) -> Option<Arc<crate::registry::Runtime>> {
        self.runtime.read().unwrap().clone()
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
        self.inner.lock().unwrap().snapshot()
    }

    /// Wait until this fiber's in-flight load, unload or disposal finishes,
    /// or `timeout` elapses, then return its snapshot. A pending fiber is
    /// already settled. Called from this fiber's own lifecycle thread, it
    /// returns the current snapshot instead of waiting for itself.
    pub(crate) fn settle(&self, timeout: Duration) -> FiberSnapshot {
        if self.lifecycle.owner_is_current() || crate::work::in_completion_callback_of(self.id) {
            return self.snapshot();
        }
        let started = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        loop {
            if inner.is_settled() {
                return inner.snapshot();
            }
            let elapsed = started.elapsed();
            if elapsed >= timeout {
                return inner.snapshot();
            }
            // Chunk very large timeouts so platform wait primitives never
            // receive a duration they cannot represent.
            let remaining = timeout
                .saturating_sub(elapsed)
                .min(Duration::from_secs(3600));
            let (guard, _) = self.settle_signal.wait_timeout(inner, remaining).unwrap();
            inner = guard;
        }
    }

    /// Wait until this fiber's visible state equals `target`, or `timeout`
    /// elapses.
    pub(crate) fn wait_for(&self, target: FiberState, timeout: Duration) -> bool {
        let started = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        loop {
            if inner.state == target {
                return true;
            }
            let elapsed = started.elapsed();
            if elapsed >= timeout {
                return false;
            }
            let remaining = timeout
                .saturating_sub(elapsed)
                .min(Duration::from_secs(3600));
            let (guard, _) = self.settle_signal.wait_timeout(inner, remaining).unwrap();
            inner = guard;
        }
    }

    /// Mark an in-flight synchronous update/restart until the guard drops.
    fn begin_update(&self) -> UpdateGuard<'_> {
        self.lock_inner().updating += 1;
        UpdateGuard { fiber: self }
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
            self.settle_signal.notify_all();
        }
    }

    /// Record a service provision. Pending-body provisions are announced once
    /// the fiber activates; active provisions notify immediately from
    /// `provide` itself.
    pub(crate) fn note_provided(&self, name: &str, label: IsolateLabel, impl_: Arc<ServiceImpl>) {
        let mut inner = self.lock_inner();
        inner
            .provisions
            .retain(|existing| !Arc::ptr_eq(existing, &impl_));
        inner.provisions.push(impl_);
        if inner.state == FiberState::Pending {
            inner.provided.push((name.to_owned(), label));
        }
    }

    /// Drop one provision record when its provide effect is disposed.
    pub(crate) fn note_withdrawn(&self, impl_: &Arc<ServiceImpl>) {
        let mut inner = self.lock_inner();
        inner
            .provisions
            .retain(|existing| !Arc::ptr_eq(existing, impl_));
        inner
            .provided
            .retain(|(name, label)| name != &impl_.name || *label != impl_.label);
    }

    /// Resolve a service from this fiber's own views: its live provisions
    /// first (so a provider keeps reading itself after withdrawal), then the
    /// required bindings committed by its execution.
    pub(crate) fn resolve_own_impl(
        &self,
        name: &str,
        label: IsolateLabel,
    ) -> Option<Arc<ServiceImpl>> {
        if self.has_provisions() {
            let inner = self.inner.lock().unwrap();
            if let Some(impl_) = inner
                .provisions
                .iter()
                .rev()
                .find(|impl_| impl_.name == name && impl_.label == label)
            {
                return Some(impl_.clone());
            }
        }
        self.resolve_committed_impl(name, label)
    }

    /// Resolve a required binding inherited from an ancestor execution. Only
    /// the ancestor's committed view is inherited; its own provisions are not
    /// visible to children until the ancestor is ready through the store.
    pub(crate) fn resolve_committed_impl(
        &self,
        name: &str,
        label: IsolateLabel,
    ) -> Option<Arc<ServiceImpl>> {
        let committed = self.committed.load();
        let map = committed.as_ref()?;
        let impl_ = map.get(name)?;
        (impl_.label == label).then(|| impl_.clone())
    }

    pub(crate) fn refresh_ops(&self) -> Vec<(Arc<Fiber>, Op)> {
        self.refresh()
    }

    pub(crate) fn summary(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        json!({ "id": self.id, "name": self.name, "state": inner.state.as_str() })
    }

    /// Append an effect batch to this fiber's effect list. If the fiber is
    /// going away, the effect is reverted immediately.
    pub(crate) fn mark_batches_dirty(&self) {
        self.batches_dirty.store(true, Ordering::Release);
    }

    pub(crate) fn push_effect_batch(&self, handle: EffectHandle) {
        let revert_now = {
            let mut inner = self.lock_inner();
            if inner.disposed || inner.unloading {
                true
            } else {
                if self.batches_dirty.swap(false, Ordering::AcqRel) {
                    inner.batches.retain(|batched| !batched.is_finished());
                }
                inner.batches.push(handle.clone());
                false
            }
        };
        if revert_now {
            handle.dispose();
        }
    }

    pub(crate) fn prune_finished_batches(&self) {
        if !self.batches_dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        let mut inner = self.lock_inner();
        inner.batches.retain(|batched| !batched.is_finished());
    }

    /// All declared inject names (required and optional), in order.
    /// Cached at install time and re-cached by `replace_component` or
    /// `set_inject`; `Component::inject` is never re-queried outside those
    /// points.
    pub(crate) fn inject_names(&self) -> Vec<(String, bool)> {
        self.inner
            .lock()
            .unwrap()
            .deps
            .inject
            .iter()
            .map(|(name, required)| (name.to_owned(), required))
            .collect()
    }

    /// Service names declared via `Component::provides`, in order. Read by
    /// dependency-cycle diagnostics.
    pub(crate) fn declared_provides(&self) -> Vec<String> {
        self.inner.lock().unwrap().provides.clone()
    }

    fn resolve_staged_impl(&self, core: &Arc<Core>, name: &str) -> Option<Arc<ServiceImpl>> {
        let label = self.isolate.label(name);
        let impl_ = core.store_impl(name, label)?;
        let owner = impl_.owner.upgrade()?;
        (owner.id == self.id || owner.is_ready()).then_some(impl_)
    }

    /// Re-resolve declared service names into the staged view. Availability is
    /// snapshotted without holding the fiber lock, then applied under it. A
    /// name is only staged while it is still declared, so removed declarations
    /// leave no residue. Returns whether the staged view changed.
    pub(crate) fn stage_services(&self, core: &Arc<Core>, names: &[String]) -> bool {
        let declared = {
            let inner = self.inner.lock().unwrap();
            if inner.disposed {
                return false;
            }
            inner.deps.inject_names()
        };
        let mut fresh = Vec::new();
        for name in names {
            if fresh.iter().any(|(seen, _)| seen == name) {
                continue;
            }
            if !declared.iter().any(|seen| seen == name) {
                continue;
            }
            let impl_ = self.resolve_staged_impl(core, name);
            fresh.push((name.clone(), impl_));
        }
        let mut deferred: Vec<Arc<ServiceImpl>> = Vec::new();
        let changed = {
            let mut inner = self.lock_inner();
            if inner.disposed {
                false
            } else {
                let mut changed = false;
                for (name, impl_) in fresh {
                    if !inner.deps.declares(&name) {
                        continue;
                    }
                    let (did_change, old) = inner.deps.stage(&name, impl_);
                    if did_change {
                        changed = true;
                    }
                    deferred.extend(old);
                }
                changed
            }
        };
        drop(deferred);
        changed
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
        clear_error: bool,
    ) -> bool {
        let mut inner = self.lock_inner();
        if inner.is_disposing() || inner.config_revision != revision {
            return false;
        }
        inner.resolved_config = Some(resolved);
        inner.parsed_config = parsed;
        inner.config_error = None;
        if clear_error {
            inner.error = None;
        }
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
            self.unload(core, true);
        }
        let mut deferred = Vec::new();
        let old_state = {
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
            deferred.push(std::mem::take(&mut inner.deps.staged));
            let old = inner.state;
            if old == FiberState::Failed {
                None
            } else {
                inner.state = FiberState::Failed;
                Some(old)
            }
        };
        drop(deferred);
        if let Some(old) = old_state {
            self.settle_signal.notify_all();
            events::emit_status(core, self, old);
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

    fn replace_inject_index(&self, core: &Arc<Core>, old_names: &[String], new_names: &[String]) {
        if old_names == new_names {
            return;
        }
        let mut registry = core.registry.lock().unwrap();
        registry.replace_injects(&self.strong(), old_names, new_names);
    }

    /// Replace this fiber's declared dependencies. Active executions keep
    /// running when every required name in the new declaration still resolves
    /// to the implementation the execution already holds; removed names drop
    /// out of the committed view without a reload. Otherwise the old execution
    /// unloads first and a new one commits once all required services are
    /// available. A failed fiber stays failed; a disposed fiber is rejected.
    pub(crate) fn set_inject(&self, core: &Arc<Core>, inject: Inject) -> Result<(), CordisError> {
        let _lifecycle = self.lifecycle.enter();
        let mut deferred_staged = Vec::new();
        let (old_names, new_names) = {
            let mut inner = self.lock_inner();
            if inner.disposed {
                return Err(CordisError::InactiveContext {
                    action: "set inject on a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            let old_names = inner.deps.inject_names();
            inner.deps.inject = inject;
            deferred_staged.push(std::mem::take(&mut inner.deps.staged));
            let new_names = inner.deps.inject_names();
            (old_names, new_names)
        };
        drop(deferred_staged);
        self.replace_inject_index(core, &old_names, &new_names);
        let _ = self.stage_services(core, &new_names);
        let deferred = {
            let inner = self.inner.lock().unwrap();
            inner.loading || inner.unloading
        };
        if !deferred {
            let ops = self.refresh();
            drive_ops(ops);
        }
        Ok(())
    }

    /// Recompute the lifecycle target from the staged/committed views. Returns
    /// ops to drive when a transition is due.
    fn refresh(&self) -> Vec<(Arc<Fiber>, Op)> {
        let mut deferred: Vec<CommittedMap> = Vec::new();
        let mut inner = self.lock_inner();
        if inner.is_dispose_requested()
            || inner.error.is_some()
            || inner.config_error.is_some()
            || inner.resolved_config.is_none()
            || inner.loading
        {
            return Vec::new();
        }
        if inner.unloading {
            let new_epoch = inner.deps.staged_epoch();
            if new_epoch == inner.epoch {
                return Vec::new();
            }
            let old_epoch = inner.epoch.clone();
            inner.epoch = new_epoch.clone();
            lifecycle_trace::trace(
                &format!("refresh(unloading) {old_epoch:?} -> {new_epoch:?}"),
                self,
            );
            if let Some(epoch) = new_epoch {
                if self.scheduling.load(Ordering::Acquire) {
                    return vec![(self.strong(), Op::Reload { epoch: Some(epoch) })];
                }
            }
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
                let old_epoch = inner.epoch.clone();
                let new_epoch = inner.deps.committed_epoch();
                if new_epoch != old_epoch {
                    inner.epoch = new_epoch.clone();
                    lifecycle_trace::trace(
                        &format!("refresh(keep) {old_epoch:?} -> {new_epoch:?}"),
                        self,
                    );
                }
                return Vec::new();
            }
            let old_epoch = inner.epoch.clone();
            if old_epoch.is_some() {
                inner.epoch = None;
                lifecycle_trace::trace(&format!("refresh(unload) {old_epoch:?} -> None"), self);
                return vec![(
                    self.strong(),
                    Op::Unload {
                        keep_alive: true,
                        epoch: None,
                    },
                )];
            }
            return Vec::new();
        }
        let old_epoch = inner.epoch.clone();
        let new_epoch = inner.deps.staged_epoch();
        if new_epoch == old_epoch {
            return Vec::new();
        }
        inner.epoch = new_epoch.clone();
        lifecycle_trace::trace(
            &format!("refresh {old_epoch:?} -> {new_epoch:?} changed=true"),
            self,
        );
        match new_epoch {
            Some(epoch) => vec![(self.strong(), Op::Reload { epoch: Some(epoch) })],
            None => Vec::new(),
        }
    }

    /// The install-time effect body: announce, stage deps, and activate
    /// when possible. The fiber must already be registered in its runtime.
    pub(crate) fn run_install_effect(&self, core: &Arc<Core>) {
        events::emit_fiber(core, self);
        // Config validation belongs to the fiber lifecycle, not to an
        // activation attempt: an invalid config fails even while required
        // dependencies are still missing.
        let (revision, component, raw) = {
            let inner = self.inner.lock().unwrap();
            (
                inner.config_revision,
                inner.component.clone(),
                inner.config.clone(),
            )
        };
        if let Some(component) = component {
            match resolve_component_config(&component, &raw) {
                Ok((resolved, parsed)) => {
                    if !self.record_config_valid(revision, resolved, parsed, true) {
                        return;
                    }
                }
                Err(message) => {
                    self.reject_config(core, revision, &message);
                    return;
                }
            }
        }
        let names: Vec<String> = self
            .inject_names()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        let _ = self.stage_services(core, &names);
        let ops = self.refresh();
        drive_ops(ops);
        // Synchronous install contract: `ctx.component()` must not return
        // while this fiber's initial (or externally triggered) transition
        // is still in flight on another thread. Skipped when this install
        // runs inside another fiber's op (cascading install in a component
        // body) — waiting there would wait for our own outer op.
        if !executing_op_on_this_thread() {
            core.quiesce();
        }
        // A fresh install can complete a declared-provides cycle (nothing
        // was provided or withdrawn, so no notify fires).
        crate::diagnose::report_cycles(core);
    }

    fn reload(&self, core: &Arc<Core>) {
        self.revalidate(core);
        let (component, config, parsed) = {
            let mut inner = self.lock_inner();
            if inner.is_disposing()
                || inner.error.is_some()
                || inner.config_error.is_some()
                || inner.epoch.is_none()
                || inner.deps.committed.is_some()
            {
                return;
            }
            let Some(config) = inner.resolved_config.clone() else {
                return;
            };
            inner.provided.clear();
            (inner.component.clone(), config, inner.parsed_config.clone())
        };
        let Some(component) = component else { return };
        lifecycle_trace::trace("reload-enter", self);
        {
            let mut inner = self.lock_inner();
            if inner.is_disposing()
                || inner.error.is_some()
                || inner.config_error.is_some()
                || inner.epoch.is_none()
                || inner.deps.committed.is_some()
            {
                return;
            }
            if !inner.deps.try_commit_inactive() {
                inner.epoch = None;
                return;
            }
            let token = CancellationToken::new();
            if let Some(previous) = inner.signal.replace(token) {
                previous.cancel();
            }
            inner.loading = true;
        }
        let _activity = FiberActivityGuard::enter(self.id);

        let ctx = self.ctx().clone();
        let (batch, result) = ScopeGuard::collect(&self.strong(), || {
            run_component_apply(&component, &ctx, &config, parsed.as_deref())
        });
        {
            let mut inner = self.lock_inner();
            inner.loading = false;
            if result.is_err() {
                // Failure rollback drains work next: cancel the execution
                // signal and reject concurrent lifecycle entries first.
                inner.unloading = true;
                if let Some(signal) = inner.signal.take() {
                    signal.cancel();
                }
            }
            inner.finishing = true;
        }
        let mut finish_guard = FinishGuard::new(self);

        match result {
            Ok(()) => {
                self.push_effect_batch(batch);
                // The declaration or availability may have changed while the
                // body ran. Keep this execution only if every required binding
                // it holds is still valid; otherwise unload it before it is
                // ever published as active.
                let names: Vec<String> = self
                    .inject_names()
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect();
                let _ = self.stage_services(core, &names);
                let mut deferred = Vec::new();
                let (old_state, activated, abandoning) = {
                    let mut inner = self.lock_inner();
                    inner.finishing = false;
                    if inner.is_disposing() {
                        inner.provided.clear();
                        (None, false, false)
                    } else {
                        let mut keep = false;
                        if inner.deps.committed.is_some() {
                            if let Ok(replaced) = inner.deps.try_commit_active() {
                                if let Some(replaced) = replaced {
                                    deferred.push(replaced);
                                }
                                inner.epoch = inner.deps.committed_epoch();
                                keep = true;
                            }
                        }
                        if keep {
                            let old = inner.state;
                            if old != FiberState::Active {
                                inner.state = FiberState::Active;
                                (Some(old), true, false)
                            } else {
                                (None, true, false)
                            }
                        } else {
                            (None, false, true)
                        }
                    }
                };
                drop(deferred);
                finish_guard.disarm();
                self.settle_signal.notify_all();
                if abandoning {
                    self.unload(core, true);
                    if !self.inner.lock().unwrap().is_dispose_requested() {
                        self.reconcile_after_unload(core);
                    }
                } else {
                    if let Some(old) = old_state {
                        events::emit_status(core, self, old);
                    }
                    // Activate dependents waiting on the services we provide.
                    if activated {
                        let provided: Vec<(String, IsolateLabel)> = {
                            let mut inner = self.lock_inner();
                            std::mem::take(&mut inner.provided)
                        };
                        if !provided.is_empty() {
                            crate::reflect::notify(core, &provided);
                        }
                    }
                    let ops = self.refresh();
                    drive_ops(ops);
                }
            }
            Err(err) => {
                // Roll back everything the failed body already recorded.
                // (v4 keeps partial effects until the next unload; we revert
                // eagerly so a Failed fiber has no live side effects.)
                // Work units the body started are drained first, so their
                // completion callbacks observe a live fiber and rollback
                // runs without concurrent component code.
                self.drain_works();
                // Effects registered on other threads while the body was
                // loading bypass the thread-local scope batch and land in
                // `inner.batches` / `inner.provisions`; withdraw and revert
                // them before the fiber is published as Failed.
                let (provisions, extra_batches) = {
                    let mut inner = self.lock_inner();
                    (inner.provisions.clone(), std::mem::take(&mut inner.batches))
                };
                let touched = crate::reflect::withdraw_provisions(core, &provisions);
                if !touched.is_empty() {
                    crate::reflect::notify(core, &touched);
                }
                let active_on_thread = active_fiber_lifecycles();
                for provision in &provisions {
                    provision.wait_for_dependents(&active_on_thread);
                }
                for extra in extra_batches.into_iter().rev() {
                    extra.dispose();
                }
                batch.dispose();
                crate::registry::report_error(
                    core,
                    &self.strong(),
                    format!("component failed: {err}"),
                );
                let mut deferred_provisions: Vec<Arc<ServiceImpl>> = Vec::new();
                let mut deferred = Vec::new();
                let old_state = {
                    let mut inner = self.lock_inner();
                    inner.finishing = false;
                    inner.epoch = None;
                    inner.unloading = false;
                    deferred_provisions.append(&mut inner.provisions);
                    inner.provided.clear();
                    let old = if inner.is_disposing() {
                        None
                    } else {
                        inner.error = Some(err);
                        let old = inner.state;
                        inner.state = FiberState::Failed;
                        (old != FiberState::Failed).then_some(old)
                    };
                    if let Some(replaced) = inner.deps.clear_execution() {
                        deferred.push(replaced);
                    }
                    old
                };
                drop(deferred_provisions);
                drop(deferred);
                finish_guard.disarm();
                self.settle_signal.notify_all();
                if let Some(old) = old_state {
                    events::emit_status(core, self, old);
                }
            }
        }

        self.finish_deferred_dispose(core);
    }

    /// Execute a disposal requested by the fiber's own disposer or update
    /// scope once the owning operation is no longer unwinding.
    fn finish_deferred_dispose(&self, core: &Arc<Core>) {
        let deferred = {
            let mut inner = self.lock_inner();
            if inner.deferred_dispose && !inner.disposed {
                inner.deferred_dispose = false;
                true
            } else {
                false
            }
        };
        if deferred {
            self.finalize_dispose(core);
        }
    }

    /// Whether no lifecycle op is queued or running on this fiber.
    pub(crate) fn schedule_debug_idle(&self) -> bool {
        let state = self.schedule.lock().unwrap();
        !state.busy && state.queue.is_empty()
    }

    /// Re-read dependencies and recompute the epoch, driving any
    /// follow-up transitions, so stale queued ops self-correct.
    fn revalidate(&self, core: &Arc<Core>) {
        let names: Vec<String> = self
            .inject_names()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        if self.stage_services(core, &names) {
            let ops = self.refresh_ops();
            drive_ops(ops);
        }
    }

    /// Re-stage all declared dependencies and advance after an execution was
    /// unloaded. Any queued reload then runs against the fresh view.
    fn reconcile_after_unload(&self, core: &Arc<Core>) {
        let names: Vec<String> = self
            .inject_names()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        let _ = self.stage_services(core, &names);
        let ops = self.refresh();
        drive_ops(ops);
    }

    fn unload(&self, core: &Arc<Core>, keep_alive: bool) {
        let batches = {
            let mut inner = self.lock_inner();
            if inner.unloading {
                return;
            }
            inner.unloading = true;
            if let Some(signal) = inner.signal.take() {
                signal.cancel();
            }
            std::mem::take(&mut inner.batches)
        };
        let _activity = FiberActivityGuard::enter(self.id);
        self.settle_signal.notify_all();
        self.finish_unload(core, keep_alive, batches);
        self.finish_deferred_dispose(core);
    }

    fn finish_unload(&self, core: &Arc<Core>, keep_alive: bool, batches: Vec<EffectHandle>) {
        let provisions = self.inner.lock().unwrap().provisions.clone();
        // Drain-before-rollback (I1, single scheduling domain): no component code may run
        // concurrently with the disposers below.
        self.drain_works();
        lifecycle_trace::trace("unload-enter", self);
        // Leave the ready set first: withdraw bindings from the store and let
        // every dependent unload while this fiber's own effects are still
        // alive. Dependents read the old implementations from their committed
        // views, and the provider's disposers run only after that cleanup.
        let touched = crate::reflect::withdraw_provisions(core, &provisions);
        if !touched.is_empty() {
            crate::reflect::notify(core, &touched);
        }
        // Wait until every execution that committed one of these provisions
        // has finished its cleanup, including consumers that have already
        // left the registry. Resources stay live until then.
        let active_on_thread = active_fiber_lifecycles();
        for provision in &provisions {
            provision.wait_for_dependents(&active_on_thread);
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
        let (old_state, new_state) = {
            let mut deferred_provisions: Vec<Arc<ServiceImpl>> = Vec::new();
            let mut deferred_views = Vec::new();
            let result = {
                let mut inner = self.lock_inner();
                inner.unloading = false;
                deferred_provisions.append(&mut inner.provisions);
                inner.provided.clear();
                if let Some(old) = inner.deps.clear_execution() {
                    deferred_views.push(old);
                }
                let new_state = if inner.disposed || !keep_alive {
                    FiberState::Disposed
                } else {
                    FiberState::Pending
                };
                if new_state == FiberState::Disposed || inner.disposed {
                    inner.epoch = None;
                }
                let keep_staged_for_recheck = new_state == FiberState::Pending;
                if !keep_staged_for_recheck {
                    deferred_views.push(std::mem::take(&mut inner.deps.staged));
                }
                inner.rechecking = keep_staged_for_recheck;
                let old = inner.state;
                inner.state = new_state;
                (old, new_state)
            };
            drop(deferred_provisions);
            drop(deferred_views);
            result
        };
        self.settle_signal.notify_all();
        if old_state != new_state {
            events::emit_status(core, self, old_state);
        }
    }

    /// Dispose: deregister, announce, revert all effects. Service
    /// withdrawal happens inside the provide-disposers, cascading to
    /// dependent fibers before we finish.
    pub(crate) fn dispose(self: &Arc<Fiber>, core: &Arc<Core>) -> bool {
        let owns_gate = self.lifecycle.owner_is_current();
        let own_callback = crate::work::in_completion_callback_of(self.id);
        let in_fiber_lifecycle = !active_fiber_lifecycles().is_empty();
        let mut early_return = false;
        let deferred = {
            let mut inner = self.lock_inner();
            if inner.disposed || inner.deferred_dispose {
                if owns_gate || own_callback || in_fiber_lifecycle {
                    return false;
                }
                false
            } else if inner.loading || inner.unloading {
                inner.dispose_requested = true;
                if owns_gate || own_callback {
                    // The body, an unload, or this fiber's completion
                    // callback is running: let the owning operation perform
                    // the teardown after it finishes. A second dispose in
                    // the same round is a no-op.
                    inner.deferred_dispose = true;
                    true
                } else if in_fiber_lifecycle {
                    // Waiting for a provider that is itself waiting for this
                    // cleanup stack would deadlock across threads. Record the
                    // request and let the running lifecycle finish it.
                    inner.deferred_dispose = true;
                    early_return = true;
                    false
                } else {
                    // An external caller still waits for the lifecycle gate.
                    false
                }
            } else if inner.dispose_requested && in_fiber_lifecycle {
                return false;
            } else {
                inner.dispose_requested = true;
                false
            }
        };
        self.settle_signal.notify_all();
        if early_return {
            return false;
        }
        if deferred {
            return true;
        }
        let _lifecycle = self.lifecycle.enter();
        self.finalize_dispose(core)
    }

    fn finalize_dispose(&self, core: &Arc<Core>) -> bool {
        let (disposal, old_state, batches) = {
            let mut inner = self.lock_inner();
            if inner.disposed || inner.unloading {
                return false;
            }
            inner.disposed = true;
            inner.dispose_requested = true;
            inner.deferred_dispose = false;
            // Mark the teardown as in flight before publishing DISPOSED so
            // `settle` cannot mistake the pre-disposer window for stability.
            inner.unloading = true;
            if let Some(signal) = inner.signal.take() {
                signal.cancel();
            }
            inner.error = None;
            inner.config_error = None;
            let old = inner.state;
            inner.state = FiberState::Disposed;
            (
                inner.disposal.take(),
                old,
                std::mem::take(&mut inner.batches),
            )
        };
        let _activity = FiberActivityGuard::enter(self.id);
        self.settle_signal.notify_all();
        // The disposition is decided, so `state()` reads Disposed from the
        // same critical section that sets the flag — cordis nulls the
        // fiber's uid before running its disposal effect. A direct dispose
        // is not op-accounted (no quiesce waits for it), so the previous
        // late state change left a window where a disposed fiber still
        // read Active with its dependencies already absent.
        if old_state != FiberState::Disposed {
            events::emit_status(core, self, old_state);
        }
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
        self.finish_unload(core, false, batches);
        true
    }

    /// Force stop + start with the current config (v4 `fiber.restart`).
    /// The epoch is forced through an inactive round-trip so the body
    /// re-runs even when the dependency set did not change. Validation is
    /// cached per config/component revision, so restarts reuse it.
    pub(crate) fn restart(&self, core: &Arc<Core>) -> Result<(), CordisError> {
        let _lifecycle = self.lifecycle.enter();
        {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "restart a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
        }
        let _update = self.begin_update();
        enum RestartAction {
            Blocked,
            Unload,
            LeavePending(Option<FiberState>),
        }
        let action = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "restart a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            inner.error = None;
            inner.epoch = None;
            if inner.config_error.is_some() || inner.resolved_config.is_none() {
                RestartAction::Blocked
            } else if inner.state == FiberState::Active || !inner.batches.is_empty() {
                RestartAction::Unload
            } else {
                let old = (inner.state == FiberState::Failed).then_some(inner.state);
                if old.is_some() {
                    inner.state = FiberState::Pending;
                }
                RestartAction::LeavePending(old)
            }
        };
        match action {
            RestartAction::Blocked => return self.check_failed(),
            RestartAction::Unload => self.unload(core, true),
            RestartAction::LeavePending(old) => {
                if let Some(old) = old {
                    self.settle_signal.notify_all();
                    events::emit_status(core, self, old);
                }
            }
        }
        if self.inner.lock().unwrap().is_disposing() {
            return Err(CordisError::InactiveContext {
                action: "restart a fiber",
                fiber: Some(self.name.clone()),
            });
        }
        let names: Vec<String> = self
            .inject_names()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        let _ = self.stage_services(core, &names);
        let ops = self.refresh();
        drive_ops(ops);
        self.clear_rechecking();
        self.check_failed()
    }

    /// Report a failed accepted update chain and unwind the execution so
    /// its services and effects do not outlive the failure.
    fn fail_update_execution(
        &self,
        core: &Arc<Core>,
        error: CordisError,
        accepted_revision: u64,
    ) -> CordisError {
        let message = match &error {
            CordisError::ComponentError(err) => err.to_string(),
            other => other.to_string(),
        };
        let needs_unload = {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                };
            }
            inner.state == FiberState::Active || !inner.batches.is_empty()
        };
        if needs_unload {
            self.unload(core, true);
        }
        let mut deferred = Vec::new();
        let old_state = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                };
            }
            // A status callback from the unload above may have accepted a
            // newer update or restarted this fiber; never overwrite it.
            if inner.config_revision != accepted_revision || inner.state == FiberState::Active {
                drop(inner);
                self.clear_rechecking();
                return update_superseded_error();
            }
            inner.error = Some(ComponentError::new(message));
            inner.epoch = None;
            deferred.push(std::mem::take(&mut inner.deps.staged));
            let old = inner.state;
            if old == FiberState::Failed {
                None
            } else {
                inner.state = FiberState::Failed;
                Some(old)
            }
        };
        drop(deferred);
        if let Some(old) = old_state {
            self.settle_signal.notify_all();
            events::emit_status(core, self, old);
        }
        self.clear_rechecking();
        error
    }

    /// Apply a config update through the global preprocessing chain,
    /// schema validation, and the active execution's own update chain.
    /// Serialized with every other lifecycle operation on this fiber.
    pub(crate) fn update_config(&self, config: Value) -> Result<(), CordisError> {
        let ctx = self.ctx();
        let _pending = PendingOp::new(Some(&ctx.core));
        EXECUTING_OPS.with(|c| c.set(c.get() + 1));
        let _exec_guard = ExecOpGuard;
        let _lifecycle = self.lifecycle.enter();
        {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
        }
        let _update = self.begin_update();
        let revision = {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            inner.config_revision
        };
        // Rust's `internal/update` chain is the global pre-validation
        // transformation, not the per-fiber accepted-update notification.
        let config = events::waterfall(
            &ctx.core,
            &ctx,
            events::INTERNAL_UPDATE,
            config,
            Box::new(std::convert::identity),
        )?;
        {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            if inner.config_revision != revision {
                return Err(update_superseded_error());
            }
        }
        let component = self.inner.lock().unwrap().component.clone();
        let (resolved, parsed) = match component {
            Some(component) => resolve_component_config(&component, &config)
                .map_err(|message| CordisError::ComponentError(ComponentError(message.into())))?,
            None => (config.clone(), None),
        };
        let active = {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            if inner.config_revision != revision {
                return Err(update_superseded_error());
            }
            inner.state == FiberState::Active
        };
        // Commit only after validation succeeds; a rejected update leaves
        // the previous raw/resolved config, failure and state untouched.
        // Epoch, service state and the execution signal stay untouched so a
        // short-circuiting local handler preserves them.
        let accepted_revision = {
            let mut inner = self.lock_inner();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            if inner.config_revision != revision {
                return Err(update_superseded_error());
            }
            inner.config = config;
            inner.resolved_config = Some(resolved.clone());
            inner.parsed_config = parsed;
            inner.config_error = None;
            inner.error = None;
            inner.config_revision = inner.config_revision.wrapping_add(1);
            inner.config_revision
        };
        if !active {
            return self.restart(&ctx.core);
        }
        let chain_result = events::accepted_update(&ctx, resolved);
        {
            let inner = self.inner.lock().unwrap();
            if inner.is_disposing() {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            if inner.config_revision != accepted_revision || inner.state != FiberState::Active {
                return Err(update_superseded_error());
            }
        }
        match chain_result {
            Ok(true) => self.restart(&ctx.core),
            Ok(false) => Ok(()),
            Err(error) => Err(self.fail_update_execution(&ctx.core, error, accepted_revision)),
        }
    }

    /// Swap the component in place (upstream `registry.replace` /
    /// `fiber._replace`): the fiber keeps its identity — id, parent,
    /// config — and the new body re-runs through the normal
    /// unload/reload cascade, so dependents observe the service change.
    /// A previous failure is cleared, letting `replace` recover a
    /// `Failed` fiber. The runtime registration must already point at
    /// the new component's runtime (`registry::move_fiber`).
    pub(crate) fn replace_component(
        self: &Arc<Fiber>,
        core: &Arc<Core>,
        new: Arc<dyn Component>,
    ) -> Result<(), CordisError> {
        let _lifecycle = self.lifecycle.enter();
        let _activity = FiberActivityGuard::enter(self.id);
        let before_runtime = self.runtime();
        let (before_component, before_revision) = {
            let inner = self.inner.lock().unwrap();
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
            if !unchanged || inner.config_revision != before_revision {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: fiber changed during component callbacks",
                )));
            }
        }
        // Move the runtime registration only after the fiber accepts the
        // replacement, so rejected reentrant replacements leave the registry
        // untouched.
        crate::registry::move_fiber(core, self, new_key, new_name);
        // Component metadata callbacks run outside every lock; a callback may
        // dispose or replace this fiber, which the recheck below detects.
        let new_inject = new.inject();
        let new_provides = new.provides();
        let mut deferred_staged = Vec::new();
        let (old_names, new_names, old_component) = {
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
            if !unchanged {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: fiber changed during component callbacks",
                )));
            }
            if inner.config_revision != before_revision {
                drop(inner);
                if let Some(runtime) = &before_runtime {
                    crate::registry::move_fiber(core, self, runtime.key, runtime.name.clone());
                }
                return Err(CordisError::ComponentError(ComponentError::new(
                    "replace_component: fiber changed during component callbacks",
                )));
            }
            let old_names = inner.deps.inject_names();
            let old_component = inner.component.replace(new.clone());
            inner.deps.inject = new_inject;
            deferred_staged.push(std::mem::take(&mut inner.deps.staged));
            inner.provides = new_provides;
            inner.error = None;
            inner.config_error = None;
            inner.resolved_config = None;
            inner.parsed_config = None;
            inner.epoch = None;
            inner.config_revision = inner.config_revision.wrapping_add(1);
            let new_names = inner.deps.inject_names();
            (old_names, new_names, old_component)
        };
        drop(deferred_staged);
        drop(before_component);
        // Index the new declaration against the names that were actually
        // tracked before the swap; otherwise the old names leak in the index.
        self.replace_inject_index(core, &old_names, &new_names);
        let _ = self.stage_services(core, &new_names);
        drop(old_component);
        events::emit_replace(core, self);
        if self.lifecycle_blocked() {
            return Err(CordisError::InactiveContext {
                action: "replace a disposed fiber",
                fiber: Some(self.name.clone()),
            });
        }
        let (revision, component, raw) = {
            let inner = self.inner.lock().unwrap();
            (
                inner.config_revision,
                inner.component.clone(),
                inner.config.clone(),
            )
        };
        let Some(component) = component else {
            return self.check_failed();
        };
        // Revalidate the retained raw config against the replacement's
        // schema; resolved defaults from the old schema are never reused.
        match resolve_component_config(&component, &raw) {
            Ok((resolved, parsed)) => {
                if !self.record_config_valid(revision, resolved, parsed, true) {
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
            Err(message) => {
                if !self.reject_config(core, revision, &message) && self.lifecycle_blocked() {
                    return Err(CordisError::InactiveContext {
                        action: "replace a disposed fiber",
                        fiber: Some(self.name.clone()),
                    });
                }
                self.check_failed()
            }
        }
    }

    pub(crate) fn check_failed(&self) -> Result<(), CordisError> {
        let inner = self.inner.lock().unwrap();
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
        let desc = match &op {
            Op::Reload { .. } => "Reload",
            Op::Unload { .. } => "Unload",
        };
        lifecycle_trace::trace(&format!("schedule({desc}) epoch={:?}", op_epoch(&op)), self);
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
        state.busy = true;
        self.scheduling.store(true, Ordering::Release);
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
        // Stale-op guard: a queued op was scheduled against an epoch
        // snapshot. If the fiber's epoch has moved on, the op's premise no
        // longer holds — executing it could re-activate an unloaded fiber
        // or unload a re-activated one. The current epoch's own transitions
        // are (or will be) scheduled separately.
        let stale = {
            let inner = self.inner.lock().unwrap();
            let current = &inner.epoch;
            match &op {
                Op::Reload { epoch } => epoch != current,
                Op::Unload { epoch, .. } => epoch.is_some() && epoch != current,
            }
        };
        if stale {
            lifecycle_trace::trace("run_op(STALE, dropped)", self);
            return;
        }
        let core = self.ctx().core.clone();
        match op {
            Op::Reload { .. } => self.reload(&core),
            Op::Unload { keep_alive, .. } => {
                self.unload(&core, keep_alive);
                if keep_alive && !self.inner.lock().unwrap().is_dispose_requested() {
                    self.reconcile_after_unload(&core);
                }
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

pub(crate) fn disposal_disposer(fiber: &Arc<Fiber>) -> crate::effect::Disposer {
    let core = Arc::downgrade(&fiber.ctx().core);
    let fiber = Arc::downgrade(fiber);
    Box::new(move || {
        // Panics inside disposer chains are caught by run_disposers; the
        // upgrade failing means the fiber was already torn down.
        let (Some(fiber), Some(core)) = (fiber.upgrade(), core.upgrade()) else {
            return;
        };
        let _ = fiber.dispose(&core);
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ComponentResult;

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
        ctx.core.registry.lock().unwrap().injectors_of(name).len()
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
            .component(
                |c: &Context, _: &Value| -> ComponentResult {
                    c.provide("svc", Arc::new(json!(1)))
                        .map_err(ComponentError::new)
                },
                json!(null),
            )
            .expect("provider");
        let consumer = ctx
            .inject(Inject::required(&["svc"]), |_c: &Context| Ok(()))
            .expect("consumer");
        assert_eq!(consumer.state(), FiberState::Active);
        assert_eq!(counters(&ctx), (1, 0, 0, 0, false));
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
