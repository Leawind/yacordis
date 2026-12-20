//! Fibers: the lifecycle of one installed component instance.
//!
//! Mirrors cordis v4's `Fiber`: a fiber owns the effects created by its
//! component body, tracks its required dependencies, and derives an epoch
//! (the list of dependency-owner fiber ids) that drives automatic
//! activation and deactivation. With a synchronous core the v4
//! LOADING/UNLOADING states collapse into direct transitions between
//! `Pending`, `Active`, `Failed` and `Disposed`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::thread::ThreadId;

use serde_json::{Value, json};

use crate::component::{Component, Inject};
use crate::context::{Context, Core};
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
    pub name: String,
    pub value: Mutex<Arc<dyn Any + Send + Sync>>,
    pub owner: Weak<Fiber>,
    pub owner_name: String,
    pub label: crate::context::IsolateLabel,
}

impl ServiceImpl {
    pub fn get_value(&self) -> Arc<dyn Any + Send + Sync> {
        self.value.lock().unwrap().clone()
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
    /// Validation rejection for `config` under the current component schema.
    pub config_error: Option<ComponentError>,
    /// Changes whenever `config` or the component is replaced, so a
    /// validation result can detect that it went stale before committing.
    pub config_revision: u64,
    /// Dependency signature: owner fiber ids of required deps in
    /// declaration order, or `None` when a required dep is missing.
    pub epoch: Option<Vec<u64>>,
    pub error: Option<ComponentError>,
    /// The component this fiber runs. Held under the inner lock so
    /// `replace_component` can swap it against concurrent `reload` reads.
    pub component: Option<Arc<dyn Component>>,
    /// Declared dependencies, cached from the component (re-cached by
    /// `replace_component`).
    pub inject: Inject,
    /// Declared provides (`Component::provides`), used by dependency-cycle
    /// diagnostics (re-cached by `replace_component`).
    pub provides: Vec<String>,
    /// Checked dependency impls, keyed by name (labels are fixed per
    /// fiber, so the name suffices within one fiber).
    pub dep_store: HashMap<String, Arc<ServiceImpl>>,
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
    pub unloading: bool,
    pub disposed: bool,
}

pub(crate) static PENDING_OPS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

pub(crate) fn pending_ops() -> i64 {
    PENDING_OPS.load(Ordering::SeqCst)
}

/// How long a quiesce wait blocks before giving up. An op that never
/// completes is a deadlock in user code (a body or disposer blocking
/// forever); waiting without a bound would hide it behind a hung host.
pub(crate) const QUIESCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Wait until no lifecycle op is pending anywhere in the process, giving
/// up after `timeout`. Returns `false` on timeout; reporting that is left
/// to the per-runtime caller.
pub(crate) fn wait_until_quiescent(timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while pending_ops() > 0 {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
    true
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
    /// Serializes lifecycle ops on this fiber. `busy` + the deferred queue
    /// live under one lock so a racer can never push an op after the
    /// holder released the flag without it being drained (lost wakeup).
    schedule: Mutex<ScheduleState>,
    /// Serializes top-level lifecycle calls across threads (reload/update/
    /// restart/dispose). Re-entrant on the owning thread.
    lifecycle: LifecycleGate,
    /// The isolation group map this fiber was installed under.
    #[allow(dead_code)] // read via contexts; kept for scope introspection
    pub(crate) isolate: Arc<crate::context::IsolateMap>,
    /// Service intercept overrides: name → JSON value, merged
    /// nearest-fiber-first over the provided base at resolution time.
    /// Entries are effects; unload removes them.
    pub(crate) intercepts: Arc<Mutex<HashMap<String, Value>>>,
    /// This fiber's own event source, carrying its `update` middleware
    /// chain. Kept per fiber so update handlers never cross fibers.
    pub(crate) events: Arc<events::EventBus>,
}

#[derive(Default)]
struct ScheduleState {
    busy: bool,
    queue: Vec<Op>,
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

pub(crate) struct OpGuard;

impl Drop for OpGuard {
    fn drop(&mut self) {
        EXECUTING_OPS.with(|c| c.set(c.get().saturating_sub(1)));
        PENDING_OPS.fetch_sub(1, Ordering::SeqCst);
    }
}

thread_local! {
    static EXECUTING_OPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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
        config_error: None,
        config_revision: 0,
        epoch: if matches!(state, FiberState::Active) {
            Some(Vec::new())
        } else {
            None
        },
        error: None,
        component,
        inject,
        provides,
        dep_store: HashMap::new(),
        batches: Vec::new(),
        disposal: None,
        provided: Vec::new(),
        works: Vec::new(),
        signal: matches!(state, FiberState::Active).then(CancellationToken::new),
        loading: false,
        unloading: false,
        disposed: false,
    }
}

fn update_superseded_error() -> CordisError {
    CordisError::ComponentError(ComponentError(
        "update superseded before it was accepted".into(),
    ))
}

fn resolve_component_config(component: &Arc<dyn Component>, raw: &Value) -> Result<Value, String> {
    match component.schema() {
        Some(schema) => schema.resolve(raw).map_err(|diagnostics| {
            diagnostics
                .iter()
                .map(|d| d.to_string())
                .collect::<Vec<_>>()
                .join("; ")
        }),
        None => Ok(raw.clone()),
    }
}

/// Live `Fiber` allocations: residue tests assert this returns to its
/// baseline after a lifecycle. The steady-state cost is one relaxed
/// atomic increment and one decrement per fiber.
pub(crate) static LIVE_FIBERS: AtomicUsize = AtomicUsize::new(0);

impl Drop for Fiber {
    fn drop(&mut self) {
        LIVE_FIBERS.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Fiber {
    pub(crate) fn new_root() -> Arc<Fiber> {
        LIVE_FIBERS.fetch_add(1, Ordering::Relaxed);
        Arc::new_cyclic(|weak| Fiber {
            id: 0,
            name: "root".into(),
            parent: None,
            runtime: RwLock::new(None),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(fresh_inner(
                FiberState::Active,
                Value::Null,
                None,
                Inject::none(),
                Vec::new(),
            )),
            schedule: Mutex::new(ScheduleState::default()),
            lifecycle: LifecycleGate::new(),
            isolate: Arc::new(crate::context::IsolateMap::default()),
            intercepts: Arc::new(Mutex::new(HashMap::new())),
            events: events::EventBus::new(),
        })
    }

    pub(crate) fn install(
        core: &Arc<Core>,
        isolate: Arc<crate::context::IsolateMap>,
        parent: Weak<Fiber>,
        component: Arc<dyn Component>,
        config: Value,
        name: String,
    ) -> Arc<Fiber> {
        let inject = component.inject();
        let provides = component.provides();
        LIVE_FIBERS.fetch_add(1, Ordering::Relaxed);
        let fiber = Arc::new_cyclic(|weak| Fiber {
            id: core.next_fiber_id(),
            name,
            parent: Some(parent),
            runtime: RwLock::new(None),
            self_weak: OnceLock::from(weak.clone()),
            core: OnceLock::new(),
            inner: Mutex::new(fresh_inner(
                FiberState::Pending,
                config,
                Some(component),
                inject,
                provides,
            )),
            schedule: Mutex::new(ScheduleState::default()),
            lifecycle: LifecycleGate::new(),
            isolate,
            intercepts: Arc::new(Mutex::new(HashMap::new())),
            events: events::EventBus::new(),
        });
        let _ = fiber.core.set(Arc::downgrade(core));
        fiber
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
        self.inner.lock().unwrap().state
    }

    /// Record a service provided from this fiber so activation notifies
    /// its dependents (services provided while already active notify
    /// immediately from `provide` itself).
    pub(crate) fn note_provided(&self, name: &str, label: crate::context::IsolateLabel) {
        let mut inner = self.inner.lock().unwrap();
        if inner.state == FiberState::Pending {
            inner.provided.push((name.to_owned(), label));
        }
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
    pub(crate) fn push_effect_batch(&self, handle: EffectHandle) {
        let revert_now = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
                true
            } else {
                // Spent entries are dead weight: an effect disposed early
                // keeps its slot otherwise until the fiber unloads. Cordis
                // deletes an entry from the parent's list at dispose time
                // (`DisposableList.push` returns a cancel closure); this
                // prune is that model's lazy variant.
                inner.batches.retain(|batched| !batched.is_finished());
                inner.batches.push(handle.clone());
                false
            }
        };
        if revert_now {
            handle.dispose();
        }
    }

    fn set_state(&self, state: FiberState) -> Option<FiberState> {
        let mut inner = self.inner.lock().unwrap();
        let old = inner.state;
        if old == state {
            return None;
        }
        inner.state = state;
        Some(old)
    }

    /// All declared inject names (required and optional), in order.
    /// Cached at install time and re-cached by `replace_component`;
    /// `Component::inject` is never re-queried outside those two points.
    pub(crate) fn inject_names(&self) -> Vec<(String, bool)> {
        self.inner.lock().unwrap().inject.entries.clone()
    }

    /// Service names declared via `Component::provides`, in order. Read by
    /// dependency-cycle diagnostics.
    pub(crate) fn declared_provides(&self) -> Vec<String> {
        self.inner.lock().unwrap().provides.clone()
    }

    /// Re-read the given services (within this fiber's isolation group)
    /// from the global store into `dep_store`. An entry counts as
    /// available under the same predicate as resolution: present in the
    /// store, and its provider active — or the requesting fiber itself
    /// (its own mid-body provides). Returns true if any relevant entry
    /// changed.
    pub(crate) fn check_impls(&self, core: &Arc<Core>, names: &[String]) -> bool {
        let inject: Vec<String> = self.inject_names().iter().map(|(n, _)| n.clone()).collect();
        // Snapshot availability under the store lock alone; the fiber lock
        // is taken afterwards to apply the result (never nested with the
        // store lock).
        let mut fresh: Vec<(String, Option<Arc<ServiceImpl>>)> = Vec::new();
        for name in names {
            if !inject.iter().any(|n| n == name) {
                continue;
            }
            let label = self.ctx().isolate_label(name);
            let impl_ = core.store_impl(name, &label).filter(|impl_| {
                impl_
                    .owner
                    .upgrade()
                    .map(|owner| owner.state() == FiberState::Active || owner.id == self.id)
                    .unwrap_or(false)
            });
            fresh.push((name.clone(), impl_));
        }
        let mut changed = false;
        let mut inner = self.inner.lock().unwrap();
        for (name, impl_) in fresh {
            match (inner.dep_store.get(&name), impl_) {
                (Some(old), Some(new)) if Arc::ptr_eq(old, &new) => {}
                (_, Some(new)) => {
                    inner.dep_store.insert(name, new);
                    changed = true;
                }
                (Some(_), None) => {
                    inner.dep_store.remove(&name);
                    changed = true;
                }
                (None, None) => {}
            }
        }
        changed
    }

    fn lifecycle_blocked(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.disposed || inner.unloading
    }

    fn config_is_current(&self, revision: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        !inner.disposed && !inner.unloading && inner.config_revision == revision
    }

    /// Commit a validated config result if the fiber is still alive and the
    /// config/component revision it was computed for is current.
    fn record_config_valid(&self, revision: u64, resolved: Value, clear_error: bool) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner.disposed || inner.unloading || inner.config_revision != revision {
            return false;
        }
        inner.resolved_config = Some(resolved);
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
            if inner.disposed || inner.unloading || inner.config_revision != revision {
                return false;
            }
            inner.state == FiberState::Active || !inner.batches.is_empty()
        };
        if needs_unload {
            self.unload(core, true);
        }
        let old_state = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading || inner.config_revision != revision {
                return false;
            }
            inner.resolved_config = None;
            inner.config_error = Some(ComponentError::new(full));
            inner.epoch = None;
            let old = inner.state;
            if old == FiberState::Failed {
                None
            } else {
                inner.state = FiberState::Failed;
                Some(old)
            }
        };
        if let Some(old) = old_state {
            events::emit_status(core, self, old);
        }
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

    /// Recompute the epoch; returns ops to drive when it changed.
    fn refresh(&self) -> Vec<(Arc<Fiber>, Op)> {
        let mut inner = self.inner.lock().unwrap();
        if inner.disposed
            || inner.error.is_some()
            || inner.config_error.is_some()
            || inner.resolved_config.is_none()
        {
            return Vec::new();
        }
        let required: Vec<String> = inner.inject.required_names().map(str::to_owned).collect();
        let new_epoch = if required.iter().all(|n| inner.dep_store.contains_key(n)) {
            Some(
                required
                    .iter()
                    .map(|n| {
                        inner.dep_store[n]
                            .owner
                            .upgrade()
                            .map(|f| f.id)
                            .unwrap_or(u64::MAX)
                    })
                    .collect::<Vec<u64>>(),
            )
        } else {
            None
        };
        let old_epoch = inner.epoch.clone();
        let changed = new_epoch != old_epoch;
        lifecycle_trace::trace(
            &format!("refresh {old_epoch:?} -> {new_epoch:?} changed={changed}"),
            self,
        );
        if !changed {
            return Vec::new();
        }
        inner.epoch = new_epoch.clone();
        let epoch = new_epoch.clone();
        match (old_epoch, new_epoch) {
            (None, Some(_)) => vec![(self.strong(), Op::Reload { epoch })],
            (Some(_), None) => vec![(
                self.strong(),
                Op::Unload {
                    keep_alive: true,
                    epoch: None,
                },
            )],
            (Some(_), Some(_)) => vec![
                (
                    self.strong(),
                    Op::Unload {
                        keep_alive: true,
                        epoch: None,
                    },
                ),
                (self.strong(), Op::Reload { epoch }),
            ],
            (None, None) => Vec::new(),
        }
    }

    /// The install-time effect body: announce, check deps, and activate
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
                Ok(resolved) => {
                    if !self.record_config_valid(revision, resolved, true) {
                        return;
                    }
                }
                Err(message) => {
                    self.reject_config(core, revision, &message);
                    return;
                }
            }
        }
        let names: Vec<String> = self.inject_names().iter().map(|(n, _)| n.clone()).collect();
        self.check_impls(core, &names);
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
        // Re-validate the dependency snapshot immediately before executing
        // the body: a queued Reload op can be stale by the time it runs
        // (a concurrent withdrawal may have emptied the store under us),
        // and running then would activate a component whose required
        // services are gone. Recomputing the epoch either confirms the
        // reload or hands control to the follow-up transitions.
        self.revalidate(core);
        let (component, config) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed
                || inner.unloading
                || inner.error.is_some()
                || inner.config_error.is_some()
                || inner.epoch.is_none()
            {
                return;
            }
            let Some(config) = inner.resolved_config.clone() else {
                return;
            };
            inner.provided.clear();
            (inner.component.clone(), config)
        };
        let Some(component) = component else { return };
        lifecycle_trace::trace("reload-enter", self);
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
                return;
            }
            let token = CancellationToken::new();
            if let Some(previous) = inner.signal.replace(token) {
                previous.cancel();
            }
            inner.loading = true;
        }

        let ctx = self.ctx().clone();
        let (batch, result) = ScopeGuard::collect(&self.strong(), || {
            run_component_apply(&component, &ctx, &config)
        });
        {
            let mut inner = self.inner.lock().unwrap();
            inner.loading = false;
            if result.is_err() {
                // Failure rollback drains work next: cancel the execution
                // signal and reject concurrent lifecycle entries first.
                inner.unloading = true;
                if let Some(signal) = inner.signal.take() {
                    signal.cancel();
                }
            }
        }

        match result {
            Ok(()) => {
                self.push_effect_batch(batch);
                if self.inner.lock().unwrap().disposed {
                    return;
                }
                if let Some(old) = self.set_state(FiberState::Active) {
                    events::emit_status(core, self, old);
                }
                // Activate dependents waiting on the services we provide.
                let provided: Vec<(String, crate::context::IsolateLabel)> = {
                    let mut inner = self.inner.lock().unwrap();
                    std::mem::take(&mut inner.provided)
                };
                if !provided.is_empty() {
                    crate::reflect::notify(core, &provided);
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
                batch.dispose();
                crate::registry::report_error(
                    core,
                    &self.strong(),
                    format!("component failed: {err}"),
                );
                let old_state = {
                    let mut inner = self.inner.lock().unwrap();
                    inner.epoch = None;
                    inner.unloading = false;
                    if inner.disposed {
                        None
                    } else {
                        inner.error = Some(err);
                        let old = inner.state;
                        inner.state = FiberState::Failed;
                        (old != FiberState::Failed).then_some(old)
                    }
                };
                if let Some(old) = old_state {
                    events::emit_status(core, self, old);
                }
            }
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
        let names: Vec<String> = self.inject_names().iter().map(|(n, _)| n.clone()).collect();
        if self.check_impls(core, &names) {
            let ops = self.refresh_ops();
            drive_ops(ops);
        }
    }

    fn unload(&self, core: &Arc<Core>, keep_alive: bool) {
        let batches = {
            let mut inner = self.inner.lock().unwrap();
            if inner.unloading {
                return;
            }
            inner.unloading = true;
            if let Some(signal) = inner.signal.take() {
                signal.cancel();
            }
            std::mem::take(&mut inner.batches)
        };
        // Drain-before-rollback (I1, single scheduling domain): no component code may run
        // concurrently with the disposers below.
        self.drain_works();
        lifecycle_trace::trace("unload-enter", self);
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
        let mut inner = self.inner.lock().unwrap();
        inner.unloading = false;
        let new_state = if inner.disposed || !keep_alive {
            FiberState::Disposed
        } else {
            FiberState::Pending
        };
        drop(inner);
        if let Some(old) = self.set_state(new_state) {
            events::emit_status(core, self, old);
        }
    }

    /// Dispose: deregister, announce, revert all effects. Service
    /// withdrawal happens inside the provide-disposers, cascading to
    /// dependent fibers before we finish.
    pub(crate) fn dispose(self: &Arc<Fiber>, core: &Arc<Core>) -> bool {
        let _lifecycle = self.lifecycle.enter();
        let (disposal, old_state) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
                return false;
            }
            inner.disposed = true;
            inner.error = None;
            inner.config_error = None;
            let old = inner.state;
            inner.state = FiberState::Disposed;
            (inner.disposal.take(), old)
        };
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
        }
        lifecycle_trace::trace("dispose", self);
        crate::registry::remove_fiber(core, self);
        events::emit_fiber(core, self);
        self.unload(core, false);
        true
    }

    /// Force stop + start with the current config (v4 `fiber.restart`).
    /// The epoch is forced through an inactive round-trip so the body
    /// re-runs even when the dependency set did not change. Validation is
    /// cached per config/component revision, so restarts reuse it.
    pub(crate) fn restart(&self, core: &Arc<Core>) -> Result<(), CordisError> {
        let _lifecycle = self.lifecycle.enter();
        enum RestartAction {
            Blocked,
            Unload,
            LeavePending(Option<FiberState>),
        }
        let action = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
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
                    events::emit_status(core, self, old);
                }
            }
        }
        let names: Vec<String> = self.inject_names().iter().map(|(n, _)| n.clone()).collect();
        self.check_impls(core, &names);
        let ops = self.refresh();
        drive_ops(ops);
        self.check_failed()
    }

    /// Report a failed accepted update chain and unwind the execution so
    /// its services and effects do not outlive the failure.
    fn fail_update_execution(&self, core: &Arc<Core>, error: CordisError) -> CordisError {
        let message = match &error {
            CordisError::ComponentError(err) => err.to_string(),
            other => other.to_string(),
        };
        let needs_unload = {
            let inner = self.inner.lock().unwrap();
            inner.state == FiberState::Active || !inner.batches.is_empty()
        };
        if needs_unload {
            self.unload(core, true);
        }
        let old_state = {
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
                return CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                };
            }
            inner.error = Some(ComponentError::new(message));
            inner.epoch = None;
            let old = inner.state;
            if old == FiberState::Failed {
                None
            } else {
                inner.state = FiberState::Failed;
                Some(old)
            }
        };
        if let Some(old) = old_state {
            events::emit_status(core, self, old);
        }
        error
    }

    /// Apply a config update through the global preprocessing chain,
    /// schema validation, and the active execution's own update chain.
    /// Serialized with every other lifecycle operation on this fiber.
    pub(crate) fn update_config(&self, config: Value) -> Result<(), CordisError> {
        EXECUTING_OPS.with(|c| c.set(c.get() + 1));
        PENDING_OPS.fetch_add(1, Ordering::SeqCst);
        let _op = OpGuard;
        let _lifecycle = self.lifecycle.enter();
        let revision = {
            let inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
                return Err(CordisError::InactiveContext {
                    action: "update a fiber",
                    fiber: Some(self.name.clone()),
                });
            }
            inner.config_revision
        };
        let ctx = self.ctx();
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
            if inner.disposed || inner.unloading {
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
        let resolved = match component {
            Some(component) => resolve_component_config(&component, &config)
                .map_err(|message| CordisError::ComponentError(ComponentError(message.into())))?,
            None => config.clone(),
        };
        let active = {
            let inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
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
            let mut inner = self.inner.lock().unwrap();
            if inner.disposed || inner.unloading {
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
            if inner.disposed || inner.unloading {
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
            Err(error) => Err(self.fail_update_execution(&ctx.core, error)),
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
        if self.lifecycle_blocked() {
            return Err(CordisError::InactiveContext {
                action: "replace a disposed fiber",
                fiber: Some(self.name.clone()),
            });
        }
        // Move the runtime registration only after the fiber accepts the
        // replacement, so rejected reentrant replacements leave the registry
        // untouched.
        crate::registry::move_fiber(
            core,
            self,
            crate::registry::component_key(&new),
            new.name().unwrap_or("anonymous").to_owned(),
        );
        {
            let mut inner = self.inner.lock().unwrap();
            debug_assert!(!inner.disposed && !inner.unloading);
            inner.component = Some(new.clone());
            inner.inject = new.inject();
            inner.provides = new.provides();
            inner.error = None;
            inner.config_error = None;
            inner.resolved_config = None;
            inner.epoch = None;
            inner.config_revision = inner.config_revision.wrapping_add(1);
        }
        // The declared inject may have changed: re-index for targeted
        // notify.
        {
            let mut registry = core.registry.lock().unwrap();
            registry.unregister_fiber(self);
            registry.register_injects(self);
        }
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
            Ok(resolved) => {
                if !self.record_config_valid(revision, resolved, true) {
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
        crate::fiber::PENDING_OPS.fetch_add(1, Ordering::SeqCst);
        let desc = match &op {
            Op::Reload { .. } => "Reload",
            Op::Unload { .. } => "Unload",
        };
        lifecycle_trace::trace(&format!("schedule({desc}) epoch={:?}", op_epoch(&op)), self);
        // Push and busy-check share one lock: a racer either observes
        // `busy == false` and drives the op itself, or queues under the
        // same lock the holder drains from. No lost-wakeup window.
        let mut state = self.schedule.lock().unwrap();
        state.queue.push(op);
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
        loop {
            let queue = std::mem::take(&mut state.queue);
            drop(state);
            for queued in queue {
                self.run_op(queued);
            }
            state = self.schedule.lock().unwrap();
            if state.queue.is_empty() {
                state.busy = false;
                return;
            }
        }
    }

    fn run_op(&self, op: Op) {
        EXECUTING_OPS.with(|c| c.set(c.get() + 1));
        let _op_guard = crate::fiber::OpGuard;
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
            Op::Unload { keep_alive, .. } => self.unload(&core, keep_alive),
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

    #[test]
    fn the_quiesce_wait_gives_up_when_an_op_never_completes() {
        assert!(
            wait_until_quiescent(std::time::Duration::from_millis(10)),
            "an idle process is quiescent immediately"
        );
        // Simulate an op that never finishes. The wait must be bounded so
        // a stuck body or disposer surfaces instead of wedging the caller.
        PENDING_OPS.fetch_add(1, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let quiescent = wait_until_quiescent(std::time::Duration::from_millis(30));
        let waited = started.elapsed();
        PENDING_OPS.fetch_sub(1, Ordering::SeqCst);
        assert!(!quiescent, "a pending op must time out");
        assert!(waited >= std::time::Duration::from_millis(30));
        assert!(
            waited < std::time::Duration::from_secs(5),
            "gave up far too late ({waited:?})"
        );
    }
}
