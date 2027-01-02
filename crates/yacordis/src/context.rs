//! The context: a single intermediary for effects and coeffects.
//!
//! A `Context` is a cheap handle (clone it freely) pairing the shared
//! [`Core`] with the fiber whose scope it belongs to. Each service resolves
//! within its own isolation group. Direct reads can see a loading ancestor
//! and preserve the execution's committed dependencies during cleanup.

use std::any::Any;
use std::collections::HashSet;
use std::future::Future;
use std::panic::Location;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::async_rt::BoxFuture;
use crate::component::{
    AsyncAdapter, AsyncComponent, Component, DeclaredComponent, Inject, TypedAdapter,
    TypedAsyncAdapter, TypedAsyncComponent, TypedComponent,
};
use crate::cow_map::CowMap;
use crate::effect::{EffectHandle, WeakEffectHandle, collecting_scope};
use crate::error::{ComponentError, ComponentFrame, ComponentResult, CordisError};
use crate::events;
use crate::fiber::{
    Fiber, FiberSnapshot, FiberState, LifecycleMailbox, ServiceImpl, disposal_disposer,
};
use crate::isolate::{IsolateLabel, IsolateMap, ServiceKey, ServiceKeyRef, ServiceLookup};
use crate::registry::{Registry, component_key};
use crate::service::{
    AsyncRpcHandler, InterceptableService, RpcService, Service, ServiceComponent, ServiceRef,
    ServiceSpec,
};
use crate::work::WorkExecutor;

pub(crate) struct Core {
    hook_sn: AtomicU64,
    pub(crate) root: Arc<Fiber>,
    pub(crate) registry: Mutex<Registry>,
    pub(crate) events: Arc<events::EventBus>,
    pub(crate) registry_events: Arc<events::EventBus>,
    /// An unobserved publication needs no event bus or hook lookup.
    pub(crate) service_events: OnceLock<Arc<events::EventBus>>,
    /// Ownership survives the execution-specific publications in `store`.
    pub(crate) claims: Mutex<crate::provision::Table>,
    pub(crate) store: CowMap<ServiceKey, Arc<ServiceImpl>>,
    /// Cycle shapes already reported (dedup key).
    pub(crate) reported_cycles: Mutex<HashSet<String>>,
    /// Whether `reported_cycles` may be non-empty.
    pub(crate) has_reported_cycles: AtomicBool,
    /// For each (name, label), the stacked schema registrations every
    /// write of that JSON service must satisfy (top entry wins).
    /// Registered as effects.
    pub(crate) service_schemas: CowMap<ServiceKey, Vec<(u64, crate::schema::Schema)>>,
    /// Fast-path counters maintained by `FiberInnerGuard` and `reflect`.
    pub(crate) active_committed_fibers: AtomicUsize,
    pub(crate) active_intercept_entries: AtomicUsize,
    pub(crate) declared_provides_fibers: AtomicUsize,
    pub(crate) pending_required_fibers: AtomicUsize,
    /// Pending synchronous lifecycle operations scoped to this runtime.
    pub(crate) pending_ops: crate::fiber::QuiesceCounter,
    /// Pending asynchronous lifecycle operations (validation, loading,
    /// unloading) scoped to this runtime.
    pub(crate) async_pending_ops: crate::fiber::QuiesceCounter,
    /// Deterministic FIFO mailbox for cross-thread lifecycle transitions.
    pub(crate) mailbox: LifecycleMailbox,
    /// Framework work substrate: id counter + pluggable executor.
    pub(crate) work: crate::work::WorkRegistry,
}

/// Live `Core` allocations: residue tests assert this returns to its
/// baseline after a lifecycle. The steady-state cost is one relaxed
/// atomic increment and one decrement per runtime.
pub(crate) static LIVE_CORES: AtomicUsize = AtomicUsize::new(0);

impl Drop for Core {
    fn drop(&mut self) {
        LIVE_CORES.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Core {
    fn new() -> Arc<Core> {
        Self::build(crate::work::WorkRegistry::default())
    }

    fn with_executor(executor: Arc<dyn WorkExecutor>) -> Arc<Core> {
        Self::build(crate::work::WorkRegistry::with_executor(executor))
    }

    fn build(work: crate::work::WorkRegistry) -> Arc<Core> {
        LIVE_CORES.fetch_add(1, Ordering::Relaxed);
        let root = Fiber::new_root();
        let core = Arc::new(Core {
            hook_sn: AtomicU64::new(1),
            root: root.clone(),
            registry: Mutex::new(Registry::default()),
            events: events::EventBus::new(),
            registry_events: events::EventBus::new(),
            service_events: OnceLock::new(),
            claims: Mutex::default(),
            store: CowMap::new(),
            reported_cycles: Mutex::new(HashSet::new()),
            has_reported_cycles: AtomicBool::new(false),
            service_schemas: CowMap::new(),
            active_committed_fibers: AtomicUsize::new(0),
            active_intercept_entries: AtomicUsize::new(0),
            declared_provides_fibers: AtomicUsize::new(0),
            pending_required_fibers: AtomicUsize::new(0),
            pending_ops: crate::fiber::QuiesceCounter::new(),
            async_pending_ops: crate::fiber::QuiesceCounter::new(),
            mailbox: LifecycleMailbox::new(),
            work,
        });
        let _ = root.core.set(Arc::downgrade(&core));
        core
    }

    pub(crate) fn service_events(&self) -> &Arc<events::EventBus> {
        self.service_events.get_or_init(events::EventBus::new)
    }

    pub(crate) fn must_yield(&self) -> bool {
        crate::lifecycle::polling() || self.work.is_executor_thread()
    }

    /// Mint a fiber id. The counter is **process-global**, not per
    /// runtime: the loader's component-facing handle table is process-global
    /// and garbage-collects context handles by fiber id on dispose, so two
    /// runtimes in one process must never mint the same id (a collision
    /// lets one runtime's dispose audit remove the other's live context
    /// handles, which surfaces as `run_blocking failed` in a component).
    pub(crate) fn next_fiber_id(&self) -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn next_hook_id(&self) -> u64 {
        self.hook_sn.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn store_impl(&self, name: &str, label: IsolateLabel) -> Option<Arc<ServiceImpl>> {
        let lookup = ServiceLookup(name, label);
        self.store.get(&lookup as &dyn ServiceKeyRef)
    }

    pub(crate) fn root_weak(&self) -> Weak<Fiber> {
        Arc::downgrade(&self.root)
    }
}

/// A scoped handle onto the cordis runtime: entry point for installing
/// components, providing services, registering events and effects.
#[derive(Clone)]
pub struct Context {
    pub(crate) core: Arc<Core>,
    pub(crate) fiber: Weak<Fiber>,
    /// Fiber id cached alongside the weak reference: handles derived from
    /// this context keep their identity after the fiber is disposed and
    /// collected, without keeping the fiber alive.
    pub(crate) fiber_id: u64,
    pub(crate) isolate: IsolateMap,
    /// Registry observers see ready publications, never an execution's
    /// private loading or teardown slots. The emitter still owns effects.
    pub(crate) registry_view: bool,
    /// Explicit enclosing effect batch collecting nested registrations across
    /// `.await` points and threads.
    pub(crate) scope: Option<EffectHandle>,
    /// Explicit attribution attached by `with_caller`.
    pub(crate) caller: Option<Arc<Context>>,
}

/// Retain a dispatch view without keeping its runtime or collecting effects
/// alive. A caller may be a temporary derived view, so each link needs its
/// own snapshot rather than a weak reference to the original Context.
#[derive(Clone)]
pub(crate) struct WeakContext {
    pub(crate) core: Weak<Core>,
    pub(crate) fiber: Weak<Fiber>,
    fiber_id: u64,
    isolate: IsolateMap,
    registry_view: bool,
    scope: Option<WeakEffectHandle>,
    caller: Option<Arc<WeakContext>>,
}

impl WeakContext {
    pub(crate) fn upgrade(&self) -> Option<Context> {
        Some(Context {
            core: self.core.upgrade()?,
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.clone(),
            registry_view: self.registry_view,
            scope: self.scope.as_ref().and_then(WeakEffectHandle::upgrade),
            caller: self.caller.as_deref().and_then(Self::upgrade).map(Arc::new),
        })
    }
}

impl Context {
    pub(crate) fn downgrade(&self) -> WeakContext {
        WeakContext {
            core: Arc::downgrade(&self.core),
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.clone(),
            registry_view: self.registry_view,
            scope: self.scope.as_ref().map(EffectHandle::downgrade),
            caller: self.caller().map(|ctx| Arc::new(ctx.downgrade())),
        }
    }

    /// Create a fresh runtime with an active root context.
    pub fn new() -> Context {
        let core = Core::new();
        let fiber = Arc::downgrade(&core.root);
        let fiber_id = core.root.id();
        Context {
            fiber,
            fiber_id,
            core,
            isolate: IsolateMap::default(),
            registry_view: false,
            scope: None,
            caller: None,
        }
    }

    /// Create a fresh runtime using a host-supplied [`WorkExecutor`].
    pub fn with_executor(executor: Arc<dyn WorkExecutor>) -> Context {
        let core = Core::with_executor(executor);
        let fiber = Arc::downgrade(&core.root);
        let fiber_id = core.root.id();
        Context {
            fiber,
            fiber_id,
            core,
            isolate: IsolateMap::default(),
            registry_view: false,
            scope: None,
            caller: None,
        }
    }

    /// The root context: outside every component, no isolations applied.
    pub fn root(&self) -> Context {
        Context {
            core: self.core.clone(),
            fiber: Arc::downgrade(&self.core.root),
            fiber_id: self.core.root.id(),
            isolate: IsolateMap::default(),
            registry_view: false,
            scope: None,
            caller: None,
        }
    }

    /// Derive a context that isolates one service name: components installed
    /// through the derived context see a **different** instance of that
    /// service than the rest of the runtime (cordis `ctx.isolate`).
    ///
    /// Each call creates a fresh group. To join an existing group across
    /// different branches, use [`Self::isolate_with`].
    pub fn isolate(&self, name: impl AsRef<str>) -> Context {
        self.isolated(name.as_ref(), None)
    }

    /// Resolve one service using an explicit label, preserving all other
    /// bindings. A new isolation boundary cuts off the parent's committed
    /// dependency for this name even when reusing the same label. There is
    /// no fallback to the original group if the service is absent.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use yacordis::prelude::*;
    ///
    /// let root = Context::new();
    /// let db = IsolateLabel::new();
    /// let a = root.isolate("cache").isolate_with("database", db);
    /// let b = root.isolate("cache").isolate_with("database", db);
    /// let owner = a.provide(&["database", "cache"], |ctx| {
    ///     ctx.set("database", Arc::new(42u32))?;
    ///     ctx.set("cache", Arc::new(1u32))?;
    ///     Ok(())
    /// }).unwrap();
    /// assert_eq!(*b.get::<u32>("database").unwrap(), 42);
    /// assert!(!b.has("cache"));
    /// assert!(!root.has("database"));
    /// owner.dispose();
    /// ```
    pub fn isolate_with(&self, name: impl AsRef<str>, label: IsolateLabel) -> Context {
        self.isolated(name.as_ref(), Some(label))
    }

    fn isolated(&self, name: &str, label: Option<IsolateLabel>) -> Context {
        Context {
            core: self.core.clone(),
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.isolated(name, label),
            registry_view: self.registry_view,
            scope: self.scope.clone(),
            caller: self.caller.clone(),
        }
    }

    pub(crate) fn with_scope(&self, handle: EffectHandle) -> Context {
        Context {
            core: self.core.clone(),
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.clone(),
            registry_view: self.registry_view,
            scope: Some(handle),
            caller: self.caller.clone(),
        }
    }

    /// Derive a context carrying `caller` for caller-scoped effect attribution.
    #[must_use]
    pub fn with_caller(&self, caller: Context) -> Context {
        Context {
            core: self.core.clone(),
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.clone(),
            registry_view: self.registry_view,
            scope: self.scope.clone(),
            caller: Some(Arc::new(caller)),
        }
    }

    /// The context attached by [`Self::with_caller`]. Event listeners receive
    /// the dispatch context directly, including any such attribution.
    #[must_use]
    pub fn caller(&self) -> Option<&Context> {
        self.caller.as_deref()
    }

    pub(crate) fn isolate_label(&self, name: &str) -> IsolateLabel {
        self.isolate.label(name)
    }

    /// Whether the fiber this context belongs to is still installed
    /// (contexts outliving their fiber resolve nothing).
    #[must_use]
    pub fn fiber_alive(&self) -> bool {
        self.fiber.strong_count() > 0
    }

    /// Whether this context is the root context.
    pub fn is_root(&self) -> bool {
        self.fiber_id == 0
    }

    /// A handle to the fiber this context belongs to.
    pub fn fiber(&self) -> FiberHandle {
        FiberHandle {
            fiber: self.fiber.clone(),
            id: self.fiber_id,
        }
    }

    pub(crate) fn current_fiber(&self) -> Option<Arc<Fiber>> {
        self.fiber.upgrade()
    }

    pub(crate) fn setup_cancelled(&self) -> bool {
        self.scope
            .as_ref()
            .is_some_and(EffectHandle::setup_cancelled)
    }

    /// The current fiber, requiring it to be live: active or executing its
    /// body, not unloading, and not already subject to disposal. A load
    /// whose disposal started still accepts registrations for the current
    /// round so they are cleaned up by its teardown.
    pub(crate) fn active_fiber(&self, action: &'static str) -> Result<Arc<Fiber>, CordisError> {
        match self.fiber.upgrade() {
            Some(fiber) => {
                if fiber.is_live() && !self.setup_cancelled() {
                    Ok(fiber)
                } else {
                    Err(CordisError::InactiveContext {
                        action,
                        fiber: Some(fiber.name.clone()),
                    })
                }
            }
            None => Err(CordisError::InactiveContext {
                action,
                fiber: None,
            }),
        }
    }

    // -----------------------------------------------------------------
    // Components
    // -----------------------------------------------------------------

    /// Install a component on the current fiber and run its body (when its
    /// required services are available).
    ///
    /// Synchronous components complete inline before returning; asynchronous
    /// components start on the runtime's [`WorkExecutor`] and return
    /// immediately in [`FiberState::Loading`] (or [`FiberState::Validating`]).
    /// Use [`Context::component_async`] or [`FiberHandle::settled`] to await
    /// async settlement.
    #[track_caller]
    pub fn component(
        &self,
        component: impl Component,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        self.component_dyn(Arc::new(component), config.into())
    }

    /// Install a component and asynchronously wait until its initial
    /// validation and loading settle.
    #[track_caller]
    pub fn component_async(
        &self,
        component: impl Component,
        config: impl Into<Value>,
    ) -> BoxFuture<'static, Result<FiberHandle, CordisError>> {
        let installed_at = Location::caller();
        let res = self.component_dyn_at(Arc::new(component), config.into(), installed_at);
        Box::pin(async move {
            let handle = res?;
            let _ = handle.settled().await;
            Ok(handle)
        })
    }

    /// Install an [`AsyncComponent`] and return its handle immediately.
    #[track_caller]
    pub fn component_async_impl<C: AsyncComponent>(
        &self,
        component: C,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        self.component_dyn(Arc::new(AsyncAdapter::new(component)), config.into())
    }

    /// Install a [`TypedComponent`] whose config is validated and parsed into
    /// its strongly-typed `Config` once per install/update/replacement.
    #[track_caller]
    pub fn component_typed<C: TypedComponent>(
        &self,
        component: C,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        self.component_dyn(Arc::new(TypedAdapter::new(component)), config.into())
    }

    /// Install a [`TypedAsyncComponent`] and asynchronously await settlement.
    #[track_caller]
    pub fn component_typed_async<C: TypedAsyncComponent>(
        &self,
        component: C,
        config: impl Into<Value>,
    ) -> BoxFuture<'static, Result<FiberHandle, CordisError>> {
        let installed_at = Location::caller();
        let res = self.component_dyn_at(
            Arc::new(TypedAsyncAdapter::new(component)),
            config.into(),
            installed_at,
        );
        Box::pin(async move {
            let handle = res?;
            let _ = handle.settled().await;
            Ok(handle)
        })
    }

    /// Install an already-erased component and asynchronously await settlement.
    #[track_caller]
    pub fn component_dyn_async(
        &self,
        component: Arc<dyn Component>,
        config: impl Into<Value>,
    ) -> BoxFuture<'static, Result<FiberHandle, CordisError>> {
        let installed_at = Location::caller();
        let res = self.component_dyn_at(component, config.into(), installed_at);
        Box::pin(async move {
            let handle = res?;
            let _ = handle.settled().await;
            Ok(handle)
        })
    }

    /// Install an already-erased component. This is the entry point used by
    /// the dynamic loader for cdylib components.
    #[track_caller]
    pub fn component_dyn(
        &self,
        component: Arc<dyn Component>,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        self.component_dyn_at(component, config.into(), Location::caller())
    }

    fn component_dyn_at(
        &self,
        component: Arc<dyn Component>,
        config: Value,
        installed_at: &'static Location<'static>,
    ) -> Result<FiberHandle, CordisError> {
        let parent = self.active_fiber("install a component")?;
        // Capture the actual collecting scope before metadata can re-enter.
        // Outside a setup, the same parent handle can start a new execution.
        let scope = collecting_scope(self.scope.as_ref(), &parent);
        let generation = if scope.is_none() && parent.id != 0 {
            parent.inner.lock().unwrap().load_generation
        } else {
            0
        };
        let name = component.name().unwrap_or("anonymous").to_owned();

        let key = component_key(&component);
        let owner = component.fiber_owner();
        let fiber = Fiber::install(
            &self.core,
            self.isolate.clone(),
            Arc::downgrade(&parent),
            component,
            config,
            name,
            installed_at,
        )?;

        // Register disposal with the parent fiber: when the parent
        // unloads, this fiber is torn down with it (cascade). Claimed by
        // the parent's open effect batch when installing from inside
        // another component body.
        let handle = EffectHandle::new("ctx.component()", &parent);
        handle.push_maybe_async(disposal_disposer(&fiber));
        // The child keeps its own disposal effect, so disposing the child
        // directly retires the parent's cascade entry instead of leaving a
        // spent entry behind for as long as the parent lives.
        fiber.lock_inner().disposal = Some(handle.clone());
        // Publish the membership, backlink and subscriptions together. Metadata
        // callbacks above may re-enter the registry, even to remove its last member.
        // Lock order is registry, then parent or collecting scope, then the
        // unpublished child. Teardown releases its locks before running disposers.
        {
            let mut registry = self.core.registry.lock().unwrap();
            let commit = || registry.install(key, &fiber, owner);
            if let Some(scope) = scope {
                scope.register_component(&parent, handle, commit)?;
            } else {
                let mut inner = parent.inner.lock().unwrap();
                if !inner.is_live() || inner.load_generation != generation {
                    return Err(CordisError::InactiveContext {
                        action: "install a component",
                        fiber: Some(parent.name.clone()),
                    });
                }
                commit()?;
                parent.append_effect_batch(&mut inner, handle);
            }
        }

        fiber.run_install_effect(&self.core);
        Ok(FiberHandle {
            fiber: Arc::downgrade(&fiber),
            id: fiber.id,
        })
    }

    /// Sugar for a closure component with declared dependencies:
    /// `ctx.inject(Inject::required(&["database"]), |ctx| { … })`.
    #[track_caller]
    pub fn inject<F>(&self, deps: Inject, f: F) -> Result<FiberHandle, CordisError>
    where
        F: Fn(&Context) -> ComponentResult + Send + Sync + 'static,
    {
        self.inject_provide(deps, &[], f)
    }

    /// Install a provider. The callback runs once this fiber owns every
    /// requested name in its isolation group. Publish values with [`Self::set`].
    /// A conflict leaves the returned fiber pending until the owner exits.
    ///
    /// ```
    /// use yacordis::prelude::*;
    /// use std::sync::Arc;
    /// let root = Context::new();
    /// let owner = root.provide(&["answer"], |ctx| {
    ///     ctx.set("answer", Arc::new(42u32))?;
    ///     Ok(())
    /// }).unwrap();
    /// assert_eq!(*root.get::<u32>("answer").unwrap(), 42);
    /// owner.dispose();
    /// assert!(!root.has("answer"));
    /// ```
    #[track_caller]
    pub fn provide<F>(&self, names: &[&str], f: F) -> Result<FiberHandle, CordisError>
    where
        F: Fn(&Context) -> ComponentResult + Send + Sync + 'static,
    {
        self.inject_provide(Inject::none(), names, f)
    }

    /// Install a closure with both dependency and service declarations.
    /// The two sets of names must be disjoint, including optional dependencies.
    #[track_caller]
    pub fn inject_provide<F>(
        &self,
        deps: Inject,
        names: &[&str],
        f: F,
    ) -> Result<FiberHandle, CordisError>
    where
        F: Fn(&Context) -> ComponentResult + Send + Sync + 'static,
    {
        self.component(
            DeclaredComponent::new(deps, names, move |ctx, _| f(ctx)),
            Value::Null,
        )
    }

    /// Install a lifecycle-managed [`Service`] onto the current fiber.
    #[track_caller]
    pub fn register_service<S: Service>(
        &self,
        service: Arc<S>,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        self.component_dyn(Arc::new(ServiceComponent::new(service)), config.into())
    }

    /// Replace every fiber installed from `old` with `new`, in place
    /// (v4 `registry.replace`). Fibers keep their identity — id, parent,
    /// config — and re-run the new body through the normal unload/reload
    /// cascade, so dependents observe the service change. A failed fiber
    /// recovers. Each member commits separately. Rejected metadata leaves
    /// the old binding in place. A failed new body retains the new binding.
    ///
    /// Returns handles to the affected fibers. Asynchronous bodies may still
    /// be loading. Use [`Self::replace_component_async`] to await them.
    pub fn replace_component(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        self.replace_sync(old, new, false)
    }

    /// Replace the entire group before waiting for activation. On a host
    /// thread, allow up to 30 seconds for the replaced fibers to settle, then
    /// drain dependent lifecycle work. A superseded or disposed target, a
    /// timeout, or a failed body returns an error. Pending dependencies are
    /// valid. In lifecycle callbacks and on executors, waiting would deadlock
    /// and this behaves like [`Self::replace_component`].
    pub fn replace_component_and_wait(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        self.replace_sync(old, new, self.core.can_wait_for_quiescence())
    }

    fn replacement_members(
        &self,
        key: &crate::registry::ComponentKey,
    ) -> Result<Vec<(Arc<Fiber>, u64)>, CordisError> {
        self.core
            .registry
            .lock()
            .unwrap()
            .fibers_of(key)
            .ok_or_else(|| {
                CordisError::ComponentError(ComponentError::new(
                    "replace_component: component is not installed",
                ))
            })
    }

    fn replace_sync(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
        wait: bool,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        let key = component_key(&old);
        let mut members = self.replacement_members(&key)?;
        let mut first_error = None;
        for (fiber, binding) in &mut members {
            match fiber.replace_component(&self.core, &key, *binding, new.clone()) {
                Ok(generation) => *binding = generation,
                Err(err) => {
                    first_error.get_or_insert(err);
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        if wait {
            let deadline = Instant::now() + crate::fiber::QUIESCE_TIMEOUT;
            for (fiber, generation) in &members {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let snapshot = fiber.settle_generation(Some(*generation), remaining);
                // A new binding wakes the waiter even if its own body is
                // still loading. It must not be mistaken for a timeout.
                fiber.check_replacement(*generation)?;
                if !snapshot.is_settled() {
                    return Err(CordisError::ComponentError(ComponentError::new(
                        "component replacement did not settle before timeout",
                    )));
                }
            }
            self.quiesce();
        }
        Self::replacement_handles(members)
    }

    /// Non-blocking async counterpart of [`Context::replace_component`].
    /// Each fiber commits its new identity independently. Dropping the
    /// future leaves committed replacements intact. A superseded or disposed
    /// target before settlement reports an error, as does a failed body.
    pub async fn replace_component_async(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        let key = component_key(&old);
        let mut members = self.replacement_members(&key)?;
        let mut first_error = None;
        for (fiber, binding) in &mut members {
            match fiber.replace_component(&self.core, &key, *binding, new.clone()) {
                Ok(generation) => {
                    *binding = generation;
                    fiber.settled_generation(Some(generation)).await;
                    if let Err(err) = fiber.check_replacement(generation) {
                        first_error.get_or_insert(err);
                    }
                }
                Err(err) => {
                    first_error.get_or_insert(err);
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        Self::replacement_handles(members)
    }

    fn replacement_handles(
        committed: Vec<(Arc<Fiber>, u64)>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        // Another member can be superseded while waiting for the last one.
        committed
            .into_iter()
            .map(|(fiber, generation)| {
                fiber.check_replacement(generation)?;
                Ok(FiberHandle {
                    fiber: Arc::downgrade(&fiber),
                    id: fiber.id,
                })
            })
            .collect()
    }

    // -----------------------------------------------------------------
    // Services
    // -----------------------------------------------------------------

    /// Publish or update a value under a name reserved by the current fiber.
    /// The value lasts for the execution, including when set in a nested effect.
    /// Use [`Self::provide`] for a provider with an independent lifetime.
    pub fn set_raw(
        &self,
        name: &str,
        value: Arc<dyn Any + Send + Sync>,
    ) -> Result<(), CordisError> {
        crate::reflect::set(self, name, value, crate::reflect::Write::Plain)
    }

    /// Typed convenience over [`Context::set_raw`].
    pub fn set<T: Send + Sync + 'static>(
        &self,
        name: &str,
        value: Arc<T>,
    ) -> Result<(), CordisError> {
        self.set_raw(name, value as Arc<dyn Any + Send + Sync>)
    }

    /// Publish or update a typed service declared by this fiber.
    pub fn set_service<S: ServiceSpec>(&self, value: Arc<S::Value>) -> Result<(), CordisError> {
        self.set(S::NAME, value)
    }

    /// Set an intercept override for a JSON service in this isolation group.
    /// Values are merged with layers for the same service key along the
    /// fiber chain, the nearest fiber winning. The entry is
    /// an effect of the current fiber — unload removes it — and never
    /// affects epochs or notifications (view-layer only).
    pub fn intercept(
        &self,
        name: impl Into<String>,
        value: impl Into<Value>,
    ) -> Result<(), CordisError> {
        let fiber = self.active_fiber("set an intercept")?;
        crate::reflect::set_intercept(&self.core, self, &fiber, name.into(), value.into())
    }

    /// Set a strongly-typed intercept metadata layer for an
    /// [`InterceptableService`] in this isolation group. Removed on unload.
    pub fn intercept_service<S: InterceptableService>(
        &self,
        value: S::Intercept,
    ) -> Result<(), CordisError> {
        let fiber = self.active_fiber("set a typed intercept")?;
        crate::reflect::set_service_intercept::<S>(&self.core, self, &fiber, value)
    }

    /// Resolve merged intercept metadata for an [`InterceptableService`]
    /// along this context's fiber chain, or `None` if no layer is registered.
    #[must_use]
    pub fn resolve_intercept<S: InterceptableService>(&self) -> Option<S::Intercept> {
        crate::reflect::resolve_service_intercept::<S>(&self.core, self)
    }

    /// Register a JSON service value schema. Every later write from
    /// any fiber in this isolation group must satisfy it, or the
    /// call fails with the validation diagnostics. The registration is
    /// an effect of the current fiber and dies with it.
    pub fn provide_schema(
        &self,
        name: impl Into<String>,
        schema: crate::schema::Schema,
    ) -> Result<(), CordisError> {
        let fiber = self.active_fiber("register a service schema")?;
        crate::reflect::provide_schema(&self.core, self, &fiber, name.into(), schema)
    }

    /// Resolve a service by name within this context's isolation group.
    pub fn get_raw(&self, name: &str) -> Option<Arc<dyn Any + Send + Sync>> {
        crate::reflect::resolve_value(&self.core, self, name)
    }

    /// Resolve a service and downcast to its concrete type.
    pub fn get<T: Send + Sync + 'static>(&self, name: &str) -> Option<Arc<T>> {
        self.get_raw(name)?.downcast::<T>().ok()
    }

    /// Resolve a strongly-typed service described by [`ServiceSpec`].
    #[must_use]
    pub fn service<S: ServiceSpec>(&self) -> Option<Arc<S::Value>> {
        self.get::<S::Value>(S::NAME)
    }

    /// Resolve a strongly-typed service paired with this calling [`Context`]
    /// for caller-scoped effect attribution.
    #[must_use]
    pub fn service_ref<S: ServiceSpec>(&self) -> Option<ServiceRef<S::Value>> {
        let svc = self.service::<S>()?;
        Some(ServiceRef::new(svc, self.clone()))
    }

    /// Resolve a [`Service`] only if its [`Service::check`] predicate accepts
    /// this calling context.
    #[must_use]
    pub fn service_checked<S: Service>(&self) -> Option<ServiceRef<S>> {
        let svc = self.service::<S>()?;
        svc.check(self).then(|| ServiceRef::new(svc, self.clone()))
    }

    /// Re-evaluate dependencies in this service's isolation group after an
    /// internal readiness change (for example, a connection recovering).
    /// A changed [`Service::check`] result can start or stop consumers.
    /// This emits the host's `service` event. Cordis `internal/service`
    /// announces only provider activation and withdrawal.
    pub fn notify_service(&self, name: &str) {
        crate::reflect::notify(self, &[(name.to_owned(), self.isolate_label(name))]);
    }

    /// Set a declared async RPC service whose methods receive
    /// the calling component's [`Context`] for caller-scoped effect attribution.
    pub fn set_rpc(
        &self,
        name: impl Into<String>,
        handler: AsyncRpcHandler,
    ) -> Result<(), CordisError> {
        let name = name.into();
        let rpc = Arc::new(RpcService::new(name.as_str(), handler));
        self.set(&name, rpc)
    }

    /// Publish an event-backed RPC endpoint for a language bridge. Replacing
    /// the value also removes its listener, even for a nested effect.
    pub fn set_rpc_event<FS, FA, Fut>(
        &self,
        name: &str,
        metadata: Value,
        sync_listener: FS,
        async_listener: FA,
    ) -> Result<(), CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        self.publish_rpc_event(name, metadata, sync_listener, async_listener, None)
    }

    /// Publish an RPC endpoint whose implementation can disappear before the
    /// owning context ends. The bridge registers the disposer before the
    /// write, so even a withdrawal during a notification can clear the value.
    /// Calling it earlier cancels the write. Later replacements and the
    /// owner's reservation survive. Dropping it leaves the value intact.
    pub fn set_revocable_rpc_event<FS, FA, Fut>(
        &self,
        name: &str,
        metadata: Value,
        sync_listener: FS,
        async_listener: FA,
        register: impl FnOnce(crate::Disposer),
    ) -> Result<(), CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let receipt = Arc::new(crate::reflect::PublicationReceipt::new());
        let revoke = Arc::clone(&receipt);
        let ctx = self.downgrade();
        let service = name.to_owned();
        register(Box::new(move || {
            let Some(current) = revoke.get_or_init(|| None) else {
                return;
            };
            if let Some(ctx) = ctx.upgrade() {
                crate::reflect::revoke(&ctx, &service, current);
            }
        }));
        self.publish_rpc_event(
            name,
            metadata,
            sync_listener,
            async_listener,
            Some(&receipt),
        )
    }

    fn publish_rpc_event<FS, FA, Fut>(
        &self,
        name: &str,
        metadata: Value,
        sync_listener: FS,
        async_listener: FA,
        receipt: Option<&crate::reflect::PublicationReceipt>,
    ) -> Result<(), CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let event = metadata["$rpc"]["event"]
            .as_str()
            .filter(|event| !event.is_empty())
            .ok_or_else(|| ComponentError::new("missing RPC event name"))?
            .to_owned();
        let key = ServiceKey::new(name, self.isolate_label(name));
        let handler = events::rpc_handler(key, sync_listener, async_listener);
        crate::reflect::publish(
            self,
            name,
            Arc::new(metadata),
            crate::reflect::Write::Rpc(event, handler),
            receipt,
        )
    }

    /// Invoke a method on a dynamic async RPC service, passing this context as
    /// the `caller`.
    ///
    /// Resolves the current [`Context::set_rpc`] or [`Context::set_rpc_event`]
    /// endpoint once per call, including Node `setRpc`. Ordinary listeners
    /// and JSON metadata alone cannot answer a service call.
    /// Use [`Self::bind_rpc`] to reject calls after a service is replaced.
    pub async fn call_rpc(
        &self,
        service: &str,
        method: impl Into<String>,
        args: Value,
    ) -> Result<Value, ComponentError> {
        let method = method.into();
        let publication = self.rpc_publication(service)?;
        crate::service::call_publication(self.clone(), service, publication, method, args).await
    }

    /// Invoke a dynamic service with a list of positional arguments.
    /// Event-backed methods receive the complete list, including a single
    /// array or null. A native method receives null for zero arguments, the
    /// value for one argument, and an array for multiple arguments.
    /// Use [`Self::call_rpc`] to pass an already encoded JSON payload.
    pub async fn call_rpc_positional(
        &self,
        service: &str,
        method: impl Into<String>,
        mut args: Vec<Value>,
    ) -> Result<Value, ComponentError> {
        let method = method.into();
        let publication = self.rpc_publication(service)?;
        // Adapt and dispatch against the same publication even during replacement.
        let payload = if publication.endpoint.is_some() || args.len() > 1 {
            Value::Array(args)
        } else {
            args.pop().unwrap_or(Value::Null)
        };
        crate::service::call_publication(self.clone(), service, publication, method, payload).await
    }

    fn rpc_publication(
        &self,
        service: &str,
    ) -> Result<Arc<crate::reflect::Publication>, ComponentError> {
        crate::reflect::resolve(&self.core, self, service)
            .and_then(|slot| slot.value.load_full())
            .ok_or_else(|| ComponentError::new(format!("rpc service `{service}` not available")))
    }

    /// Whether a value is currently available. A provider may satisfy a
    /// name-only injection before it publishes the first value.
    pub fn has(&self, name: &str) -> bool {
        crate::reflect::resolve(&self.core, self, name)
            .is_some_and(|binding| binding.value.load().is_some())
    }

    /// Whether a strongly-typed service is currently resolvable from this context.
    #[must_use]
    pub fn has_service<S: ServiceSpec>(&self) -> bool {
        crate::reflect::resolve(&self.core, self, S::NAME).is_some_and(|binding| {
            binding
                .value
                .load()
                .as_ref()
                .is_some_and(|v| v.data.is::<S::Value>())
        })
    }

    // -----------------------------------------------------------------
    // Events (raw, string-keyed)
    // -----------------------------------------------------------------

    /// The shared global event source backing this context's event methods.
    ///
    /// The returned emitter is bound to this context for listener
    /// ownership: listeners registered through it are effects of this
    /// context's fiber.
    pub fn events(&self) -> events::EventEmitter {
        events::EventEmitter::from_bus(self, self.core.events.clone(), "ctx")
    }

    /// The event source for component-lifecycle events (`fiber`, `replace`,
    /// `status`). Its listeners are effects of this context's fiber.
    pub fn component_events(&self) -> events::EventEmitter {
        events::EventEmitter::from_bus(self, self.core.registry_events.clone(), "ctx[components]")
    }

    /// Service registry events. Listeners belong to this context's fiber
    /// and see changes only in their isolation group for the service name.
    ///
    /// - `service` delivers `[name, value]` after dependency re-evaluation,
    ///   including explicit [`Self::notify_service`] calls. The value is
    ///   null for absent or non-JSON services.
    /// - `publication` delivers `[name]` on provider activation, withdrawal
    ///   and each assignment by a ready provider, including equal values
    ///   of any type. It does not trigger dependency re-evaluation.
    ///
    /// Treat `publication` as an invalidation. A listener can itself
    /// replace a value. Use [`Self::bind_service`] to read the current
    /// publication or detect its absence.
    ///
    /// The dispatch context preserves the notifying fiber, its intercepts
    /// and effect scope. It reads only ready registry entries, including
    /// during loading and teardown. Bind through the host's own context
    /// when future calls should carry the host's identity.
    pub fn service_events(&self) -> events::EventEmitter {
        events::EventEmitter::from_bus(self, self.core.service_events().clone(), "ctx[services]")
    }

    /// The event source for this fiber's `update` middleware chain. Each
    /// fiber owns a separate source, so one fiber's update handlers never
    /// observe another fiber's updates. Its listeners and middleware are
    /// effects of this context's fiber.
    pub fn fiber_events(&self) -> events::EventEmitter {
        let bus = self
            .fiber
            .upgrade()
            .map(|fiber| fiber.events())
            .unwrap_or_default();
        events::EventEmitter::from_bus(self, bus, "ctx.fiber")
    }

    /// Register a listener owned by this fiber. The listener's first argument
    /// is the context dispatching the event, with its own service isolation.
    /// Disposing the returned handle removes the listener.
    pub fn on<F>(&self, name: impl Into<String>, listener: F) -> Result<ListenerHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(listener),
            false,
        )
    }

    /// Register a listener that runs before previously registered ones.
    pub fn on_prepend<F>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<ListenerHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(listener),
            true,
        )
    }

    /// Register a listener that removes itself after the first dispatch.
    pub fn once<F>(&self, name: impl Into<String>, listener: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::once(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(listener),
        )
    }

    /// Register an asynchronous listener participating in [`Context::serial`]
    /// and [`Context::parallel`].
    pub fn on_async<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<ListenerHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on_async(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_async_json_listener(listener),
            false,
        )
    }

    /// Register an asynchronous listener before previously registered ones.
    pub fn on_async_prepend<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<ListenerHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on_async(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_async_json_listener(listener),
            true,
        )
    }

    /// Register a one-shot asynchronous listener.
    pub fn once_async<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::once_async(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_async_json_listener(listener),
        )
    }

    /// Register a dual-mode listener with both synchronous (`emit`/`bail`) and
    /// non-blocking asynchronous (`serial`/`parallel`) entry points. Used by
    /// out-of-process bridges (`yacordis-ipc`) to serve both sync and async
    /// callers without blocking async executors.
    pub fn on_dual<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_listener: FS,
        async_listener: FA,
    ) -> Result<ListenerHandle, CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on_dual(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(sync_listener),
            events::wrap_async_json_listener(async_listener),
            false,
        )
    }

    /// Prepend counterpart of [`Context::on_dual`].
    pub fn on_dual_prepend<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_listener: FS,
        async_listener: FA,
    ) -> Result<ListenerHandle, CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::on_dual(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(sync_listener),
            events::wrap_async_json_listener(async_listener),
            true,
        )
    }

    /// One-shot counterpart of [`Context::on_dual`].
    pub fn once_dual<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_listener: FS,
        async_listener: FA,
    ) -> Result<EffectHandle, CordisError>
    where
        FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
        FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        events::once_dual(
            &self.core,
            events::ListenerOwner::from_ctx(fiber, self),
            name.into(),
            events::wrap_json_listener(sync_listener),
            events::wrap_async_json_listener(async_listener),
        )
    }

    /// Subscribe to errors that cannot be returned to the caller (the
    /// counterpart of `ctx[Context.components].on('error', ...)` in cordis).
    ///
    /// The listener receives the context and handle of the fiber where the
    /// error occurred and a formatted message. Listener failures are dropped.
    /// The subscription is an effect of the current fiber and ends on unload.
    pub fn on_component_error<F>(&self, listener: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &FiberHandle, &str) + Send + Sync + 'static,
    {
        let fiber = self.active_fiber("register a component error listener")?;
        Ok(crate::registry::on_error(self, &fiber, Arc::new(listener)))
    }

    /// Dispatch an event: all listeners run in registration order,
    /// return values ignored.
    pub fn emit(&self, name: &str, args: &Value) {
        events::emit(&self.core, self, name, args);
    }

    /// Dispatch an event and return the first non-`None` listener result,
    /// short-circuiting synchronously (v4 `bail`).
    pub fn bail(&self, name: &str, args: &Value) -> Option<Value> {
        events::bail(&self.core, self, name, args)
    }

    /// Ask only `target`'s ready execution, passing this context as caller.
    /// This explicit filter uses `event` as the key for comparing the
    /// listener's isolation label with the caller's.
    /// A different runtime, an inactive target or no answer returns `None`.
    ///
    /// Only direct synchronous and dual listeners on [`Self::events`]
    /// participate. Registry hooks, RPC subscriptions and an async-only
    /// listener (including a one-shot) are left untouched. The first `Some`
    /// ends the dispatch. For a particular service publication use
    /// [`ServiceBinding::bail`](crate::ServiceBinding::bail).
    pub fn bail_on(&self, target: &FiberHandle, event: &str, args: &Value) -> Option<Value> {
        let label = self.isolate_label(event);
        events::bail_on(self, &target.fiber, event, args, |isolate| {
            isolate.label(event) == label
        })
    }

    /// Asynchronously dispatch an event sequentially to all listeners (sync
    /// and async) in registration order, short-circuiting on the first `Some`
    /// result (Cordis v4 `serial`).
    pub async fn serial(&self, name: &str, args: &Value) -> Option<Value> {
        events::serial(&self.core, self, name, args.clone()).await
    }

    /// Asynchronously dispatch an event concurrently to all listeners (sync
    /// and async) and wait for every listener to settle (Cordis v4 `parallel`).
    pub async fn parallel(&self, name: &str, args: &Value) {
        events::parallel(&self.core, self, name, args.clone()).await;
    }

    /// Register a middleware participating in [`Context::waterfall`].
    pub fn middleware<F>(&self, name: impl Into<String>, mw: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, Value, events::Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware(&self.core, self, &fiber, name.into(), Arc::new(mw), false)
    }

    /// Register a middleware that runs before previously registered
    /// ones on the same chain (upstream `{ prepend: true }`): among
    /// prepended entries the most recently registered runs first.
    pub fn middleware_prepend<F>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, Value, events::Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware(&self.core, self, &fiber, name.into(), Arc::new(mw), true)
    }

    /// Register an asynchronous middleware participating in
    /// [`Context::waterfall_async`].
    pub fn middleware_async<F, Fut>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value, events::AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware_async(
            &self.core,
            self,
            &fiber,
            name.into(),
            Arc::new(move |c, v, n| Box::pin(mw(c, v, n))),
            false,
        )
    }

    /// Register an asynchronous middleware before previously registered ones.
    pub fn middleware_async_prepend<F, Fut>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value, events::AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware_async(
            &self.core,
            self,
            &fiber,
            name.into(),
            Arc::new(move |c, v, n| Box::pin(mw(c, v, n))),
            true,
        )
    }

    /// Register a dual sync+async middleware participating in both
    /// [`Context::waterfall`] and [`Context::waterfall_async`].
    pub fn middleware_dual<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_mw: FS,
        async_mw: FA,
    ) -> Result<EffectHandle, CordisError>
    where
        FS: Fn(&Context, Value, events::Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
        FA: Fn(Context, Value, events::AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware_dual(
            &self.core,
            self,
            &fiber,
            name.into(),
            Arc::new(sync_mw),
            Arc::new(move |c, v, n| Box::pin(async_mw(c, v, n))),
            false,
        )
    }

    /// Register a dual sync+async middleware before previously registered ones.
    pub fn middleware_dual_prepend<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_mw: FS,
        async_mw: FA,
    ) -> Result<EffectHandle, CordisError>
    where
        FS: Fn(&Context, Value, events::Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
        FA: Fn(Context, Value, events::AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a middleware")?;
        events::middleware_dual(
            &self.core,
            self,
            &fiber,
            name.into(),
            Arc::new(sync_mw),
            Arc::new(move |c, v, n| Box::pin(async_mw(c, v, n))),
            true,
        )
    }

    /// Run the middleware chain registered under `name`, ending at
    /// `fallback` when every middleware delegated. A panicking middleware
    /// aborts the chain and surfaces as an error (never as a value).
    pub fn waterfall(
        &self,
        name: &str,
        init: Value,
        fallback: impl FnOnce(Value) -> Value,
    ) -> Result<Value, CordisError> {
        events::waterfall(&self.core, self, name, init, fallback)
    }

    /// Asynchronously run the middleware chain registered under `name`,
    /// awaiting both sync and async middlewares in registration order.
    pub async fn waterfall_async(
        &self,
        name: &str,
        init: Value,
        fallback: impl FnOnce(Value) -> Value + Send + 'static,
    ) -> Result<Value, CordisError> {
        events::waterfall_async(&self.core, self, name, init, fallback).await
    }

    /// Convenience for events carrying a single serializable argument.
    pub fn emit_args(&self, name: &str, args: impl serde::Serialize) {
        match serde_json::to_value(args) {
            Ok(value) => self.emit(name, &value),
            Err(_) => crate::registry::report_context_error(
                &self.core,
                self,
                "failed to serialize event args",
            ),
        }
    }

    // -----------------------------------------------------------------
    // Misc
    // -----------------------------------------------------------------

    /// Introspection: every component identity with installed fibers, and
    /// the state of each fiber. Hosts and debug UIs use this to answer
    /// "what is loaded right now?".
    pub fn installed_components(&self) -> Vec<ComponentSummary> {
        let registry = self.core.registry.lock().unwrap();
        registry.summaries()
    }

    /// Snapshot the registered fibers across all isolation groups in
    /// installation order, excluding the root. Handles observe later state
    /// changes without keeping a component or its runtime alive.
    pub fn fibers(&self) -> Vec<FiberHandle> {
        let mut handles = self.core.registry.lock().unwrap().handles();
        handles.sort_unstable_by_key(|handle| handle.id);
        handles
    }

    /// Introspection: every currently-provided service, across all
    /// isolation groups (labels are not part of the summary; compare by
    /// owner instead).
    pub fn provided_services(&self) -> Vec<ServiceSummary> {
        let store = self.core.store.load();
        store
            .values()
            .map(|impl_| ServiceSummary {
                name: impl_.name.clone(),
                owner: impl_.owner_name.clone(),
                active: impl_
                    .owner
                    .upgrade()
                    .map(|fiber| fiber.is_ready())
                    .unwrap_or(false),
            })
            .collect()
    }

    /// Introspection: groups of installed fibers that mutually wait for
    /// each other's declared provides — none of them can ever activate
    /// (the counterpart of cordis v4 issue #66, which pends silently).
    /// Empty unless [`Component::provides`](crate::Component::provides)
    /// declarations close a loop among pending fibers; the same groups
    /// are reported (once per shape) as they form.
    pub fn dependency_cycles(&self) -> Vec<Vec<String>> {
        crate::diagnose::dependency_cycles(&self.core)
    }

    /// Block until every lifecycle operation (sync and async) in the runtime
    /// has finished. Skipped on executor threads and in lifecycle or work
    /// completion callbacks. Async callers should prefer [`Context::quiesce_async`].
    pub fn quiesce(&self) {
        self.core.quiesce();
    }

    /// Non-blocking async counterpart of [`Context::quiesce`]: awaits until
    /// every sync and async lifecycle operation in this runtime has settled.
    pub async fn quiesce_async(&self) {
        self.core.quiesce_async().await;
    }

    /// Dispose every installed component fiber in reverse installation
    /// order (root effects survive; this is a teardown helper for hosts
    /// and tests).
    pub fn dispose_all(&self) {
        let mut fibers: Vec<Arc<Fiber>> = {
            let registry = self.core.registry.lock().unwrap();
            registry.all_fibers()
        };
        // Later installations revert first — the global counterpart of the
        // per-fiber reverse-registration discipline. Fiber ids are handed
        // out in installation order.
        fibers.sort_by_key(|fiber| std::cmp::Reverse(fiber.id));
        for fiber in fibers {
            fiber.dispose(&self.core);
        }
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

impl Core {
    fn can_wait_for_quiescence(&self) -> bool {
        // A parent lifecycle operation can itself be waiting for a
        // completion callback to finish installing a child.
        !crate::fiber::executing_op_on_this_thread()
            && !crate::fiber::in_fiber_lifecycle()
            && !crate::reflect::in_batch(self)
            && !crate::work::in_completion_callback()
            && !self.must_yield()
    }

    /// Wait only for synchronous lifecycle ops in this runtime.
    pub(crate) fn quiesce_sync_only(self: &Arc<Self>) {
        if !self.can_wait_for_quiescence() {
            return;
        }
        if self.pending_ops.wait(crate::fiber::QUIESCE_TIMEOUT) {
            return;
        }
        self.report_quiesce_timeout();
    }

    /// Wait until every scheduled lifecycle op (sync and async) in the
    /// runtime has finished executing.
    pub(crate) fn quiesce(self: &Arc<Self>) {
        if !self.can_wait_for_quiescence() {
            return;
        }
        let started = Instant::now();
        loop {
            if self.pending_ops.load() <= 0 && self.async_pending_ops.load() <= 0 {
                return;
            }
            let elapsed = started.elapsed();
            if elapsed >= crate::fiber::QUIESCE_TIMEOUT {
                break;
            }
            let remaining = crate::fiber::QUIESCE_TIMEOUT.saturating_sub(elapsed);
            if self.pending_ops.load() > 0 && !self.pending_ops.wait(remaining) {
                break;
            }
            let elapsed = started.elapsed();
            if elapsed >= crate::fiber::QUIESCE_TIMEOUT {
                if self.pending_ops.load() <= 0 && self.async_pending_ops.load() <= 0 {
                    return;
                }
                break;
            }
            let remaining = crate::fiber::QUIESCE_TIMEOUT.saturating_sub(elapsed);
            if self.async_pending_ops.load() > 0 && !self.async_pending_ops.wait(remaining) {
                break;
            }
        }
        self.report_quiesce_timeout();
    }

    pub(crate) async fn quiesce_async(self: &Arc<Self>) {
        loop {
            if self.pending_ops.load() <= 0 && self.async_pending_ops.load() <= 0 {
                return;
            }
            if self.pending_ops.load() > 0 {
                self.pending_ops.wait_async().await;
            }
            if self.async_pending_ops.load() > 0 {
                self.async_pending_ops.wait_async().await;
            }
        }
    }

    fn report_quiesce_timeout(self: &Arc<Self>) {
        let report = {
            let registry = self.registry.lock().unwrap();
            registry
                .all_fibers()
                .iter()
                .map(|f| {
                    format!(
                        "{}[{}]state={:?} idle={}",
                        f.name,
                        f.id,
                        f.state(),
                        f.schedule_debug_idle()
                    )
                })
                .collect::<Vec<_>>()
                .join(", ")
        };
        crate::registry::report_error(
            self,
            &self.root,
            format!(
                "quiesce gave up after {:?} with pending_ops={}+{}; fibers=[{report}]",
                crate::fiber::QUIESCE_TIMEOUT,
                self.pending_ops.load(),
                self.async_pending_ops.load(),
            ),
        );
    }
}

/// Handle that removes a listener (an alias: listeners *are* effects).
pub type ListenerHandle = EffectHandle;

/// Summary of one installed component fiber.
#[derive(Clone, Debug)]
pub struct FiberSummary {
    /// The fiber id.
    pub id: u64,
    /// The component name (or `anonymous`).
    pub name: String,
    /// Current lifecycle state.
    pub state: FiberState,
}

/// Summary of one component identity and its installed fibers.
#[derive(Clone, Debug)]
pub struct ComponentSummary {
    /// Component name, when declared.
    pub name: Option<String>,
    /// Every fiber installed from this component.
    pub fibers: Vec<FiberSummary>,
}

/// Summary of one provided service.
#[derive(Clone, Debug)]
pub struct ServiceSummary {
    /// Service name.
    pub name: String,
    /// Name of the owning component fiber.
    pub owner: String,
    /// Whether the owner fiber is currently active.
    pub active: bool,
}

/// Handle onto an installed component fiber: inspect state, hot-update its
/// config, restart, or dispose (dynamic uninstall).
#[derive(Clone)]
pub struct FiberHandle {
    pub(crate) fiber: Weak<Fiber>,
    /// Id assigned at install time, retained without upgrading the weak
    /// reference even after the fiber is disposed and collected.
    pub(crate) id: u64,
}

impl FiberHandle {
    pub(crate) fn upgrade(&self) -> Option<Arc<Fiber>> {
        self.fiber.upgrade()
    }

    // Another reader can hold the allocation past the last Context. Pin the
    // runtime before a lifecycle operation constructs any callback contexts.
    fn target(&self) -> Option<(Arc<Fiber>, Arc<Core>)> {
        let fiber = self.upgrade()?;
        let core = fiber.core.get()?.upgrade()?;
        Some((fiber, core))
    }

    fn require(&self, action: &'static str) -> Result<(Arc<Fiber>, Arc<Core>), CordisError> {
        self.target().ok_or(CordisError::InactiveContext {
            action,
            fiber: None,
        })
    }

    /// The fiber id, preserved across disposal and after the fiber object
    /// is collected. The `Option` signature is retained for callers.
    pub fn id(&self) -> Option<u64> {
        Some(self.id)
    }

    /// The component name, or `None` when the fiber is gone.
    pub fn name(&self) -> Option<String> {
        self.upgrade().map(|f| f.name.clone())
    }

    /// Source location where this fiber was installed, captured via
    /// `#[track_caller]`.
    #[must_use]
    pub fn installed_at(&self) -> Option<&'static Location<'static>> {
        self.upgrade().map(|f| f.installed_at)
    }

    /// Logical component installation stack from this fiber up to the root.
    #[must_use]
    pub fn component_stack(&self) -> Vec<ComponentFrame> {
        self.upgrade()
            .map(|f| f.component_stack())
            .unwrap_or_default()
    }

    /// Current lifecycle state; [`FiberState::Disposed`] once gone.
    pub fn state(&self) -> FiberState {
        match self.upgrade() {
            Some(fiber) => fiber.state(),
            None => FiberState::Disposed,
        }
    }

    /// Cancellation token for the current execution of this fiber,
    /// cancelled as soon as the fiber starts unloading (or fails and rolls
    /// back). Dropping the fiber with its runtime also cancels the token.
    /// Returns an already-cancelled token when the fiber is not live.
    pub fn signal(&self) -> crate::work::CancellationToken {
        let Some(fiber) = self.upgrade() else {
            return crate::work::CancellationToken::cancelled();
        };
        let mut inner = fiber.lock_inner();
        if !inner.is_live() {
            return crate::work::CancellationToken::cancelled();
        }
        inner
            .signal
            .get_or_insert_with(crate::work::CancellationToken::new)
            .clone()
    }

    /// Whether the fiber is currently active.
    pub fn is_active(&self) -> bool {
        self.state() == FiberState::Active
    }

    /// Read the fiber's state and blockers together. A pending fiber can
    /// have both [`FiberSnapshot::missing`] dependencies and
    /// [`FiberSnapshot::conflicts`] over declared service names. Inspect
    /// both lists even when one is nonempty. For an observation after
    /// in-flight lifecycle work finishes, use [`Self::settled`].
    pub fn snapshot(&self) -> FiberSnapshot {
        match self.upgrade() {
            Some(fiber) => fiber.snapshot(),
            None => FiberSnapshot::disposed(),
        }
    }

    /// Wait until this fiber's in-flight load, unload or disposal finishes,
    /// or `timeout` elapses, then return its snapshot. A pending fiber
    /// waiting for services is settled; a disposal whose teardown has not
    /// finished is not. Called on the fiber's own lifecycle thread, it
    /// returns the current snapshot without waiting for itself.
    pub fn settle(&self, timeout: Duration) -> FiberSnapshot {
        match self.upgrade() {
            Some(fiber) => fiber.settle(timeout),
            None => FiberSnapshot::disposed(),
        }
    }

    /// Whether the fiber accepts new effects and tasks: it is active, or
    /// its component body is running (even after disposal was requested
    /// for the current load). Pending, failed, unloading and disposed
    /// fibers are not live.
    pub fn is_live(&self) -> bool {
        self.upgrade().map(|f| f.is_live()).unwrap_or(false)
    }

    /// Whether the fiber currently provides its services.
    pub fn is_ready(&self) -> bool {
        self.upgrade().map(|f| f.is_ready()).unwrap_or(false)
    }

    /// Snapshot the tree of live effects owned by this fiber
    /// (Cordis v4 `fiber.getEffects()`).
    #[must_use]
    pub fn effects(&self) -> Vec<crate::effect::EffectMetadata> {
        let Some(fiber) = self.upgrade() else {
            return Vec::new();
        };
        let batches = fiber.inner.lock().unwrap().batches.clone();
        batches.iter().filter_map(EffectHandle::metadata).collect()
    }

    /// Detach `effect` from this fiber's automatic teardown tree while
    /// preserving manual [`EffectHandle::dispose`] (Cordis v4 `fiber.leak()`).
    /// Returns `true` if the effect belonged to this fiber and was detached.
    pub fn leak(&self, effect: &EffectHandle) -> bool {
        let Some(fiber) = self.upgrade() else {
            return false;
        };
        if !effect.belongs_to(&fiber) {
            return false;
        }
        let target_id = effect.id();
        let batches = {
            let mut inner = fiber.lock_inner();
            if let Some(pos) = inner.batches.iter().position(|b| b.id() == target_id) {
                inner.batches.remove(pos);
                return true;
            }
            inner.batches.clone()
        };
        batches.into_iter().any(|b| b.detach_child(target_id))
    }

    /// Whether disposal has been requested, including while it still waits
    /// for the lifecycle gate or for teardown to finish.
    pub fn is_disposed(&self) -> bool {
        self.upgrade().map(|f| f.is_disposed()).unwrap_or(true)
    }

    /// Return `true` when the fiber reaches `state`. Return `false` on timeout
    /// or when the fiber is disposed while waiting for a different state.
    /// This wait does not keep the fiber alive. A dropped fiber counts as
    /// [`FiberState::Disposed`].
    /// The eventually-consistent counterpart of `state()` for use under
    /// concurrent lifecycle activity (sync counterpart of awaiting v4's
    /// fiber `inertia`).
    pub fn wait_for(&self, state: FiberState, timeout: Duration) -> bool {
        match self.upgrade() {
            Some(fiber) => fiber.wait_for(state, timeout),
            None => state == FiberState::Disposed,
        }
    }

    /// The failure message when the fiber is in `Failed` state.
    pub fn error(&self) -> Option<String> {
        let fiber = self.upgrade()?;
        let inner = fiber.inner.lock().unwrap();
        inner
            .error
            .as_ref()
            .or(inner.config_error.as_ref())
            .map(|e| e.to_string())
    }

    /// The fiber's raw config, before schema default resolution.
    pub fn config(&self) -> Option<Value> {
        let fiber = self.upgrade()?;
        Some(fiber.inner.lock().unwrap().config.clone())
    }

    /// Update the config and restart the fiber (v4 `fiber.update`).
    /// Clears a previous failure. Listeners on `internal/update` may
    /// transform the config through the middleware chain. When the
    /// component declares a schema, the (waterfall-transformed) config is
    /// validated first. A rejected config leaves the current execution intact.
    /// During loading, success queues the validated config. After publication
    /// the fiber applies the newest valid request. Use [`Self::update_async`]
    /// to observe completion, supersession or disposal.
    pub fn update(&self, config: impl Into<Value>) -> Result<(), CordisError> {
        let (fiber, _core) = self.require("update a fiber")?;
        fiber.update_config(config.into())
    }

    /// Non-blocking async counterpart of [`FiberHandle::settle`]: awaits until
    /// all in-flight validation, loading, updating, or unloading finishes.
    /// If the fiber is dropped, the snapshot reports [`FiberState::Disposed`].
    pub fn settled(&self) -> BoxFuture<'static, FiberSnapshot> {
        match self.upgrade() {
            Some(fiber) => fiber.settled(),
            None => Box::pin(async { FiberSnapshot::disposed() }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::wait_for`], without
    /// a timeout. Disposal ends the wait even when another state was requested.
    pub fn wait_for_async(&self, state: FiberState) -> BoxFuture<'static, bool> {
        match self.upgrade() {
            Some(fiber) => fiber.wait_for_async(state),
            None => Box::pin(async move { state == FiberState::Disposed }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::update`].
    /// When awaited from the fiber's own loading execution, a queued update
    /// returns after validation so that execution can finish publishing.
    pub fn update_async(
        &self,
        config: impl Into<Value>,
    ) -> BoxFuture<'static, Result<(), CordisError>> {
        let config = config.into();
        match self.require("update a fiber") {
            Ok((fiber, _core)) => fiber.update_config_async(config),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::set_inject`].
    pub fn set_inject_async(&self, inject: Inject) -> BoxFuture<'static, Result<(), CordisError>> {
        match self.require("set inject on a fiber") {
            Ok((fiber, core)) => fiber.set_inject_async(&core, inject),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::restart`].
    pub fn restart_async(&self) -> BoxFuture<'static, Result<(), CordisError>> {
        match self.require("restart a fiber") {
            Ok((fiber, core)) => fiber.restart_async(&core),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Cancel in-flight work and await full teardown. Once polled, dropping
    /// this waiter leaves cleanup running. Concurrent callers wait for the
    /// same teardown and only the first request returns `true`.
    /// A lifecycle callback that still holds the target through its own
    /// dependency chain receives the request result immediately. Teardown
    /// finishes once that callback returns and releases the bindings.
    pub fn dispose_async(&self) -> BoxFuture<'static, bool> {
        match self.target() {
            Some((fiber, core)) => fiber.dispose_async(&core),
            None => Box::pin(async { false }),
        }
    }

    /// Replace this fiber's declared dependencies (v4 `fiber.setInject`).
    ///
    /// An active execution whose required bindings are all still valid is
    /// kept (removed or reordered declarations do not reload it). Otherwise
    /// the execution unloads first and loads again once its required services
    /// are available. A failed fiber stays failed; a disposed fiber is
    /// rejected with [`CordisError::InactiveContext`].
    pub fn set_inject(&self, inject: Inject) -> Result<(), CordisError> {
        let (fiber, core) = self.require("set inject on a fiber")?;
        let result = fiber.set_inject(&core, inject);
        core.quiesce_sync_only();
        result
    }

    /// Stop and start the fiber with the current config.
    pub fn restart(&self) -> Result<(), CordisError> {
        let (fiber, core) = self.require("restart a fiber")?;
        let result = fiber.restart(&core);
        core.quiesce_sync_only();
        result
    }

    /// Dispose the fiber: every effect is reverted in reverse order and
    /// dependent fibers deactivate. Returns false if already disposed.
    ///
    /// Synchronous cleanup runs inline where possible. From a callback, an
    /// executor thread or during an asynchronous load, `true` can mean the
    /// request was accepted while cleanup continues. Use
    /// [`FiberHandle::dispose_async`] or [`FiberHandle::settled`] for completion.
    pub fn dispose(&self) -> bool {
        match self.target() {
            Some((fiber, core)) => {
                let disposed = fiber.dispose(&core);
                core.quiesce_sync_only();
                disposed
            }
            None => false,
        }
    }
}

impl std::fmt::Debug for FiberHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.name() {
            Some(name) => write!(f, "FiberHandle <{}#{}>", name, self.id),
            None => write!(f, "FiberHandle <disposed#{}>", self.id),
        }
    }
}
