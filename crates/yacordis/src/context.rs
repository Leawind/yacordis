//! The context: a single intermediary for effects and coeffects.
//!
//! A `Context` is a cheap handle (clone it freely) pairing the shared
//! [`Core`] with the fiber whose scope it belongs to. Service resolution
//! is one rule: look up the name under this context's isolation label,
//! and accept it when the provider is active or is the requesting fiber
//! itself.

use std::any::Any;
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::panic::Location;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::async_rt::BoxFuture;
use crate::component::{
    AsyncAdapter, AsyncComponent, Component, DeclaredComponent, Inject, TypedAdapter,
    TypedAsyncAdapter, TypedAsyncComponent, TypedComponent,
};
use crate::cow_map::CowMap;
use crate::effect::{EffectHandle, attach_effect_ctx};
use crate::error::{ComponentError, ComponentFrame, ComponentResult, CordisError};
use crate::events;
use crate::fiber::{
    Fiber, FiberSnapshot, FiberState, LifecycleMailbox, ServiceImpl, disposal_disposer,
};
use crate::registry::{Registry, component_key};
use crate::service::{
    AsyncRpcHandler, InterceptableService, RpcService, Service, ServiceComponent, ServiceRef,
    ServiceSpec,
};
use crate::work::WorkExecutor;

/// Identity of one isolation group for a service name. Every
/// [`Context::isolate`] derivation mints a fresh non-zero id; `0` is the
/// shared default group across the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IsolateLabel(u64);

impl IsolateLabel {
    pub(crate) const SHARED: Self = Self(0);

    pub(crate) fn fresh() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Name → label map, carried by contexts and captured by fibers at
/// install time. Un-isolated contexts allocate nothing.
#[derive(Clone, Default)]
pub(crate) struct IsolateMap(Option<Arc<HashMap<Arc<str>, IsolateLabel>>>);

impl IsolateMap {
    pub(crate) fn label(&self, name: &str) -> IsolateLabel {
        match &self.0 {
            None => IsolateLabel::SHARED,
            Some(map) => map.get(name).copied().unwrap_or(IsolateLabel::SHARED),
        }
    }

    pub(crate) fn isolated(&self, name: &str) -> Self {
        let mut labels = match &self.0 {
            Some(existing) => (**existing).clone(),
            None => HashMap::with_capacity(1),
        };
        labels.insert(Arc::from(name), IsolateLabel::fresh());
        Self(Some(Arc::new(labels)))
    }
}

/// Borrowed view over a `(name, label)` store key so lookups never allocate.
pub(crate) trait ServiceKeyRef {
    fn name(&self) -> &str;
    fn label(&self) -> IsolateLabel;
}

impl PartialEq for dyn ServiceKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.label() == other.label() && self.name() == other.name()
    }
}

impl Eq for dyn ServiceKeyRef + '_ {}

impl Hash for dyn ServiceKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.label().hash(state);
        self.name().hash(state);
    }
}

/// Store key: a service name **within one isolation group**.
#[derive(Clone, Debug)]
pub(crate) struct ServiceKey {
    pub name: Arc<str>,
    pub label: IsolateLabel,
}

impl ServiceKey {
    pub(crate) fn new(name: impl Into<Arc<str>>, label: IsolateLabel) -> Self {
        Self {
            name: name.into(),
            label,
        }
    }
}

impl ServiceKeyRef for ServiceKey {
    fn name(&self) -> &str {
        &self.name
    }

    fn label(&self) -> IsolateLabel {
        self.label
    }
}

impl PartialEq for ServiceKey {
    fn eq(&self, other: &Self) -> bool {
        (self as &dyn ServiceKeyRef) == (other as &dyn ServiceKeyRef)
    }
}

impl Eq for ServiceKey {}

impl Hash for ServiceKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self as &dyn ServiceKeyRef).hash(state);
    }
}

impl<'a> Borrow<dyn ServiceKeyRef + 'a> for ServiceKey {
    fn borrow(&self) -> &(dyn ServiceKeyRef + 'a) {
        self
    }
}

pub(crate) struct ServiceLookup<'a>(pub(crate) &'a str, pub(crate) IsolateLabel);

impl ServiceKeyRef for ServiceLookup<'_> {
    fn name(&self) -> &str {
        self.0
    }

    fn label(&self) -> IsolateLabel {
        self.1
    }
}

pub(crate) struct Core {
    hook_sn: AtomicU64,
    pub(crate) root: Arc<Fiber>,
    pub(crate) registry: Mutex<Registry>,
    pub(crate) events: Arc<events::EventBus>,
    pub(crate) registry_events: Arc<events::EventBus>,
    pub(crate) service_events: Arc<events::EventBus>,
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
            service_events: events::EventBus::new(),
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
    /// Explicit enclosing effect batch collecting nested registrations across
    /// `.await` points and threads.
    pub(crate) scope: Option<EffectHandle>,
    /// Caller context captured on service/listener entry for caller-scoped
    /// effect attribution.
    pub(crate) caller: Option<Arc<Context>>,
}

impl Context {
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
            scope: None,
            caller: None,
        }
    }

    /// Derive a context that isolates one service name: components installed
    /// through the derived context see a **different** instance of that
    /// service than the rest of the runtime (cordis `ctx.isolate`).
    ///
    /// The same component can therefore be installed several times, each
    /// instance wired to its own instance of the isolated service.
    pub fn isolate(&self, name: impl AsRef<str>) -> Context {
        Context {
            core: self.core.clone(),
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.isolated(name.as_ref()),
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
            scope: self.scope.clone(),
            caller: Some(Arc::new(caller)),
        }
    }

    /// The calling component's context, when invoked through a caller-bound
    /// service or attributed handler.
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

    /// The current fiber, requiring it to be live: active or executing its
    /// body, not unloading, and not already subject to disposal. A load
    /// whose disposal started still accepts registrations for the current
    /// round so they are cleaned up by its teardown.
    pub(crate) fn active_fiber(&self, action: &'static str) -> Result<Arc<Fiber>, CordisError> {
        match self.fiber.upgrade() {
            Some(fiber) => {
                if fiber.is_live() {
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
        let name = component.name().unwrap_or("anonymous").to_owned();

        let key = component_key(&component);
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
        self.core.registry.lock().unwrap().install(key, &fiber);
        attach_effect_ctx(self, &parent, handle);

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
    /// recovers. After the call, `old` is no longer a registered component
    /// identity: installing it again starts a fresh runtime.
    ///
    /// Returns handles to the affected fibers. Body failures land on the
    /// fiber ([`FiberState::Failed`]); the first such error is returned.
    pub fn replace_component(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        let key = component_key(&old);
        let fibers = {
            let registry = self.core.registry.lock().unwrap();
            registry.fibers_of(&key)
        }
        .ok_or_else(|| {
            CordisError::ComponentError(ComponentError(
                "replace_component: component is not installed".into(),
            ))
        })?;
        let mut handles = Vec::new();
        let mut first_error = None;
        for fiber in fibers {
            if let Err(err) = fiber.replace_component(&self.core, &key, new.clone()) {
                first_error.get_or_insert(err);
            }
            handles.push(FiberHandle {
                fiber: Arc::downgrade(&fiber),
                id: fiber.id,
            });
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(handles),
        }
    }

    /// Non-blocking async counterpart of [`Context::replace_component`].
    pub async fn replace_component_async(
        &self,
        old: Arc<dyn Component>,
        new: Arc<dyn Component>,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        let key = component_key(&old);
        let fibers = {
            let registry = self.core.registry.lock().unwrap();
            registry.fibers_of(&key)
        }
        .ok_or_else(|| {
            CordisError::ComponentError(ComponentError(
                "replace_component: component is not installed".into(),
            ))
        })?;
        let mut handles = Vec::new();
        let mut first_error = None;
        for fiber in fibers {
            if let Err(err) = fiber
                .replace_component_async(&self.core, key.clone(), new.clone())
                .await
            {
                first_error.get_or_insert(err);
            }
            handles.push(FiberHandle {
                fiber: Arc::downgrade(&fiber),
                id: fiber.id,
            });
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(handles),
        }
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
    pub fn notify_service(&self, name: &str) {
        crate::reflect::notify(&self.core, &[(name.to_owned(), self.isolate_label(name))]);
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
        let event = metadata["$rpc"]["event"]
            .as_str()
            .filter(|event| !event.is_empty())
            .ok_or_else(|| ComponentError::new("missing RPC event name"))?
            .to_owned();
        let handler = events::HookFn::Dual {
            sync: events::wrap_json_listener(sync_listener),
            async_fn: events::wrap_async_json_listener(async_listener),
        };
        crate::reflect::set(
            self,
            name,
            Arc::new(metadata),
            crate::reflect::Write::Rpc(event, handler),
        )
    }

    /// Invoke a method on a dynamic async RPC service, passing this context as
    /// the `caller`.
    ///
    /// Resolves both native [`Context::set_rpc`] services and `$rpc`-backed
    /// cross-language services (such as `@yacordis/sdk`'s `setRpc`).
    pub async fn call_rpc(
        &self,
        service: &str,
        method: impl Into<String>,
        args: Value,
    ) -> Result<Value, ComponentError> {
        let method = method.into();
        if let Some(rpc) = self.get::<RpcService>(service) {
            return rpc.call(self.clone(), method, args).await;
        }
        if let Some(meta) = self.get::<Value>(service) {
            if let Some(event) = meta
                .get("$rpc")
                .and_then(|r| r.get("event"))
                .and_then(Value::as_str)
            {
                let payload = serde_json::json!({ "method": method, "args": args });
                let reply = self.serial(event, &payload).await.ok_or_else(|| {
                    ComponentError::new(format!(
                        "rpc service `{service}` did not respond to `{method}`"
                    ))
                })?;
                if reply.get("ok").and_then(Value::as_bool) == Some(true) {
                    return Ok(reply.get("value").cloned().unwrap_or(Value::Null));
                }
                let message = reply
                    .get("error")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("rpc call `{service}.{method}` failed"));
                return Err(ComponentError::new(message));
            }
        }
        Err(ComponentError::new(format!(
            "rpc service `{service}` not available"
        )))
    }

    /// Whether a service is currently resolvable from this context.
    pub fn has(&self, name: &str) -> bool {
        crate::reflect::resolve(&self.core, self, name).is_some()
    }

    /// Whether a strongly-typed service is currently resolvable from this context.
    #[must_use]
    pub fn has_service<S: ServiceSpec>(&self) -> bool {
        self.has(S::NAME)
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

    /// The event source for service events (`service`). Its listeners are
    /// effects of this context's fiber and keep the registering context's
    /// isolation group.
    pub fn service_events(&self) -> events::EventEmitter {
        events::EventEmitter::from_bus(self, self.core.service_events.clone(), "ctx[services]")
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

    /// Register a listener; returns a handle that removes it when called.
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

    fn require(&self, action: &'static str) -> Result<Arc<Fiber>, CordisError> {
        self.upgrade().ok_or(CordisError::InactiveContext {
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
    /// back). Returns an already-cancelled token when the fiber is not
    /// live.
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

    /// Snapshot of the fiber's lifecycle, including missing required
    /// services while pending, the failure reason while failed, and any
    /// load or teardown phase in flight.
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

    /// Whether disposal has been requested, including while it still waits
    /// for the lifecycle gate or for teardown to finish.
    pub fn is_disposed(&self) -> bool {
        self.upgrade().map(|f| f.is_disposed()).unwrap_or(true)
    }

    /// Block until the fiber reaches `state`, or `false` on timeout.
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
    /// validated and resolved first; a rejected config is an error and
    /// the fiber keeps its previous config and state.
    pub fn update(&self, config: impl Into<Value>) -> Result<(), CordisError> {
        let fiber = self.require("update a fiber")?;
        fiber.update_config(config.into())
    }

    /// Non-blocking async counterpart of [`FiberHandle::settle`]: awaits until
    /// all in-flight validation, loading, updating, or unloading finishes.
    pub fn settled(&self) -> BoxFuture<'static, FiberSnapshot> {
        match self.upgrade() {
            Some(fiber) => fiber.settled(),
            None => Box::pin(async { FiberSnapshot::disposed() }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::wait_for`].
    pub fn wait_for_async(&self, state: FiberState) -> BoxFuture<'static, bool> {
        match self.upgrade() {
            Some(fiber) => fiber.wait_for_async(state),
            None => Box::pin(async move { state == FiberState::Disposed }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::update`].
    pub fn update_async(
        &self,
        config: impl Into<Value>,
    ) -> BoxFuture<'static, Result<(), CordisError>> {
        let config = config.into();
        match self.require("update a fiber") {
            Ok(fiber) => fiber.update_config_async(config),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::set_inject`].
    pub fn set_inject_async(&self, inject: Inject) -> BoxFuture<'static, Result<(), CordisError>> {
        match self.require("set inject on a fiber") {
            Ok(fiber) => {
                let core = fiber.ctx().core;
                fiber.set_inject_async(&core, inject)
            }
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Non-blocking async counterpart of [`FiberHandle::restart`].
    pub fn restart_async(&self) -> BoxFuture<'static, Result<(), CordisError>> {
        match self.require("restart a fiber") {
            Ok(fiber) => {
                let core = fiber.ctx().core;
                fiber.restart_async(&core)
            }
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    /// Cancel in-flight work and await full teardown. Once polled, dropping
    /// this waiter leaves cleanup running. Concurrent callers wait for the
    /// same teardown and only the first request returns `true`.
    pub fn dispose_async(&self) -> BoxFuture<'static, bool> {
        match self.upgrade() {
            Some(fiber) => {
                let core = fiber.ctx().core;
                fiber.dispose_async(&core)
            }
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
        let fiber = self.require("set inject on a fiber")?;
        let core = fiber.ctx().core;
        let result = fiber.set_inject(&core, inject);
        core.quiesce_sync_only();
        result
    }

    /// Stop and start the fiber with the current config.
    pub fn restart(&self) -> Result<(), CordisError> {
        let fiber = self.require("restart a fiber")?;
        let core = fiber.ctx().core;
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
        match self.upgrade() {
            Some(fiber) => {
                let core = fiber.ctx().core;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::hash_map::DefaultHasher;

    #[test]
    fn service_key_and_lookup_hash_identically() {
        let label = IsolateLabel::fresh();
        let owned = ServiceKey::new("database", label);
        let lookup = ServiceLookup("database", label);
        let mut h1 = DefaultHasher::new();
        owned.hash(&mut h1);
        let mut h2 = DefaultHasher::new();
        (&lookup as &dyn ServiceKeyRef).hash(&mut h2);
        assert_eq!(h1.finish(), h2.finish());

        let mut map = HashMap::new();
        map.insert(owned, 42usize);
        assert_eq!(map.get(&lookup as &dyn ServiceKeyRef), Some(&42));
        let other_label = ServiceLookup("database", IsolateLabel::SHARED);
        assert_eq!(map.get(&other_label as &dyn ServiceKeyRef), None);
    }
}
