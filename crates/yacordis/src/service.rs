//! Strongly-typed service descriptors, lifecycle-managed [`Service`]
//! components, caller-bound [`ServiceRef`] handles, and dynamic async RPC
//! services.
//!
//! A [`ServiceSpec`] binds a service name to its concrete Rust type at compile
//! time so lookups and provisions cannot mismatch names and types. Services
//! that also support layered per-context overrides (upstream `Service<T>`
//! intercept metadata) implement [`InterceptableService`].
//!
//! Implementing [`Service`] mirrors upstream Cordis's `class Service` pattern
//! idiomatically in Rust: `start` / `start_async`, `stop`, `check`, and
//! automatic reservation and publication of `ServiceSpec::NAME`.

use std::ops::Deref;
use std::sync::{Arc, Weak};

use serde_json::Value;

use crate::async_rt::{BoxFuture, MaybeAsync};
use crate::component::{Component, Inject};
use crate::context::{Context, WeakContext};
use crate::effect::EffectOutcome;
use crate::error::{ComponentError, ComponentResult};
use crate::fiber::Fiber;
use crate::reflect::{self, Publication};
use crate::schema::Schema;

/// The predicate is stateless. It inspects the current value, including
/// after a subsequent set_service, and the requesting fiber's context.
pub(crate) type ServiceCheck = fn(&(dyn std::any::Any + Send + Sync), &Context) -> bool;

fn publish_service<S: Service>(ctx: &Context, service: Arc<S>) -> ComponentResult {
    crate::reflect::set(
        ctx,
        S::NAME,
        service,
        crate::reflect::Write::Checked(|value, caller| {
            value
                .downcast_ref::<S>()
                .is_some_and(|svc| svc.check(caller))
        }),
    )?;
    Ok(())
}

/// Compile-time descriptor pairing a service name with its concrete value type.
pub trait ServiceSpec: 'static {
    /// Service name in the runtime store.
    const NAME: &'static str;
    /// Concrete service value type stored behind `Arc<Self::Value>`.
    type Value: Send + Sync + 'static;
}

/// A [`ServiceSpec`] that supports layered, fiber-scoped intercept metadata.
///
/// Layers are merged from farthest ancestor (lowest precedence) to nearest
/// fiber (highest precedence).
pub trait InterceptableService: ServiceSpec {
    /// Intercept metadata type.
    type Intercept: Clone + Send + Sync + 'static;

    /// Merge intercept layers ordered from lowest to highest precedence.
    fn merge_intercept(layers: &[&Self::Intercept]) -> Self::Intercept;
}

/// Lifecycle-managed Cordis service (Rust counterpart of upstream `class Service`).
///
/// Install with [`Context::register_service`] or [`ServiceComponent::new`]:
/// the runtime registers [`Service::stop`] as a revertible effect, runs
/// [`Service::start_async`] (or [`Service::start`]), and provides the service
/// under `S::NAME`.
pub trait Service: ServiceSpec<Value = Self> + Sized + Send + Sync + 'static {
    /// Declared service dependencies required before starting.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Optional config schema validated before starting.
    fn schema(&self) -> Option<Schema> {
        None
    }

    /// Compatibility / readiness predicate for the requesting context. The
    /// runtime evaluates it when staging a dependency. After a readiness
    /// change, call [`Context::notify_service`] to re-evaluate dependents.
    fn check(&self, _caller: &Context) -> bool {
        true
    }

    /// Synchronous initialization hook run during fiber loading.
    fn start(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }

    /// Asynchronous initialization hook. Defaults to running [`Service::start`]
    /// synchronously with zero heap allocation.
    fn start_async(&self, ctx: Context, config: Value) -> MaybeAsync<'static, ComponentResult> {
        MaybeAsync::Ready(self.start(&ctx, &config))
    }

    /// Cleanup hook run when the owning fiber unloads.
    fn stop(&self) -> MaybeAsync<'static, ()> {
        MaybeAsync::Ready(())
    }
}

/// Component adapter that mounts a [`Service`] onto a [`Context`].
pub struct ServiceComponent<S: Service> {
    service: Arc<S>,
}

impl<S: Service> ServiceComponent<S> {
    /// Wrap a service instance for installation as a component.
    #[must_use]
    pub fn new(service: Arc<S>) -> Self {
        Self { service }
    }

    /// Access the wrapped service instance.
    #[must_use]
    pub fn service(&self) -> &Arc<S> {
        &self.service
    }
}

impl<S: Service> Component for ServiceComponent<S> {
    fn name(&self) -> Option<&str> {
        Some(S::NAME)
    }

    fn inject(&self) -> Inject {
        self.service.inject()
    }

    fn provides(&self) -> Vec<String> {
        vec![S::NAME.to_owned()]
    }

    fn schema(&self) -> Option<Schema> {
        self.service.schema()
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        _parsed: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        let svc = Arc::clone(&self.service);
        let stop_svc = Arc::clone(&svc);
        if let Err(err) = ctx
            .effect(format!("service.stop({})", S::NAME), move |_| {
                Ok(EffectOutcome::from_maybe_async(move || stop_svc.stop()))
            })
            .map_err(ComponentError::new)
        {
            return MaybeAsync::Ready(Err(err));
        }

        match svc.start_async(ctx.clone(), config) {
            MaybeAsync::Ready(Ok(())) => MaybeAsync::Ready(publish_service(&ctx, svc)),
            MaybeAsync::Ready(Err(err)) => MaybeAsync::Ready(Err(err)),
            MaybeAsync::Pending(fut) => MaybeAsync::Pending(Box::pin(async move {
                fut.await?;
                publish_service(&ctx, svc)
            })),
        }
    }
}

/// Caller-bound handle onto a resolved service.
///
/// Carries both the service instance and the requesting [`Context`] so service
/// methods can attach revertible effects (routes, subscriptions, timers)
/// directly to the caller's fiber.
#[derive(Clone)]
pub struct ServiceRef<T> {
    service: Arc<T>,
    caller: Context,
}

impl<T> ServiceRef<T> {
    /// Pair a service instance with its calling context.
    #[must_use]
    pub fn new(service: Arc<T>, caller: Context) -> Self {
        Self { service, caller }
    }

    /// The underlying service `Arc`.
    #[must_use]
    pub fn service(&self) -> &Arc<T> {
        &self.service
    }

    /// The requesting component's [`Context`].
    #[must_use]
    pub fn caller(&self) -> &Context {
        &self.caller
    }
}

impl<T> Deref for ServiceRef<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.service
    }
}

/// Handler function for a dynamic async RPC service registered via
/// [`Context::set_rpc`].
///
/// Receives the requesting component's [`Context`] (for caller-owned effect
/// attribution), the method name, and JSON arguments.
pub type AsyncRpcHandler = Arc<
    dyn Fn(Context, String, Value) -> BoxFuture<'static, Result<Value, ComponentError>>
        + Send
        + Sync,
>;

/// A dynamic async RPC service stored in the runtime service registry.
#[derive(Clone)]
pub struct RpcService {
    name: Arc<str>,
    handler: AsyncRpcHandler,
}

impl RpcService {
    /// Create a new dynamic RPC service backed by `handler`.
    pub fn new(name: impl Into<Arc<str>>, handler: AsyncRpcHandler) -> Self {
        Self {
            name: name.into(),
            handler,
        }
    }

    /// The registered service name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Invoke a method on this service, attributing any caller-scoped effects
    /// to `caller`.
    pub fn call(
        &self,
        caller: Context,
        method: impl Into<String>,
        args: Value,
    ) -> BoxFuture<'static, Result<Value, ComponentError>> {
        (self.handler)(caller, method.into(), args)
    }
}

/// A caller's binding to one publication of a service.
///
/// This handle can outlive the publication without retaining the provider
/// or the runtime. A new assignment invalidates it even on the same fiber.
#[derive(Clone)]
pub struct ServiceBinding {
    caller: WeakContext,
    name: Arc<str>,
    owner: Weak<Fiber>,
    publication: Weak<Publication>,
}

/// A caller's binding to one publication of an RPC service.
/// Rebinding after replacement is an explicit decision for the caller.
#[derive(Clone)]
pub struct RpcBinding {
    service: ServiceBinding,
}

fn is_rpc(publication: &Publication) -> bool {
    publication.data.is::<RpcService>() || publication.endpoint.is_some()
}

/// A bound RPC failed before dispatch because its caller or publication
/// was no longer available.
#[derive(Debug)]
pub struct StaleRpcBinding {
    /// The service name in the original caller's isolation group.
    pub name: Arc<str>,
}

impl std::fmt::Display for StaleRpcBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RPC binding for `{}` is no longer current", self.name)
    }
}

impl std::error::Error for StaleRpcBinding {}

impl Context {
    /// Bind to the value currently published in this context's isolation
    /// group. An unassigned reservation has no value and returns `None`.
    ///
    /// The binding can be cloned out of a host registry before invoking
    /// component code. Each operation checks the original publication.
    #[must_use]
    pub fn bind_service(&self, name: &str) -> Option<ServiceBinding> {
        self.bind_matching(name, |_| true)
    }

    fn bind_matching(
        &self,
        name: &str,
        accepts: impl FnOnce(&Publication) -> bool,
    ) -> Option<ServiceBinding> {
        let binding = reflect::resolve(&self.core, self, name)?;
        let value = binding.value.load();
        let publication = value.as_ref()?;
        accepts(publication).then(|| ServiceBinding {
            caller: self.downgrade(),
            name: Arc::from(name),
            owner: binding.owner.clone(),
            publication: Arc::downgrade(publication),
        })
    }

    /// Bind to the current publication of a [`Self::set_rpc`] or
    /// [`Self::set_rpc_event`] service, including Node `ctx.setRpc`.
    ///
    /// Returns `None` for unavailable services, ordinary values and raw
    /// `$rpc` metadata without a registered endpoint. Use [`Self::call_rpc`]
    /// to resolve by name on every call.
    ///
    /// ```
    /// # async fn example(ctx: &yacordis::Context) -> yacordis::ComponentResult {
    /// use yacordis::{StaleRpcBinding, serde_json::json};
    /// if let Some(client) = ctx.bind_rpc("counter") {
    ///     match client.call("increment", json!(1)).await {
    ///         Ok(value) => println!("{value}"),
    ///         Err(e) if e.source().is::<StaleRpcBinding>() => {
    ///             // Discard work intended for the previous publication.
    ///         }
    ///         Err(e) => return Err(e),
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn bind_rpc(&self, name: &str) -> Option<RpcBinding> {
        self.bind_matching(name, is_rpc)
            .map(|service| RpcBinding { service })
    }
}

impl ServiceBinding {
    fn resolve_in(&self, caller: &Context) -> Option<Arc<Publication>> {
        let binding = reflect::resolve(&caller.core, caller, &self.name)?;
        let value = binding.value.load_full()?;
        // Each set allocates a fresh publication. The weak reference prevents
        // its address from being reused, even for identical payloads.
        std::ptr::eq(self.publication.as_ptr(), Arc::as_ptr(&value)).then_some(value)
    }

    fn current(&self) -> Option<(Context, Arc<Publication>)> {
        let caller = self.caller.upgrade()?;
        let value = self.resolve_in(&caller)?;
        Some((caller, value))
    }

    /// Whether the caller still resolves this publication.
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.current().is_some()
    }

    /// Read this publication with the caller's intercepts, as with
    /// [`Context::get`]. A stale binding or a type mismatch returns `None`.
    #[must_use]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let (caller, value) = self.current()?;
        reflect::view_value(&caller, &self.name, value.data.clone())?
            .downcast()
            .ok()
    }

    /// Obtain an RPC client for this same publication. A plain JSON value
    /// with an event name alone does not establish endpoint ownership.
    #[must_use]
    pub fn rpc(&self) -> Option<RpcBinding> {
        let (_, value) = self.current()?;
        is_rpc(&value).then(|| RpcBinding {
            service: self.clone(),
        })
    }

    /// Synchronously ask the service's active owner, preserving this caller.
    /// Only matching service and event isolation labels participate. As in
    /// [`Context::bail_on`], synchronous listeners run in dispatch order.
    /// Returns `None` if stale or unanswered, with no broadcast fallback.
    pub fn bail(&self, event: &str, args: &Value) -> Option<Value> {
        let caller = self.caller.upgrade()?;
        crate::events::bail_on(&caller, &self.owner, event, args, |isolate| {
            isolate.label(&self.name) == caller.isolate_label(&self.name)
                && self.resolve_in(&caller).is_some()
        })
    }
}

impl RpcBinding {
    /// Whether this publication is still visible to the original caller.
    /// This is a snapshot. [`Self::call`] always checks again.
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.service.is_current()
    }

    /// Drive [`Self::call`] on a synchronous host thread. This does not
    /// create a runtime. From a framework executor or lifecycle poll use
    /// `call().await` instead, since parking that thread could deadlock.
    pub fn call_blocking(
        &self,
        method: impl Into<String>,
        args: Value,
    ) -> Result<Value, ComponentError> {
        if self
            .service
            .caller
            .core
            .upgrade()
            .is_some_and(|core| core.must_yield())
        {
            return Err(ComponentError::new(
                "cannot block the framework executor for RPC. Use RpcBinding::call().await",
            ));
        }
        crate::async_rt::block_on_local(self.call(method, args))
    }

    /// Call the bound handler, preserving the original caller's context.
    ///
    /// On first poll a stale binding returns a [`ComponentError`] whose
    /// [`source`](ComponentError::source) is [`StaleRpcBinding`]. A call
    /// already dispatched can finish on the original handler. No call is
    /// retried or redirected to a replacement.
    pub async fn call(
        &self,
        method: impl Into<String>,
        args: Value,
    ) -> Result<Value, ComponentError> {
        let method = method.into();
        let (caller, publication) = self.service.current().ok_or_else(|| StaleRpcBinding {
            name: self.service.name.clone(),
        })?;
        call_publication(caller, &self.service.name, publication, method, args).await
    }
}

/// The selected handler survives replacement for the duration of this call.
/// Drop the publication first so its event subscription can retire immediately.
pub(crate) async fn call_publication(
    caller: Context,
    service: &str,
    publication: Arc<Publication>,
    method: String,
    args: Value,
) -> Result<Value, ComponentError> {
    if let Some(rpc) = publication.data.downcast_ref::<RpcService>() {
        let handler = rpc.handler.clone();
        drop(publication);
        return handler(caller, method, args).await;
    }
    let Some(endpoint) = publication.endpoint.as_ref() else {
        return Err(ComponentError::new(format!(
            "service `{service}` has no RPC endpoint"
        )));
    };
    let hook = endpoint.hook.clone();
    drop(publication);
    let payload = serde_json::json!({ "method": method, "args": args });
    let reply = crate::events::call_rpc_hook(&hook, &caller, payload).await;
    rpc_result(service, &method, reply)
}

fn rpc_result(service: &str, method: &str, reply: Option<Value>) -> Result<Value, ComponentError> {
    let mut reply = reply.ok_or_else(|| {
        ComponentError::new(format!(
            "rpc service `{service}` did not respond to `{method}`"
        ))
    })?;
    if reply.get("ok").and_then(Value::as_bool) == Some(true) {
        return Ok(reply
            .get_mut("value")
            .map(Value::take)
            .unwrap_or(Value::Null));
    }
    let message = reply
        .get("error")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("rpc call `{service}.{method}` failed"));
    Err(ComponentError::new(message))
}
