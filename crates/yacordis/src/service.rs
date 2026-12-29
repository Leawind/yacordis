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
//! automatic `ctx.provide_service` registration.

use std::ops::Deref;
use std::sync::Arc;

use serde_json::Value;

use crate::async_rt::{BoxFuture, MaybeAsync};
use crate::component::{Component, Inject};
use crate::context::Context;
use crate::effect::EffectOutcome;
use crate::error::{ComponentError, ComponentResult};
use crate::schema::Schema;

/// The predicate is stateless. It inspects the current value, including
/// after a subsequent set_service, and the requesting fiber's context.
pub(crate) type ServiceCheck = fn(&(dyn std::any::Any + Send + Sync), &Context) -> bool;

fn publish_service<S: Service>(ctx: &Context, service: Arc<S>) -> ComponentResult {
    let fiber = ctx.active_fiber("provide a service")?;
    crate::reflect::provide_checked(
        &ctx.core,
        ctx,
        &fiber,
        S::NAME.to_owned(),
        service,
        Some(|value, caller| {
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
/// [`Context::provide_rpc`].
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
