//! Component definitions and typed config adapters.
//!
//! A component is installed with [`Context::component`](crate::Context::component)
//! (or [`Context::component_typed`](crate::Context::component_typed)), receiving
//! a scoped [`Context`](crate::Context) and its config. Everything the body
//! registers — listeners, services, child components, raw effects — is reverted
//! when the component is disposed. The same `Component` shape is used for
//! native (statically linked) components and for dynamically loaded cdylib
//! components (the loader adapts the latter into this trait).

use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::marker::PhantomData;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::async_rt::{BoxFuture, MaybeAsync};
use crate::context::Context;
use crate::error::ComponentResult;
use crate::service::ServiceSpec;

/// Identity key used by the runtime registry to group fibers belonging to
/// the same logical component.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ComponentIdentity {
    /// Identify by the `Arc<dyn Component>` data pointer (default for
    /// closures and stateful structs).
    Instance,
    /// Identify by concrete Rust type (`TypeId`), appropriate for stateless
    /// unit-struct components such as `#[component]` adapters.
    Type(TypeId),
    /// Identify by an explicit string key (for example content digest or
    /// user-supplied component key).
    Key(Cow<'static, str>),
}

/// Declared coeffects: which services this component requires to activate.
///
/// The component body does not run until every `required` name is provided
/// by an active fiber; `optional` names never block activation and are
/// resolved dynamically through `ctx.get` / `ctx.service`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inject {
    /// Native type information never crosses the component ABI.
    pub(crate) entries: Vec<(String, bool, Option<TypeId>)>,
}

impl Inject {
    /// No dependencies.
    pub fn none() -> Self {
        Self::default()
    }

    /// Wait for the provider of each name to become active. An active
    /// provider can leave its value unset. Use [`Self::req_service`] to
    /// require a value of a specific Rust type.
    pub fn required(names: &[&str]) -> Self {
        Self {
            entries: names
                .iter()
                .map(|n| ((*n).to_owned(), true, None))
                .collect(),
        }
    }

    /// All of `names` are optional (they never gate activation).
    pub fn optional(names: &[&str]) -> Self {
        Self {
            entries: names
                .iter()
                .map(|n| ((*n).to_owned(), false, None))
                .collect(),
        }
    }

    /// Mixed declaration: `Inject::new().req("database").opt("assets")`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a required dependency.
    pub fn req(mut self, name: impl Into<String>) -> Self {
        self.entries.push((name.into(), true, None));
        self
    }

    /// Add an optional dependency.
    pub fn opt(mut self, name: impl Into<String>) -> Self {
        self.entries.push((name.into(), false, None));
        self
    }

    /// Require a service with both the expected name and native value type.
    pub fn req_service<S: ServiceSpec>(mut self) -> Self {
        self.entries
            .push((S::NAME.to_owned(), true, Some(TypeId::of::<S::Value>())));
        self
    }

    /// Add an optional typed service dependency.
    pub fn opt_service<S: ServiceSpec>(self) -> Self {
        self.opt(S::NAME)
    }

    /// Whether nothing is declared.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate `(name, required)` pairs in declaration order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, bool)> {
        self.entries.iter().map(|(n, r, _)| (n.as_str(), *r))
    }

    pub(crate) fn required_type(&self, name: &str) -> Option<TypeId> {
        self.entries.iter().find_map(|(key, required, expected)| {
            (*required && key == name).then_some(*expected).flatten()
        })
    }
}

/// Outcome of config resolution: normalized JSON config plus optional cached
/// typed value handed to `Component::apply_async`.
pub type ResolvedConfig = (Value, Option<Arc<dyn Any + Send + Sync>>);

/// The unified component form. Both closures and dynamically loaded components
/// are normalized into `Arc<dyn Component>`.
pub trait Component: Send + Sync + 'static {
    /// External runtime responsible for this installation, if any. All
    /// components in a shared runtime return clones of the same owner.
    /// The registry binds the owner before the first lifecycle event, even
    /// if dependencies prevent the component from ever entering `apply`.
    fn fiber_owner(&self) -> Option<crate::ComponentOwner> {
        None
    }

    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Registry identity for this component. Defaults to
    /// [`ComponentIdentity::Instance`] (`Arc` data pointer).
    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Instance
    }

    /// Declared service dependencies. Required dependencies gate
    /// activation: the body stays unexecuted until all of them are
    /// provided by active fibers.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Reserve these services together in this fiber's isolation groups.
    /// Conflicts keep the fiber pending until every name is free. Ownership
    /// survives validation, failure and restart, but each execution publishes
    /// the value with [`Context::set`]. A name cannot
    /// also be injected by this fiber.
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// Config schema. When declared, every install and update validates
    /// and resolves the config through it before the body runs; resolving
    /// fills in declared defaults. A rejected config leaves the fiber
    /// `Failed` with no side effects, and `update` refuses it with an
    /// error while keeping the previous config. See [`crate::Schema`].
    fn schema(&self) -> Option<crate::schema::Schema> {
        None
    }

    /// Validate and resolve `raw`, optionally returning a cached parsed
    /// representation handed back to [`Component::apply_resolved`].
    fn resolve_config(
        &self,
        raw: &Value,
    ) -> Result<(Value, Option<Arc<dyn Any + Send + Sync>>), String> {
        let resolved = match self.schema() {
            Some(schema) => schema.resolve(raw).map_err(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|d| d.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            })?,
            None => raw.clone(),
        };
        Ok((resolved, None))
    }

    /// Async-capable config validation and resolution (Cordis v4 `Validating`).
    ///
    /// Defaults to calling [`Component::resolve_config`] inline without a boxed future.
    fn resolve_config_async(
        &self,
        raw: &Value,
    ) -> MaybeAsync<'static, Result<ResolvedConfig, String>> {
        MaybeAsync::Ready(self.resolve_config(raw))
    }

    /// The component body. Called with a context scoped to this fiber and
    /// the component config. Registrations made on the context during the
    /// call are tracked automatically and reverted on dispose.
    ///
    /// Async-only components may omit this and override [`Component::apply_async`].
    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }

    /// Invoke the body with the cached parsed config returned by
    /// [`Component::resolve_config`], when available.
    fn apply_resolved(
        &self,
        ctx: &Context,
        config: &Value,
        _parsed: Option<&(dyn Any + Send + Sync)>,
    ) -> ComponentResult {
        self.apply(ctx, config)
    }

    /// Async-capable component body (Cordis v4 `Loading`).
    ///
    /// Defaults to calling [`Component::apply_resolved`] inline without a boxed future.
    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        MaybeAsync::Ready(self.apply_resolved(&ctx, &config, parsed.as_deref()))
    }
}

impl<F> Component for F
where
    F: Fn(&Context, &Value) -> ComponentResult + Send + Sync + 'static,
{
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self(ctx, config)
    }
}

/// A component whose configuration is deserialized once into a strongly-typed
/// Rust value during validation and cached across restarts.
pub trait TypedComponent: Send + Sync + 'static {
    /// Strongly-typed config parsed from the raw JSON config.
    type Config: DeserializeOwned + Send + Sync + 'static;

    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Registry identity for this component. Defaults to
    /// [`ComponentIdentity::Instance`] (`Arc` data pointer).
    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Instance
    }

    /// Declared service dependencies.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Names reserved for this fiber as in [`Component::provides`].
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// Optional JSON schema applied before deserializing [`Self::Config`].
    fn schema(&self) -> Option<crate::schema::Schema> {
        None
    }

    /// Component body receiving the validated, typed config.
    fn apply(&self, ctx: &Context, config: &Self::Config) -> ComponentResult;
}

/// Adapter normalizing a [`TypedComponent`] into a [`Component`].
pub struct TypedAdapter<C: TypedComponent> {
    inner: C,
    _marker: PhantomData<fn() -> C::Config>,
}

impl<C: TypedComponent> TypedAdapter<C> {
    /// Wrap a typed component for installation through [`Component`].
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<C: TypedComponent> Component for TypedAdapter<C> {
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn identity(&self) -> ComponentIdentity {
        self.inner.identity()
    }

    fn inject(&self) -> Inject {
        self.inner.inject()
    }

    fn provides(&self) -> Vec<String> {
        self.inner.provides()
    }

    fn schema(&self) -> Option<crate::schema::Schema> {
        self.inner.schema()
    }

    fn resolve_config(
        &self,
        raw: &Value,
    ) -> Result<(Value, Option<Arc<dyn Any + Send + Sync>>), String> {
        let resolved = match self.inner.schema() {
            Some(schema) => schema.resolve(raw).map_err(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|d| d.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            })?,
            None => raw.clone(),
        };
        let typed = serde_json::from_value::<C::Config>(resolved.clone())
            .map_err(|err| format!("failed to parse config: {err}"))?;
        Ok((resolved, Some(Arc::new(typed))))
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let typed = serde_json::from_value::<C::Config>(config.clone())
            .map_err(|err| crate::error::ComponentError::new(format!("invalid config: {err}")))?;
        self.inner.apply(ctx, &typed)
    }

    fn apply_resolved(
        &self,
        ctx: &Context,
        config: &Value,
        parsed: Option<&(dyn Any + Send + Sync)>,
    ) -> ComponentResult {
        if let Some(typed) = parsed.and_then(|any| any.downcast_ref::<C::Config>()) {
            self.inner.apply(ctx, typed)
        } else {
            self.apply(ctx, config)
        }
    }
}

/// Create a config-aware closure component that reserves a group of services.
/// Use [`Context::provide`] to install a callback directly without a config.
pub fn provider<F>(names: &[&str], f: F) -> impl Component
where
    F: Fn(&Context, &Value) -> ComponentResult + Send + Sync + 'static,
{
    DeclaredComponent::new(Inject::none(), names, f)
}

pub(crate) struct DeclaredComponent<F> {
    inject: Inject,
    provides: Vec<String>,
    f: F,
}

impl<F> DeclaredComponent<F>
where
    F: Fn(&Context, &Value) -> ComponentResult + Send + Sync + 'static,
{
    pub(crate) fn new(inject: Inject, names: &[&str], f: F) -> Self {
        Self {
            inject,
            provides: names.iter().map(|name| (*name).to_owned()).collect(),
            f,
        }
    }
}

impl<F> Component for DeclaredComponent<F>
where
    F: Fn(&Context, &Value) -> ComponentResult + Send + Sync + 'static,
{
    fn inject(&self) -> Inject {
        self.inject.clone()
    }

    fn provides(&self) -> Vec<String> {
        self.provides.clone()
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        (self.f)(ctx, config)
    }
}

/// An asynchronous component whose body returns a `Future` polled on the
/// runtime's [`WorkExecutor`](crate::WorkExecutor).
pub trait AsyncComponent: Send + Sync + 'static {
    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Registry identity for this component.
    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Instance
    }

    /// Declared service dependencies.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Names reserved for this fiber as in [`Component::provides`].
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// Optional JSON schema validated before running the body.
    fn schema(&self) -> Option<crate::schema::Schema> {
        None
    }

    /// Optional async config validation hook. Defaults to synchronous schema
    /// validation.
    fn validate_async(&self, raw: Value) -> MaybeAsync<'static, Result<Value, String>> {
        let resolved = match self.schema() {
            Some(schema) => schema.resolve(&raw).map_err(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|d| d.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            }),
            None => Ok(raw),
        };
        MaybeAsync::Ready(resolved)
    }

    /// Asynchronous component body.
    fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult>;
}

/// Adapter normalizing an [`AsyncComponent`] into a [`Component`].
pub struct AsyncAdapter<C: AsyncComponent> {
    inner: C,
}

impl<C: AsyncComponent> AsyncAdapter<C> {
    /// Wrap an async component for installation through [`Component`].
    pub fn new(inner: C) -> Self {
        Self { inner }
    }
}

impl<C: AsyncComponent> Component for AsyncAdapter<C> {
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn identity(&self) -> ComponentIdentity {
        self.inner.identity()
    }

    fn inject(&self) -> Inject {
        self.inner.inject()
    }

    fn provides(&self) -> Vec<String> {
        self.inner.provides()
    }

    fn schema(&self) -> Option<crate::schema::Schema> {
        self.inner.schema()
    }

    fn resolve_config_async(
        &self,
        raw: &Value,
    ) -> MaybeAsync<'static, Result<ResolvedConfig, String>> {
        match self.inner.validate_async(raw.clone()) {
            MaybeAsync::Ready(result) => MaybeAsync::Ready(result.map(|v| (v, None))),
            // Poll by reference so a panicking validator stays owned by the
            // adapter until the fiber can drop it outside the poll's unwind.
            MaybeAsync::Pending(mut future) => {
                MaybeAsync::Pending(Box::pin(std::future::poll_fn(move |cx| {
                    future.as_mut().poll(cx).map_ok(|v| (v, None))
                })))
            }
        }
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        _parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        MaybeAsync::Pending(self.inner.apply(ctx, config))
    }
}

/// An asynchronous component with strongly-typed, cached configuration.
pub trait TypedAsyncComponent: Send + Sync + 'static {
    /// Strongly-typed config parsed once per install/update/replacement.
    type Config: DeserializeOwned + Send + Sync + 'static;

    /// Human-readable name used in logs and error messages.
    fn name(&self) -> Option<&str> {
        None
    }

    /// Registry identity for this component.
    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Instance
    }

    /// Declared service dependencies.
    fn inject(&self) -> Inject {
        Inject::none()
    }

    /// Names reserved for this fiber as in [`Component::provides`].
    fn provides(&self) -> Vec<String> {
        Vec::new()
    }

    /// Optional JSON schema applied before deserializing [`Self::Config`].
    fn schema(&self) -> Option<crate::schema::Schema> {
        None
    }

    /// Asynchronous component body receiving the validated, typed config.
    fn apply(&self, ctx: Context, config: Arc<Self::Config>)
    -> BoxFuture<'static, ComponentResult>;
}

/// Adapter normalizing a [`TypedAsyncComponent`] into a [`Component`].
pub struct TypedAsyncAdapter<C: TypedAsyncComponent> {
    inner: C,
    _marker: PhantomData<fn() -> C::Config>,
}

impl<C: TypedAsyncComponent> TypedAsyncAdapter<C> {
    /// Wrap a typed async component for installation through [`Component`].
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<C: TypedAsyncComponent> Component for TypedAsyncAdapter<C> {
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn identity(&self) -> ComponentIdentity {
        self.inner.identity()
    }

    fn inject(&self) -> Inject {
        self.inner.inject()
    }

    fn provides(&self) -> Vec<String> {
        self.inner.provides()
    }

    fn schema(&self) -> Option<crate::schema::Schema> {
        self.inner.schema()
    }

    fn resolve_config(
        &self,
        raw: &Value,
    ) -> Result<(Value, Option<Arc<dyn Any + Send + Sync>>), String> {
        let resolved = match self.inner.schema() {
            Some(schema) => schema.resolve(raw).map_err(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|d| d.to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            })?,
            None => raw.clone(),
        };
        let typed = serde_json::from_value::<C::Config>(resolved.clone())
            .map_err(|err| format!("failed to parse config: {err}"))?;
        Ok((resolved, Some(Arc::new(typed))))
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        let typed = match parsed.and_then(|any| any.downcast::<C::Config>().ok()) {
            Some(typed) => typed,
            None => match serde_json::from_value::<C::Config>(config) {
                Ok(typed) => Arc::new(typed),
                Err(err) => {
                    return MaybeAsync::Ready(Err(crate::error::ComponentError::new(format!(
                        "invalid config: {err}"
                    ))));
                }
            },
        };
        MaybeAsync::Pending(self.inner.apply(ctx, typed))
    }
}
