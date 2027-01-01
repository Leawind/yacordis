//! Cordis in Rust: spatiotemporal composability for components.
//!
//! This crate re-implements the core of
//! [Cordis](https://github.com/cordiverse/cordis) — the reference
//! implementation of the programming paradigm described in
//! [arXiv:2608.25512](https://arxiv.org/abs/2608.25512), *A Programming
//! Paradigm for Spatiotemporal Composability* — as a runtime-agnostic,
//! natively typed Rust library supporting inline synchronous components
//! and native `Future`-based asynchronous components.
//!
//! Two orthogonal capabilities, one intermediary:
//!
//! - **Temporal composability** (revertible effects): every context
//!   transformation records its own inverse. Disposing a component reverts
//!   its side effects in reverse order, completely.
//! - **Spatial composability** (reactive coeffects): components declare the
//!   services they require; the runtime activates them when the services
//!   appear and deactivates them when the services disappear.
//!   [`Context::isolate`] creates a private group for one service.
//!   [`Context::isolate_with`] lets independent branches share that service.
//!
//! # A tour
//!
//! ```no_run
//! use yacordis::{Context, FiberState, Inject, Component, ComponentResult};
//! use serde_json::json;
//! use std::sync::Arc;
//!
//! struct Database { uri: String }
//!
//! // A service component: provide something on your scoped context.
//! struct DatabaseComponent;
//! impl Component for DatabaseComponent {
//!     fn name(&self) -> Option<&str> { Some("database") }
//!     fn provides(&self) -> Vec<String> { vec!["database".into()] }
//!     fn apply(&self, ctx: &yacordis::Context, config: &serde_json::Value) -> ComponentResult {
//!         let uri = config["uri"].as_str().unwrap_or_default().to_owned();
//!         ctx.set("database", Arc::new(Database { uri }))?;
//!         Ok(())
//!     }
//! }
//!
//! // A consumer component: declare the coeffect, use the service.
//! struct AppComponent;
//! impl Component for AppComponent {
//!     fn inject(&self) -> Inject { Inject::required(&["database"]) }
//!     fn apply(&self, ctx: &Context, _config: &serde_json::Value) -> ComponentResult {
//!         let db = ctx.get::<Database>("database").expect("required dependency");
//!         println!("connected to {}", db.uri);
//!         Ok(())
//!     }
//! }
//!
//! # fn main() -> Result<(), yacordis::CordisError> {
//! let ctx = Context::new();
//!
//! // Install at runtime; uninstall just as easily.
//! let db = ctx.component(DatabaseComponent, json!({ "uri": "postgres://localhost" }))?;
//! assert_eq!(db.state(), FiberState::Active);
//!
//! // `AppComponent` was installed before its dependency? Install it now —
//! // activation is reactive.
//! let app = ctx.component(AppComponent, json!(null))?;
//! assert_eq!(app.state(), FiberState::Active);
//!
//! // Disposing the provider deactivates the dependent; reinstalling
//! // reactivates it. Both in place.
//! db.dispose();
//! assert_eq!(app.state(), FiberState::Pending);
//! # Ok(())
//! # }
//! ```
//!
//! # The concurrency substrate
//!
//! Blocking or async work never blocks the scheduling domain: submit it
//! through the framework, and unload drains it before rolling back.
//!
//! ```
//! use yacordis::prelude::*;
//! use serde_json::json;
//!
//! # fn demo() -> Result<(), yacordis::CordisError> {
//! let ctx = Context::new();
//! let worker = ctx.component(|ctx: &Context, _: &serde_json::Value| -> ComponentResult {
//!     let (tx, rx) = std::sync::mpsc::channel();
//!     ctx.run_blocking("compute", |_| Ok(json!(21)), move |ctx, outcome| {
//!         if let WorkOutcome::Done(value) = outcome {
//!             ctx.emit("answer", &json!({ "value": value }));
//!             let _ = tx.send(());
//!         }
//!     })?;
//!     rx.recv().map_err(|e| ComponentError::new(e.to_string()))?;
//!     Ok(())
//! }, json!(null))?;
//! assert!(worker.is_active());
//! worker.dispose();
//! # Ok(())
//! # }
//! # demo().unwrap();
//! ```
//!
//! # Intercepts and in-place replacement
//!
//! ```
//! use yacordis::prelude::*;
//! use serde_json::{json, Value};
//! use std::sync::Arc;
//!
//! # fn demo() -> Result<(), yacordis::CordisError> {
//! let ctx = Context::new();
//! let component: Arc<dyn Component> = Arc::new(provider(&["cfg"],
//!     |ctx: &Context, _: &Value| -> ComponentResult {
//!         ctx.set("cfg", Arc::new(json!({ "host": "localhost", "port": 80 })))?;
//!         Ok(())
//!     },
//! ));
//! let provider = ctx.component_dyn(component.clone(), json!(null))?;
//!
//! // A JSON service can be layered with config overrides; the nearest
//! // fiber wins, entries die with their fiber.
//! let viewer = ctx.component(|ctx: &Context, _: &Value| -> ComponentResult {
//!     ctx.intercept("cfg", json!({ "port": 8080 }))?;
//!     let cfg = ctx.get::<Value>("cfg").unwrap();
//!     assert_eq!(cfg["port"], json!(8080));
//!     Ok(())
//! }, json!(null))?;
//! assert!(viewer.is_active());
//!
//! // Swap the provider in place: identity (id/config) survives, the
//! // body re-runs, dependents observe the new service values.
//! let _handles = ctx.replace_component(component, Arc::new(|_: &Context, _: &Value| Ok(())))?;
//! assert!(provider.is_active(), "the fiber keeps its identity");
//! # Ok(())
//! # }
//! # demo().unwrap();
//! ```

#![deny(missing_docs)]

mod async_rt;
mod component;
mod context;
mod cow_map;
mod deps;
mod diagnose;
mod effect;
mod error;
mod events;
mod fiber;
mod isolate;
mod lifecycle;
mod owner;
mod provision;
mod reflect;
mod registry;
mod schema;
mod service;
mod work;

pub use async_rt::{BoxFuture, MaybeAsync};
pub use component::{
    AsyncAdapter, AsyncComponent, Component, ComponentIdentity, Inject, TypedAdapter,
    TypedAsyncAdapter, TypedAsyncComponent, TypedComponent, provider,
};
pub use context::{Context, FiberHandle};
pub use effect::{AsyncDisposer, Disposer, EffectHandle, EffectMetadata, EffectOutcome};
pub use error::{ComponentError, ComponentFrame, ComponentResult, CordisError};
pub use events::{AsyncNext, Cascade, Event, EventEmitter, NativeEvent, Next};
pub use fiber::{FiberSnapshot, FiberState, FiberTransition};
pub use isolate::{IsolateLabel, IsolateNamespace};
pub use owner::{ComponentOwner, OwnedFiber};
pub use schema::{Diagnostic, Schema, SchemaBuilder, merge_config};
pub use serde_json;
pub use service::{
    AsyncRpcHandler, InterceptableService, RpcBinding, RpcService, Service, ServiceBinding,
    ServiceComponent, ServiceRef, ServiceSpec, StaleRpcBinding,
};
pub use work::{CancellationToken, WorkExecutor, WorkHandle, WorkOutcome};
pub use yacordis_macros::{component, service};

/// Wait until every lifecycle operation in every runtime of this process
/// has finished (the process-global counterpart of
/// [`Context::quiesce`](crate::Context::quiesce)).
///
/// Lifecycle cascades run synchronously on the triggering thread when
/// uncontended; under concurrent lifecycle activity some cascaded
/// transitions may complete shortly after the triggering call returns.
/// Operations that need a settled runtime and cannot trust a returned
/// flag — unloading a component library, shutting down — wait here first
/// and then verify their own preconditions.
///
/// The wait is bounded (30 s): an op still pending after that is stuck in
/// user code, and blocking forever would hide it.
pub fn quiesce() {
    if !crate::fiber::wait_until_quiescent(crate::fiber::QUIESCE_TIMEOUT) {
        eprintln!(
            "[yacordis quiesce] gave up after {:?} with pending_ops={}",
            crate::fiber::QUIESCE_TIMEOUT,
            crate::fiber::pending_ops()
        );
    }
}

/// Non-blocking async counterpart of [`quiesce`]: awaits until every sync and
/// async lifecycle operation across all runtimes in this process has finished.
pub async fn quiesce_async() {
    crate::fiber::wait_until_quiescent_async().await;
}

/// Whether this thread is currently inside a lifecycle operation (an
/// install cascade, reload, unload or dispose).
///
/// Waiting for quiescence from inside one would wait for the calling
/// thread itself — callers skip the wait in that case; the outer op's
/// completion is what makes the cascade observable.
pub fn executing_lifecycle_op() -> bool {
    crate::fiber::executing_op_on_this_thread()
}

/// Internal diagnostics (used by the stress tests).
#[doc(hidden)]
pub mod test_support {
    pub fn pending_ops() -> i64 {
        crate::fiber::pending_ops()
    }

    pub fn lifecycle_trace_fiber(id: u64) -> Vec<String> {
        crate::fiber::lifecycle_trace::dump_fiber(id)
    }

    /// Live `(Core, Fiber)` allocations: residue tests assert these return
    /// to their baseline after the lifecycle they exercise.
    pub fn live_objects() -> (usize, usize) {
        (
            crate::context::LIVE_CORES.load(std::sync::atomic::Ordering::Relaxed),
            crate::fiber::LIVE_FIBERS.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Effect batches the context's own fiber holds. A disposed child must
    /// not leave a spent batch behind on a parent that outlives it.
    pub fn effect_batches(ctx: &crate::Context) -> usize {
        let root = &ctx.core.root;
        root.inner.lock().unwrap().batches.len()
    }

    /// `(effect_batches, in_flight_works)` currently retained on `handle`'s fiber.
    pub fn fiber_residue(handle: &crate::FiberHandle) -> (usize, usize) {
        match handle.upgrade() {
            Some(fiber) => {
                let inner = fiber.inner.lock().unwrap();
                (inner.batches.len(), inner.works.len())
            }
            None => (0, 0),
        }
    }
}

/// Ergonomic imports for typical hosts and components.
pub mod prelude {
    pub use crate::async_rt::{BoxFuture, MaybeAsync};
    pub use crate::component::{
        AsyncAdapter, AsyncComponent, Component, ComponentIdentity, Inject, TypedAdapter,
        TypedAsyncAdapter, TypedAsyncComponent, TypedComponent, provider,
    };
    pub use crate::context::{Context, FiberHandle};
    pub use crate::effect::{AsyncDisposer, Disposer, EffectHandle, EffectMetadata, EffectOutcome};
    pub use crate::error::{ComponentError, ComponentFrame, ComponentResult, CordisError};
    pub use crate::events::{AsyncNext, Cascade, Event, EventEmitter, NativeEvent, Next};
    pub use crate::executing_lifecycle_op;
    pub use crate::fiber::{FiberSnapshot, FiberState, FiberTransition};
    pub use crate::isolate::IsolateLabel;
    pub use crate::schema::{Diagnostic, Schema, SchemaBuilder, merge_config};
    pub use crate::serde_json;
    pub use crate::service::{
        AsyncRpcHandler, InterceptableService, RpcBinding, RpcService, Service, ServiceBinding,
        ServiceComponent, ServiceRef, ServiceSpec, StaleRpcBinding,
    };
    pub use crate::work::{CancellationToken, WorkExecutor, WorkHandle, WorkOutcome};
    pub use crate::{component, quiesce, quiesce_async, service};
}
