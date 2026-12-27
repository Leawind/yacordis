//! The event system: five dispatch modes from cordis, reduced to the
//! synchronous three.
//!
//! - `emit`: run every listener in registration order, ignore results.
//! - `bail`: run in order, short-circuit on the first `Some` (this is
//!   v4's `bail`/`serial`; the async `parallel`/`serial` aggregation
//!   arrives with the async milestone).
//! - `waterfall`: a middleware chain; each middleware may transform the
//!   value and decide whether to delegate to `next`.
//!
//! An [`EventEmitter`] owns its own event-name namespace, so hosts holding
//! separate emitters never observe each other's listeners even when their
//! event names coincide. Listeners are string-keyed and receive a
//! `serde_json::Value` payload; the [`Event`] trait adds a typed,
//! compile-checked layer on top. All dispatches snapshot the hook list and
//! invoke user code with no locks held, which is what keeps FFI component
//! callbacks re-entrant. Removal is honored inside an active dispatch:
//! each snapshot copy observes a shared liveness flag, so a listener
//! removed mid-dispatch is skipped in the same cycle (cordis TS #242).

use std::any::{Any, TypeId};
use std::cell::{OnceCell, RefCell};
use std::collections::HashMap;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use serde_json::{Value, json};

use crate::context::{Context, Core};
use crate::effect::{EffectHandle, attach_effect};
use crate::error::CordisError;
use crate::fiber::Fiber;

/// A typed argument view valid for the duration of a single synchronous dispatch.
pub(crate) enum BorrowedOrRc<'a, T: 'static> {
    Borrowed(&'a T),
    Owned(Rc<T>),
}

impl<T: 'static> Deref for BorrowedOrRc<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        match self {
            BorrowedOrRc::Borrowed(value) => value,
            BorrowedOrRc::Owned(value) => value.as_ref(),
        }
    }
}

enum PayloadSource<'a> {
    Json(&'a Value),
    Typed {
        value: &'a dyn Any,
        to_json: &'a dyn Fn() -> Result<Value, serde_json::Error>,
        json: OnceCell<Option<Value>>,
    },
}

/// Single-dispatch event payload supporting zero-copy typed fan-out, lazy
/// JSON serialization for raw listeners, and per-type deserialization caching
/// when dispatching JSON payloads to multiple typed listeners.
pub(crate) struct EventPayload<'a> {
    source: PayloadSource<'a>,
    decoded: RefCell<HashMap<TypeId, Option<Rc<dyn Any>>>>,
}

impl<'a> EventPayload<'a> {
    pub(crate) fn from_json(value: &'a Value) -> Self {
        Self {
            source: PayloadSource::Json(value),
            decoded: RefCell::new(HashMap::new()),
        }
    }

    pub(crate) fn from_typed<T: serde::Serialize + 'static>(
        value: &'a T,
        to_json: &'a dyn Fn() -> Result<Value, serde_json::Error>,
    ) -> Self {
        Self {
            source: PayloadSource::Typed {
                value,
                to_json,
                json: OnceCell::new(),
            },
            decoded: RefCell::new(HashMap::new()),
        }
    }

    fn as_json(&self, core: &Arc<Core>, ctx: &Context) -> Option<&Value> {
        match &self.source {
            PayloadSource::Json(value) => Some(value),
            PayloadSource::Typed { to_json, json, .. } => json
                .get_or_init(|| match to_json() {
                    Ok(value) => Some(value),
                    Err(_) => {
                        crate::registry::report_context_error(
                            core,
                            ctx,
                            "failed to serialize event args",
                        );
                        None
                    }
                })
                .as_ref(),
        }
    }

    fn decode<T: serde::de::DeserializeOwned + 'static>(
        &self,
        core: &Arc<Core>,
        ctx: &Context,
    ) -> Option<BorrowedOrRc<'a, T>> {
        if let PayloadSource::Typed { value, .. } = &self.source {
            if let Some(typed) = value.downcast_ref::<T>() {
                return Some(BorrowedOrRc::Borrowed(typed));
            }
        }
        let type_id = TypeId::of::<T>();
        {
            let cache = self.decoded.borrow();
            if let Some(cached) = cache.get(&type_id) {
                return cached
                    .as_ref()
                    .and_then(|rc| rc.clone().downcast::<T>().ok())
                    .map(BorrowedOrRc::Owned);
            }
        }
        let raw = self.as_json(core, ctx)?;
        let parsed = T::deserialize(raw).ok().map(Rc::new);
        let stored = parsed.as_ref().map(|rc| rc.clone() as Rc<dyn Any>);
        self.decoded.borrow_mut().insert(type_id, stored);
        parsed.map(BorrowedOrRc::Owned)
    }
}

type ReturnToJson = Box<dyn FnOnce(&dyn Any) -> Value>;

/// Return value from a listener invocation, preserving typed values across
/// native `bail_event` calls without a JSON round-trip.
pub(crate) enum EventReturn {
    Json(Value),
    Typed {
        value: Box<dyn Any>,
        to_json: ReturnToJson,
    },
}

impl EventReturn {
    fn from_typed<T: serde::Serialize + 'static>(value: T) -> Self {
        Self::Typed {
            value: Box::new(value),
            to_json: Box::new(|any| {
                any.downcast_ref::<T>()
                    .and_then(|v| serde_json::to_value(v).ok())
                    .unwrap_or(Value::Null)
            }),
        }
    }

    fn into_json(self) -> Value {
        match self {
            Self::Json(value) => value,
            Self::Typed { value, to_json } => to_json(value.as_ref()),
        }
    }

    fn into_typed<T: serde::de::DeserializeOwned + 'static>(self) -> Option<T> {
        match self {
            Self::Json(value) => serde_json::from_value(value).ok(),
            Self::Typed { value, to_json } => match value.downcast::<T>() {
                Ok(boxed) => Some(*boxed),
                Err(value) => serde_json::from_value(to_json(value.as_ref())).ok(),
            },
        }
    }
}

pub(crate) type Listener =
    Arc<dyn for<'a> Fn(&Context, &EventPayload<'a>) -> Option<EventReturn> + Send + Sync>;

pub(crate) fn wrap_json_listener<F>(listener: F) -> Listener
where
    F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
{
    Arc::new(move |ctx, payload| {
        let args = payload.as_json(&ctx.core, ctx)?;
        listener(ctx, args).map(EventReturn::Json)
    })
}
/// The chain continuation handed to a [`Middleware`].
pub type Next<'a> = Box<dyn FnOnce(Value) -> Result<Value, CordisError> + 'a>;
/// A middleware participates in [`Context::waterfall`]: transform the
/// value and delegate via `next(value)?`, or short-circuit with a value.
pub type Middleware =
    Arc<dyn for<'a> Fn(&Context, Value, Next<'a>) -> Result<Value, CordisError> + Send + Sync>;

pub(crate) struct Hook {
    pub id: u64,
    /// Liveness guard shared with every snapshot copy of the listener;
    /// flipped by removal so active dispatches skip removals.
    pub live: Arc<AtomicBool>,
    pub listener: Listener,
    /// The isolation map of the context that registered the listener.
    /// Service-event dispatches compare it against the touched service's
    /// label, so service events stay inside their isolation group.
    pub isolate: Arc<crate::context::IsolateMap>,
}

/// The fiber and the registration context's isolation map for a listener.
#[derive(Clone)]
pub(crate) struct ListenerOwner {
    pub(crate) fiber: Arc<Fiber>,
    pub(crate) isolate: Arc<crate::context::IsolateMap>,
}

impl ListenerOwner {
    pub(crate) fn new(fiber: Arc<Fiber>, isolate: Arc<crate::context::IsolateMap>) -> Self {
        Self { fiber, isolate }
    }
}

pub(crate) struct MiddlewareEntry {
    pub id: u64,
    /// Liveness guard shared with snapshot copies of the middleware. A
    /// middleware removed by an earlier link in the chain is skipped in
    /// the same dispatch, just like a removed listener.
    pub live: Arc<AtomicBool>,
    pub owner: Weak<Fiber>,
    pub mw: Middleware,
}

/// Storage for one host's event hooks and middleware chains. Keeping one
/// table per host scopes same-name events to the host that owns it.
#[derive(Default)]
pub(crate) struct EventBus {
    hooks: Mutex<HashMap<String, Vec<Hook>>>,
    middlewares: Mutex<HashMap<String, Vec<MiddlewareEntry>>>,
}

impl EventBus {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn snapshot(&self, name: &str) -> Vec<Listener> {
        let hooks = self.hooks.lock().unwrap();
        hooks
            .get(name)
            .map(|list| list.iter().map(|hook| hook.listener.clone()).collect())
            .unwrap_or_default()
    }

    fn snapshot_filtered(&self, name: &str, keep: impl Fn(&Hook) -> bool) -> Vec<Listener> {
        let hooks = self.hooks.lock().unwrap();
        hooks
            .get(name)
            .map(|list| {
                list.iter()
                    .filter(|hook| keep(hook))
                    .map(|hook| hook.listener.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn remove_hook(&self, name: &str, id: u64) -> bool {
        let removed = {
            let mut hooks = self.hooks.lock().unwrap();
            let Some(list) = hooks.get_mut(name) else {
                return false;
            };
            let Some(index) = list.iter().position(|hook| hook.id == id) else {
                return false;
            };
            let hook = list.remove(index);
            // Flip liveness before dropping the entry: listeners already
            // cloned into an active dispatch observe the removal and skip
            // themselves.
            hook.live.store(false, Ordering::Release);
            if list.is_empty() {
                hooks.remove(name);
            }
            hook
        };
        // Drop the user closure outside the lock so its destructor may
        // re-enter the runtime without deadlocking.
        drop(removed);
        true
    }
}

/// Upstream cordis renamed plugin to component and later moved this event
/// to `internal/fiber`; the old name is not kept.
pub(crate) const INTERNAL_FIBER: &str = "internal/fiber";
pub(crate) const INTERNAL_STATUS: &str = "internal/status";
pub(crate) const INTERNAL_SERVICE: &str = "internal/service";
pub(crate) const INTERNAL_UPDATE: &str = "internal/update";
pub(crate) const INTERNAL_REPLACE: &str = "internal/replace";

const HOST_FIBER: &str = "fiber";
const HOST_STATUS: &str = "status";
const HOST_SERVICE: &str = "service";
const HOST_REPLACE: &str = "replace";
const FIBER_UPDATE: &str = "update";

/// Route an event name on the legacy `Context` interface to the host that
/// owns it, adapting the deprecated `internal/*` names (#448/#478).
pub(crate) fn route<'a>(core: &'a Arc<Core>, name: &'a str) -> (&'a Arc<EventBus>, &'a str) {
    match name {
        INTERNAL_FIBER => (&core.registry_events, HOST_FIBER),
        INTERNAL_REPLACE => (&core.registry_events, HOST_REPLACE),
        INTERNAL_STATUS => (&core.registry_events, HOST_STATUS),
        INTERNAL_SERVICE => (&core.service_events, HOST_SERVICE),
        _ => (&core.events, name),
    }
}

fn call(listener: &Listener, ctx: &Context, args: &EventPayload<'_>) -> Option<EventReturn> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(ctx, args)))
        .ok()
        .flatten()
}

fn emit_bus(bus: &Arc<EventBus>, ctx: &Context, name: &str, args: &EventPayload<'_>) {
    for listener in bus.snapshot(name) {
        let _ = call(&listener, ctx, args);
    }
}

fn bail_bus(
    bus: &Arc<EventBus>,
    ctx: &Context,
    name: &str,
    args: &EventPayload<'_>,
) -> Option<EventReturn> {
    for listener in bus.snapshot(name) {
        if let Some(value) = call(&listener, ctx, args) {
            return Some(value);
        }
    }
    None
}

pub(crate) fn emit(core: &Arc<Core>, ctx: &Context, name: &str, args: &Value) {
    let payload = EventPayload::from_json(args);
    emit_payload(core, ctx, name, &payload);
}

pub(crate) fn bail(core: &Arc<Core>, ctx: &Context, name: &str, args: &Value) -> Option<Value> {
    let payload = EventPayload::from_json(args);
    bail_payload(core, ctx, name, &payload).map(EventReturn::into_json)
}

pub(crate) fn emit_payload(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    payload: &EventPayload<'_>,
) {
    let (bus, name) = route(core, name);
    emit_bus(bus, ctx, name, payload);
}

pub(crate) fn bail_payload(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    payload: &EventPayload<'_>,
) -> Option<EventReturn> {
    let (bus, name) = route(core, name);
    bail_bus(bus, ctx, name, payload)
}

pub(crate) fn waterfall(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    init: Value,
    fallback: Box<dyn FnOnce(Value) -> Value + '_>,
) -> Result<Value, CordisError> {
    let (bus, name) = route(core, name);
    waterfall_bus(bus, core, ctx, name, init, fallback, false)
}

fn waterfall_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    init: Value,
    fallback: Box<dyn FnOnce(Value) -> Value + '_>,
    report_returned_errors: bool,
) -> Result<Value, CordisError> {
    let middlewares: Vec<(Arc<AtomicBool>, Weak<Fiber>, Middleware)> = bus
        .middlewares
        .lock()
        .unwrap()
        .get(name)
        .map(|list| {
            list.iter()
                .map(|entry| (entry.live.clone(), entry.owner.clone(), entry.mw.clone()))
                .collect()
        })
        .unwrap_or_default();
    run_chain(
        core,
        ctx,
        name,
        &middlewares,
        init,
        fallback,
        report_returned_errors,
    )
}

fn run_chain<'a>(
    core: &'a Arc<Core>,
    ctx: &'a Context,
    name: &'a str,
    middlewares: &'a [(Arc<AtomicBool>, Weak<Fiber>, Middleware)],
    value: Value,
    fallback: Box<dyn FnOnce(Value) -> Value + 'a>,
    report_returned_errors: bool,
) -> Result<Value, CordisError> {
    let Some(((live, owner, first), rest)) = middlewares.split_first() else {
        return Ok(fallback(value));
    };
    if !live.load(Ordering::Acquire) {
        return run_chain(
            core,
            ctx,
            name,
            rest,
            value,
            fallback,
            report_returned_errors,
        );
    }
    let next: Next<'a> = Box::new(move |value| {
        run_chain(
            core,
            ctx,
            name,
            rest,
            value,
            fallback,
            report_returned_errors,
        )
    });
    // Keep a copy of the value: a panicking middleware consumes its
    // arguments during the unwind, and the chain continuation (`next`)
    // goes down with it.
    let call_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        first(ctx, value.clone(), next)
    }));
    match call_result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            if report_returned_errors {
                let message = match &error {
                    CordisError::ComponentError(err) => err.to_string(),
                    other => other.to_string(),
                };
                report_middleware_failure(core, ctx, owner, name, "middleware failed", message);
            }
            Err(error)
        }
        Err(payload) => {
            let message = crate::effect::panic_message(&payload);
            report_middleware_failure(
                core,
                ctx,
                owner,
                name,
                "middleware panicked",
                message.clone(),
            );
            Err(CordisError::ComponentError(crate::error::ComponentError(
                format!("middleware panicked: {message}").into(),
            )))
        }
    }
}

fn report_middleware_failure(
    core: &Arc<Core>,
    ctx: &Context,
    owner: &Weak<Fiber>,
    name: &str,
    prefix: &str,
    message: String,
) {
    let report = format!("{prefix}: {message}; chain aborted (event: {name})");
    if let Some(fiber) = owner.upgrade() {
        crate::registry::report_error(core, &fiber, report);
    } else if let Some(fiber) = ctx.fiber.upgrade() {
        crate::registry::report_error(core, &fiber, report);
    }
}

// ---------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------

fn register_hook(
    bus: &Arc<EventBus>,
    owner: &ListenerOwner,
    name: String,
    id: u64,
    label: &str,
    listener: Listener,
    prepend: bool,
) -> EffectHandle {
    // Liveness guard: once removed, the listener returns `None` without
    // running. For `emit` this skips it entirely; for `bail` this keeps
    // the dispatch moving to the next listener — both match "honor
    // listener removal in active dispatch snapshots" (upstream #242).
    let live = Arc::new(AtomicBool::new(true));
    let live_guard = live.clone();
    let owner_fiber = Arc::downgrade(&owner.fiber);
    let guarded: Listener = Arc::new(move |ctx, args| {
        if !live_guard.load(Ordering::Acquire) {
            return None;
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(ctx, args))) {
            Ok(value) => value,
            Err(payload) => {
                let message = crate::effect::panic_message(&payload);
                if let Some(fiber) = owner_fiber.upgrade() {
                    // Resolve the runtime through the owner fiber instead of
                    // capturing a strong `Core` here: the hook lives inside
                    // the runtime's own bus, so a strong handle would form a
                    // reference cycle.
                    let core = fiber.ctx().core;
                    crate::registry::report_error(
                        &core,
                        &fiber,
                        format!("listener panicked: {message}"),
                    );
                }
                None
            }
        }
    });
    {
        let mut hooks = bus.hooks.lock().unwrap();
        let list = hooks.entry(name.clone()).or_default();
        let hook = Hook {
            id,
            listener: guarded,
            live,
            isolate: owner.isolate.clone(),
        };
        if prepend {
            list.insert(0, hook);
        } else {
            list.push(hook);
        }
    }
    let bus2 = bus.clone();
    let name2 = name.clone();
    let handle = EffectHandle::new(format!("{label}.on({name2})"), &owner.fiber);
    handle.push(Box::new(move || {
        bus2.remove_hook(&name2, id);
    }));
    attach_effect(&owner.fiber, handle.clone());
    handle
}

fn on_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    owner: &ListenerOwner,
    name: String,
    label: &str,
    listener: Listener,
    prepend: bool,
) -> EffectHandle {
    let id = core.next_hook_id();
    register_hook(bus, owner, name, id, label, listener, prepend)
}

fn once_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    owner: &ListenerOwner,
    name: String,
    label: &str,
    listener: Listener,
) -> EffectHandle {
    let id = core.next_hook_id();
    let bus2 = Arc::downgrade(bus);
    let name2 = name.clone();
    // The outer liveness guard is not atomic with the hook-table removal:
    // concurrent dispatches can both hold a live snapshot copy. The
    // per-registration flag makes the one-shot claim atomic and wins the
    // race exactly once.
    let fired = Arc::new(AtomicBool::new(false));
    let wrapped: Listener = Arc::new(move |ctx, args| {
        if fired.swap(true, Ordering::AcqRel) {
            return None;
        }
        if let Some(bus) = bus2.upgrade() {
            bus.remove_hook(&name2, id);
        }
        listener(ctx, args)
    });
    register_hook(bus, owner, name, id, label, wrapped, false)
}

pub(crate) fn on(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: Listener,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(on_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        listener,
        prepend,
    ))
}

pub(crate) fn once(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: Listener,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(once_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        listener,
    ))
}

/// Register a middleware on the waterfall chain for `name`. With
/// `prepend` the entry is inserted at the head: prepended entries run
/// before appended ones, most recently prepended first; appended entries
/// keep registration order.
fn middleware_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    name: String,
    label: &str,
    mw: Middleware,
    prepend: bool,
) -> EffectHandle {
    let id = core.next_hook_id();
    let live = Arc::new(AtomicBool::new(true));
    let live_guard = live.clone();
    {
        let mut middlewares = bus.middlewares.lock().unwrap();
        let list = middlewares.entry(name.clone()).or_default();
        let entry = MiddlewareEntry {
            id,
            live,
            owner: Arc::downgrade(fiber),
            mw,
        };
        if prepend {
            list.insert(0, entry);
        } else {
            list.push(entry);
        }
    }
    let bus2 = bus.clone();
    let name2 = name.clone();
    let handle = EffectHandle::new(format!("{label}.middleware({name2})"), fiber);
    handle.push(Box::new(move || {
        live_guard.store(false, Ordering::Release);
        let removed = {
            let mut middlewares = bus2.middlewares.lock().unwrap();
            if let Some(list) = middlewares.get_mut(&name2) {
                let removed = list
                    .iter()
                    .position(|entry| entry.id == id)
                    .map(|index| list.remove(index));
                if list.is_empty() {
                    middlewares.remove(&name2);
                }
                removed
            } else {
                None
            }
        };
        // Drop the user middleware outside the lock.
        drop(removed);
    }));
    attach_effect(fiber, handle.clone());
    handle
}

pub(crate) fn middleware(
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    name: String,
    mw: Middleware,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(middleware_bus(
        bus,
        core,
        fiber,
        routed.to_owned(),
        "ctx",
        mw,
        prepend,
    ))
}

// ---------------------------------------------------------------------
// Host-independent event source
// ---------------------------------------------------------------------

/// A reusable, host-owned event source.
///
/// Each emitter owns its event-name namespace, so two emitters using the
/// same event name do not see each other's listeners. Listeners registered
/// through an emitter are effects of the context's fiber and are removed
/// automatically on fiber unload; removing one during dispatch is honored
/// within that same dispatch. Listener panics are reported as component
/// errors attributed to the fiber that registered the listener.
///
/// The emitter captures [`Context`] for its owner and dispatch context.
/// Use [`EventEmitter::with_label`] to customize the effect-label prefix.
#[derive(Clone)]
pub struct EventEmitter {
    core: Weak<Core>,
    fiber: Weak<Fiber>,
    fiber_id: u64,
    isolate: Arc<crate::context::IsolateMap>,
    bus: Arc<EventBus>,
    label: Arc<str>,
}

impl EventEmitter {
    /// Create an event source scoped to `ctx`'s fiber for listener cleanup.
    pub fn new(ctx: &Context) -> Self {
        Self::with_label(ctx, "ctx")
    }

    /// Create an event source with a custom effect-label prefix.
    pub fn with_label(ctx: &Context, label: impl Into<String>) -> Self {
        Self {
            core: Arc::downgrade(&ctx.core),
            fiber: ctx.fiber.clone(),
            fiber_id: ctx.fiber_id,
            isolate: ctx.isolate.clone(),
            bus: EventBus::new(),
            label: Arc::from(label.into().as_str()),
        }
    }

    pub(crate) fn from_bus(ctx: &Context, bus: Arc<EventBus>, label: &str) -> Self {
        Self {
            core: Arc::downgrade(&ctx.core),
            fiber: ctx.fiber.clone(),
            fiber_id: ctx.fiber_id,
            isolate: ctx.isolate.clone(),
            bus,
            label: Arc::from(label),
        }
    }

    /// Create a view of this source that shares the same events but binds
    /// listener ownership to `ctx`'s fiber.
    ///
    /// A subscriber that receives an emitter held by a service or another
    /// host uses this view so its listeners follow its own fiber's lifetime
    /// instead of the emitter constructor's. Returns `None` when `ctx`
    /// belongs to a different runtime.
    pub fn bind(&self, ctx: &Context) -> Option<Self> {
        let core = self.core.upgrade()?;
        if !Arc::ptr_eq(&core, &ctx.core) {
            return None;
        }
        Some(Self {
            core: Arc::downgrade(&ctx.core),
            fiber: ctx.fiber.clone(),
            fiber_id: ctx.fiber_id,
            isolate: ctx.isolate.clone(),
            bus: self.bus.clone(),
            label: self.label.clone(),
        })
    }

    fn context(&self) -> Option<Context> {
        Some(Context {
            core: self.core.upgrade()?,
            fiber: self.fiber.clone(),
            fiber_id: self.fiber_id,
            isolate: self.isolate.clone(),
        })
    }

    fn active_context(&self, action: &'static str) -> Result<Context, CordisError> {
        self.context().ok_or(CordisError::InactiveContext {
            action,
            fiber: None,
        })
    }

    fn register<F>(
        &self,
        name: impl Into<String>,
        listener: F,
        prepend: bool,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            wrap_json_listener(listener),
            prepend,
        ))
    }

    /// Register a listener that is removed when the owning fiber unloads.
    pub fn on<F>(&self, name: impl Into<String>, listener: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        self.register(name, listener, false)
    }

    /// Register a listener that runs before previously registered ones.
    pub fn on_prepend<F>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        self.register(name, listener, true)
    }

    /// Register a listener that removes itself before its first invocation.
    pub fn once<F>(&self, name: impl Into<String>, listener: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(once_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            wrap_json_listener(listener),
        ))
    }

    /// Dispatch an event to every listener in registration order.
    pub fn emit(&self, name: &str, args: &Value) {
        if let Some(ctx) = self.context() {
            let payload = EventPayload::from_json(args);
            emit_bus(&self.bus, &ctx, name, &payload);
        }
    }

    /// Dispatch an event and return the first `Some` listener result.
    pub fn bail(&self, name: &str, args: &Value) -> Option<Value> {
        let ctx = self.context()?;
        let payload = EventPayload::from_json(args);
        bail_bus(&self.bus, &ctx, name, &payload).map(EventReturn::into_json)
    }

    /// Register a middleware participating in [`EventEmitter::waterfall`].
    pub fn middleware<F>(&self, name: impl Into<String>, mw: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, Value, Next<'_>) -> Result<Value, CordisError> + Send + Sync + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &fiber,
            name.into(),
            &self.label,
            Arc::new(mw),
            false,
        ))
    }

    /// Register a middleware before previously registered ones.
    pub fn middleware_prepend<F>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, Value, Next<'_>) -> Result<Value, CordisError> + Send + Sync + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &fiber,
            name.into(),
            &self.label,
            Arc::new(mw),
            true,
        ))
    }

    /// Run the middleware chain for `name`, ending at `fallback`.
    pub fn waterfall(
        &self,
        name: &str,
        init: Value,
        fallback: impl FnOnce(Value) -> Value,
    ) -> Result<Value, CordisError> {
        let Some(ctx) = self.context() else {
            return Ok(fallback(init));
        };
        waterfall_bus(
            &self.bus,
            &ctx.core,
            &ctx,
            name,
            init,
            Box::new(fallback),
            false,
        )
    }
}

// ---------------------------------------------------------------------
// Internal event emitters
// ---------------------------------------------------------------------

fn root_ctx(core: &Arc<Core>) -> Context {
    Context {
        core: core.clone(),
        fiber: core.root_weak(),
        fiber_id: core.root.id(),
        isolate: Arc::new(crate::context::IsolateMap::default()),
    }
}

pub(crate) fn emit_fiber(core: &Arc<Core>, fiber: &Fiber) {
    let ctx = root_ctx(core);
    let value = json!([fiber.summary()]);
    let payload = EventPayload::from_json(&value);
    emit_bus(&core.registry_events, &ctx, HOST_FIBER, &payload);
}

/// Dispatch an accepted update to the target fiber's own `update` chain.
///
/// The default tail (all middleware delegated via `next`) marks that the
/// update needs a restart and returns `true`; middleware short-circuiting
/// without invoking `next` handled the update in place and returns `false`.
pub(crate) fn accepted_update(ctx: &Context, config: Value) -> Result<bool, CordisError> {
    let Some(fiber) = ctx.current_fiber() else {
        return Ok(true);
    };
    let bus = fiber.events.clone();
    let mut tail_called = false;
    let result = waterfall_bus(
        &bus,
        &ctx.core,
        ctx,
        FIBER_UPDATE,
        config,
        Box::new(|value| {
            tail_called = true;
            value
        }),
        true,
    );
    match result {
        Ok(_) => Ok(tail_called),
        Err(_) if tail_called => Ok(true),
        Err(error) => Err(error),
    }
}

pub(crate) fn emit_replace(core: &Arc<Core>, fiber: &Fiber) {
    let ctx = root_ctx(core);
    let value = json!([fiber.summary()]);
    let payload = EventPayload::from_json(&value);
    emit_bus(&core.registry_events, &ctx, HOST_REPLACE, &payload);
}

pub(crate) fn emit_status(core: &Arc<Core>, fiber: &Fiber, old: crate::fiber::FiberState) {
    let ctx = root_ctx(core);
    let value = json!([fiber.summary(), old.as_str()]);
    let payload = EventPayload::from_json(&value);
    emit_bus(&core.registry_events, &ctx, HOST_STATUS, &payload);
}

/// Announce a service change on the service event source. Only listeners
/// whose registering context shares the touched service's isolation group
/// observe the event — the same per-group visibility as resolution
/// itself (upstream dispatches with an equivalent filter).
pub(crate) fn emit_service(
    core: &Arc<Core>,
    name: &str,
    label: &crate::context::IsolateLabel,
    value: Option<Value>,
) {
    let listeners: Vec<Listener> = core
        .service_events
        .snapshot_filtered(HOST_SERVICE, |hook| hook.isolate.label(name) == *label);
    let ctx = root_ctx(core);
    let args = json!([name, value]);
    let payload = EventPayload::from_json(&args);
    for listener in &listeners {
        call(listener, &ctx, &payload);
    }
}

// ---------------------------------------------------------------------
// Typed events
// ---------------------------------------------------------------------

/// Compile-checked event definition over the string-keyed bus.
pub trait Event {
    /// The string key this event dispatches under.
    const NAME: &'static str;
    /// Payload type handed to listeners.
    type Args: serde::Serialize + serde::de::DeserializeOwned + 'static;
    /// Result type produced by bail semantics.
    type Ret: serde::Serialize + serde::de::DeserializeOwned + 'static;
}

impl Context {
    /// Register a listener for a typed event.
    pub fn on_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        let wrapped: Listener = Arc::new(move |ctx, payload| {
            let args = payload.decode::<E::Args>(&ctx.core, ctx)?;
            listener(ctx, &args).map(EventReturn::from_typed)
        });
        on(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrapped,
            false,
        )
    }

    /// Register a one-shot listener for a typed event.
    pub fn once_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        let wrapped: Listener = Arc::new(move |ctx, payload| {
            let args = payload.decode::<E::Args>(&ctx.core, ctx)?;
            listener(ctx, &args).map(EventReturn::from_typed)
        });
        once(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrapped,
        )
    }

    /// Emit a typed event.
    pub fn emit_event<E: Event>(&self, args: &E::Args) {
        let to_json = || serde_json::to_value(args);
        let payload = EventPayload::from_typed(args, &to_json);
        emit_payload(&self.core, self, E::NAME, &payload);
    }

    /// Emit a typed event with bail semantics.
    pub fn bail_event<E: Event>(&self, args: &E::Args) -> Option<E::Ret> {
        let to_json = || serde_json::to_value(args);
        let payload = EventPayload::from_typed(args, &to_json);
        bail_payload(&self.core, self, E::NAME, &payload).and_then(EventReturn::into_typed)
    }
}
