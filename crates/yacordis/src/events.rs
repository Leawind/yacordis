//! The event system: synchronous `emit`, `bail`, and `waterfall`/`cascade`.
//!
//! An [`EventEmitter`] owns its own event-name namespace, so hosts holding
//! separate emitters never observe each other's listeners even when their
//! event names coincide. Listeners are stored in copy-on-write slices so
//! dispatches are wait-free and allocation-free on the read path, while
//! removals are still honored inside active dispatches (cordis TS #242).

use std::any::{Any, TypeId};
use std::cell::{OnceCell, RefCell};
use std::collections::HashMap;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use serde_json::{Value, json};

use crate::context::{Context, Core, IsolateLabel, IsolateMap};
use crate::cow_map::CowMap;
use crate::effect::{EffectHandle, attach_effect};
use crate::error::CordisError;
use crate::fiber::Fiber;

const HOOK_LIVE: u8 = 0;
const HOOK_ONCE_ARMED: u8 = 1;
const HOOK_DEAD: u8 = 2;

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
        to_json: fn(&dyn Any) -> Result<Value, serde_json::Error>,
        json: OnceCell<Option<Value>>,
    },
    Native(&'a dyn Any),
}

type DecodedCache = HashMap<TypeId, Option<Rc<dyn Any>>>;

/// Single-dispatch event payload supporting zero-copy typed/native fan-out,
/// lazy JSON serialization for raw listeners, and per-type deserialization
/// caching when dispatching JSON payloads to multiple typed listeners.
pub(crate) struct EventPayload<'a> {
    source: PayloadSource<'a>,
    decoded: RefCell<Option<DecodedCache>>,
}

impl<'a> EventPayload<'a> {
    pub(crate) fn from_json(value: &'a Value) -> Self {
        Self {
            source: PayloadSource::Json(value),
            decoded: RefCell::new(None),
        }
    }

    pub(crate) fn from_typed<T: serde::Serialize + 'static>(value: &'a T) -> Self {
        fn serialize<T: serde::Serialize + 'static>(
            any: &dyn Any,
        ) -> Result<Value, serde_json::Error> {
            match any.downcast_ref::<T>() {
                Some(typed) => serde_json::to_value(typed),
                None => Ok(Value::Null),
            }
        }
        Self {
            source: PayloadSource::Typed {
                value,
                to_json: serialize::<T>,
                json: OnceCell::new(),
            },
            decoded: RefCell::new(None),
        }
    }

    pub(crate) fn from_native<T: 'static>(value: &'a T) -> Self {
        Self {
            source: PayloadSource::Native(value),
            decoded: RefCell::new(None),
        }
    }

    fn as_json(&self, core: &Arc<Core>, ctx: &Context) -> Option<&Value> {
        match &self.source {
            PayloadSource::Json(value) => Some(value),
            PayloadSource::Typed {
                value,
                to_json,
                json,
            } => json
                .get_or_init(|| match to_json(*value) {
                    Ok(v) => Some(v),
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
            PayloadSource::Native(_) => None,
        }
    }

    fn decode_native<T: 'static>(&self) -> Option<&'a T> {
        match &self.source {
            PayloadSource::Native(value) | PayloadSource::Typed { value, .. } => {
                value.downcast_ref::<T>()
            }
            PayloadSource::Json(_) => None,
        }
    }

    fn decode<T: serde::de::DeserializeOwned + 'static>(
        &self,
        core: &Arc<Core>,
        ctx: &Context,
    ) -> Option<BorrowedOrRc<'a, T>> {
        if let PayloadSource::Typed { value, .. } | PayloadSource::Native(value) = &self.source {
            if let Some(typed) = value.downcast_ref::<T>() {
                return Some(BorrowedOrRc::Borrowed(typed));
            }
        }
        let type_id = TypeId::of::<T>();
        if let Some(cache) = self.decoded.borrow().as_ref() {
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
        self.decoded
            .borrow_mut()
            .get_or_insert_with(HashMap::new)
            .insert(type_id, stored);
        parsed.map(BorrowedOrRc::Owned)
    }
}

/// Return value from a listener invocation, preserving typed and native values
/// across in-process `bail_*` calls without a JSON round-trip.
pub(crate) enum EventReturn {
    Json(Value),
    Typed {
        value: Box<dyn Any>,
        to_json: Option<fn(&dyn Any) -> Value>,
    },
}

impl EventReturn {
    fn from_typed<T: serde::Serialize + 'static>(value: T) -> Self {
        fn serialize<T: serde::Serialize + 'static>(any: &dyn Any) -> Value {
            any.downcast_ref::<T>()
                .and_then(|v| serde_json::to_value(v).ok())
                .unwrap_or(Value::Null)
        }
        Self::Typed {
            value: Box::new(value),
            to_json: Some(serialize::<T>),
        }
    }

    fn from_native<T: 'static>(value: T) -> Self {
        Self::Typed {
            value: Box::new(value),
            to_json: None,
        }
    }

    fn into_json(self) -> Value {
        match self {
            Self::Json(value) => value,
            Self::Typed { value, to_json } => to_json.map_or(Value::Null, |f| f(value.as_ref())),
        }
    }

    fn into_typed<T: serde::de::DeserializeOwned + 'static>(self) -> Option<T> {
        match self {
            Self::Json(value) => serde_json::from_value(value).ok(),
            Self::Typed { value, to_json } => match value.downcast::<T>() {
                Ok(boxed) => Some(*boxed),
                Err(value) => {
                    let f = to_json?;
                    serde_json::from_value(f(value.as_ref())).ok()
                }
            },
        }
    }

    fn into_native<T: 'static>(self) -> Option<T> {
        match self {
            Self::Typed { value, .. } => value.downcast::<T>().ok().map(|b| *b),
            Self::Json(_) => None,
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

/// Stack-borrowed one-shot continuation handed to a middleware.
pub struct Next<'a, T = Value> {
    run: &'a mut dyn FnMut(T) -> Result<T, CordisError>,
}

impl<'a, T> Next<'a, T> {
    pub(crate) fn new(run: &'a mut dyn FnMut(T) -> Result<T, CordisError>) -> Self {
        Self { run }
    }

    /// Delegate to the remainder of the middleware chain.
    pub fn call(self, value: T) -> Result<T, CordisError> {
        (self.run)(value)
    }
}

/// A middleware participates in [`Context::waterfall`]: transform the
/// value and delegate via `next.call(value)?`, or short-circuit with a value.
pub type Middleware = Arc<
    dyn for<'a> Fn(&Context, Value, Next<'a, Value>) -> Result<Value, CordisError> + Send + Sync,
>;

type TypedMiddlewareFn<T> =
    Arc<dyn for<'a> Fn(&Context, T, Next<'a, T>) -> Result<T, CordisError> + Send + Sync>;

pub(crate) struct Hook {
    pub id: u64,
    /// Inline atomic state: `HOOK_LIVE`, `HOOK_ONCE_ARMED`, or `HOOK_DEAD`.
    pub state: AtomicU8,
    pub owner: Weak<Fiber>,
    pub listener: Listener,
    /// The isolation map of the context that registered the listener.
    /// Service-event dispatches compare it against the touched service's
    /// label, so service events stay inside their isolation group.
    pub isolate: IsolateMap,
}

/// The fiber and the registration context's isolation map for a listener.
#[derive(Clone)]
pub(crate) struct ListenerOwner {
    pub(crate) fiber: Arc<Fiber>,
    pub(crate) isolate: IsolateMap,
}

impl ListenerOwner {
    pub(crate) fn new(fiber: Arc<Fiber>, isolate: IsolateMap) -> Self {
        Self { fiber, isolate }
    }
}

pub(crate) struct MiddlewareEntry {
    pub id: u64,
    pub live: AtomicBool,
    pub owner: Weak<Fiber>,
    pub mw: Middleware,
}

struct TypedMiddlewareEntry<T> {
    id: u64,
    live: AtomicBool,
    owner: Weak<Fiber>,
    mw: TypedMiddlewareFn<T>,
}

type HookList = Arc<[Arc<Hook>]>;
type MiddlewareList = Arc<[Arc<MiddlewareEntry>]>;
type TypedCascadeMap = CowMap<(Arc<str>, TypeId), Arc<dyn Any + Send + Sync>>;

/// Storage for one host's event hooks and middleware chains. Copy-on-write
/// snapshots make dispatches wait-free and allocation-free.
#[derive(Default)]
pub(crate) struct EventBus {
    hooks: CowMap<Arc<str>, HookList>,
    middlewares: CowMap<Arc<str>, MiddlewareList>,
    typed_cascades: OnceLock<TypedCascadeMap>,
}

impl EventBus {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn has_listeners(&self, name: &str) -> bool {
        self.hooks.contains_key(name)
    }

    fn snapshot(&self, name: &str) -> Option<HookList> {
        self.hooks.get(name)
    }

    fn snapshot_middlewares(&self, name: &str) -> Option<MiddlewareList> {
        self.middlewares.get(name)
    }

    fn remove_hook(&self, name: &str, id: u64) {
        self.hooks.update(|map| {
            let Some(list) = map.get(name) else {
                return;
            };
            let Some(index) = list.iter().position(|hook| hook.id == id) else {
                return;
            };
            list[index].state.store(HOOK_DEAD, Ordering::Release);
            if list.len() == 1 {
                map.remove(name);
            } else {
                let mut next = Vec::with_capacity(list.len() - 1);
                next.extend(list[..index].iter().cloned());
                next.extend(list[index + 1..].iter().cloned());
                map.insert(Arc::from(name), Arc::from(next));
            }
        });
    }

    fn remove_middleware(&self, name: &str, id: u64) {
        self.middlewares.update(|map| {
            let Some(list) = map.get(name) else {
                return;
            };
            let Some(index) = list.iter().position(|entry| entry.id == id) else {
                return;
            };
            list[index].live.store(false, Ordering::Release);
            if list.len() == 1 {
                map.remove(name);
            } else {
                let mut next = Vec::with_capacity(list.len() - 1);
                next.extend(list[..index].iter().cloned());
                next.extend(list[index + 1..].iter().cloned());
                map.insert(Arc::from(name), Arc::from(next));
            }
        });
    }

    fn typed_cascades_map(&self) -> &TypedCascadeMap {
        self.typed_cascades.get_or_init(CowMap::new)
    }

    fn remove_typed_middleware<T: 'static>(&self, name: &str, id: u64) {
        let Some(table) = self.typed_cascades.get() else {
            return;
        };
        let key = (Arc::from(name), TypeId::of::<T>());
        table.update(|map| {
            let Some(any) = map.get(&key) else {
                return;
            };
            let Some(list) = any.downcast_ref::<Arc<[Arc<TypedMiddlewareEntry<T>>]>>() else {
                return;
            };
            let Some(index) = list.iter().position(|entry| entry.id == id) else {
                return;
            };
            list[index].live.store(false, Ordering::Release);
            if list.len() == 1 {
                map.remove(&key);
            } else {
                let mut next = Vec::with_capacity(list.len() - 1);
                next.extend(list[..index].iter().cloned());
                next.extend(list[index + 1..].iter().cloned());
                let arc: Arc<[Arc<TypedMiddlewareEntry<T>>]> = Arc::from(next);
                map.insert(key, Arc::new(arc));
            }
        });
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

fn call_hook(
    bus: &Arc<EventBus>,
    name: &str,
    hook: &Hook,
    ctx: &Context,
    args: &EventPayload<'_>,
) -> Option<EventReturn> {
    match hook.state.load(Ordering::Acquire) {
        HOOK_DEAD => return None,
        HOOK_ONCE_ARMED => {
            if hook
                .state
                .compare_exchange(
                    HOOK_ONCE_ARMED,
                    HOOK_DEAD,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                return None;
            }
            bus.remove_hook(name, hook.id);
        }
        _ => {}
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (hook.listener)(ctx, args))) {
        Ok(value) => value,
        Err(payload) => {
            let message = crate::effect::panic_message(&payload);
            if let Some(fiber) = hook.owner.upgrade() {
                // Resolve the runtime through the owner fiber instead of
                // capturing a strong `Core` in the hook (which would cycle).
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
}

fn emit_bus(bus: &Arc<EventBus>, ctx: &Context, name: &str, args: &EventPayload<'_>) {
    let Some(hooks) = bus.snapshot(name) else {
        return;
    };
    for hook in hooks.iter() {
        let _ = call_hook(bus, name, hook, ctx, args);
    }
}

fn bail_bus(
    bus: &Arc<EventBus>,
    ctx: &Context,
    name: &str,
    args: &EventPayload<'_>,
) -> Option<EventReturn> {
    let hooks = bus.snapshot(name)?;
    for hook in hooks.iter() {
        if let Some(value) = call_hook(bus, name, hook, ctx, args) {
            return Some(value);
        }
    }
    None
}

pub(crate) fn emit(core: &Arc<Core>, ctx: &Context, name: &str, args: &Value) {
    let (bus, name) = route(core, name);
    let Some(hooks) = bus.snapshot(name) else {
        return;
    };
    let payload = EventPayload::from_json(args);
    for hook in hooks.iter() {
        let _ = call_hook(bus, name, hook, ctx, &payload);
    }
}

pub(crate) fn bail(core: &Arc<Core>, ctx: &Context, name: &str, args: &Value) -> Option<Value> {
    let (bus, name) = route(core, name);
    let hooks = bus.snapshot(name)?;
    let payload = EventPayload::from_json(args);
    for hook in hooks.iter() {
        if let Some(value) = call_hook(bus, name, hook, ctx, &payload) {
            return Some(value.into_json());
        }
    }
    None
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
    fallback: impl FnOnce(Value) -> Value,
) -> Result<Value, CordisError> {
    let (bus, name) = route(core, name);
    waterfall_bus(bus, core, ctx, name, init, fallback, false)
}

fn waterfall_bus<F>(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    init: Value,
    fallback: F,
    report_returned_errors: bool,
) -> Result<Value, CordisError>
where
    F: FnOnce(Value) -> Value,
{
    let Some(middlewares) = bus.snapshot_middlewares(name) else {
        return Ok(fallback(init));
    };
    let mut fallback = Some(fallback);
    run_chain(
        core,
        ctx,
        name,
        &middlewares,
        init,
        &mut fallback,
        report_returned_errors,
    )
}

fn run_chain<F>(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    middlewares: &[Arc<MiddlewareEntry>],
    value: Value,
    fallback: &mut Option<F>,
    report_returned_errors: bool,
) -> Result<Value, CordisError>
where
    F: FnOnce(Value) -> Value,
{
    let mut rest = middlewares;
    let first = loop {
        let Some((head, tail)) = rest.split_first() else {
            return match fallback.take() {
                Some(f) => Ok(f(value)),
                None => Ok(value),
            };
        };
        rest = tail;
        if head.live.load(Ordering::Acquire) {
            break head;
        }
    };
    let mut step = |next_value: Value| {
        run_chain(
            core,
            ctx,
            name,
            rest,
            next_value,
            fallback,
            report_returned_errors,
        )
    };
    let next = Next::new(&mut step);
    let call_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        (first.mw)(ctx, value, next)
    }));
    match call_result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            if report_returned_errors {
                let message = match &error {
                    CordisError::ComponentError(err) => err.to_string(),
                    other => other.to_string(),
                };
                report_middleware_failure(
                    core,
                    ctx,
                    &first.owner,
                    name,
                    "middleware failed",
                    message,
                );
            }
            Err(error)
        }
        Err(payload) => {
            let message = crate::effect::panic_message(&payload);
            report_middleware_failure(
                core,
                ctx,
                &first.owner,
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

fn cascade_typed_bus<T: 'static, F>(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    init: T,
    fallback: F,
) -> Result<T, CordisError>
where
    F: FnOnce(T) -> T,
{
    let Some(table) = bus.typed_cascades.get() else {
        return Ok(fallback(init));
    };
    let key = (Arc::from(name), TypeId::of::<T>());
    let Some(list) = table
        .load()
        .get(&key)
        .and_then(|any| any.downcast_ref::<Arc<[Arc<TypedMiddlewareEntry<T>>]>>())
        .cloned()
    else {
        return Ok(fallback(init));
    };
    let mut fallback = Some(fallback);
    run_typed_chain(core, ctx, name, &list, init, &mut fallback)
}

fn run_typed_chain<T: 'static, F>(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    middlewares: &[Arc<TypedMiddlewareEntry<T>>],
    value: T,
    fallback: &mut Option<F>,
) -> Result<T, CordisError>
where
    F: FnOnce(T) -> T,
{
    let mut rest = middlewares;
    let first = loop {
        let Some((head, tail)) = rest.split_first() else {
            return match fallback.take() {
                Some(f) => Ok(f(value)),
                None => Ok(value),
            };
        };
        rest = tail;
        if head.live.load(Ordering::Acquire) {
            break head;
        }
    };
    let mut step = |next_value: T| run_typed_chain(core, ctx, name, rest, next_value, fallback);
    let next = Next::new(&mut step);
    let call_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        (first.mw)(ctx, value, next)
    }));
    match call_result {
        Ok(result) => result,
        Err(payload) => {
            let message = crate::effect::panic_message(&payload);
            report_middleware_failure(
                core,
                ctx,
                &first.owner,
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

#[derive(Clone, Copy)]
enum HookMode {
    Append,
    Prepend,
    Once,
}

fn register_hook(
    bus: &Arc<EventBus>,
    owner: &ListenerOwner,
    name: String,
    id: u64,
    label: &str,
    listener: Listener,
    mode: HookMode,
) -> EffectHandle {
    let name_arc: Arc<str> = Arc::from(name.as_str());
    let initial_state = match mode {
        HookMode::Once => HOOK_ONCE_ARMED,
        HookMode::Append | HookMode::Prepend => HOOK_LIVE,
    };
    let prepend = matches!(mode, HookMode::Prepend);
    let hook = Arc::new(Hook {
        id,
        state: AtomicU8::new(initial_state),
        owner: Arc::downgrade(&owner.fiber),
        listener,
        isolate: owner.isolate.clone(),
    });
    bus.hooks.update(|map| {
        let mut next = match map.get(&name_arc) {
            Some(existing) => Vec::with_capacity(existing.len() + 1),
            None => Vec::with_capacity(1),
        };
        if prepend {
            next.push(hook.clone());
            if let Some(existing) = map.get(&name_arc) {
                next.extend(existing.iter().cloned());
            }
        } else {
            if let Some(existing) = map.get(&name_arc) {
                next.extend(existing.iter().cloned());
            }
            next.push(hook.clone());
        }
        map.insert(name_arc.clone(), Arc::from(next));
    });
    let bus2 = bus.clone();
    let handle = EffectHandle::new(format!("{label}.on({name_arc})"), &owner.fiber);
    handle.push(Box::new(move || {
        bus2.remove_hook(&name_arc, id);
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
    let mode = if prepend {
        HookMode::Prepend
    } else {
        HookMode::Append
    };
    register_hook(bus, owner, name, id, label, listener, mode)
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
    register_hook(bus, owner, name, id, label, listener, HookMode::Once)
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
    let name_arc: Arc<str> = Arc::from(name.as_str());
    let entry = Arc::new(MiddlewareEntry {
        id,
        live: AtomicBool::new(true),
        owner: Arc::downgrade(fiber),
        mw,
    });
    bus.middlewares.update(|map| {
        let mut next = match map.get(&name_arc) {
            Some(existing) => Vec::with_capacity(existing.len() + 1),
            None => Vec::with_capacity(1),
        };
        if prepend {
            next.push(entry.clone());
            if let Some(existing) = map.get(&name_arc) {
                next.extend(existing.iter().cloned());
            }
        } else {
            if let Some(existing) = map.get(&name_arc) {
                next.extend(existing.iter().cloned());
            }
            next.push(entry.clone());
        }
        map.insert(name_arc.clone(), Arc::from(next));
    });
    let bus2 = bus.clone();
    let handle = EffectHandle::new(format!("{label}.middleware({name_arc})"), fiber);
    handle.push(Box::new(move || {
        bus2.remove_middleware(&name_arc, id);
    }));
    attach_effect(fiber, handle.clone());
    handle
}

fn middleware_typed_bus<T: 'static>(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    name: &str,
    label: &str,
    mw: TypedMiddlewareFn<T>,
    prepend: bool,
) -> EffectHandle {
    let id = core.next_hook_id();
    let name_arc: Arc<str> = Arc::from(name);
    let key = (name_arc.clone(), TypeId::of::<T>());
    let entry = Arc::new(TypedMiddlewareEntry {
        id,
        live: AtomicBool::new(true),
        owner: Arc::downgrade(fiber),
        mw,
    });
    bus.typed_cascades_map().update(|map| {
        let existing = map
            .get(&key)
            .and_then(|any| any.downcast_ref::<Arc<[Arc<TypedMiddlewareEntry<T>>]>>());
        let mut next = match existing {
            Some(list) => Vec::with_capacity(list.len() + 1),
            None => Vec::with_capacity(1),
        };
        if prepend {
            next.push(entry.clone());
            if let Some(list) = existing {
                next.extend(list.iter().cloned());
            }
        } else {
            if let Some(list) = existing {
                next.extend(list.iter().cloned());
            }
            next.push(entry.clone());
        }
        let arc: Arc<[Arc<TypedMiddlewareEntry<T>>]> = Arc::from(next);
        map.insert(key, Arc::new(arc));
    });
    let bus2 = bus.clone();
    let handle = EffectHandle::new(format!("{label}.middleware({name_arc})"), fiber);
    handle.push(Box::new(move || {
        bus2.remove_typed_middleware::<T>(&name_arc, id);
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
// Event trait definitions
// ---------------------------------------------------------------------

/// Compile-checked event definition over the string-keyed bus that can also
/// interoperate with JSON / cross-boundary listeners.
pub trait Event {
    /// The string key this event dispatches under.
    const NAME: &'static str;
    /// Payload type handed to listeners.
    type Args: serde::Serialize + serde::de::DeserializeOwned + 'static;
    /// Result type produced by bail semantics.
    type Ret: serde::Serialize + serde::de::DeserializeOwned + 'static;
}

/// Pure in-process strongly-typed event requiring no `serde` bounds.
pub trait NativeEvent {
    /// The string key this event dispatches under.
    const NAME: &'static str;
    /// Payload type handed to listeners by reference.
    type Args: 'static;
    /// Result type produced by bail semantics.
    type Ret: 'static;
}

/// Strongly-typed zero-copy middleware chain definition.
pub trait Cascade {
    /// The string key this cascade dispatches under.
    const NAME: &'static str;
    /// Value flowing through the middleware chain.
    type Value: 'static;
}

fn wrap_event_listener<E: Event>(
    listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
) -> Listener {
    Arc::new(move |ctx, payload| {
        let args = payload.decode::<E::Args>(&ctx.core, ctx)?;
        listener(ctx, &args).map(EventReturn::from_typed)
    })
}

fn wrap_native_listener<E: NativeEvent>(
    listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
) -> Listener {
    Arc::new(move |ctx, payload| {
        let args = payload.decode_native::<E::Args>()?;
        listener(ctx, args).map(EventReturn::from_native)
    })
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
    isolate: IsolateMap,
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
        let Some(hooks) = self.bus.snapshot(name) else {
            return;
        };
        if let Some(ctx) = self.context() {
            let payload = EventPayload::from_json(args);
            for hook in hooks.iter() {
                let _ = call_hook(&self.bus, name, hook, &ctx, &payload);
            }
        }
    }

    /// Dispatch an event and return the first `Some` listener result.
    pub fn bail(&self, name: &str, args: &Value) -> Option<Value> {
        let hooks = self.bus.snapshot(name)?;
        let ctx = self.context()?;
        let payload = EventPayload::from_json(args);
        for hook in hooks.iter() {
            if let Some(value) = call_hook(&self.bus, name, hook, &ctx, &payload) {
                return Some(value.into_json());
            }
        }
        None
    }

    /// Register a listener for a typed [`Event`].
    pub fn on_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            wrap_event_listener::<E>(listener),
            false,
        ))
    }

    /// Register a one-shot listener for a typed [`Event`].
    pub fn once_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(once_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            wrap_event_listener::<E>(listener),
        ))
    }

    /// Emit a typed [`Event`].
    pub fn emit_event<E: Event>(&self, args: &E::Args) {
        let Some(hooks) = self.bus.snapshot(E::NAME) else {
            return;
        };
        if let Some(ctx) = self.context() {
            let payload = EventPayload::from_typed(args);
            for hook in hooks.iter() {
                let _ = call_hook(&self.bus, E::NAME, hook, &ctx, &payload);
            }
        }
    }

    /// Emit a typed [`Event`] with bail semantics.
    pub fn bail_event<E: Event>(&self, args: &E::Args) -> Option<E::Ret> {
        let hooks = self.bus.snapshot(E::NAME)?;
        let ctx = self.context()?;
        let payload = EventPayload::from_typed(args);
        for hook in hooks.iter() {
            if let Some(value) = call_hook(&self.bus, E::NAME, hook, &ctx, &payload) {
                return value.into_typed();
            }
        }
        None
    }

    /// Register a listener for a zero-copy in-process [`NativeEvent`].
    pub fn on_native<E: NativeEvent>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            wrap_native_listener::<E>(listener),
            false,
        ))
    }

    /// Register a one-shot listener for a zero-copy in-process [`NativeEvent`].
    pub fn once_native<E: NativeEvent>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::new(fiber, ctx.isolate.clone());
        Ok(once_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            wrap_native_listener::<E>(listener),
        ))
    }

    /// Emit a zero-copy in-process [`NativeEvent`].
    pub fn emit_native<E: NativeEvent>(&self, args: &E::Args) {
        let Some(hooks) = self.bus.snapshot(E::NAME) else {
            return;
        };
        if let Some(ctx) = self.context() {
            let payload = EventPayload::from_native(args);
            for hook in hooks.iter() {
                let _ = call_hook(&self.bus, E::NAME, hook, &ctx, &payload);
            }
        }
    }

    /// Emit a zero-copy in-process [`NativeEvent`] with bail semantics.
    pub fn bail_native<E: NativeEvent>(&self, args: &E::Args) -> Option<E::Ret> {
        let hooks = self.bus.snapshot(E::NAME)?;
        let ctx = self.context()?;
        let payload = EventPayload::from_native(args);
        for hook in hooks.iter() {
            if let Some(value) = call_hook(&self.bus, E::NAME, hook, &ctx, &payload) {
                return value.into_native();
            }
        }
        None
    }

    /// Register a middleware participating in [`EventEmitter::waterfall`].
    pub fn middleware<F>(&self, name: impl Into<String>, mw: F) -> Result<EffectHandle, CordisError>
    where
        F: Fn(&Context, Value, Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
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
        F: Fn(&Context, Value, Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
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
        waterfall_bus(&self.bus, &ctx.core, &ctx, name, init, fallback, false)
    }

    /// Register a middleware participating in a typed [`Cascade`].
    pub fn middleware_typed<C: Cascade>(
        &self,
        mw: impl Fn(&Context, C::Value, Next<'_, C::Value>) -> Result<C::Value, CordisError>
        + Send
        + Sync
        + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a typed middleware")?;
        let fiber = ctx.active_fiber("register a typed middleware")?;
        Ok(middleware_typed_bus::<C::Value>(
            &self.bus,
            &ctx.core,
            &fiber,
            C::NAME,
            &self.label,
            Arc::new(mw),
            false,
        ))
    }

    /// Register a typed [`Cascade`] middleware before previously registered ones.
    pub fn middleware_typed_prepend<C: Cascade>(
        &self,
        mw: impl Fn(&Context, C::Value, Next<'_, C::Value>) -> Result<C::Value, CordisError>
        + Send
        + Sync
        + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a typed middleware")?;
        let fiber = ctx.active_fiber("register a typed middleware")?;
        Ok(middleware_typed_bus::<C::Value>(
            &self.bus,
            &ctx.core,
            &fiber,
            C::NAME,
            &self.label,
            Arc::new(mw),
            true,
        ))
    }

    /// Run a typed [`Cascade`] middleware chain, ending at `fallback`.
    pub fn cascade_typed<C: Cascade>(
        &self,
        init: C::Value,
        fallback: impl FnOnce(C::Value) -> C::Value,
    ) -> Result<C::Value, CordisError> {
        let Some(ctx) = self.context() else {
            return Ok(fallback(init));
        };
        cascade_typed_bus(&self.bus, &ctx.core, &ctx, C::NAME, init, fallback)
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
        isolate: IsolateMap::default(),
    }
}

pub(crate) fn emit_fiber(core: &Arc<Core>, fiber: &Fiber) {
    if !core.registry_events.has_listeners(HOST_FIBER) {
        return;
    }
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
    let Some(bus) = fiber.events_if_init() else {
        return Ok(true);
    };
    let mut tail_called = false;
    let result = waterfall_bus(
        bus,
        &ctx.core,
        ctx,
        FIBER_UPDATE,
        config,
        |value| {
            tail_called = true;
            value
        },
        true,
    );
    match result {
        Ok(_) => Ok(tail_called),
        Err(_) if tail_called => Ok(true),
        Err(error) => Err(error),
    }
}

pub(crate) fn emit_replace(core: &Arc<Core>, fiber: &Fiber) {
    if !core.registry_events.has_listeners(HOST_REPLACE) {
        return;
    }
    let ctx = root_ctx(core);
    let value = json!([fiber.summary()]);
    let payload = EventPayload::from_json(&value);
    emit_bus(&core.registry_events, &ctx, HOST_REPLACE, &payload);
}

pub(crate) fn emit_status(core: &Arc<Core>, fiber: &Fiber, old: crate::fiber::FiberState) {
    if !core.registry_events.has_listeners(HOST_STATUS) {
        return;
    }
    let ctx = root_ctx(core);
    let value = json!([fiber.summary(), old.as_str()]);
    let payload = EventPayload::from_json(&value);
    emit_bus(&core.registry_events, &ctx, HOST_STATUS, &payload);
}

/// Announce a service change on the service event source. Only listeners
/// whose registering context shares the touched service's isolation group
/// observe the event — the same per-group visibility as resolution
/// itself (upstream dispatches with an equivalent filter).
pub(crate) fn emit_service(core: &Arc<Core>, name: &str, label: IsolateLabel) {
    let Some(hooks) = core.service_events.snapshot(HOST_SERVICE) else {
        return;
    };
    if !hooks.iter().any(|hook| hook.isolate.label(name) == label) {
        return;
    }
    // Only JSON services surface on the event bus; clone only when at least
    // one listener in this isolation group exists.
    let value = core
        .store_impl(name, label)
        .map(|impl_| impl_.get_value())
        .and_then(|v| v.downcast::<Value>().ok())
        .map(|boxed| (*boxed).clone());
    let ctx = root_ctx(core);
    let args = json!([name, value]);
    let payload = EventPayload::from_json(&args);
    for hook in hooks.iter() {
        if hook.isolate.label(name) == label {
            let _ = call_hook(&core.service_events, HOST_SERVICE, hook, &ctx, &payload);
        }
    }
}

// ---------------------------------------------------------------------
// Context typed event & cascade helpers
// ---------------------------------------------------------------------

impl Context {
    /// Register a listener for a typed [`Event`].
    pub fn on_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        on(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrap_event_listener::<E>(listener),
            false,
        )
    }

    /// Register a one-shot listener for a typed [`Event`].
    pub fn once_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        once(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrap_event_listener::<E>(listener),
        )
    }

    /// Emit a typed [`Event`].
    pub fn emit_event<E: Event>(&self, args: &E::Args) {
        let payload = EventPayload::from_typed(args);
        emit_payload(&self.core, self, E::NAME, &payload);
    }

    /// Emit a typed [`Event`] with bail semantics.
    pub fn bail_event<E: Event>(&self, args: &E::Args) -> Option<E::Ret> {
        let payload = EventPayload::from_typed(args);
        bail_payload(&self.core, self, E::NAME, &payload).and_then(EventReturn::into_typed)
    }

    /// Register a listener for a zero-copy in-process [`NativeEvent`].
    pub fn on_native<E: NativeEvent>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        on(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrap_native_listener::<E>(listener),
            false,
        )
    }

    /// Register a one-shot listener for a zero-copy in-process [`NativeEvent`].
    pub fn once_native<E: NativeEvent>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        once(
            &self.core,
            ListenerOwner::new(fiber, self.isolate.clone()),
            E::NAME.to_owned(),
            wrap_native_listener::<E>(listener),
        )
    }

    /// Emit a zero-copy in-process [`NativeEvent`].
    pub fn emit_native<E: NativeEvent>(&self, args: &E::Args) {
        let payload = EventPayload::from_native(args);
        emit_payload(&self.core, self, E::NAME, &payload);
    }

    /// Emit a zero-copy in-process [`NativeEvent`] with bail semantics.
    pub fn bail_native<E: NativeEvent>(&self, args: &E::Args) -> Option<E::Ret> {
        let payload = EventPayload::from_native(args);
        bail_payload(&self.core, self, E::NAME, &payload).and_then(EventReturn::into_native)
    }

    /// Register a middleware participating in a typed [`Cascade`].
    pub fn middleware_typed<C: Cascade>(
        &self,
        mw: impl Fn(&Context, C::Value, Next<'_, C::Value>) -> Result<C::Value, CordisError>
        + Send
        + Sync
        + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a typed middleware")?;
        let (bus, routed) = route(&self.core, C::NAME);
        Ok(middleware_typed_bus::<C::Value>(
            bus,
            &self.core,
            &fiber,
            routed,
            "ctx",
            Arc::new(mw),
            false,
        ))
    }

    /// Register a typed [`Cascade`] middleware before previously registered ones.
    pub fn middleware_typed_prepend<C: Cascade>(
        &self,
        mw: impl Fn(&Context, C::Value, Next<'_, C::Value>) -> Result<C::Value, CordisError>
        + Send
        + Sync
        + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a typed middleware")?;
        let (bus, routed) = route(&self.core, C::NAME);
        Ok(middleware_typed_bus::<C::Value>(
            bus,
            &self.core,
            &fiber,
            routed,
            "ctx",
            Arc::new(mw),
            true,
        ))
    }

    /// Run a typed [`Cascade`] middleware chain, ending at `fallback`.
    pub fn cascade_typed<C: Cascade>(
        &self,
        init: C::Value,
        fallback: impl FnOnce(C::Value) -> C::Value,
    ) -> Result<C::Value, CordisError> {
        let (bus, routed) = route(&self.core, C::NAME);
        cascade_typed_bus(bus, &self.core, self, routed, init, fallback)
    }
}
