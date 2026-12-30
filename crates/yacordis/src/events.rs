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
use std::future::Future;
use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context as TaskContext, Poll};

use serde_json::{Value, json};

use crate::async_rt::{BoxFuture, JoinAll, MaybeAsync};
use crate::context::{Context, Core, WeakContext};
use crate::cow_map::CowMap;
use crate::effect::{EffectHandle, attach_effect, attach_effect_ctx};
use crate::error::CordisError;
use crate::fiber::Fiber;
use crate::isolate::{IsolateMap, ServiceKey};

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
        shared_json: Option<&'a OnceLock<Option<Value>>>,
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
                shared_json: None,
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
                shared_json,
            } => {
                if let Some(shared) = shared_json {
                    return shared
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
                        .as_ref();
                }
                json.get_or_init(|| match to_json(*value) {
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
                .as_ref()
            }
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
/// across in-process `bail_*` / `serial_*` calls without a JSON round-trip.
pub(crate) enum EventReturn {
    Json(Value),
    Typed {
        value: Box<dyn Any + Send>,
        to_json: Option<fn(&dyn Any) -> Value>,
    },
}

impl EventReturn {
    fn from_typed<T: serde::Serialize + Send + 'static>(value: T) -> Self {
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

    fn from_native<T: Send + 'static>(value: T) -> Self {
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

/// Owned, `Send + Sync` event payload used for asynchronous `serial` / `parallel`
/// dispatch across `.await` points and threads.
pub(crate) enum OwnedEventPayload {
    Json(Value),
    Typed {
        value: Arc<dyn Any + Send + Sync>,
        to_json: fn(&dyn Any) -> Result<Value, serde_json::Error>,
        json: OnceLock<Option<Value>>,
    },
    Native(Arc<dyn Any + Send + Sync>),
}

impl OwnedEventPayload {
    pub(crate) fn from_json(value: Value) -> Arc<Self> {
        Arc::new(Self::Json(value))
    }

    pub(crate) fn from_typed<T: serde::Serialize + Send + Sync + 'static>(value: T) -> Arc<Self> {
        fn serialize<T: serde::Serialize + 'static>(
            any: &dyn Any,
        ) -> Result<Value, serde_json::Error> {
            match any.downcast_ref::<T>() {
                Some(typed) => serde_json::to_value(typed),
                None => Ok(Value::Null),
            }
        }
        Arc::new(Self::Typed {
            value: Arc::new(value),
            to_json: serialize::<T>,
            json: OnceLock::new(),
        })
    }

    pub(crate) fn from_native<T: Send + Sync + 'static>(value: T) -> Arc<Self> {
        Arc::new(Self::Native(Arc::new(value)))
    }

    fn as_json(&self, core: &Arc<Core>, ctx: &Context) -> Option<&Value> {
        match self {
            Self::Json(value) => Some(value),
            Self::Typed {
                value,
                to_json,
                json,
            } => json
                .get_or_init(|| match to_json(value.as_ref()) {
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
            Self::Native(_) => None,
        }
    }

    fn as_borrowed(&self) -> EventPayload<'_> {
        match self {
            Self::Json(value) => EventPayload::from_json(value),
            Self::Typed {
                value,
                to_json,
                json,
            } => EventPayload {
                source: PayloadSource::Typed {
                    value: value.as_ref(),
                    to_json: *to_json,
                    json: OnceCell::new(),
                    shared_json: Some(json),
                },
                decoded: RefCell::new(None),
            },
            Self::Native(value) => EventPayload {
                source: PayloadSource::Native(value.as_ref()),
                decoded: RefCell::new(None),
            },
        }
    }

    fn decode_arc<T: serde::de::DeserializeOwned + Send + Sync + 'static>(
        &self,
        core: &Arc<Core>,
        ctx: &Context,
    ) -> Option<Arc<T>> {
        match self {
            Self::Typed { value, .. } | Self::Native(value) => {
                if let Ok(typed) = Arc::clone(value).downcast::<T>() {
                    return Some(typed);
                }
            }
            Self::Json(_) => {}
        }
        let raw = self.as_json(core, ctx)?;
        T::deserialize(raw).ok().map(Arc::new)
    }

    fn decode_native_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        match self {
            Self::Typed { value, .. } | Self::Native(value) => {
                Arc::clone(value).downcast::<T>().ok()
            }
            Self::Json(_) => None,
        }
    }
}

pub(crate) type Listener =
    Arc<dyn for<'a> Fn(&Context, &EventPayload<'a>) -> Option<EventReturn> + Send + Sync>;

pub(crate) type AsyncListener = Arc<
    dyn Fn(Context, Arc<OwnedEventPayload>) -> BoxFuture<'static, Option<EventReturn>>
        + Send
        + Sync,
>;

pub(crate) enum HookFn {
    Sync(Listener),
    Async(AsyncListener),
    Dual {
        sync: Listener,
        async_fn: AsyncListener,
    },
}

pub(crate) fn wrap_json_listener<F>(listener: F) -> Listener
where
    F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
{
    Arc::new(move |ctx, payload| {
        let args = payload.as_json(&ctx.core, ctx)?;
        listener(ctx, args).map(EventReturn::Json)
    })
}

pub(crate) fn wrap_async_json_listener<F, Fut>(listener: F) -> AsyncListener
where
    F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Value>> + Send + 'static,
{
    wrap_async_json_listener_if(listener, |_| true)
}

fn wrap_async_json_listener_if<F, Fut>(
    listener: F,
    accepts: impl Fn(&Context) -> bool + Send + Sync + 'static,
) -> AsyncListener
where
    F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Value>> + Send + 'static,
{
    Arc::new(move |ctx, payload| {
        if !accepts(&ctx) {
            return Box::pin(async { None });
        }
        let Some(args) = payload.as_json(&ctx.core, &ctx).cloned() else {
            return Box::pin(async { None });
        };
        let fut = listener(ctx, args);
        Box::pin(async move { fut.await.map(EventReturn::Json) })
    })
}

/// Owned one-shot continuation handed to an async middleware in
/// [`Context::waterfall_async`].
pub struct AsyncNext<T = Value> {
    run: Box<dyn FnOnce(T) -> BoxFuture<'static, Result<T, CordisError>> + Send>,
}

impl<T> AsyncNext<T> {
    pub(crate) fn new(
        run: impl FnOnce(T) -> BoxFuture<'static, Result<T, CordisError>> + Send + 'static,
    ) -> Self {
        Self { run: Box::new(run) }
    }

    /// Delegate to the remainder of the middleware chain asynchronously.
    pub fn call(self, value: T) -> BoxFuture<'static, Result<T, CordisError>> {
        (self.run)(value)
    }
}

/// An asynchronous middleware participating in [`Context::waterfall_async`].
pub type AsyncMiddleware = Arc<
    dyn Fn(Context, Value, AsyncNext<Value>) -> BoxFuture<'static, Result<Value, CordisError>>
        + Send
        + Sync,
>;

pub(crate) enum MiddlewareFn {
    Sync(Middleware),
    Async(AsyncMiddleware),
    Dual {
        sync: Middleware,
        async_fn: AsyncMiddleware,
    },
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

#[derive(Clone, Copy)]
pub(crate) enum HookPayloadKind {
    Any,
    Json,
    Native(TypeId),
}

impl HookPayloadKind {
    fn accepts_borrowed(self, payload: &EventPayload<'_>) -> bool {
        match (self, &payload.source) {
            (Self::Any, _) => true,
            (Self::Json, PayloadSource::Native(_)) => false,
            (Self::Json, _) => true,
            (Self::Native(tid), PayloadSource::Native(value)) => (**value).type_id() == tid,
            (Self::Native(tid), PayloadSource::Typed { value, .. }) => (**value).type_id() == tid,
            (Self::Native(_), PayloadSource::Json(_)) => false,
        }
    }

    fn accepts_owned(self, payload: &OwnedEventPayload) -> bool {
        match (self, payload) {
            (Self::Any, _) => true,
            (Self::Json, OwnedEventPayload::Native(_)) => false,
            (Self::Json, _) => true,
            (Self::Native(tid), OwnedEventPayload::Native(value)) => {
                value.as_ref().type_id() == tid
            }
            (Self::Native(tid), OwnedEventPayload::Typed { value, .. }) => {
                value.as_ref().type_id() == tid
            }
            (Self::Native(_), OwnedEventPayload::Json(_)) => false,
        }
    }
}

pub(crate) struct Hook {
    pub id: u64,
    /// Inline atomic state: `HOOK_LIVE`, `HOOK_ONCE_ARMED`, or `HOOK_DEAD`.
    pub state: AtomicU8,
    pub owner: Weak<Fiber>,
    /// The subscription belongs to a publication rather than a direct
    /// listener registration on the fiber.
    rpc_endpoint: bool,
    payload_kind: HookPayloadKind,
    pub listener: HookFn,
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
    pub(crate) scope: Option<EffectHandle>,
}

impl ListenerOwner {
    pub(crate) fn from_ctx(fiber: Arc<Fiber>, ctx: &Context) -> Self {
        Self {
            fiber,
            isolate: ctx.isolate.clone(),
            scope: ctx.scope.clone(),
        }
    }
}

pub(crate) struct MiddlewareEntry {
    pub id: u64,
    pub live: AtomicBool,
    pub owner: Weak<Fiber>,
    pub mw: MiddlewareFn,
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
const HOST_PUBLICATION: &str = "publication";
const HOST_REPLACE: &str = "replace";
const FIBER_UPDATE: &str = "update";

/// Route an event name on the legacy `Context` interface to the host that
/// owns it, adapting the deprecated `internal/*` names (#448/#478).
pub(crate) fn route<'a>(core: &'a Arc<Core>, name: &'a str) -> (&'a Arc<EventBus>, &'a str) {
    match name {
        INTERNAL_FIBER => (&core.registry_events, HOST_FIBER),
        INTERNAL_REPLACE => (&core.registry_events, HOST_REPLACE),
        INTERNAL_STATUS => (&core.registry_events, HOST_STATUS),
        INTERNAL_SERVICE => (core.service_events(), HOST_SERVICE),
        _ => (&core.events, name),
    }
}

fn claim_hook(bus: &Arc<EventBus>, name: &str, hook: &Hook) -> bool {
    match hook.state.load(Ordering::Acquire) {
        HOOK_DEAD => false,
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
                return false;
            }
            bus.remove_hook(name, hook.id);
            true
        }
        _ => true,
    }
}

fn report_hook_panic(owner: &Weak<Fiber>, message: String) {
    if let Some(fiber) = owner.upgrade() {
        let core = fiber.ctx().core;
        crate::registry::report_error(&core, &fiber, format!("listener panicked: {message}"));
    }
}

struct CatchHookPanic<F>(F);

impl<F: Future> Future for CatchHookPanic<F> {
    type Output = Result<F::Output, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        // SAFETY: `CatchHookPanic` never moves its inner future and has no Drop.
        let inner = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(crate::effect::panic_message(&payload))),
        }
    }
}

// An async listener can panic before it returns its future. Guard construction
// just like a synchronous listener, independently of how the future is polled.
fn invoke_hook<T>(hook: &Hook, f: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(value) => Some(value),
        Err(payload) => {
            report_hook_panic(&hook.owner, crate::effect::panic_message(&payload));
            None
        }
    }
}

async fn poll_listener(
    owner: &Weak<Fiber>,
    future: BoxFuture<'static, Option<EventReturn>>,
) -> Option<EventReturn> {
    match CatchHookPanic(future).await {
        Ok(value) => value,
        Err(message) => {
            report_hook_panic(owner, message);
            None
        }
    }
}

fn call_hook(
    bus: &Arc<EventBus>,
    name: &str,
    hook: &Hook,
    ctx: &Context,
    args: &EventPayload<'_>,
) -> Option<EventReturn> {
    if !hook.payload_kind.accepts_borrowed(args) {
        return None;
    }
    if matches!(&hook.listener, HookFn::Async(_)) && matches!(args.source, PayloadSource::Native(_))
    {
        return None;
    }
    if !claim_hook(bus, name, hook) {
        return None;
    }
    match &hook.listener {
        HookFn::Sync(listener) | HookFn::Dual { sync: listener, .. } => {
            invoke_hook(hook, || listener(ctx, args)).flatten()
        }
        HookFn::Async(listener) => {
            // A synchronous dispatch cannot wait for a result. Run the future
            // on its owner's fiber, with the dispatcher's context as input.
            let fiber = hook.owner.upgrade()?;
            let fut = invoke_hook(hook, || {
                let json = args.as_json(&ctx.core, ctx)?;
                Some(listener(
                    ctx.clone(),
                    OwnedEventPayload::from_json(json.clone()),
                ))
            })??;
            let owner = hook.owner.clone();
            let _ = fiber
                .ctx()
                .spawn(format!("async-listener({name})"), async move {
                    poll_listener(&owner, fut).await;
                });
            None
        }
    }
}

async fn invoke_async_hook(
    hook: &Hook,
    ctx: &Context,
    payload: &Arc<OwnedEventPayload>,
) -> Option<EventReturn> {
    match &hook.listener {
        HookFn::Sync(listener) => {
            let borrowed = payload.as_borrowed();
            invoke_hook(hook, || listener(ctx, &borrowed)).flatten()
        }
        HookFn::Async(async_fn) | HookFn::Dual { async_fn, .. } => {
            let fut = invoke_hook(hook, || async_fn(ctx.clone(), Arc::clone(payload)))?;
            poll_listener(&hook.owner, fut).await
        }
    }
}

async fn serial_bus(
    bus: &Arc<EventBus>,
    ctx: &Context,
    name: &str,
    payload: Arc<OwnedEventPayload>,
) -> Option<EventReturn> {
    let hooks = bus.snapshot(name)?;
    for hook in hooks.iter() {
        if !hook.payload_kind.accepts_owned(&payload) {
            continue;
        }
        if !claim_hook(bus, name, hook) {
            continue;
        }
        if let Some(value) = invoke_async_hook(hook, ctx, &payload).await {
            return Some(value);
        }
    }
    None
}

async fn parallel_bus(
    bus: &Arc<EventBus>,
    ctx: &Context,
    name: &str,
    payload: Arc<OwnedEventPayload>,
) {
    let Some(hooks) = bus.snapshot(name) else {
        return;
    };
    let mut pending: Vec<BoxFuture<'_, ()>> = Vec::new();
    for hook in hooks.iter() {
        if !hook.payload_kind.accepts_owned(&payload) {
            continue;
        }
        if !claim_hook(bus, name, hook) {
            continue;
        }
        match &hook.listener {
            HookFn::Sync(listener) => {
                let borrowed = payload.as_borrowed();
                let _ = invoke_hook(hook, || listener(ctx, &borrowed));
            }
            HookFn::Async(async_fn) | HookFn::Dual { async_fn, .. } => {
                if let Some(fut) = invoke_hook(hook, || async_fn(ctx.clone(), Arc::clone(&payload)))
                {
                    pending.push(Box::pin(async move {
                        poll_listener(&hook.owner, fut).await;
                    }));
                }
            }
        }
    }
    if !pending.is_empty() {
        let _ = JoinAll::new(pending).await;
    }
}

pub(crate) async fn serial(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    args: Value,
) -> Option<Value> {
    let (bus, name) = route(core, name);
    serial_bus(bus, ctx, name, OwnedEventPayload::from_json(args))
        .await
        .map(EventReturn::into_json)
}

pub(crate) async fn parallel(core: &Arc<Core>, ctx: &Context, name: &str, args: Value) {
    let (bus, name) = route(core, name);
    parallel_bus(bus, ctx, name, OwnedEventPayload::from_json(args)).await;
}

pub(crate) async fn serial_payload(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    payload: Arc<OwnedEventPayload>,
) -> Option<EventReturn> {
    let (bus, name) = route(core, name);
    serial_bus(bus, ctx, name, payload).await
}

pub(crate) async fn parallel_payload(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    payload: Arc<OwnedEventPayload>,
) {
    let (bus, name) = route(core, name);
    parallel_bus(bus, ctx, name, payload).await;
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

pub(crate) fn bail_on(
    ctx: &Context,
    target: &Weak<Fiber>,
    event: &str,
    args: &Value,
    accepts: impl Fn(&IsolateMap) -> bool,
) -> Option<Value> {
    let owner = target.upgrade()?;
    if !Arc::ptr_eq(&owner.core.get()?.upgrade()?, &ctx.core) || !ctx.current_fiber()?.is_live() {
        return None;
    }
    // A FiberHandle survives restart. Its execution signal does not.
    let signal = {
        let inner = owner.inner.lock().unwrap();
        if !inner.is_ready() || inner.is_dispose_requested() {
            return None;
        }
        inner.signal.clone()?
    };
    // A request to a fiber cannot select a registry's event source through
    // its internal alias, or an endpoint owned by another publication.
    let bus = &ctx.core.events;
    let hooks = bus.snapshot(event)?;
    let payload = EventPayload::from_json(args);
    for hook in hooks.iter() {
        // Filter before claim_hook so unrelated once listeners are not consumed.
        if !hook.owner.ptr_eq(target)
            || hook.rpc_endpoint
            || matches!(hook.listener, HookFn::Async(_))
        {
            continue;
        }
        // Check after snapshotting and again between re-entrant callbacks.
        if signal.is_cancelled() || !owner.is_ready() || owner.is_disposed() {
            return None;
        }
        if accepts(&hook.isolate) {
            if let Some(value) = call_hook(bus, event, hook, ctx, &payload) {
                return Some(value.into_json());
            }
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
    let call_result = match &first.mw {
        MiddlewareFn::Sync(sync_mw) | MiddlewareFn::Dual { sync: sync_mw, .. } => {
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
            catch_unwind(AssertUnwindSafe(|| (sync_mw)(ctx, value, next)))
        }
        MiddlewareFn::Async(_) => {
            // Skip async-only middleware during synchronous `waterfall`,
            // continuing down the chain (use `waterfall_async` to await async
            // middleware).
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
    };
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

pub(crate) fn waterfall_async<F>(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    init: Value,
    fallback: F,
) -> BoxFuture<'static, Result<Value, CordisError>>
where
    F: FnOnce(Value) -> Value + Send + 'static,
{
    let (bus, routed) = route(core, name);
    waterfall_bus_async(
        Arc::clone(bus),
        Arc::clone(core),
        ctx.clone(),
        routed.to_owned(),
        init,
        fallback,
        false,
    )
}

type AsyncFallback = Arc<std::sync::Mutex<Option<Box<dyn FnOnce(Value) -> Value + Send>>>>;

fn waterfall_bus_async<F>(
    bus: Arc<EventBus>,
    core: Arc<Core>,
    ctx: Context,
    name: String,
    init: Value,
    fallback: F,
    report_returned_errors: bool,
) -> BoxFuture<'static, Result<Value, CordisError>>
where
    F: FnOnce(Value) -> Value + Send + 'static,
{
    let Some(middlewares) = bus.snapshot_middlewares(&name) else {
        return Box::pin(async move { Ok(fallback(init)) });
    };
    let fallback_slot: AsyncFallback = Arc::new(std::sync::Mutex::new(Some(Box::new(fallback))));
    run_chain_async(
        core,
        ctx,
        Arc::from(name.as_str()),
        middlewares,
        0,
        init,
        fallback_slot,
        report_returned_errors,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_chain_async(
    core: Arc<Core>,
    ctx: Context,
    name: Arc<str>,
    middlewares: MiddlewareList,
    mut index: usize,
    value: Value,
    fallback: AsyncFallback,
    report_returned_errors: bool,
) -> BoxFuture<'static, Result<Value, CordisError>> {
    Box::pin(async move {
        let first = loop {
            if index >= middlewares.len() {
                let fb = fallback.lock().unwrap().take();
                return Ok(match fb {
                    Some(f) => f(value),
                    None => value,
                });
            }
            let candidate = &middlewares[index];
            index += 1;
            if candidate.live.load(Ordering::Acquire) {
                break Arc::clone(candidate);
            }
        };
        match &first.mw {
            MiddlewareFn::Sync(sync_mw) => {
                // Capture whether the sync middleware called `next.call(...)`.
                // If it delegates, we resume the rest of the chain asynchronously
                // when any downstream middleware is async.
                let has_downstream_async = middlewares[index..].iter().any(|m| {
                    m.live.load(Ordering::Acquire)
                        && matches!(m.mw, MiddlewareFn::Async(_) | MiddlewareFn::Dual { .. })
                });
                if !has_downstream_async {
                    let mut fb_opt = fallback.lock().unwrap().take();
                    let result = run_chain(
                        &core,
                        &ctx,
                        &name,
                        &middlewares[index - 1..],
                        value,
                        &mut fb_opt,
                        report_returned_errors,
                    );
                    if let Some(fb) = fb_opt {
                        *fallback.lock().unwrap() = Some(fb);
                    }
                    return result;
                }
                let sync_mw = Arc::clone(sync_mw);
                let mut delegated: Option<Value> = None;
                let mut step = |next_val: Value| {
                    delegated = Some(next_val.clone());
                    Ok(next_val)
                };
                let next = Next::new(&mut step);
                let call_result = catch_unwind(AssertUnwindSafe(|| (sync_mw)(&ctx, value, next)));
                match call_result {
                    Ok(Ok(val)) => {
                        if let Some(next_val) = delegated {
                            run_chain_async(
                                core,
                                ctx,
                                name,
                                middlewares,
                                index,
                                next_val,
                                fallback,
                                report_returned_errors,
                            )
                            .await
                        } else {
                            Ok(val)
                        }
                    }
                    Ok(Err(error)) => {
                        if report_returned_errors {
                            let message = match &error {
                                CordisError::ComponentError(err) => err.to_string(),
                                other => other.to_string(),
                            };
                            report_middleware_failure(
                                &core,
                                &ctx,
                                &first.owner,
                                &name,
                                "middleware failed",
                                message,
                            );
                        }
                        Err(error)
                    }
                    Err(payload) => {
                        let message = crate::effect::panic_message(&payload);
                        report_middleware_failure(
                            &core,
                            &ctx,
                            &first.owner,
                            &name,
                            "middleware panicked",
                            message.clone(),
                        );
                        Err(CordisError::ComponentError(crate::error::ComponentError(
                            format!("middleware panicked: {message}").into(),
                        )))
                    }
                }
            }
            MiddlewareFn::Async(async_mw)
            | MiddlewareFn::Dual {
                async_fn: async_mw, ..
            } => {
                let next_core = Arc::clone(&core);
                let next_ctx = ctx.clone();
                let next_name = Arc::clone(&name);
                let next_list = Arc::clone(&middlewares);
                let next_fb = Arc::clone(&fallback);
                let next = AsyncNext::new(move |next_value| {
                    run_chain_async(
                        next_core,
                        next_ctx,
                        next_name,
                        next_list,
                        index,
                        next_value,
                        next_fb,
                        report_returned_errors,
                    )
                });
                let fut =
                    match catch_unwind(AssertUnwindSafe(|| (async_mw)(ctx.clone(), value, next))) {
                        Ok(fut) => fut,
                        Err(payload) => {
                            let message = crate::effect::panic_message(&payload);
                            report_middleware_failure(
                                &core,
                                &ctx,
                                &first.owner,
                                &name,
                                "middleware panicked",
                                message.clone(),
                            );
                            return Err(CordisError::ComponentError(crate::error::ComponentError(
                                format!("middleware panicked: {message}").into(),
                            )));
                        }
                    };
                match CatchHookPanic(fut).await {
                    Ok(Ok(val)) => Ok(val),
                    Ok(Err(error)) => {
                        if report_returned_errors {
                            let message = match &error {
                                CordisError::ComponentError(err) => err.to_string(),
                                other => other.to_string(),
                            };
                            report_middleware_failure(
                                &core,
                                &ctx,
                                &first.owner,
                                &name,
                                "middleware failed",
                                message,
                            );
                        }
                        Err(error)
                    }
                    Err(message) => {
                        report_middleware_failure(
                            &core,
                            &ctx,
                            &first.owner,
                            &name,
                            "middleware panicked",
                            message.clone(),
                        );
                        Err(CordisError::ComponentError(crate::error::ComponentError(
                            format!("middleware panicked: {message}").into(),
                        )))
                    }
                }
            }
        }
    })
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
    RpcEndpoint,
}

struct Subscription {
    bus: Arc<EventBus>,
    name: Arc<str>,
    id: u64,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.bus.remove_hook(&self.name, self.id);
    }
}

// Custom event names may be identical across isolation groups. Check the
// caller before cloning the payload or invoking a guest callback.
pub(crate) fn rpc_handler<FS, FA, Fut>(key: ServiceKey, sync: FS, asynchronous: FA) -> HookFn
where
    FS: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    FA: Fn(Context, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Value>> + Send + 'static,
{
    let accepts = move |ctx: &Context| ctx.isolate_label(&key.name) == key.label;
    let sync_accepts = accepts.clone();
    HookFn::Dual {
        sync: wrap_json_listener(move |ctx, args| {
            if sync_accepts(ctx) {
                sync(ctx, args)
            } else {
                None
            }
        }),
        async_fn: wrap_async_json_listener_if(asynchronous, accepts),
    }
}

/// A published endpoint owns its event subscription. A bound RPC targets
/// this hook directly, even when another service uses the same event name.
pub(crate) struct RpcEndpoint {
    _subscription: Subscription,
    pub(crate) hook: Arc<Hook>,
}

pub(crate) async fn call_rpc_hook(hook: &Hook, ctx: &Context, request: Value) -> Option<Value> {
    invoke_async_hook(hook, ctx, &OwnedEventPayload::from_json(request))
        .await
        .map(EventReturn::into_json)
}

pub(crate) fn rpc_subscription(
    ctx: &Context,
    fiber: &Arc<Fiber>,
    event: &str,
    handler: HookFn,
) -> RpcEndpoint {
    // RPC subscriptions always attach to the global event source so a
    // `$rpc.event` matching an internal alias cannot hook registry/service buses.
    let bus = &ctx.core.events;
    let (subscription, hook) = insert_hook(
        bus,
        &ListenerOwner::from_ctx(fiber.clone(), ctx),
        event,
        ctx.core.next_hook_id(),
        handler,
        HookMode::RpcEndpoint,
    );
    RpcEndpoint {
        _subscription: subscription,
        hook,
    }
}

fn register_hook(
    bus: &Arc<EventBus>,
    owner: &ListenerOwner,
    name: String,
    id: u64,
    label: &str,
    listener: HookFn,
    mode: HookMode,
) -> EffectHandle {
    let (subscription, _) = insert_hook(bus, owner, &name, id, listener, mode);
    let handle = EffectHandle::new(format!("{label}.on({name})"), &owner.fiber);
    handle.push(Box::new(move || drop(subscription)));
    attach_effect(owner.scope.as_ref(), &owner.fiber, handle.clone());
    handle
}

fn insert_hook(
    bus: &Arc<EventBus>,
    owner: &ListenerOwner,
    name: &str,
    id: u64,
    listener: HookFn,
    mode: HookMode,
) -> (Subscription, Arc<Hook>) {
    insert_hook_with_kind(bus, owner, name, id, listener, mode, HookPayloadKind::Any)
}

fn insert_hook_with_kind(
    bus: &Arc<EventBus>,
    owner: &ListenerOwner,
    name: &str,
    id: u64,
    listener: HookFn,
    mode: HookMode,
    payload_kind: HookPayloadKind,
) -> (Subscription, Arc<Hook>) {
    let name_arc: Arc<str> = Arc::from(name);
    let initial_state = match mode {
        HookMode::Once => HOOK_ONCE_ARMED,
        HookMode::Append | HookMode::Prepend | HookMode::RpcEndpoint => HOOK_LIVE,
    };
    let prepend = matches!(mode, HookMode::Prepend);
    let hook = Arc::new(Hook {
        id,
        state: AtomicU8::new(initial_state),
        owner: Arc::downgrade(&owner.fiber),
        rpc_endpoint: matches!(mode, HookMode::RpcEndpoint),
        payload_kind,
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
    let subscription = Subscription {
        bus: bus.clone(),
        name: name_arc,
        id,
    };
    (subscription, hook)
}

fn on_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    owner: &ListenerOwner,
    name: String,
    label: &str,
    listener: HookFn,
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
    listener: HookFn,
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
        HookFn::Sync(listener),
        prepend,
    ))
}

pub(crate) fn on_async(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: AsyncListener,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(on_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        HookFn::Async(listener),
        prepend,
    ))
}

pub(crate) fn on_dual(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    sync: Listener,
    async_fn: AsyncListener,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(on_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        HookFn::Dual { sync, async_fn },
        prepend,
    ))
}

pub(crate) fn once_bus_with_kind(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    owner: &ListenerOwner,
    name: String,
    label: &str,
    listener: HookFn,
    payload_kind: HookPayloadKind,
) -> EffectHandle {
    let id = core.next_hook_id();
    let (subscription, _) = insert_hook_with_kind(
        bus,
        owner,
        &name,
        id,
        listener,
        HookMode::Once,
        payload_kind,
    );
    let handle = EffectHandle::new(format!("{label}.on({name})"), &owner.fiber);
    handle.push(Box::new(move || drop(subscription)));
    attach_effect(owner.scope.as_ref(), &owner.fiber, handle.clone());
    handle
}

pub(crate) fn once_with_kind(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: HookFn,
    payload_kind: HookPayloadKind,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(once_bus_with_kind(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        listener,
        payload_kind,
    ))
}

pub(crate) fn once(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: Listener,
) -> Result<EffectHandle, CordisError> {
    once_with_kind(
        core,
        owner,
        name,
        HookFn::Sync(listener),
        HookPayloadKind::Json,
    )
}

pub(crate) fn once_async(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    listener: AsyncListener,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(once_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        HookFn::Async(listener),
    ))
}

pub(crate) fn once_dual(
    core: &Arc<Core>,
    owner: ListenerOwner,
    name: String,
    sync: Listener,
    async_fn: AsyncListener,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(once_bus(
        bus,
        core,
        &owner,
        routed.to_owned(),
        "ctx",
        HookFn::Dual { sync, async_fn },
    ))
}

/// Register a middleware on the waterfall chain for `name`. With
/// `prepend` the entry is inserted at the head: prepended entries run
/// before appended ones, most recently prepended first; appended entries
/// keep registration order.
#[allow(clippy::too_many_arguments)]
fn middleware_bus(
    bus: &Arc<EventBus>,
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    label: &str,
    mw: MiddlewareFn,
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
    attach_effect_ctx(ctx, fiber, handle.clone());
    handle
}

fn middleware_typed_bus<T: 'static>(
    bus: &Arc<EventBus>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: &str,
    label: &str,
    mw: TypedMiddlewareFn<T>,
    prepend: bool,
) -> EffectHandle {
    let id = ctx.core.next_hook_id();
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
    attach_effect_ctx(ctx, fiber, handle.clone());
    handle
}

pub(crate) fn middleware(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    mw: Middleware,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(middleware_bus(
        bus,
        core,
        ctx,
        fiber,
        routed.to_owned(),
        "ctx",
        MiddlewareFn::Sync(mw),
        prepend,
    ))
}

pub(crate) fn middleware_async(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    mw: AsyncMiddleware,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(middleware_bus(
        bus,
        core,
        ctx,
        fiber,
        routed.to_owned(),
        "ctx",
        MiddlewareFn::Async(mw),
        prepend,
    ))
}

pub(crate) fn middleware_dual(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    sync_mw: Middleware,
    async_mw: AsyncMiddleware,
    prepend: bool,
) -> Result<EffectHandle, CordisError> {
    let (bus, routed) = route(core, &name);
    Ok(middleware_bus(
        bus,
        core,
        ctx,
        fiber,
        routed.to_owned(),
        "ctx",
        MiddlewareFn::Dual {
            sync: sync_mw,
            async_fn: async_mw,
        },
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
    type Args: serde::Serialize + serde::de::DeserializeOwned + Send + Sync + 'static;
    /// Result type produced by bail / serial semantics.
    type Ret: serde::Serialize + serde::de::DeserializeOwned + Send + 'static;
}

/// Pure in-process strongly-typed event requiring no `serde` bounds.
///
/// `emit_native` and `bail_native` borrow the payload and call only synchronous
/// listeners. Use `serial_native` or `parallel_native` to hand ownership to
/// the dispatcher and include asynchronous listeners.
pub trait NativeEvent {
    /// The string key this event dispatches under.
    const NAME: &'static str;
    /// Payload type handed to listeners by reference.
    type Args: Send + Sync + 'static;
    /// Result type produced by bail / serial semantics.
    type Ret: Send + 'static;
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

fn wrap_event_async_listener<E: Event, Fut>(
    listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
) -> AsyncListener
where
    Fut: Future<Output = Option<E::Ret>> + Send + 'static,
{
    Arc::new(move |ctx, payload| {
        let Some(args) = payload.decode_arc::<E::Args>(&ctx.core, &ctx) else {
            return Box::pin(async { None });
        };
        let fut = listener(ctx, args);
        Box::pin(async move { fut.await.map(EventReturn::from_typed) })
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

fn wrap_native_async_listener<E: NativeEvent, Fut>(
    listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
) -> AsyncListener
where
    Fut: Future<Output = Option<E::Ret>> + Send + 'static,
{
    Arc::new(move |ctx, payload| {
        let Some(args) = payload.decode_native_arc::<E::Args>() else {
            return Box::pin(async { None });
        };
        let fut = listener(ctx, args);
        Box::pin(async move { fut.await.map(EventReturn::from_native) })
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
/// The emitter remembers the bound [`Context`], including isolation and caller,
/// without keeping the runtime or an enclosing effect alive.
/// Use [`EventEmitter::with_label`] to customize the effect-label prefix.
#[derive(Clone)]
pub struct EventEmitter {
    ctx: WeakContext,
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
            ctx: ctx.downgrade(),
            bus: EventBus::new(),
            label: Arc::from(label.into().as_str()),
        }
    }

    pub(crate) fn from_bus(ctx: &Context, bus: Arc<EventBus>, label: &str) -> Self {
        Self {
            ctx: ctx.downgrade(),
            bus,
            label: Arc::from(label),
        }
    }

    /// Create a view of this source that shares the same events but binds
    /// dispatch to `ctx` and listener ownership to its fiber.
    ///
    /// A subscriber that receives an emitter held by a service or another
    /// host uses this view so its listeners follow its own fiber's lifetime
    /// instead of the emitter constructor's. Returns `None` when `ctx`
    /// belongs to a different runtime.
    pub fn bind(&self, ctx: &Context) -> Option<Self> {
        let core = self.ctx.core.upgrade()?;
        if !Arc::ptr_eq(&core, &ctx.core) {
            return None;
        }
        Some(Self {
            ctx: ctx.downgrade(),
            bus: self.bus.clone(),
            label: self.label.clone(),
        })
    }

    fn context(&self) -> Option<Context> {
        self.ctx.upgrade()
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
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            HookFn::Sync(wrap_json_listener(listener)),
            prepend,
        ))
    }

    /// Register an asynchronous listener on this emitter.
    pub fn on_async<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            HookFn::Async(wrap_async_json_listener(listener)),
            false,
        ))
    }

    /// Register an asynchronous listener before previously registered ones.
    pub fn on_async_prepend<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            HookFn::Async(wrap_async_json_listener(listener)),
            true,
        ))
    }

    /// Register a one-shot asynchronous listener on this emitter.
    pub fn once_async<F, Fut>(
        &self,
        name: impl Into<String>,
        listener: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(once_bus(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            HookFn::Async(wrap_async_json_listener(listener)),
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
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(once_bus_with_kind(
            &self.bus,
            &ctx.core,
            &owner,
            name.into(),
            &self.label,
            HookFn::Sync(wrap_json_listener(listener)),
            HookPayloadKind::Json,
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

    /// Asynchronously dispatch an event sequentially to all listeners (both
    /// sync and async) in registration order, short-circuiting on the first
    /// `Some` return value (Cordis v4 `serial`).
    pub async fn serial(&self, name: &str, args: &Value) -> Option<Value> {
        let ctx = self.context()?;
        serial_bus(
            &self.bus,
            &ctx,
            name,
            OwnedEventPayload::from_json(args.clone()),
        )
        .await
        .map(EventReturn::into_json)
    }

    /// Asynchronously dispatch an event concurrently to all listeners (both
    /// sync and async) and wait for all to settle (Cordis v4 `parallel`).
    pub async fn parallel(&self, name: &str, args: &Value) {
        if let Some(ctx) = self.context() {
            parallel_bus(
                &self.bus,
                &ctx,
                name,
                OwnedEventPayload::from_json(args.clone()),
            )
            .await;
        }
    }

    /// Register a listener for a typed [`Event`].
    pub fn on_event<E: Event>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Sync(wrap_event_listener::<E>(listener)),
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
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(once_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Sync(wrap_event_listener::<E>(listener)),
        ))
    }

    /// Register an asynchronous listener for a typed [`Event`].
    pub fn on_event_async<E: Event, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Async(wrap_event_async_listener::<E, Fut>(listener)),
            false,
        ))
    }

    /// Asynchronously dispatch a typed [`Event`] sequentially (`serial`).
    pub async fn serial_event<E: Event>(&self, args: E::Args) -> Option<E::Ret> {
        let ctx = self.context()?;
        serial_bus(
            &self.bus,
            &ctx,
            E::NAME,
            OwnedEventPayload::from_typed(args),
        )
        .await
        .and_then(EventReturn::into_typed)
    }

    /// Asynchronously dispatch a typed [`Event`] concurrently (`parallel`).
    pub async fn parallel_event<E: Event>(&self, args: E::Args) {
        if let Some(ctx) = self.context() {
            parallel_bus(
                &self.bus,
                &ctx,
                E::NAME,
                OwnedEventPayload::from_typed(args),
            )
            .await;
        }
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
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Sync(wrap_native_listener::<E>(listener)),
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
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(once_bus_with_kind(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Sync(wrap_native_listener::<E>(listener)),
            HookPayloadKind::Native(TypeId::of::<E::Args>()),
        ))
    }

    /// Register an asynchronous listener for a zero-copy [`NativeEvent`].
    pub fn on_native_async<E: NativeEvent, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let ctx = self.active_context("register a listener")?;
        let fiber = ctx.active_fiber("register a listener")?;
        let owner = ListenerOwner::from_ctx(fiber, &ctx);
        Ok(on_bus(
            &self.bus,
            &ctx.core,
            &owner,
            E::NAME.to_owned(),
            &self.label,
            HookFn::Async(wrap_native_async_listener::<E, Fut>(listener)),
            false,
        ))
    }

    /// Asynchronously dispatch a zero-copy [`NativeEvent`] sequentially (`serial`).
    pub async fn serial_native<E: NativeEvent>(&self, args: E::Args) -> Option<E::Ret> {
        let ctx = self.context()?;
        serial_bus(
            &self.bus,
            &ctx,
            E::NAME,
            OwnedEventPayload::from_native(args),
        )
        .await
        .and_then(EventReturn::into_native)
    }

    /// Asynchronously dispatch a zero-copy [`NativeEvent`] concurrently (`parallel`).
    pub async fn parallel_native<E: NativeEvent>(&self, args: E::Args) {
        if let Some(ctx) = self.context() {
            parallel_bus(
                &self.bus,
                &ctx,
                E::NAME,
                OwnedEventPayload::from_native(args),
            )
            .await;
        }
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
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Sync(Arc::new(mw)),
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
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Sync(Arc::new(mw)),
            true,
        ))
    }

    /// Register an asynchronous middleware participating in [`EventEmitter::waterfall_async`].
    pub fn middleware_async<F, Fut>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value, AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Async(Arc::new(move |c, v, n| Box::pin(mw(c, v, n)))),
            false,
        ))
    }

    /// Register an asynchronous middleware before previously registered ones.
    pub fn middleware_async_prepend<F, Fut>(
        &self,
        name: impl Into<String>,
        mw: F,
    ) -> Result<EffectHandle, CordisError>
    where
        F: Fn(Context, Value, AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Async(Arc::new(move |c, v, n| Box::pin(mw(c, v, n)))),
            true,
        ))
    }

    /// Register a dual sync+async middleware participating in both
    /// [`EventEmitter::waterfall`] and [`EventEmitter::waterfall_async`].
    pub fn middleware_dual<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_mw: FS,
        async_mw: FA,
    ) -> Result<EffectHandle, CordisError>
    where
        FS: Fn(&Context, Value, Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
        FA: Fn(Context, Value, AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Dual {
                sync: Arc::new(sync_mw),
                async_fn: Arc::new(move |c, v, n| Box::pin(async_mw(c, v, n))),
            },
            false,
        ))
    }

    /// Register a dual sync+async middleware before previously registered ones.
    pub fn middleware_dual_prepend<FS, FA, Fut>(
        &self,
        name: impl Into<String>,
        sync_mw: FS,
        async_mw: FA,
    ) -> Result<EffectHandle, CordisError>
    where
        FS: Fn(&Context, Value, Next<'_, Value>) -> Result<Value, CordisError>
            + Send
            + Sync
            + 'static,
        FA: Fn(Context, Value, AsyncNext<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, CordisError>> + Send + 'static,
    {
        let ctx = self.active_context("register a middleware")?;
        let fiber = ctx.active_fiber("register a middleware")?;
        Ok(middleware_bus(
            &self.bus,
            &ctx.core,
            &ctx,
            &fiber,
            name.into(),
            &self.label,
            MiddlewareFn::Dual {
                sync: Arc::new(sync_mw),
                async_fn: Arc::new(move |c, v, n| Box::pin(async_mw(c, v, n))),
            },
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

    /// Run the middleware chain asynchronously, awaiting both sync and async
    /// middlewares in registration order.
    pub async fn waterfall_async(
        &self,
        name: &str,
        init: Value,
        fallback: impl FnOnce(Value) -> Value + Send + 'static,
    ) -> Result<Value, CordisError> {
        let Some(ctx) = self.context() else {
            return Ok(fallback(init));
        };
        waterfall_bus_async(
            Arc::clone(&self.bus),
            Arc::clone(&ctx.core),
            ctx,
            name.to_owned(),
            init,
            fallback,
            false,
        )
        .await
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
            &ctx,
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
            &ctx,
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
        registry_view: false,
        scope: None,
        caller: None,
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

/// Async-capable counterpart of [`accepted_update`]: runs synchronously when
/// the fiber's `update` chain has no async middleware, otherwise returns a
/// `Pending` future awaiting the full chain.
pub(crate) fn accepted_update_maybe_async(
    ctx: &Context,
    config: Value,
) -> MaybeAsync<'static, Result<bool, CordisError>> {
    let Some(fiber) = ctx.current_fiber() else {
        return MaybeAsync::Ready(Ok(true));
    };
    let Some(bus) = fiber.events_if_init() else {
        return MaybeAsync::Ready(Ok(true));
    };
    let has_async = bus.snapshot_middlewares(FIBER_UPDATE).is_some_and(|list| {
        list.iter().any(|m| {
            m.live.load(Ordering::Acquire)
                && matches!(m.mw, MiddlewareFn::Async(_) | MiddlewareFn::Dual { .. })
        })
    });
    if !has_async {
        return MaybeAsync::Ready(accepted_update(ctx, config));
    }
    let bus = Arc::clone(bus);
    let core = Arc::clone(&ctx.core);
    let ctx = ctx.clone();
    MaybeAsync::Pending(Box::pin(async move {
        let tail_called = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&tail_called);
        let result = waterfall_bus_async(
            bus,
            core,
            ctx,
            FIBER_UPDATE.to_owned(),
            config,
            move |value| {
                flag.store(true, Ordering::Release);
                value
            },
            true,
        )
        .await;
        let called = tail_called.load(Ordering::Acquire);
        match result {
            Ok(_) => Ok(called),
            Err(_) if called => Ok(true),
            Err(error) => Err(error),
        }
    }))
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
pub(crate) fn emit_service(ctx: &Context, name: &str) {
    emit_service_event(ctx, name, HOST_SERVICE, |ctx| {
        let value = crate::reflect::resolve(&ctx.core, ctx, name)
            .and_then(|slot| slot.get_value())
            .and_then(|value| value.downcast::<Value>().ok());
        json!([name, value.as_deref()])
    });
}

/// Invalidate cached publications without retaining their values or
/// endpoints. Observers re-read the current binding even on nested emits.
pub(crate) fn emit_publication(ctx: &Context, name: &str) {
    emit_service_event(ctx, name, HOST_PUBLICATION, |_| json!([name]));
}

fn emit_service_event(
    emitter: &Context,
    name: &str,
    event: &str,
    args: impl FnOnce(&Context) -> Value,
) {
    let Some(bus) = emitter.core.service_events.get() else {
        return;
    };
    let Some(hooks) = bus.snapshot(event) else {
        return;
    };
    let label = emitter.isolate_label(name);
    if !hooks.iter().any(|hook| hook.isolate.label(name) == label) {
        return;
    }
    let ctx = Context {
        registry_view: true,
        ..emitter.clone()
    };
    let args = args(&ctx);
    let payload = EventPayload::from_json(&args);
    for hook in hooks.iter() {
        if hook.isolate.label(name) == label {
            let _ = call_hook(bus, event, hook, &ctx, &payload);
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
            ListenerOwner::from_ctx(fiber, self),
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
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            wrap_event_listener::<E>(listener),
        )
    }

    /// Register an asynchronous listener for a typed [`Event`].
    pub fn on_event_async<E: Event, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        on_async(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            wrap_event_async_listener::<E, Fut>(listener),
            false,
        )
    }

    /// Register a one-shot asynchronous listener for a typed [`Event`].
    pub fn once_event_async<E: Event, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        once_async(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            wrap_event_async_listener::<E, Fut>(listener),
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

    /// Asynchronously dispatch a typed [`Event`] sequentially (`serial`).
    pub async fn serial_event<E: Event>(&self, args: E::Args) -> Option<E::Ret> {
        serial_payload(
            &self.core,
            self,
            E::NAME,
            OwnedEventPayload::from_typed(args),
        )
        .await
        .and_then(EventReturn::into_typed)
    }

    /// Asynchronously dispatch a typed [`Event`] concurrently (`parallel`).
    pub async fn parallel_event<E: Event>(&self, args: E::Args) {
        parallel_payload(
            &self.core,
            self,
            E::NAME,
            OwnedEventPayload::from_typed(args),
        )
        .await;
    }

    /// Register a listener for a zero-copy in-process [`NativeEvent`].
    pub fn on_native<E: NativeEvent>(
        &self,
        listener: impl Fn(&Context, &E::Args) -> Option<E::Ret> + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError> {
        let fiber = self.active_fiber("register a listener")?;
        on(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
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
        once_with_kind(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            HookFn::Sync(wrap_native_listener::<E>(listener)),
            HookPayloadKind::Native(TypeId::of::<E::Args>()),
        )
    }

    /// Register an asynchronous listener for a zero-copy [`NativeEvent`].
    pub fn on_native_async<E: NativeEvent, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        on_async(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            wrap_native_async_listener::<E, Fut>(listener),
            false,
        )
    }

    /// Register a one-shot asynchronous listener for a zero-copy [`NativeEvent`].
    pub fn once_native_async<E: NativeEvent, Fut>(
        &self,
        listener: impl Fn(Context, Arc<E::Args>) -> Fut + Send + Sync + 'static,
    ) -> Result<EffectHandle, CordisError>
    where
        Fut: Future<Output = Option<E::Ret>> + Send + 'static,
    {
        let fiber = self.active_fiber("register a listener")?;
        once_with_kind(
            &self.core,
            ListenerOwner::from_ctx(fiber, self),
            E::NAME.to_owned(),
            HookFn::Async(wrap_native_async_listener::<E, Fut>(listener)),
            HookPayloadKind::Native(TypeId::of::<E::Args>()),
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

    /// Asynchronously dispatch a zero-copy [`NativeEvent`] sequentially (`serial`).
    pub async fn serial_native<E: NativeEvent>(&self, args: E::Args) -> Option<E::Ret> {
        serial_payload(
            &self.core,
            self,
            E::NAME,
            OwnedEventPayload::from_native(args),
        )
        .await
        .and_then(EventReturn::into_native)
    }

    /// Asynchronously dispatch a zero-copy [`NativeEvent`] concurrently (`parallel`).
    pub async fn parallel_native<E: NativeEvent>(&self, args: E::Args) {
        parallel_payload(
            &self.core,
            self,
            E::NAME,
            OwnedEventPayload::from_native(args),
        )
        .await;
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
            self,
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
            self,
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
