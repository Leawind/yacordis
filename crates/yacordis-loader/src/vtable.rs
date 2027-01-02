//! The single static host vtable handed to every component callback, and
//! the `extern "C"` functions behind it.
//!
//! Buffer ownership recap (see `yacordis-component-api`): synchronous
//! read-only inputs arrive as borrowed `RawSlice` views owned by the caller
//! and are never freed by the host; output `RawBuffer`s filled by the host
//! are freed once by the component via `free_buffer`.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::ffi::c_void;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::task::Waker;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis_component_api::{
    ABI_VERSION, AsyncCallback, Callback, HostVTable, RawBuffer, RawCallbacks, RawFuture,
    RawFutureOutput, RawSlice, RawWakerFfi, log_level,
};

use crate::adapter::{Invocation, SendAsyncCallback, SendCallback, SendFuture, current_lease};
use crate::blobs::blobs;
use crate::handles::{HandleTable, HostObject};
use crate::lease::LibraryLease;
use yacordis::{CancellationToken, Context, EffectOutcome};

pub(crate) fn handles() -> &'static HandleTable {
    HandleTable::global()
}

thread_local! {
    static LAST_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn clear_last_error() {
    LAST_ERROR.with_borrow_mut(|slot| {
        *slot = None;
    });
}

fn set_last_error(message: impl Into<String>) {
    LAST_ERROR.with_borrow_mut(|slot| {
        *slot = Some(message.into());
    });
}

/// Log lines from components go straight to stderr; a richer logger can be
/// layered on the host side later.
fn component_log(target: &str, level: i32, message: &str) {
    let name = match level {
        log_level::DEBUG => "DEBUG",
        log_level::INFO => "INFO",
        log_level::WARN => "WARN",
        _ => "ERROR",
    };
    eprintln!("[{name}] [{target}] {message}");
}

fn slice_to_str<'a>(slice: RawSlice) -> Cow<'a, str> {
    // SAFETY: caller keeps `slice` valid and immutable for the duration of the call.
    String::from_utf8_lossy(unsafe { slice.as_bytes() })
}

fn slice_to_json(slice: RawSlice) -> Value {
    // SAFETY: caller keeps `slice` valid and immutable for the duration of the call.
    let bytes = unsafe { slice.as_bytes() };
    if bytes.is_empty() {
        return Value::Null;
    }
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

fn make_json(value: &Value) -> RawBuffer {
    yacordis_component_api::buffer_from_vec(serde_json::to_vec(value).unwrap_or_default())
}

unsafe extern "C" fn v_alloc_buffer(len: usize) -> *mut u8 {
    if let Some(lease) = current_lease() {
        lease.note_buffer_alloc();
    }
    yacordis_component_api::alloc_buffer(len)
}

unsafe extern "C" fn v_free_buffer(buffer: RawBuffer) {
    if buffer.ptr.is_null() {
        return;
    }
    if let Some(lease) = current_lease() {
        lease.note_buffer_free();
    }
    yacordis_component_api::free_buffer(buffer);
}

unsafe extern "C" fn v_take_last_error(out: *mut RawBuffer) -> bool {
    if out.is_null() {
        return false;
    }
    let Some(message) = LAST_ERROR.with_borrow_mut(Option::take) else {
        return false;
    };
    let buffer = yacordis_component_api::buffer_from_slice(message.as_bytes());
    if let Some(lease) = current_lease() {
        lease.note_buffer_alloc();
    }
    // SAFETY: `out` was verified non-null above.
    unsafe {
        *out = buffer;
    }
    true
}

unsafe extern "C" fn v_log(ctx_handle: u64, level: i32, target: RawSlice, message: RawSlice) {
    let target = slice_to_str(target);
    let message = slice_to_str(message);
    if target.is_empty() || target == "component" {
        let resolved_target = handles()
            .get_context(ctx_handle)
            .and_then(|ctx| ctx.fiber().name())
            .unwrap_or_else(|| "cordis/component".to_owned());
        component_log(&resolved_target, level, &message);
    } else {
        component_log(&target, level, &message);
    }
}

struct ContextHandleGuard(Option<u64>);

impl ContextHandleGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for ContextHandleGuard {
    fn drop(&mut self) {
        if let Some(id) = self.0.take() {
            handles().remove_context(id);
        }
    }
}

unsafe extern "C" fn v_effect(ctx_handle: u64, label: RawSlice, setup: Callback) -> u64 {
    clear_last_error();
    let label = slice_to_str(label).into_owned();
    let setup = SendCallback::capture(setup);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        // Dropping `setup` releases the component-side state via Drop.
        return 0;
    };
    let result = ctx.effect(label, move |inner_ctx| {
        let inner_handle = handles().insert(HostObject::Context(inner_ctx.clone()));
        let mut guard = ContextHandleGuard(Some(inner_handle));
        // Register removal BEFORE running guest setup so LIFO teardown unwinds
        // guest disposers and nested registrations before removing `inner_handle`.
        inner_ctx.effect("ffi:effect-ctx", move |_| {
            Ok(EffectOutcome::One(Box::new(move || {
                handles().remove_context(inner_handle);
            })))
        })?;
        guard.disarm();
        match setup.invoke("effect setup", inner_handle, &Value::Null) {
            Invocation::Disposers(disposers) => Ok(EffectOutcome::Many(disposers)),
            Invocation::Failed(message) => Err(message.into()),
            Invocation::Ok(_) => Ok(EffectOutcome::None),
        }
    });
    match result {
        Ok(handle) => handles().insert(HostObject::Effect(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

unsafe extern "C" fn v_on(ctx_handle: u64, name: RawSlice, listener: Callback) -> u64 {
    on_impl(ctx_handle, name, listener, false)
}

unsafe extern "C" fn v_once(ctx_handle: u64, name: RawSlice, listener: Callback) -> u64 {
    on_impl(ctx_handle, name, listener, true)
}

fn on_impl(ctx_handle: u64, name: RawSlice, listener: Callback, once: bool) -> u64 {
    clear_last_error();
    let name = slice_to_str(name);
    let listener = SendCallback::capture(listener);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let invoke = move |caller: &Context, args: &Value| {
        // The callback still enters the registering library's lease. Only
        // service reads are delegated to the caller for this invocation.
        let dispatch = handles().dispatch(caller.clone());
        invoke_listener(&listener, dispatch.id(), args)
    };
    let registration_result = if once {
        ctx.once(name.as_ref(), invoke)
    } else {
        ctx.on(name.as_ref(), invoke)
    };
    match registration_result {
        Ok(handle) => handles().insert(HostObject::Effect(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

fn invoke_listener(listener: &SendCallback, ctx_handle: u64, args: &Value) -> Option<Value> {
    match listener.invoke("listener", ctx_handle, args) {
        Invocation::Ok(value) => value,
        Invocation::Disposers(_) => None,
        Invocation::Failed(message) => {
            component_log(
                "cordis/component",
                log_level::ERROR,
                &format!("listener failed: {message}"),
            );
            None
        }
    }
}

unsafe extern "C" fn v_dispose_handle(handle: u64) -> i32 {
    match handles().take_lifecycle(handle) {
        Some(crate::handles::LifecycleHandle::Effect(effect)) => {
            effect.dispose();
            0
        }
        Some(crate::handles::LifecycleHandle::Fiber(fiber)) => {
            let fiber_id = fiber.id();
            // false = already disposed, still a success for the caller.
            let already_disposed = !fiber.dispose();
            let collected = handles().audit_fiber(fiber_id.unwrap_or(u64::MAX));
            blobs().audit_fiber(fiber_id.unwrap_or(u64::MAX));
            if collected > 0 {
                component_log(
                    "cordis/component",
                    log_level::DEBUG,
                    &format!("dispose audit: collected {collected} stale context handles"),
                );
            }
            u8::from(already_disposed) as i32
        }
        Some(crate::handles::LifecycleHandle::Work(work)) => {
            // Disposing a work handle cancels the unit.
            work.cancel();
            0
        }
        None => -2,
    }
}

unsafe extern "C" fn v_set(ctx_handle: u64, name: RawSlice, value: RawSlice) -> i32 {
    clear_last_error();
    let name = slice_to_str(name);
    let value: Value = slice_to_json(value);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return -1;
    };
    match ctx.set(name.as_ref(), Arc::new(value)) {
        Ok(()) => 0,
        Err(err) => {
            set_last_error(err.to_string());
            1
        }
    }
}

unsafe extern "C" fn v_intercept(ctx_handle: u64, name: RawSlice, value: RawSlice) -> i32 {
    clear_last_error();
    let name = slice_to_str(name);
    let value: Value = slice_to_json(value);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return -1;
    };
    match ctx.intercept(name.as_ref(), value) {
        Ok(()) => 0,
        Err(err) => {
            set_last_error(err.to_string());
            1
        }
    }
}

unsafe extern "C" fn v_get(ctx_handle: u64, name: RawSlice, out: *mut RawBuffer) -> bool {
    if out.is_null() {
        return false;
    }
    let name = slice_to_str(name);
    let Some(ctx) = handles().get_read_context(ctx_handle) else {
        return false;
    };
    let found = ctx
        .get_raw(name.as_ref())
        .and_then(|any| any.downcast::<Value>().ok())
        .map(|boxed| make_json(&boxed));
    match found {
        Some(buffer) => {
            if let Some(lease) = current_lease() {
                lease.note_buffer_alloc();
            }
            // SAFETY: `out` was verified non-null above.
            unsafe {
                *out = buffer;
            }
            true
        }
        None => false,
    }
}

unsafe extern "C" fn v_has(ctx_handle: u64, name: RawSlice) -> bool {
    let name = slice_to_str(name);
    let Some(ctx) = handles().get_read_context(ctx_handle) else {
        return false;
    };
    ctx.has(name.as_ref())
}

unsafe extern "C" fn v_emit(ctx_handle: u64, name: RawSlice, args: RawSlice) {
    let name = slice_to_str(name);
    let args = slice_to_json(args);
    if let Some(ctx) = handles().get_context(ctx_handle) {
        ctx.emit(name.as_ref(), &args);
    }
}

unsafe extern "C" fn v_bail(
    ctx_handle: u64,
    name: RawSlice,
    args: RawSlice,
    out: *mut RawBuffer,
) -> bool {
    if out.is_null() {
        return false;
    }
    let name = slice_to_str(name);
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return false;
    };
    match ctx.bail(name.as_ref(), &args) {
        Some(value) => {
            let buffer = make_json(&value);
            if let Some(lease) = current_lease() {
                lease.note_buffer_alloc();
            }
            // SAFETY: `out` was verified non-null above.
            unsafe {
                *out = buffer;
            }
            true
        }
        None => false,
    }
}

unsafe extern "C" fn v_component(
    ctx_handle: u64,
    manifest: RawSlice,
    apply: Callback,
    config: RawSlice,
) -> u64 {
    clear_last_error();
    let manifest = slice_to_json(manifest);
    let config = slice_to_json(config);
    // Capture immediately so early returns still release the component-side
    // callback state through `SendCallback::drop`.
    let apply = SendCallback::capture(apply);
    let parsed = match crate::loader::parse_manifest(&manifest) {
        Ok(parsed) => parsed,
        Err(err) => {
            set_last_error(err.to_string());
            return 0;
        }
    };
    let inject = crate::loader::inject_of(&parsed);
    let name = parsed.name;
    // The child's apply callback points into the parent's library: the
    // child adapter joins the same lease's unload evidence.
    let Some(lease) = crate::adapter::current_lease() else {
        set_last_error("yacordis: no active library lease for child component");
        return 0;
    };
    let child =
        crate::adapter::FfiComponent::create(name, inject, parsed.provides, apply, None, lease);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    match ctx.component_dyn(child, config) {
        Ok(handle) => handles().insert(HostObject::Fiber(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

unsafe extern "C" fn v_fiber_dispose(handle: u64) -> i32 {
    match handles().take_lifecycle(handle) {
        Some(crate::handles::LifecycleHandle::Fiber(fiber)) => {
            // Both audits need the id. A disposed fiber's handle still
            // retains its install-time id, and contexts/blobs are attributed
            // to that same id after the fiber object is gone.
            let fiber_id = fiber.id();
            // false = already disposed, still a success for the caller.
            let disposed_now = !fiber.dispose();
            // I2 host half (resource ownership): dispose-time audit collects context
            // handles bound to the dead fiber.
            let collected = handles().audit_fiber(fiber.id().unwrap_or(u64::MAX));
            blobs().audit_fiber(fiber_id.unwrap_or(u64::MAX));
            if collected > 0 {
                component_log(
                    "cordis/component",
                    log_level::DEBUG,
                    &format!("dispose audit: collected {collected} stale context handles"),
                );
            }
            u8::from(disposed_now) as i32
        }
        Some(crate::handles::LifecycleHandle::Effect(effect)) => {
            effect.dispose();
            0
        }
        Some(crate::handles::LifecycleHandle::Work(work)) => {
            work.cancel();
            0
        }
        None => -2,
    }
}

// The token registry hands each FFI work unit a pollable id: the component
// side sees the token handle as its work callback's `ctx` argument.
struct WorkToken {
    cancellation: CancellationToken,
    // The context the unit was started from: blobs the unit creates belong
    // to its fiber.
    ctx: Context,
}

fn work_tokens() -> &'static RwLock<(AtomicU64, HashMap<u64, WorkToken>)> {
    static TOKENS: OnceLock<RwLock<(AtomicU64, HashMap<u64, WorkToken>)>> = OnceLock::new();
    TOKENS.get_or_init(|| RwLock::new((AtomicU64::new(1), HashMap::new())))
}

fn register_token(cancellation: CancellationToken, ctx: &Context) -> u64 {
    let mut tokens = work_tokens().write().unwrap();
    let id = tokens.0.fetch_add(1, Ordering::Relaxed);
    tokens.1.insert(
        id,
        WorkToken {
            cancellation,
            ctx: ctx.clone(),
        },
    );
    id
}

fn forget_token(id: u64) {
    work_tokens().write().unwrap().1.remove(&id);
}

unsafe extern "C" fn v_run_blocking(
    ctx_handle: u64,
    label: RawSlice,
    work: Callback,
    on_done: Callback,
) -> u64 {
    clear_last_error();
    let label = slice_to_str(label).into_owned();
    let work = SendCallback::capture(work);
    let on_done = SendCallback::capture(on_done);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let work_ctx = ctx.clone();
    let result = ctx.run_blocking(
        label,
        move |token| {
            let token_id = register_token(token.clone(), &work_ctx);
            // The work callback's `ctx` argument is the token handle.
            let invocation = work.invoke("work", token_id, &Value::Null);
            forget_token(token_id);
            match invocation {
                Invocation::Ok(value) => Ok(value.unwrap_or(Value::Null)),
                Invocation::Failed(message) => Err(yacordis::ComponentError::new(message)),
                Invocation::Disposers(_) => Ok(Value::Null),
            }
        },
        move |_, outcome| {
            let envelope = match &outcome {
                yacordis::WorkOutcome::Done(value) => json!({ "tag": "done", "value": value }),
                yacordis::WorkOutcome::Cancelled => json!({ "tag": "cancelled" }),
                yacordis::WorkOutcome::Failed(message) => {
                    json!({ "tag": "failed", "message": message.to_string() })
                }
                yacordis::WorkOutcome::Panicked(message) => {
                    json!({ "tag": "panicked", "message": message })
                }
            };
            let _ = on_done.invoke("work completion", ctx_handle, &envelope);
        },
    );
    match result {
        Ok(handle) => handles().insert(HostObject::Work(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

unsafe extern "C" fn v_work_cancelled(token: u64) -> i32 {
    match work_tokens().read().unwrap().1.get(&token) {
        Some(entry) => i32::from(entry.cancellation.is_cancelled()),
        None => -1,
    }
}

unsafe extern "C" fn v_work_cancel(handle: u64) -> i32 {
    match handles().take_work(handle) {
        Ok(work) => {
            work.cancel();
            0
        }
        Err(code) => code,
    }
}

unsafe extern "C" fn v_blob_alloc(ctx_handle: u64, len: usize, out: *mut RawBuffer) -> u64 {
    if out.is_null() {
        return 0;
    }
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return 0;
    };
    let Some((id, ptr, len)) = blobs().allocate(len, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: `out` was verified non-null above.
    unsafe { *out = RawBuffer { ptr, len } };
    id
}

unsafe extern "C" fn v_work_blob_alloc(token: u64, len: usize, out: *mut RawBuffer) -> u64 {
    if out.is_null() {
        return 0;
    }
    let ctx = work_tokens()
        .read()
        .unwrap()
        .1
        .get(&token)
        .map(|entry| entry.ctx.clone());
    let Some(ctx) = ctx else {
        return 0;
    };
    let Some((id, ptr, len)) = blobs().allocate(len, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: `out` was verified non-null above.
    unsafe { *out = RawBuffer { ptr, len } };
    id
}

unsafe extern "C" fn v_blob_open(ctx_handle: u64, handle: u64, out: *mut RawBuffer) -> u64 {
    if out.is_null() {
        return 0;
    }
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return 0;
    };
    let Some((reference, ptr, len)) = blobs().open(handle, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: `out` was verified non-null above.
    unsafe { *out = RawBuffer { ptr, len } };
    reference
}

unsafe extern "C" fn v_blob_release(handle: u64) -> i32 {
    if blobs().release(handle) { 0 } else { -1 }
}

unsafe extern "C" fn v_work_blob_open(token: u64, handle: u64, out: *mut RawBuffer) -> u64 {
    if out.is_null() {
        return 0;
    }
    let ctx = work_tokens()
        .read()
        .unwrap()
        .1
        .get(&token)
        .map(|entry| entry.ctx.clone());
    let Some(ctx) = ctx else {
        return 0;
    };
    let Some((reference, ptr, len)) = blobs().open(handle, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: `out` was verified non-null above.
    unsafe { *out = RawBuffer { ptr, len } };
    reference
}

// ---------------------------------------------------------------------
// Gated cdylib wakers for host-created RawFutures
// ---------------------------------------------------------------------

struct GatedWaker {
    inner: RawWakerFfi,
    lease: Arc<LibraryLease>,
}

unsafe extern "C" fn noop_waker_clone(_: *const c_void) -> RawWakerFfi {
    noop_raw_waker()
}
unsafe extern "C" fn noop_waker_noop(_: *const c_void) {}

fn noop_raw_waker() -> RawWakerFfi {
    RawWakerFfi {
        data: std::ptr::null(),
        clone_fn: noop_waker_clone,
        wake_fn: noop_waker_noop,
        wake_by_ref_fn: noop_waker_noop,
        drop_fn: noop_waker_noop,
    }
}

unsafe extern "C" fn gated_waker_clone(data: *const c_void) -> RawWakerFfi {
    let gw = unsafe { &*data.cast::<GatedWaker>() };
    let Some(_gate) = gw.lease.enter("waker") else {
        return noop_raw_waker();
    };
    let cloned = unsafe { (gw.inner.clone_fn)(gw.inner.data) };
    wrap_gated_waker(cloned, Arc::clone(&gw.lease))
}

unsafe extern "C" fn gated_waker_wake(data: *const c_void) {
    let gw = unsafe { Box::from_raw(data.cast_mut().cast::<GatedWaker>()) };
    if let Some(_gate) = gw.lease.enter("waker") {
        unsafe { (gw.inner.wake_fn)(gw.inner.data) };
    }
    gw.lease.dec_waker();
}

unsafe extern "C" fn gated_waker_wake_by_ref(data: *const c_void) {
    let gw = unsafe { &*data.cast::<GatedWaker>() };
    if let Some(_gate) = gw.lease.enter("waker") {
        unsafe { (gw.inner.wake_by_ref_fn)(gw.inner.data) };
    }
}

unsafe extern "C" fn gated_waker_drop(data: *const c_void) {
    let gw = unsafe { Box::from_raw(data.cast_mut().cast::<GatedWaker>()) };
    if let Some(_gate) = gw.lease.enter("waker") {
        unsafe { (gw.inner.drop_fn)(gw.inner.data) };
    }
    gw.lease.dec_waker();
}

fn wrap_gated_waker(inner: RawWakerFfi, lease: Arc<LibraryLease>) -> RawWakerFfi {
    lease.inc_waker();
    let boxed = Box::new(GatedWaker { inner, lease });
    RawWakerFfi {
        data: Box::into_raw(boxed).cast::<c_void>(),
        clone_fn: gated_waker_clone,
        wake_fn: gated_waker_wake,
        wake_by_ref_fn: gated_waker_wake_by_ref,
        drop_fn: gated_waker_drop,
    }
}

struct GatedHostFuture {
    inner: RawFuture,
    lease: Arc<LibraryLease>,
}

unsafe extern "C" fn poll_gated_host_future(
    data: *mut c_void,
    waker: RawWakerFfi,
    out_json: *mut RawBuffer,
    out_callbacks: *mut RawCallbacks,
) -> i32 {
    let this = unsafe { &mut *data.cast::<GatedHostFuture>() };
    let Some(poll_fn) = this.inner.poll_fn else {
        if let Some(_gate) = this.lease.enter("waker") {
            unsafe { (waker.drop_fn)(waker.data) };
        }
        return yacordis_component_api::POLL_READY_OK;
    };
    let gated = wrap_gated_waker(waker, Arc::clone(&this.lease));
    unsafe { poll_fn(this.inner.data, gated, out_json, out_callbacks) }
}

unsafe extern "C" fn drop_gated_host_future(data: *mut c_void) {
    let this = unsafe { Box::from_raw(data.cast::<GatedHostFuture>()) };
    if let Some(drop_fn) = this.inner.drop_fn {
        unsafe { drop_fn(this.inner.data) };
    }
}

fn host_raw_future<F>(future: F) -> RawFuture
where
    F: Future<Output = RawFutureOutput> + Send + 'static,
{
    let inner = RawFuture::from_output_future(&HOST_VTABLE, future);
    let Some(lease) = current_lease() else {
        return inner;
    };
    let wrapped = Box::new(GatedHostFuture { inner, lease });
    RawFuture {
        data: Box::into_raw(wrapped).cast::<c_void>(),
        poll_fn: Some(poll_gated_host_future),
        drop_fn: Some(drop_gated_host_future),
    }
}

// ---------------------------------------------------------------------
// Shared host sleep wheel for `v_sleep_async`
// ---------------------------------------------------------------------

type SleepKey = (Instant, u64);
type SleepQueue = BTreeMap<SleepKey, Arc<Mutex<SleepState>>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SleepOutcome {
    Elapsed,
    Cancelled,
}

#[derive(Default)]
struct SleepState {
    outcome: Option<SleepOutcome>,
    waker: Option<Waker>,
}

impl SleepState {
    // Only the path that removed the key can complete a sleep. Return the
    // waker so that no executor code runs under the wheel or waiter lock.
    fn complete(&mut self, outcome: SleepOutcome) -> Option<Waker> {
        debug_assert!(self.outcome.is_none());
        self.outcome = Some(outcome);
        self.waker.take()
    }
}

#[derive(Default)]
struct HostSleepWheel {
    next_id: AtomicU64,
    queue: Mutex<SleepQueue>,
    cv: Condvar,
}

impl HostSleepWheel {
    fn schedule(&self, deadline: Instant, state: Arc<Mutex<SleepState>>) -> SleepKey {
        let key = (deadline, self.next_id.fetch_add(1, Ordering::Relaxed));
        let mut queue = self.queue.lock().unwrap();
        queue.insert(key, state);
        if queue
            .first_key_value()
            .is_some_and(|(&first, _)| first == key)
        {
            self.cv.notify_one();
        }
        key
    }

    fn cancel(&self, key: SleepKey) {
        let mut queue = self.queue.lock().unwrap();
        let first = queue
            .first_key_value()
            .is_some_and(|(&first, _)| first == key);
        let Some(state) = queue.remove(&key) else {
            return;
        };
        let waker = state.lock().unwrap().complete(SleepOutcome::Cancelled);
        drop(queue);
        if first {
            self.cv.notify_one();
        }
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn fire_next_batch(&self) {
        let mut queue = self.queue.lock().unwrap();
        let now = loop {
            let Some((&(deadline, _), _)) = queue.first_key_value() else {
                queue = self.cv.wait(queue).unwrap();
                continue;
            };
            let now = Instant::now();
            if deadline <= now {
                break now;
            }
            let wait = (deadline - now).min(MAX_WAIT_SLICE);
            queue = self.cv.wait_timeout(queue, wait).unwrap().0;
        };

        let mut ready = Vec::new();
        while let Some(entry) = queue.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let state = entry.remove();
            if let Some(waker) = state.lock().unwrap().complete(SleepOutcome::Elapsed) {
                ready.push(waker);
            }
        }
        drop(queue);
        for waker in ready {
            waker.wake();
        }
    }
}

const MAX_SLEEP_DURATION: Duration = Duration::from_secs(365 * 24 * 3600);
const MAX_WAIT_SLICE: Duration = Duration::from_secs(3600);

fn safe_deadline(duration: Duration) -> Instant {
    let now = Instant::now();
    if let Some(deadline) = now.checked_add(duration) {
        return deadline;
    }
    let mut cap = MAX_SLEEP_DURATION;
    loop {
        if let Some(deadline) = now.checked_add(cap) {
            return deadline;
        }
        cap /= 2;
        if cap.is_zero() {
            return now;
        }
    }
}

fn host_sleep_wheel() -> &'static HostSleepWheel {
    static WHEEL: OnceLock<HostSleepWheel> = OnceLock::new();
    WHEEL.get_or_init(|| {
        // Spawn a single shared daemon timer thread on first use.
        let _ = std::thread::Builder::new()
            .name("yacordis-loader-sleep".into())
            .spawn(|| {
                let wheel = host_sleep_wheel();
                loop {
                    wheel.fire_next_batch();
                }
            });
        HostSleepWheel::default()
    })
}

struct HostSleepFuture {
    state: Arc<Mutex<SleepState>>,
    effect: yacordis::EffectHandle,
}

impl Drop for HostSleepFuture {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            // Only the disposer publishes cancellation. Its wake can wait
            // for this very poll and drop to finish on another thread.
            if state.outcome == Some(SleepOutcome::Cancelled) {
                return;
            }
            // Dropping a pending ABI future withdraws its waiter silently.
            state.waker.take()
        };
        self.effect.dispose();
        drop(waker);
    }
}

impl Future for HostSleepFuture {
    type Output = RawFutureOutput;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        use std::task::Poll;

        let mut outcome = {
            let state = self.state.lock().unwrap();
            if state
                .waker
                .as_ref()
                .is_some_and(|w| w.will_wake(cx.waker()))
            {
                return Poll::Pending;
            }
            state.outcome
        };
        if outcome.is_none() {
            // Clone and drop can both re-enter the host. Completion may
            // win during clone, so recheck before replacing the waiter.
            let mut candidate = Some(cx.waker().clone());
            {
                let mut state = self.state.lock().unwrap();
                outcome = state.outcome;
                if outcome.is_none() {
                    std::mem::swap(&mut state.waker, &mut candidate);
                }
            }
            drop(candidate);
        }
        // The ABI drops the erased future immediately after a ready poll.
        match outcome {
            None => Poll::Pending,
            Some(SleepOutcome::Elapsed) => Poll::Ready(RawFutureOutput::Empty),
            Some(SleepOutcome::Cancelled) => Poll::Ready(RawFutureOutput::Error(
                "sleep cancelled: fiber disposed".into(),
            )),
        }
    }
}

unsafe extern "C" fn v_serial_async(ctx_handle: u64, name: RawSlice, args: RawSlice) -> RawFuture {
    let name = slice_to_str(name).into_owned();
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    host_raw_future(async move {
        match ctx.serial(&name, &args).await {
            Some(value) => RawFutureOutput::Json(value),
            None => RawFutureOutput::Empty,
        }
    })
}

unsafe extern "C" fn v_parallel_async(
    ctx_handle: u64,
    name: RawSlice,
    args: RawSlice,
) -> RawFuture {
    let name = slice_to_str(name).into_owned();
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    host_raw_future(async move {
        ctx.parallel(&name, &args).await;
        RawFutureOutput::Empty
    })
}

unsafe extern "C" fn v_sleep_async(ctx_handle: u64, duration_ms: u64) -> RawFuture {
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    let state = Arc::new(Mutex::new(SleepState::default()));
    let queued = Arc::clone(&state);
    let effect = match ctx.effect("ffi:sleep", move |_| {
        // Schedule inside setup. If teardown already claimed this effect,
        // finish_setup runs the returned disposer against this exact key.
        let wheel = host_sleep_wheel();
        let key = wheel.schedule(safe_deadline(Duration::from_millis(duration_ms)), queued);
        Ok(EffectOutcome::One(Box::new(move || wheel.cancel(key))))
    }) {
        Ok(handle) => handle,
        Err(err) => return RawFuture::ready_err(&HOST_VTABLE, err.to_string()),
    };
    host_raw_future(HostSleepFuture { state, effect })
}

unsafe extern "C" fn v_on_async(ctx_handle: u64, name: RawSlice, listener: AsyncCallback) -> u64 {
    clear_last_error();
    let name = slice_to_str(name);
    let listener = Arc::new(SendAsyncCallback::capture(listener));
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let result = ctx.on_async(name.as_ref(), move |caller, args| {
        let listener = Arc::clone(&listener);
        async move {
            // Keep the guard in the host future across awaits, including
            // cancellation and future destruction on a different thread.
            let dispatch = handles().dispatch(caller);
            match listener.start("async listener", dispatch.id(), &args) {
                Ok(fut) => match fut.await {
                    Invocation::Ok(value) => value,
                    Invocation::Disposers(_) => None,
                    Invocation::Failed(message) => {
                        component_log(
                            "cordis/component",
                            log_level::ERROR,
                            &format!("async listener failed: {message}"),
                        );
                        None
                    }
                },
                Err(message) => {
                    component_log(
                        "cordis/component",
                        log_level::ERROR,
                        &format!("async listener start failed: {message}"),
                    );
                    None
                }
            }
        }
    });
    match result {
        Ok(handle) => handles().insert(HostObject::Effect(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

unsafe extern "C" fn v_spawn_future(ctx_handle: u64, label: RawSlice, future: RawFuture) -> u64 {
    clear_last_error();
    let label = slice_to_str(label).into_owned();
    let wrapped = SendFuture::new(future, current_lease());
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let result = ctx.spawn(label, async move {
        match wrapped.await {
            Invocation::Ok(_) => {}
            Invocation::Disposers(disposers) => {
                for disposer in disposers {
                    disposer();
                }
            }
            Invocation::Failed(message) => {
                component_log(
                    "cordis/component",
                    log_level::ERROR,
                    &format!("spawned async task failed: {message}"),
                );
            }
        }
    });
    match result {
        Ok(handle) => handles().insert(HostObject::Work(handle)),
        Err(err) => {
            set_last_error(err.to_string());
            0
        }
    }
}

unsafe extern "C" fn v_effect_async(
    ctx_handle: u64,
    label: RawSlice,
    setup: AsyncCallback,
) -> RawFuture {
    let label = slice_to_str(label).into_owned();
    let setup = SendAsyncCallback::capture(setup);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    host_raw_future(async move {
        let result = ctx
            .effect_async(label, move |inner_ctx| async move {
                let inner_handle = handles().insert(HostObject::Context(inner_ctx.clone()));
                let mut guard = ContextHandleGuard(Some(inner_handle));
                inner_ctx.effect("ffi:effect-ctx", move |_| {
                    Ok(EffectOutcome::One(Box::new(move || {
                        handles().remove_context(inner_handle);
                    })))
                })?;
                guard.disarm();
                let fut = setup.start("effect_async setup", inner_handle, &Value::Null)?;
                match fut.await {
                    Invocation::Disposers(disposers) => Ok(EffectOutcome::Many(disposers)),
                    Invocation::Failed(message) => Err(message.into()),
                    Invocation::Ok(_) => Ok(EffectOutcome::None),
                }
            })
            .await;
        match result {
            Ok(handle) => {
                let id = handles().insert(HostObject::Effect(handle));
                RawFutureOutput::Json(Value::from(id))
            }
            Err(err) => RawFutureOutput::Error(err.to_string()),
        }
    })
}

unsafe extern "C" fn v_call_rpc_async(
    ctx_handle: u64,
    service: RawSlice,
    method: RawSlice,
    args: RawSlice,
) -> RawFuture {
    let service = slice_to_str(service).into_owned();
    let method = slice_to_str(method).into_owned();
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    host_raw_future(async move {
        match ctx.call_rpc(&service, &method, args).await {
            Ok(value) => RawFutureOutput::Json(value),
            Err(err) => RawFutureOutput::Error(err.to_string()),
        }
    })
}

/// The vtable pointer passed to every component callback.
pub(crate) static HOST_VTABLE: HostVTable = HostVTable {
    abi_version: ABI_VERSION,
    alloc_buffer: v_alloc_buffer,
    free_buffer: v_free_buffer,
    take_last_error: v_take_last_error,
    log: v_log,
    effect: v_effect,
    on: v_on,
    once: v_once,
    dispose_handle: v_dispose_handle,
    set: v_set,
    intercept: v_intercept,
    get: v_get,
    has: v_has,
    emit: v_emit,
    bail: v_bail,
    component: v_component,
    fiber_dispose: v_fiber_dispose,
    run_blocking: v_run_blocking,
    work_cancelled: v_work_cancelled,
    work_cancel: v_work_cancel,
    blob_alloc: v_blob_alloc,
    work_blob_alloc: v_work_blob_alloc,
    blob_open: v_blob_open,
    blob_release: v_blob_release,
    work_blob_open: v_work_blob_open,
    serial_async: v_serial_async,
    parallel_async: v_parallel_async,
    sleep_async: v_sleep_async,
    on_async: v_on_async,
    spawn_future: v_spawn_future,
    effect_async: v_effect_async,
    call_rpc_async: v_call_rpc_async,
};

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::task::{Context as TaskContext, Poll, Wake, Waker};
    use std::time::{Duration, Instant};

    use super::{
        HOST_VTABLE, HostObject, HostSleepFuture, HostSleepWheel, Invocation, SendFuture,
        SleepOutcome, SleepState, handles, host_sleep_wheel, slice_to_json, slice_to_str,
    };
    use serde_json::{Value, json};
    use yacordis::{ComponentResult, Context, EffectOutcome};
    use yacordis_component_api::{AsyncCallback, Callback, RawFutureOutput, RawSlice};

    #[derive(Default)]
    struct CountWake(AtomicUsize);

    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn abi_sleep(ctx: &Context, ms: u64) -> SendFuture {
        let id = handles().insert(HostObject::Context(ctx.clone()));
        // SAFETY: the context handle is live for the call. SendFuture owns
        // the returned host future and invokes its ABI drop function once.
        let raw = unsafe { (HOST_VTABLE.sleep_async)(id, ms) };
        assert!(handles().remove_context(id));
        SendFuture::new(raw, None)
    }

    #[test]
    fn abi_sleep_reclaims_far_deadlines_on_drop_and_component_unload() {
        let _serial = crate::blobs::serial_blob_tests();
        let queued = || host_sleep_wheel().queue.lock().unwrap().len();
        let baseline = queued();
        let root = Context::new();
        let mut active = abi_sleep(&root, 3_600_000);
        let wakes = Arc::new(CountWake::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = TaskContext::from_waker(&waker);
        assert!(Pin::new(&mut active).poll(&mut cx).is_pending());
        for n in 0..128 {
            let mut sleep = abi_sleep(&root, u64::MAX);
            if n % 2 == 0 {
                assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
            }
            drop(sleep);
        }
        let after_drop = queued();
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);

        let (tx, rx) = mpsc::channel();
        let component = root
            .component(
                move |scope: &Context, _: &Value| -> ComponentResult {
                    tx.send(scope.clone()).unwrap();
                    Ok(())
                },
                Value::Null,
            )
            .unwrap();
        let scope = rx.try_recv().unwrap();
        let mut pending: Vec<_> = (0..32).map(|_| abi_sleep(&scope, u64::MAX)).collect();
        for sleep in &mut pending {
            assert!(Pin::new(sleep).poll(&mut cx).is_pending());
        }
        assert_eq!(queued(), after_drop + pending.len());
        assert!(component.dispose());
        // The ABI futures are still held by the component here.
        let after_unload = queued();
        for sleep in &mut pending {
            assert!(
                matches!(Pin::new(sleep).poll(&mut cx), Poll::Ready(Invocation::Failed(error)) if error.contains("sleep cancelled"))
            );
        }
        assert!(Pin::new(&mut active).poll(&mut cx).is_pending());
        drop(active);
        assert_eq!(wakes.0.load(Ordering::Relaxed), pending.len());
        assert_eq!(
            (after_drop, after_unload, queued()),
            (baseline + 1, baseline + 1, baseline)
        );
    }

    // No daemon thread. Tests decide exactly when the driver sees a deadline.
    fn local_sleep(
        ctx: &Context,
        wheel: &Arc<HostSleepWheel>,
        deadline: Instant,
    ) -> HostSleepFuture {
        let state = Arc::new(Mutex::new(SleepState::default()));
        let key = wheel.schedule(deadline, state.clone());
        let owner = wheel.clone();
        let effect = ctx
            .effect("sleep", move |_| {
                Ok(EffectOutcome::One(Box::new(move || owner.cancel(key))))
            })
            .unwrap();
        HostSleepFuture { state, effect }
    }

    #[test]
    fn sleep_expiry_and_cancellation_claim_one_wake_outside_both_locks() {
        struct PausedWake {
            entered: mpsc::Sender<()>,
            resume: Mutex<mpsc::Receiver<()>>,
        }
        impl Wake for PausedWake {
            fn wake(self: Arc<Self>) {
                self.entered.send(()).unwrap();
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(2))
                    .unwrap();
            }
        }

        for cancel_first in [false, true] {
            let ctx = Context::new();
            let wheel = Arc::new(HostSleepWheel::default());
            let (entered, started) = mpsc::channel();
            let (resume, paused) = mpsc::channel();
            let waker = Waker::from(Arc::new(PausedWake {
                entered,
                resume: Mutex::new(paused),
            }));
            let now = Instant::now();
            let mut sleep = local_sleep(&ctx, &wheel, now);
            let effect = sleep.effect.clone();
            let state = sleep.state.clone();
            assert!(
                Pin::new(&mut sleep)
                    .poll(&mut TaskContext::from_waker(&waker))
                    .is_pending()
            );
            drop(waker); // Only the pending wake can accept the resume signal.
            // Equal deadlines still have separate identities. The sibling
            // also keeps the driver's next batch ready if cancellation wins.
            let sibling = Arc::new(Mutex::new(SleepState::default()));
            wheel.schedule(now, sibling.clone());
            let compete = |cancel| {
                if cancel {
                    effect.dispose();
                } else {
                    wheel.fire_next_batch();
                }
            };
            std::thread::scope(|threads| {
                threads.spawn(|| compete(cancel_first));
                started.recv_timeout(Duration::from_secs(2)).unwrap();
                assert_eq!(
                    wheel.queue.try_lock().unwrap().len(),
                    usize::from(cancel_first)
                );
                assert!(state.try_lock().unwrap().waker.is_none());
                compete(!cancel_first);
                // A waker may hand off polling to another thread and wait
                // for it to finish. The ABI drops a ready sleep immediately.
                let result = Pin::new(&mut sleep).poll(&mut TaskContext::from_waker(Waker::noop()));
                assert!(result.is_ready());
                drop(sleep);
                resume
                    .send(())
                    .expect("dropping the sleep waited for its own wake");
            });
            assert!(started.try_recv().is_err());
            let expected = if cancel_first {
                SleepOutcome::Cancelled
            } else {
                SleepOutcome::Elapsed
            };
            assert_eq!(state.lock().unwrap().outcome, Some(expected));
            assert_eq!(sibling.lock().unwrap().outcome, Some(SleepOutcome::Elapsed));
            assert!(wheel.queue.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn sleep_waker_clone_replacement_and_drop_allow_reentrant_cancellation() {
        use std::cell::Cell;
        use std::task::{RawWaker, RawWakerVTable};

        type Action = Box<dyn FnOnce()>;
        thread_local! {
            static ON_CLONE: Cell<Option<Action>> = const { Cell::new(None) };
            static ON_DROP: Cell<Option<Action>> = const { Cell::new(None) };
        }
        static VTABLE: RawWakerVTable = RawWakerVTable::new(
            |data| {
                if let Some(cancel) = ON_CLONE.take() {
                    cancel();
                }
                RawWaker::new(data, &VTABLE)
            },
            |_| {},
            |_| {},
            |_| {
                if let Some(cancel) = ON_DROP.take() {
                    cancel();
                }
            },
        );
        // SAFETY: the static vtable ignores the null data pointer and only
        // accesses actions installed on the thread executing the callback.
        let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) };
        let mut cx = TaskContext::from_waker(&waker);
        let ctx = Context::new();
        let wheel = Arc::new(HostSleepWheel::default());
        let schedule = || {
            let future = local_sleep(&ctx, &wheel, Instant::now());
            let state = future.state.clone();
            let effect = future.effect.clone();
            let cancel: Action = Box::new(move || {
                assert!(state.try_lock().is_ok());
                effect.dispose();
            });
            (future, cancel)
        };

        let (mut sleep, cancel) = schedule();
        ON_CLONE.set(Some(cancel));
        assert!(matches!(
            Pin::new(&mut sleep).poll(&mut cx),
            Poll::Ready(RawFutureOutput::Error(_))
        ));
        assert!(sleep.state.lock().unwrap().waker.is_none());

        let (mut sleep, cancel) = schedule();
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        ON_DROP.set(Some(cancel));
        let wakes = Arc::new(CountWake::default());
        let next = Waker::from(wakes.clone());
        let mut new_cx = TaskContext::from_waker(&next);
        assert!(Pin::new(&mut sleep).poll(&mut new_cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert!(matches!(
            Pin::new(&mut sleep).poll(&mut new_cx),
            Poll::Ready(RawFutureOutput::Error(_))
        ));

        let (mut sleep, cancel) = schedule();
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        ON_DROP.set(Some(cancel));
        drop(sleep);
        assert!(ON_DROP.take().is_none());
        assert!(wheel.queue.lock().unwrap().is_empty());
    }

    #[test]
    fn dispatch_handles_cannot_register_effects_on_the_emitter() {
        let _serial = crate::blobs::serial_blob_tests();
        let root = yacordis::Context::new();
        let dispatch = handles().dispatch(root.clone());
        let id = dispatch.id();
        assert!(handles().get_read_context(id).is_some());
        assert!(handles().get_context(id).is_none());

        // Try the raw ABI directly, bypassing the SDK's read-only wrapper.
        let name = RawSlice::from_bytes(b"event");
        // SAFETY: the name is static and every callback is handed off once.
        unsafe {
            for register in [HOST_VTABLE.on, HOST_VTABLE.once] {
                assert_eq!(
                    register(id, name, Callback::listener(|_, _| Some(json!(true)))),
                    0
                );
            }
            assert_eq!(
                (HOST_VTABLE.on_async)(id, name, AsyncCallback::listener(|_, _| async { None })),
                0
            );
            assert_eq!((HOST_VTABLE.dispose_handle)(id), -2);
        }
        assert!(handles().get_read_context(id).is_some());
        assert_eq!(root.bail("event", &Value::Null), None);
        drop(dispatch);
        let next = handles().dispatch(root);
        assert_ne!(id, next.id());
        assert!(handles().get_read_context(id).is_none());
    }

    #[test]
    fn slice_decoders_handle_empty_null_invalid_utf8_and_invalid_json() {
        assert_eq!(slice_to_str(RawSlice::EMPTY), "");
        assert_eq!(
            slice_to_str(RawSlice {
                ptr: std::ptr::null(),
                len: 4,
            }),
            ""
        );
        assert_eq!(slice_to_str(RawSlice::from_bytes(b"ok")), "ok");
        assert!(slice_to_str(RawSlice::from_bytes(&[0xff, 0xfe])).contains('\u{FFFD}'));

        assert_eq!(slice_to_json(RawSlice::EMPTY), Value::Null);
        assert_eq!(slice_to_json(RawSlice::from_bytes(b"{bad")), Value::Null);
        assert_eq!(
            slice_to_json(RawSlice::from_bytes(br#"{"k":1}"#)),
            json!({ "k": 1 })
        );
    }
}
