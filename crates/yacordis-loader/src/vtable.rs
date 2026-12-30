//! The single static host vtable handed to every component callback, and
//! the `extern "C"` functions behind it.
//!
//! Buffer ownership recap (see `yacordis-component-api`): synchronous
//! read-only inputs arrive as borrowed `RawSlice` views owned by the caller
//! and are never freed by the host; output `RawBuffer`s filled by the host
//! are freed once by the component via `free_buffer`.

use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::task::Waker;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis_component_api::{
    ABI_VERSION, AsyncCallback, Callback, HostVTable, RawBuffer, RawFuture, RawFutureOutput,
    RawSlice, log_level,
};

use crate::adapter::{Invocation, SendAsyncCallback, SendCallback, SendFuture, current_lease};
use crate::blobs::blobs;
use crate::handles::{HandleTable, HostObject};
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
    if let Some(lease) = current_lease() {
        lease.note_buffer_free();
    }
    yacordis_component_api::free_buffer(buffer);
}

unsafe extern "C" fn v_take_last_error(out: *mut RawBuffer) -> bool {
    let Some(message) = LAST_ERROR.with_borrow_mut(Option::take) else {
        return false;
    };
    let buffer = yacordis_component_api::buffer_from_slice(message.as_bytes());
    // SAFETY: the component always passes a valid out-pointer.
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
        let cleanup: yacordis::Disposer = Box::new(move || {
            let _ = handles().take_lifecycle(inner_handle);
        });
        let outcome = match setup.invoke("effect setup", inner_handle, &Value::Null) {
            Invocation::Disposers(mut disposers) => {
                // Insert first so reverse-order disposal runs cleanup AFTER
                // component disposers finish using `inner_handle`.
                disposers.insert(0, cleanup);
                EffectOutcome::Many(disposers)
            }
            Invocation::Failed(message) => {
                cleanup();
                return Err(message.into());
            }
            Invocation::Ok(_) => EffectOutcome::One(cleanup),
        };
        Ok(outcome)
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
            // false = already disposed, still a success for the caller.
            u8::from(!fiber.dispose()) as i32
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
            // SAFETY: the host always passes a valid out-pointer.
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
    let name = slice_to_str(name);
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return false;
    };
    match ctx.bail(name.as_ref(), &args) {
        Some(value) => {
            // SAFETY: the host always passes a valid out-pointer.
            unsafe {
                *out = make_json(&value);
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
    let child = crate::adapter::FfiComponent::create(
        name.clone(),
        inject,
        parsed.provides,
        apply,
        None,
        lease.clone(),
    );
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    match ctx.component_dyn(child, config) {
        Ok(handle) => {
            lease.fibers.register(handle.clone(), name);
            handles().insert(HostObject::Fiber(handle))
        }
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
    match handles().take_lifecycle(handle) {
        Some(crate::handles::LifecycleHandle::Work(work)) => {
            work.cancel();
            0
        }
        Some(_) => -1,
        None => -2,
    }
}

unsafe extern "C" fn v_blob_alloc(ctx_handle: u64, len: usize, out: *mut RawBuffer) -> u64 {
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return 0;
    };
    let Some((id, ptr, len)) = blobs().allocate(len, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: the component side always passes a valid out-pointer.
    unsafe { *out = RawBuffer { ptr, len } };
    id
}

unsafe extern "C" fn v_work_blob_alloc(token: u64, len: usize, out: *mut RawBuffer) -> u64 {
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
    // SAFETY: the component side always passes a valid out-pointer.
    unsafe { *out = RawBuffer { ptr, len } };
    id
}

unsafe extern "C" fn v_blob_open(ctx_handle: u64, handle: u64, out: *mut RawBuffer) -> u64 {
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return 0;
    };
    let Some((reference, ptr, len)) = blobs().open(handle, &ctx) else {
        return 0;
    };
    blobs().watch(&ctx);
    // SAFETY: the component side always passes a valid out-pointer.
    unsafe { *out = RawBuffer { ptr, len } };
    reference
}

unsafe extern "C" fn v_blob_release(handle: u64) -> i32 {
    if blobs().release(handle) { 0 } else { -1 }
}

unsafe extern "C" fn v_work_blob_open(token: u64, handle: u64, out: *mut RawBuffer) -> u64 {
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
    // SAFETY: the component side always passes a valid out-pointer.
    unsafe { *out = RawBuffer { ptr, len } };
    reference
}

// ---------------------------------------------------------------------
// Shared host sleep wheel for `v_sleep_async`
// ---------------------------------------------------------------------

struct SleepEntry {
    deadline: Instant,
    id: u64,
    state: Arc<SleepState>,
}

impl PartialEq for SleepEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.id == other.id
    }
}
impl Eq for SleepEntry {}
impl PartialOrd for SleepEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SleepEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.id.cmp(&other.id))
    }
}

struct SleepState {
    done: AtomicBool,
    cancelled: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl SleepState {
    fn complete(&self, cancelled: bool) {
        if cancelled {
            self.cancelled.store(true, Ordering::Release);
        }
        self.done.store(true, Ordering::Release);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

struct HostSleepWheel {
    next_id: AtomicU64,
    heap: Mutex<BinaryHeap<Reverse<SleepEntry>>>,
    cv: Condvar,
}

fn host_sleep_wheel() -> &'static HostSleepWheel {
    static WHEEL: OnceLock<HostSleepWheel> = OnceLock::new();
    WHEEL.get_or_init(|| {
        let wheel = HostSleepWheel {
            next_id: AtomicU64::new(1),
            heap: Mutex::new(BinaryHeap::new()),
            cv: Condvar::new(),
        };
        // Spawn a single shared daemon timer thread on first use.
        let _ = std::thread::Builder::new()
            .name("yacordis-loader-sleep".into())
            .spawn(|| {
                let wheel = host_sleep_wheel();
                loop {
                    let now = Instant::now();
                    let ready: Vec<Arc<SleepState>> = {
                        let mut heap = wheel.heap.lock().unwrap();
                        let mut expired = Vec::new();
                        loop {
                            match heap.peek() {
                                Some(Reverse(top)) if top.deadline <= now => {
                                    let Reverse(entry) = heap.pop().unwrap();
                                    expired.push(entry.state);
                                }
                                Some(Reverse(top)) => {
                                    if !expired.is_empty() {
                                        break;
                                    }
                                    let wait = top.deadline.saturating_duration_since(now);
                                    drop(wheel.cv.wait_timeout(heap, wait).unwrap());
                                    break;
                                }
                                None => {
                                    if !expired.is_empty() {
                                        break;
                                    }
                                    drop(wheel.cv.wait(heap).unwrap());
                                    break;
                                }
                            }
                        }
                        expired
                    };
                    for state in ready {
                        state.complete(false);
                    }
                }
            });
        wheel
    })
}

struct HostSleepFuture {
    state: Arc<SleepState>,
    _effect: Option<yacordis::EffectHandle>,
}

impl std::future::Future for HostSleepFuture {
    type Output = RawFutureOutput;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        if self.state.done.load(Ordering::Acquire) {
            if self.state.cancelled.load(Ordering::Acquire) {
                return std::task::Poll::Ready(RawFutureOutput::Error(
                    "sleep cancelled: fiber disposed".into(),
                ));
            }
            return std::task::Poll::Ready(RawFutureOutput::Empty);
        }
        *self.state.waker.lock().unwrap() = Some(cx.waker().clone());
        if self.state.done.load(Ordering::Acquire) {
            if self.state.cancelled.load(Ordering::Acquire) {
                return std::task::Poll::Ready(RawFutureOutput::Error(
                    "sleep cancelled: fiber disposed".into(),
                ));
            }
            return std::task::Poll::Ready(RawFutureOutput::Empty);
        }
        std::task::Poll::Pending
    }
}

unsafe extern "C" fn v_serial_async(ctx_handle: u64, name: RawSlice, args: RawSlice) -> RawFuture {
    let name = slice_to_str(name).into_owned();
    let args = slice_to_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    RawFuture::from_output_future(&HOST_VTABLE, async move {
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
    RawFuture::from_output_future(&HOST_VTABLE, async move {
        ctx.parallel(&name, &args).await;
        RawFutureOutput::Empty
    })
}

unsafe extern "C" fn v_sleep_async(ctx_handle: u64, duration_ms: u64) -> RawFuture {
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return RawFuture::ready_err(&HOST_VTABLE, "yacordis: context handle is not live");
    };
    let state = Arc::new(SleepState {
        done: AtomicBool::new(false),
        cancelled: AtomicBool::new(false),
        waker: Mutex::new(None),
    });
    let cancel_state = Arc::clone(&state);
    let effect = match ctx.effect("ffi:sleep", move |_| {
        Ok(EffectOutcome::One(Box::new(move || {
            cancel_state.complete(true);
        })))
    }) {
        Ok(handle) => Some(handle),
        Err(err) => return RawFuture::ready_err(&HOST_VTABLE, err.to_string()),
    };
    let wheel = host_sleep_wheel();
    let id = wheel.next_id.fetch_add(1, Ordering::Relaxed);
    let deadline = Instant::now() + Duration::from_millis(duration_ms);
    {
        let mut heap = wheel.heap.lock().unwrap();
        heap.push(Reverse(SleepEntry {
            deadline,
            id,
            state: Arc::clone(&state),
        }));
        wheel.cv.notify_one();
    }
    RawFuture::from_output_future(
        &HOST_VTABLE,
        HostSleepFuture {
            state,
            _effect: effect,
        },
    )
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
    RawFuture::from_output_future(&HOST_VTABLE, async move {
        let result = ctx
            .effect_async(label, move |inner_ctx| async move {
                let inner_handle = handles().insert(HostObject::Context(inner_ctx.clone()));
                let cleanup: yacordis::Disposer = Box::new(move || {
                    let _ = handles().take_lifecycle(inner_handle);
                });
                let fut = match setup.start("effect_async setup", inner_handle, &Value::Null) {
                    Ok(fut) => fut,
                    Err(message) => {
                        cleanup();
                        return Err(message.into());
                    }
                };
                match fut.await {
                    Invocation::Disposers(mut disposers) => {
                        disposers.insert(0, cleanup);
                        Ok(EffectOutcome::Many(disposers))
                    }
                    Invocation::Failed(message) => {
                        cleanup();
                        Err(message.into())
                    }
                    Invocation::Ok(_) => Ok(EffectOutcome::One(cleanup)),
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
    RawFuture::from_output_future(&HOST_VTABLE, async move {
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
    use super::{HOST_VTABLE, handles, slice_to_json, slice_to_str};
    use serde_json::{Value, json};
    use yacordis_component_api::{AsyncCallback, Callback, RawSlice};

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
