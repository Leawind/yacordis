//! The single static host vtable handed to every component callback, and
//! the `extern "C"` functions behind it.
//!
//! Buffer ownership recap (see `yacordis-component-api`): every buffer is
//! freed exactly once with the shared allocator, by whoever is done
//! with it. Input buffers handed to us by components are freed here after
//! parsing; output buffers we fill are freed by the component after
//! reading.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};
use yacordis_component_api::{ABI_VERSION, Callback, HostVTable, RawBuffer, log_level};

use crate::adapter::{Invocation, SendCallback};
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

fn take_string(buffer: RawBuffer) -> String {
    let text = yacordis_component_api::buffer_to_string(buffer);
    yacordis_component_api::free_buffer(buffer);
    text
}

fn take_json(buffer: RawBuffer) -> Value {
    let value = yacordis_component_api::buffer_to_json(buffer).unwrap_or(Value::Null);
    yacordis_component_api::free_buffer(buffer);
    value
}

fn make_json(value: &Value) -> RawBuffer {
    yacordis_component_api::buffer_from_vec(serde_json::to_vec(value).unwrap_or_default())
}

unsafe extern "C" fn v_alloc_buffer(len: usize) -> *mut u8 {
    yacordis_component_api::alloc_buffer(len)
}

unsafe extern "C" fn v_free_buffer(buffer: RawBuffer) {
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

unsafe extern "C" fn v_log(ctx_handle: u64, level: i32, target: RawBuffer, message: RawBuffer) {
    let target = take_string(target);
    let message = take_string(message);
    let resolved_target = if target.is_empty() || target == "component" {
        handles()
            .get_context(ctx_handle)
            .and_then(|ctx| ctx.fiber().name())
            .unwrap_or_else(|| "cordis/component".to_owned())
    } else {
        target
    };
    component_log(&resolved_target, level, &message);
}

unsafe extern "C" fn v_effect(ctx_handle: u64, label: RawBuffer, setup: Callback) -> u64 {
    clear_last_error();
    let label = take_string(label);
    let setup = SendCallback::capture(setup);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        // Dropping `setup` releases the component-side state via Drop.
        return 0;
    };
    let result = ctx.effect(&label, move |_| {
        let outcome = match setup.invoke("effect setup", ctx_handle, &Value::Null) {
            Invocation::Disposers(disposers) => EffectOutcome::Many(disposers),
            Invocation::Failed(message) => return Err(message.into()),
            Invocation::Ok(_) => EffectOutcome::None,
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

unsafe extern "C" fn v_on(ctx_handle: u64, name: RawBuffer, listener: Callback) -> u64 {
    on_impl(ctx_handle, name, listener, false)
}

unsafe extern "C" fn v_once(ctx_handle: u64, name: RawBuffer, listener: Callback) -> u64 {
    on_impl(ctx_handle, name, listener, true)
}

fn on_impl(ctx_handle: u64, name: RawBuffer, listener: Callback, once: bool) -> u64 {
    clear_last_error();
    let name = take_string(name);
    let listener = SendCallback::capture(listener);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let registration_result = if once {
        ctx.once(&name, move |_, args| {
            invoke_listener(&listener, ctx_handle, args)
        })
    } else {
        ctx.on(&name, move |_, args| {
            invoke_listener(&listener, ctx_handle, args)
        })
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

unsafe extern "C" fn v_provide(ctx_handle: u64, name: RawBuffer, value: RawBuffer) -> i32 {
    clear_last_error();
    let name = take_string(name);
    let value: Value = take_json(value);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return -1;
    };
    match ctx.provide(&name, Arc::new(value)) {
        Ok(()) => 0,
        Err(err) => {
            set_last_error(err.to_string());
            1
        }
    }
}

unsafe extern "C" fn v_set(ctx_handle: u64, name: RawBuffer, value: RawBuffer) -> i32 {
    clear_last_error();
    let name = take_string(name);
    let value: Value = take_json(value);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return -1;
    };
    match ctx.set(&name, Arc::new(value)) {
        Ok(()) => 0,
        Err(err) => {
            set_last_error(err.to_string());
            1
        }
    }
}

unsafe extern "C" fn v_intercept(ctx_handle: u64, name: RawBuffer, value: RawBuffer) -> i32 {
    clear_last_error();
    let name = take_string(name);
    let value: Value = take_json(value);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return -1;
    };
    match ctx.intercept(&name, value) {
        Ok(()) => 0,
        Err(err) => {
            set_last_error(err.to_string());
            1
        }
    }
}

unsafe extern "C" fn v_get(ctx_handle: u64, name: RawBuffer, out: *mut RawBuffer) -> bool {
    let name = take_string(name);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return false;
    };
    let found = ctx
        .get_raw(&name)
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

unsafe extern "C" fn v_has(ctx_handle: u64, name: RawBuffer) -> bool {
    let name = take_string(name);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return false;
    };
    ctx.has(&name)
}

unsafe extern "C" fn v_emit(ctx_handle: u64, name: RawBuffer, args: RawBuffer) {
    let name = take_string(name);
    let args = take_json(args);
    if let Some(ctx) = handles().get_context(ctx_handle) {
        ctx.emit(&name, &args);
    }
}

unsafe extern "C" fn v_bail(
    ctx_handle: u64,
    name: RawBuffer,
    args: RawBuffer,
    out: *mut RawBuffer,
) -> bool {
    let name = take_string(name);
    let args = take_json(args);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        return false;
    };
    match ctx.bail(&name, &args) {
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
    manifest: RawBuffer,
    apply: Callback,
    config: RawBuffer,
) -> u64 {
    clear_last_error();
    let manifest = take_json(manifest);
    let config = take_json(config);
    // Capture immediately so early returns still release the component-side
    // callback state through `SendCallback::drop`.
    let apply = SendCallback::capture(apply);
    if !manifest.is_object() {
        set_last_error("yacordis: child component manifest is not a JSON object");
        return 0;
    }
    let doc = manifest;
    let parsed = crate::loader::parse_manifest(&doc);
    let name = parsed.name.clone();
    let inject = crate::loader::inject_of(&parsed);
    let provides = parsed.provides.clone();
    // The child's apply callback points into the parent's library: the
    // child adapter joins the same lease's unload evidence.
    let Some(lease) = crate::adapter::current_lease() else {
        set_last_error("yacordis: no active library lease for child component");
        return 0;
    };
    let child =
        crate::adapter::FfiComponent::create(name.clone(), inject, provides, apply, lease.clone());
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    match ctx.component_dyn(child, config) {
        Ok(handle) => {
            lease.register_fiber(handle.clone(), name);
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

fn work_tokens() -> &'static Mutex<(AtomicU64, HashMap<u64, WorkToken>)> {
    static TOKENS: OnceLock<Mutex<(AtomicU64, HashMap<u64, WorkToken>)>> = OnceLock::new();
    TOKENS.get_or_init(|| Mutex::new((AtomicU64::new(1), HashMap::new())))
}

fn register_token(cancellation: CancellationToken, ctx: &Context) -> u64 {
    let mut tokens = work_tokens().lock().unwrap();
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
    work_tokens().lock().unwrap().1.remove(&id);
}

unsafe extern "C" fn v_run_blocking(
    ctx_handle: u64,
    label: RawBuffer,
    work: Callback,
    on_done: Callback,
) -> u64 {
    clear_last_error();
    let label = take_string(label);
    let work = SendCallback::capture(work);
    let on_done = SendCallback::capture(on_done);
    let Some(ctx) = handles().get_context(ctx_handle) else {
        set_last_error("yacordis: context handle is not live");
        return 0;
    };
    let work_ctx = ctx.clone();
    let result = ctx.run_blocking(
        &label,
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
    match work_tokens().lock().unwrap().1.get(&token) {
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
        .lock()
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
        .lock()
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
    provide: v_provide,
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
};
