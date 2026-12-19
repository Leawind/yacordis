//! [`Callback`] constructors: erase component closures into C-ABI
//! function-pointer bundles the host can invoke (and drop) later.
//!
//! Every trampoline catches panics (`-1`), frees the `args` buffer the
//! host handed over (through the host's own `free_buffer`), and mutates
//! its state in place — the state box itself stays allocated until the
//! host calls `drop_fn`, so removal after a one-shot invocation is
//! always safe. A one-shot callback invoked twice answers
//! [`CODE_REUSED`](crate::CODE_REUSED).

use std::os::raw::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};

use serde_json::Value;

use crate::abi::{CODE_PANIC, CODE_REUSED, Callback, HostVTable, RawBuffer, RawCallbacks};
use crate::buffer;
use crate::context::Context;

/// A cleanup function the component hands to the host; runs when the
/// surrounding effect or fiber is reverted.
pub struct Disposable(Callback);

impl Disposable {
    /// Wrap a cleanup closure.
    pub fn new<F: FnOnce() + Send + 'static>(f: F) -> Self {
        Self(erase(f, disposer_trampoline::<F>))
    }

    pub(crate) fn into_raw(self) -> Callback {
        self.0
    }
}

/// Erased callback state. `f` is `take()`n by one-shot trampolines; the
/// box itself is only freed by `drop_fn`.
struct State<F> {
    f: Option<F>,
}

fn erase<F>(
    f: F,
    invoke: unsafe extern "C" fn(
        *mut c_void,
        *const HostVTable,
        u64,
        RawBuffer,
        *mut RawBuffer,
        *mut RawCallbacks,
    ) -> i32,
) -> Callback
where
    F: Send + 'static,
{
    let user_data = Box::into_raw(Box::new(State { f: Some(f) })).cast::<c_void>();
    Callback {
        user_data,
        invoke: Some(invoke),
        drop_fn: Some(drop_state::<F>),
    }
}

unsafe extern "C" fn drop_state<F>(user_data: *mut c_void) {
    // SAFETY: produced by `erase` for the matching state type; called
    // exactly once by the host.
    unsafe {
        drop(Box::from_raw(user_data.cast::<State<F>>()));
    }
}

/// # Safety
/// `state_ptr` must be the user_data of a live `State<F>`.
unsafe fn with_state<F>(state_ptr: *mut c_void, run: impl FnOnce(&mut State<F>) -> i32) -> i32 {
    // SAFETY: initialized box owned by the host's callback record; the
    // host serializes invocations of a single callback record.
    let state = unsafe { &mut *state_ptr.cast::<State<F>>() };
    match catch_unwind(AssertUnwindSafe(|| run(state))) {
        Ok(code) => code,
        Err(_) => CODE_PANIC,
    }
}

fn write_json(out: *mut RawBuffer, value: &Value) {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    // SAFETY: the host always passes a valid out-pointer.
    unsafe {
        *out = buffer::buffer_from_vec(bytes);
    }
}

fn write_error_message(out: *mut RawBuffer, message: &str) {
    // SAFETY: the host always passes a valid out-pointer.
    unsafe {
        *out = buffer::buffer_from_slice(message.as_bytes());
    }
}

/// Free the `args` buffer the host handed to us. Boundary buffers use
/// the shared `malloc`/`free`, so freeing from the component side is always
/// correct regardless of allocator.
fn release_args(args: RawBuffer) {
    buffer::free_buffer(args);
}

impl Callback {
    /// A callback that never does anything (placeholder for empty
    /// protocol slots).
    pub const NULL: Callback = Callback {
        user_data: std::ptr::null_mut(),
        invoke: None,
        drop_fn: None,
    };

    /// Erase a listener: invoked on every dispatch with the event
    /// payload; a returned value becomes the bail result.
    pub fn listener<F>(f: F) -> Callback
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        erase(f, listener_trampoline::<F>)
    }

    /// Erase a component body: invoked once per (re)load with the config.
    pub fn apply<F>(f: F) -> Callback
    where
        F: Fn(&Context, &Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
            + Send
            + Sync
            + 'static,
    {
        erase(f, apply_trampoline::<F>)
    }

    /// Erase an effect setup: invoked once when the effect is created;
    /// returned disposers are adopted by the host's effect tracking.
    pub fn effect_setup<F>(f: F) -> Callback
    where
        F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
            + Send
            + 'static,
    {
        erase(f, effect_setup_trampoline::<F>)
    }

    /// Erase a blocking-work closure: invoked once on a framework worker
    /// thread; the `ctx` argument it sees is the cancellation-token
    /// handle (not a context) — poll it through
    /// [`HostVTable::work_cancelled`](crate::HostVTable::work_cancelled).
    /// A returned value becomes the work result; an error becomes the
    /// failure message.
    pub fn work_fn<F>(f: F) -> Callback
    where
        F: Fn(u64, &'static HostVTable) -> Result<Value, String> + Send + Sync + 'static,
    {
        erase(f, work_trampoline::<F>)
    }
}

extern "C" fn disposer_trampoline<F>(
    user_data: *mut c_void,
    _env: *const HostVTable,
    _ctx: u64,
    args: RawBuffer,
    _out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: FnOnce() + Send + 'static,
{
    // SAFETY: state matches the constructor.
    let code = unsafe {
        with_state::<F>(user_data, |state| {
            let Some(f) = state.f.take() else {
                return CODE_REUSED;
            };
            f();
            0
        })
    };
    release_args(args);
    code
}

extern "C" fn listener_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawBuffer,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
{
    let payload = parse_args(args);
    // SAFETY: state matches the constructor.
    let code = unsafe {
        with_state::<F>(user_data, |state| {
            let Some(f) = state.f.as_ref() else {
                return CODE_REUSED;
            };
            let context = Context::from_raw(env, ctx);
            match f(&context, &payload) {
                Some(value) => {
                    write_json(out_json, &value);
                    1
                }
                None => 0,
            }
        })
    };
    release_args(args);
    code
}

extern "C" fn apply_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawBuffer,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: Fn(&Context, &Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
        + Send
        + Sync
        + 'static,
{
    let config = parse_args(args);
    // SAFETY: state matches the constructor.
    let code = unsafe {
        with_state::<F>(user_data, |state| {
            let Some(f) = state.f.as_ref() else {
                return CODE_REUSED;
            };
            let context = Context::from_raw(env, ctx);
            match f(&context, &config) {
                Ok(()) => 0,
                Err(err) => {
                    write_error_message(out_json, &err.to_string());
                    3
                }
            }
        })
    };
    release_args(args);
    code
}

extern "C" fn effect_setup_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawBuffer,
    out_json: *mut RawBuffer,
    out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
        + Send
        + 'static,
{
    // SAFETY: state matches the constructor.
    let code = unsafe {
        with_state::<F>(user_data, |state| {
            // One-shot: take the closure, leave the (now empty) state box
            // for drop_fn to release.
            let Some(f) = state.f.take() else {
                return CODE_REUSED;
            };
            let context = Context::from_raw(env, ctx);
            match f(&context) {
                Ok(disposers) => {
                    let callbacks: Vec<Callback> =
                        disposers.into_iter().map(Disposable::into_raw).collect();
                    let len = callbacks.len();
                    let ptr = buffer::alloc_buffer(len * std::mem::size_of::<Callback>())
                        as *mut Callback;
                    if len > 0 {
                        std::ptr::copy_nonoverlapping(callbacks.as_ptr(), ptr, len);
                    }
                    // SAFETY: the host always passes a valid out-pointer.
                    *out_callbacks = RawCallbacks { ptr, len };
                    2
                }
                Err(err) => {
                    write_error_message(out_json, &err.to_string());
                    3
                }
            }
        })
    };
    release_args(args);
    code
}

extern "C" fn work_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawBuffer,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: Fn(u64, &'static HostVTable) -> Result<Value, String> + Send + Sync + 'static,
{
    // SAFETY: the host passes the process-static vtable pointer.
    let env_ref: &'static HostVTable = unsafe { &*env };
    let code = unsafe {
        with_state::<F>(user_data, |state| {
            let Some(f) = state.f.as_ref() else {
                return CODE_REUSED;
            };
            match f(ctx, env_ref) {
                Ok(value) => {
                    write_json(out_json, &value);
                    1
                }
                Err(message) => {
                    write_error_message(out_json, &message);
                    3
                }
            }
        })
    };
    release_args(args);
    code
}

fn parse_args(args: RawBuffer) -> Value {
    buffer::buffer_to_json(args).unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;

    use super::*;
    use crate::abi::{CODE_PANIC, CODE_REUSED, RawCallbacks};
    use crate::context::Context;

    fn invoke(callback: &Callback, args: RawBuffer) -> (i32, RawBuffer, RawCallbacks) {
        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        let invoke = callback.invoke.expect("callback has an entry point");
        let code = unsafe {
            invoke(
                callback.user_data,
                std::ptr::null(),
                0,
                args,
                &mut out_json,
                &mut out_callbacks,
            )
        };
        (code, out_json, out_callbacks)
    }

    fn json_buffer(value: &Value) -> RawBuffer {
        buffer::buffer_from_vec(serde_json::to_vec(value).expect("serialize test input"))
    }

    fn drop_callback(callback: &Callback) {
        let drop_fn = callback.drop_fn.expect("callback owns state");
        unsafe { drop_fn(callback.user_data) };
    }

    #[test]
    fn disposer_callback_is_one_shot() {
        let runs = Arc::new(AtomicUsize::new(0));
        let callback = Disposable::new({
            let runs = runs.clone();
            move || {
                runs.fetch_add(1, Ordering::SeqCst);
            }
        })
        .into_raw();

        let (first, _, _) = invoke(&callback, json_buffer(&json!(null)));
        assert_eq!(first, 0);
        let (second, _, _) = invoke(&callback, json_buffer(&json!(null)));
        assert_eq!(second, CODE_REUSED);
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        drop_callback(&callback);
    }

    #[test]
    fn listener_panic_preserves_callback_state() {
        let calls = Arc::new(AtomicUsize::new(0));
        let callback = Callback::listener({
            let calls = calls.clone();
            move |_, input| {
                let call = calls.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    panic!("listener boom");
                }
                Some(json!({ "call": call, "input": input }))
            }
        });

        let (panicked, out_json, _) = invoke(&callback, json_buffer(&json!({ "x": 1 })));
        assert_eq!(panicked, CODE_PANIC);
        assert!(out_json.ptr.is_null());

        let (finished, out_json, _) = invoke(&callback, json_buffer(&json!({ "x": 2 })));
        assert_eq!(finished, 1);
        let response: Value =
            serde_json::from_slice(&buffer::buffer_into_vec(out_json)).expect("json output");
        assert_eq!(response, json!({ "call": 1, "input": { "x": 2 } }));
        buffer::free_buffer(out_json);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        drop_callback(&callback);
    }

    #[test]
    fn apply_callback_maps_errors_and_success_to_distinct_codes() {
        let callback = Callback::apply(
            |_: &Context, config: &Value| -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                if config["fail"].as_bool() == Some(true) {
                    Err("bad config".into())
                } else {
                    Ok(())
                }
            },
        );

        let (failed, out_json, _) = invoke(&callback, json_buffer(&json!({ "fail": true })));
        assert_eq!(failed, 3);
        assert_eq!(buffer::buffer_to_string(out_json), "bad config");
        buffer::free_buffer(out_json);

        let (ok, out_json, _) = invoke(&callback, json_buffer(&json!({})));
        assert_eq!(ok, 0);
        assert!(out_json.ptr.is_null());

        drop_callback(&callback);
    }
}
