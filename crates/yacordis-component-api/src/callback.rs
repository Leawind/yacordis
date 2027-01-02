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

use crate::abi::{
    CODE_PANIC, CODE_REUSED, Callback, HostVTable, RawBuffer, RawCallbacks, RawSlice,
};
use crate::buffer;
use crate::context::Context;

/// A cleanup function the component hands to the host; runs when the
/// surrounding effect or fiber is reverted.
pub struct Disposable(Callback);

// SAFETY: `Disposable::new` requires `F: FnOnce() + Send + 'static` and
// `Disposable` owns its single-use callback exclusively until `into_raw` or
// `Drop`.
unsafe impl Send for Disposable {}

impl Disposable {
    /// Wrap a cleanup closure.
    pub fn new<F: FnOnce() + Send + 'static>(f: F) -> Self {
        Self(erase_oneshot(f, disposer_trampoline::<F>))
    }

    pub(crate) fn into_raw(mut self) -> Callback {
        std::mem::replace(&mut self.0, Callback::NULL)
    }

    pub(crate) fn rollback(self, env: *const HostVTable) {
        // SAFETY: we still own this one-shot. Its disposer trampoline ignores
        // the context and outputs, catches panics, and leaves Drop to free it.
        if let Some(invoke) = self.0.invoke {
            unsafe {
                invoke(
                    self.0.user_data,
                    env,
                    0,
                    RawSlice::EMPTY,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                );
            }
        }
    }
}

impl Drop for Disposable {
    fn drop(&mut self) {
        if let Some(drop_fn) = self.0.drop_fn.take() {
            // SAFETY: `self.0.user_data` is owned by `Disposable` and dropped once.
            let _ = catch_unwind(AssertUnwindSafe(|| unsafe { drop_fn(self.0.user_data) }));
        }
    }
}

/// Erased state for one-shot callbacks (`Disposable`, `effect_setup`).
///
/// The closure is guarded by a `Mutex` so concurrent calls atomically race
/// for the single invocation, and released before user code runs so panics
/// or reentrancy cannot poison or deadlock the slot.
struct OneShot<F> {
    f: std::sync::Mutex<Option<F>>,
}

fn erase_shared<F>(
    f: F,
    invoke: unsafe extern "C" fn(
        *mut c_void,
        *const HostVTable,
        u64,
        RawSlice,
        *mut RawBuffer,
        *mut RawCallbacks,
    ) -> i32,
) -> Callback
where
    F: Send + Sync + 'static,
{
    let user_data = Box::into_raw(Box::new(f)).cast::<c_void>();
    Callback {
        user_data,
        invoke: Some(invoke),
        drop_fn: Some(drop_shared::<F>),
    }
}

fn erase_oneshot<F>(
    f: F,
    invoke: unsafe extern "C" fn(
        *mut c_void,
        *const HostVTable,
        u64,
        RawSlice,
        *mut RawBuffer,
        *mut RawCallbacks,
    ) -> i32,
) -> Callback
where
    F: Send + 'static,
{
    let user_data = Box::into_raw(Box::new(OneShot {
        f: std::sync::Mutex::new(Some(f)),
    }))
    .cast::<c_void>();
    Callback {
        user_data,
        invoke: Some(invoke),
        drop_fn: Some(drop_oneshot::<F>),
    }
}

unsafe extern "C" fn drop_shared<F>(user_data: *mut c_void) {
    // SAFETY: produced by `erase_shared` for the matching type; called
    // exactly once by the host.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
        drop(Box::from_raw(user_data.cast::<F>()));
    }));
}

unsafe extern "C" fn drop_oneshot<F>(user_data: *mut c_void) {
    // SAFETY: produced by `erase_oneshot` for the matching state type;
    // called exactly once by the host.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
        drop(Box::from_raw(user_data.cast::<OneShot<F>>()));
    }));
}

/// # Safety
/// `state_ptr` must be the `user_data` of a live shared callback `F`.
unsafe fn with_shared<F: Sync>(state_ptr: *mut c_void, run: impl FnOnce(&F) -> i32) -> i32 {
    // SAFETY: immutable borrow of a `Sync` closure boxed by `erase_shared`;
    // concurrent and reentrant invocations only hold shared references.
    let f = unsafe { &*state_ptr.cast::<F>() };
    match catch_unwind(AssertUnwindSafe(|| run(f))) {
        Ok(code) => code,
        Err(_) => CODE_PANIC,
    }
}

/// # Safety
/// `state_ptr` must be the `user_data` of a live `OneShot<F>`.
unsafe fn take_oneshot<F>(state_ptr: *mut c_void, run: impl FnOnce(F) -> i32) -> i32 {
    // SAFETY: initialized box owned by the host's callback record; the
    // `Mutex` serializes taking the closure before releasing the lock.
    let state = unsafe { &*state_ptr.cast::<OneShot<F>>() };
    let taken = state
        .f
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    let Some(f) = taken else {
        return CODE_REUSED;
    };
    match catch_unwind(AssertUnwindSafe(|| run(f))) {
        Ok(code) => code,
        Err(_) => CODE_PANIC,
    }
}

fn write_json(env: *const HostVTable, out: *mut RawBuffer, value: &Value) {
    if out.is_null() {
        return;
    }
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    // SAFETY: `out` was verified non-null above.
    unsafe {
        *out = buffer::buffer_from_vec_with(env, bytes);
    }
}

fn write_error_message(env: *const HostVTable, out: *mut RawBuffer, message: &str) {
    if out.is_null() {
        return;
    }
    // SAFETY: `out` was verified non-null above.
    unsafe {
        *out = buffer::buffer_from_slice_with(env, message.as_bytes());
    }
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
        erase_shared(f, listener_trampoline::<F>)
    }

    /// Erase a component body: invoked once per (re)load with the config.
    pub fn apply<F>(f: F) -> Callback
    where
        F: Fn(&Context, &Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
            + Send
            + Sync
            + 'static,
    {
        erase_shared(f, apply_trampoline::<F>)
    }

    /// Erase an effect setup: invoked once when the effect is created;
    /// returned disposers are adopted by the host's effect tracking.
    pub fn effect_setup<F>(f: F) -> Callback
    where
        F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
            + Send
            + 'static,
    {
        erase_oneshot(f, effect_setup_trampoline::<F>)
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
        erase_shared(f, work_trampoline::<F>)
    }
}

extern "C" fn disposer_trampoline<F>(
    user_data: *mut c_void,
    _env: *const HostVTable,
    _ctx: u64,
    _args: RawSlice,
    _out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: FnOnce() + Send + 'static,
{
    // SAFETY: state matches the constructor.
    unsafe {
        take_oneshot::<F>(user_data, |f| {
            f();
            0
        })
    }
}

extern "C" fn listener_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
{
    let payload = parse_args(args);
    // SAFETY: state matches the constructor.
    unsafe {
        with_shared::<F>(user_data, |f| {
            let context = Context::from_raw(env, ctx);
            match f(&context, &payload) {
                Some(value) => {
                    write_json(env, out_json, &value);
                    1
                }
                None => 0,
            }
        })
    }
}

extern "C" fn apply_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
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
    unsafe {
        with_shared::<F>(user_data, |f| {
            let context = Context::from_raw(env, ctx);
            match f(&context, &config) {
                Ok(()) => 0,
                Err(err) => {
                    write_error_message(env, out_json, &err.to_string());
                    3
                }
            }
        })
    }
}

extern "C" fn effect_setup_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    _args: RawSlice,
    out_json: *mut RawBuffer,
    out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
        + Send
        + 'static,
{
    // SAFETY: state matches the constructor.
    unsafe {
        take_oneshot::<F>(user_data, |f| {
            let context = Context::from_raw(env, ctx);
            match f(&context) {
                Ok(disposers) => {
                    let len = disposers.len();
                    if len > 0 && !out_callbacks.is_null() {
                        let ptr =
                            buffer::alloc_buffer_with(env, len * std::mem::size_of::<Callback>())
                                .cast::<Callback>();
                        if !ptr.is_null() {
                            let callbacks: Vec<Callback> =
                                disposers.into_iter().map(Disposable::into_raw).collect();
                            std::ptr::copy_nonoverlapping(callbacks.as_ptr(), ptr, len);
                            *out_callbacks = RawCallbacks { ptr, len };
                        }
                    } else if !out_callbacks.is_null() {
                        *out_callbacks = RawCallbacks::EMPTY;
                    }
                    2
                }
                Err(err) => {
                    write_error_message(env, out_json, &err.to_string());
                    3
                }
            }
        })
    }
}

extern "C" fn work_trampoline<F>(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    _args: RawSlice,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32
where
    F: Fn(u64, &'static HostVTable) -> Result<Value, String> + Send + Sync + 'static,
{
    if env.is_null() {
        return CODE_PANIC;
    }
    // SAFETY: `env` was checked non-null and is the host's static vtable pointer.
    let env_ref: &'static HostVTable = unsafe { &*env };
    unsafe {
        with_shared::<F>(user_data, |f| match f(ctx, env_ref) {
            Ok(value) => {
                write_json(env, out_json, &value);
                1
            }
            Err(message) => {
                write_error_message(env, out_json, &message);
                3
            }
        })
    }
}

fn parse_args(args: RawSlice) -> Value {
    // SAFETY: caller keeps `args` valid and immutable for the call duration.
    let bytes = unsafe { args.as_bytes() };
    if bytes.is_empty() {
        return Value::Null;
    }
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;

    use super::*;
    use crate::abi::{CODE_PANIC, CODE_REUSED, RawCallbacks};
    use crate::context::Context;

    fn invoke(callback: &Callback, args: &Value) -> (i32, RawBuffer, RawCallbacks) {
        let bytes = serde_json::to_vec(args).expect("serialize test input");
        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        let invoke = callback.invoke.expect("callback has an entry point");
        let code = unsafe {
            invoke(
                callback.user_data,
                std::ptr::null(),
                0,
                RawSlice::from_bytes(&bytes),
                &mut out_json,
                &mut out_callbacks,
            )
        };
        (code, out_json, out_callbacks)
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

        let (first, _, _) = invoke(&callback, &json!(null));
        assert_eq!(first, 0);
        let (second, _, _) = invoke(&callback, &json!(null));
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

        let (panicked, out_json, _) = invoke(&callback, &json!({ "x": 1 }));
        assert_eq!(panicked, CODE_PANIC);
        assert!(out_json.ptr.is_null());

        let (finished, out_json, _) = invoke(&callback, &json!({ "x": 2 }));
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

        let (failed, out_json, _) = invoke(&callback, &json!({ "fail": true }));
        assert_eq!(failed, 3);
        assert_eq!(buffer::buffer_to_string(out_json), "bad config");
        buffer::free_buffer(out_json);

        let (ok, out_json, _) = invoke(&callback, &json!({}));
        assert_eq!(ok, 0);
        assert!(out_json.ptr.is_null());

        drop_callback(&callback);
    }

    #[test]
    fn listener_supports_reentrant_and_concurrent_invocation() {
        use std::sync::Barrier;

        struct SharedCallback(Callback);
        // SAFETY: tests only read `Callback` fields by value and the wrapped
        // closures are `Send + Sync`.
        unsafe impl Send for SharedCallback {}
        unsafe impl Sync for SharedCallback {}

        let self_slot: Arc<std::sync::Mutex<Option<Arc<SharedCallback>>>> = Arc::default();
        let self_slot_for_cb = Arc::clone(&self_slot);
        let callback = Arc::new(SharedCallback(Callback::listener(move |_, input| {
            let depth = input["depth"].as_u64().unwrap_or(0);
            if depth > 0 {
                let cb = self_slot_for_cb
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("callback handle");
                let (code, out_json, _) = invoke(&cb.0, &json!({ "depth": depth - 1 }));
                assert_eq!(code, 1);
                let inner: Value =
                    serde_json::from_slice(&buffer::buffer_into_vec(out_json)).expect("json");
                buffer::free_buffer(out_json);
                return Some(json!({ "depth": depth, "inner": inner }));
            }
            Some(json!({ "depth": 0 }))
        })));
        *self_slot.lock().unwrap() = Some(Arc::clone(&callback));

        let barrier = Arc::new(Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                let cb = Arc::clone(&callback);
                std::thread::spawn(move || {
                    barrier.wait();
                    let (code, out_json, _) = invoke(&cb.0, &json!({ "depth": 2 }));
                    assert_eq!(code, 1);
                    let response: Value =
                        serde_json::from_slice(&buffer::buffer_into_vec(out_json)).expect("json");
                    buffer::free_buffer(out_json);
                    assert_eq!(
                        response,
                        json!({ "depth": 2, "inner": { "depth": 1, "inner": { "depth": 0 } } })
                    );
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("listener thread");
        }
        *self_slot.lock().unwrap() = None;
        let callback = Arc::try_unwrap(callback).ok().expect("sole owner");
        drop_callback(&callback.0);
    }

    #[test]
    fn disposer_concurrent_invocation_runs_exactly_once() {
        use std::sync::Barrier;

        struct SharedCallback(Callback);
        // SAFETY: tests invoke the one-shot callback concurrently across threads.
        unsafe impl Send for SharedCallback {}
        unsafe impl Sync for SharedCallback {}

        let runs = Arc::new(AtomicUsize::new(0));
        let callback = Arc::new(SharedCallback(
            Disposable::new({
                let runs = Arc::clone(&runs);
                move || {
                    runs.fetch_add(1, Ordering::SeqCst);
                }
            })
            .into_raw(),
        ));
        let barrier = Arc::new(Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                let cb = Arc::clone(&callback);
                std::thread::spawn(move || {
                    barrier.wait();
                    invoke(&cb.0, &json!(null)).0
                })
            })
            .collect();
        let codes: Vec<i32> = handles
            .into_iter()
            .map(|h| h.join().expect("disposer thread"))
            .collect();
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(codes.iter().filter(|&&c| c == 0).count(), 1, "{codes:?}");
        assert_eq!(
            codes.iter().filter(|&&c| c == CODE_REUSED).count(),
            7,
            "{codes:?}"
        );
        let callback = Arc::try_unwrap(callback).ok().expect("sole owner");
        drop_callback(&callback.0);
    }

    #[test]
    fn dropping_disposable_without_into_raw_frees_state() {
        use std::sync::atomic::AtomicBool;
        struct Flag(Arc<AtomicBool>);
        impl Drop for Flag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Flag(Arc::clone(&dropped));
        let d = Disposable::new(move || {
            let _ = &flag;
        });
        drop(d);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn effect_setup_handles_empty_multiple_error_reuse_panic_and_null_out() {
        let empty = Callback::effect_setup(|_| Ok(Vec::new()));
        let (code, _, cbs) = invoke(&empty, &json!(null));
        assert_eq!(code, 2);
        assert!(cbs.ptr.is_null());
        assert_eq!(cbs.len, 0);
        let (reused, _, _) = invoke(&empty, &json!(null));
        assert_eq!(reused, CODE_REUSED);
        drop_callback(&empty);

        let runs = Arc::new(AtomicUsize::new(0));
        let multi = Callback::effect_setup({
            let runs = Arc::clone(&runs);
            move |_| {
                let r1 = Arc::clone(&runs);
                let r2 = Arc::clone(&runs);
                Ok(vec![
                    Disposable::new(move || {
                        r1.fetch_add(1, Ordering::SeqCst);
                    }),
                    Disposable::new(move || {
                        r2.fetch_add(10, Ordering::SeqCst);
                    }),
                ])
            }
        });
        let (code, _, cbs) = invoke(&multi, &json!(null));
        assert_eq!(code, 2);
        assert_eq!(cbs.len, 2);
        let slice = unsafe { std::slice::from_raw_parts(cbs.ptr, cbs.len) };
        for cb in slice {
            let (c, _, _) = invoke(cb, &json!(null));
            assert_eq!(c, 0);
            drop_callback(cb);
        }
        buffer::free_buffer(RawBuffer {
            ptr: cbs.ptr.cast::<u8>(),
            len: cbs.len * std::mem::size_of::<Callback>(),
        });
        assert_eq!(runs.load(Ordering::SeqCst), 11);
        drop_callback(&multi);

        let err_cb = Callback::effect_setup(|_| Err("setup failed".into()));
        let (code, out, _) = invoke(&err_cb, &json!(null));
        assert_eq!(code, 3);
        assert_eq!(buffer::buffer_to_string(out), "setup failed");
        buffer::free_buffer(out);
        drop_callback(&err_cb);

        let panic_cb = Callback::effect_setup(|_| panic!("setup boom"));
        let (code, _, _) = invoke(&panic_cb, &json!(null));
        assert_eq!(code, CODE_PANIC);
        drop_callback(&panic_cb);

        let null_out = Callback::effect_setup(|_| Ok(vec![Disposable::new(|| {})]));
        let invoke_fn = null_out.invoke.unwrap();
        let code = unsafe {
            invoke_fn(
                null_out.user_data,
                std::ptr::null(),
                0,
                RawSlice::EMPTY,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(code, 2);
        drop_callback(&null_out);
    }

    #[test]
    fn work_fn_maps_ok_err_panic_and_rejects_null_env() {
        use crate::abi::{ABI_VERSION, AsyncCallback, HostVTable, RawFuture};
        unsafe extern "C" fn dummy_alloc(len: usize) -> *mut u8 {
            buffer::alloc_buffer(len)
        }
        unsafe extern "C" fn dummy_free(buf: RawBuffer) {
            buffer::free_buffer(buf);
        }
        unsafe extern "C" fn dummy_err(_: *mut RawBuffer) -> bool {
            false
        }
        unsafe extern "C" fn dummy_log(_: u64, _: i32, _: RawSlice, _: RawSlice) {}
        unsafe extern "C" fn dummy_reg(_: u64, _: RawSlice, _: Callback) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_handle(_: u64) -> i32 {
            0
        }
        unsafe extern "C" fn dummy_set(_: u64, _: RawSlice, _: RawSlice) -> i32 {
            0
        }
        unsafe extern "C" fn dummy_get(_: u64, _: RawSlice, _: *mut RawBuffer) -> bool {
            false
        }
        unsafe extern "C" fn dummy_has(_: u64, _: RawSlice) -> bool {
            false
        }
        unsafe extern "C" fn dummy_emit(_: u64, _: RawSlice, _: RawSlice) {}
        unsafe extern "C" fn dummy_bail(
            _: u64,
            _: RawSlice,
            _: RawSlice,
            _: *mut RawBuffer,
        ) -> bool {
            false
        }
        unsafe extern "C" fn dummy_comp(_: u64, _: RawSlice, _: Callback, _: RawSlice) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_work(_: u64, _: RawSlice, _: Callback, _: Callback) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_blob(_: u64, _: usize, _: *mut RawBuffer) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_open(_: u64, _: u64, _: *mut RawBuffer) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_fut(_: u64, _: RawSlice, _: RawSlice) -> RawFuture {
            RawFuture::EMPTY
        }
        unsafe extern "C" fn dummy_sleep(_: u64, _: u64) -> RawFuture {
            RawFuture::EMPTY
        }
        unsafe extern "C" fn dummy_on_async(_: u64, _: RawSlice, _: AsyncCallback) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_spawn(_: u64, _: RawSlice, _: RawFuture) -> u64 {
            0
        }
        unsafe extern "C" fn dummy_eff_async(_: u64, _: RawSlice, _: AsyncCallback) -> RawFuture {
            RawFuture::EMPTY
        }
        unsafe extern "C" fn dummy_rpc(_: u64, _: RawSlice, _: RawSlice, _: RawSlice) -> RawFuture {
            RawFuture::EMPTY
        }
        static VTABLE: HostVTable = HostVTable {
            abi_version: ABI_VERSION,
            alloc_buffer: dummy_alloc,
            free_buffer: dummy_free,
            take_last_error: dummy_err,
            log: dummy_log,
            effect: dummy_reg,
            on: dummy_reg,
            once: dummy_reg,
            dispose_handle: dummy_handle,
            set: dummy_set,
            intercept: dummy_set,
            get: dummy_get,
            has: dummy_has,
            emit: dummy_emit,
            bail: dummy_bail,
            component: dummy_comp,
            fiber_dispose: dummy_handle,
            run_blocking: dummy_work,
            work_cancelled: dummy_handle,
            work_cancel: dummy_handle,
            blob_alloc: dummy_blob,
            work_blob_alloc: dummy_blob,
            blob_open: dummy_open,
            blob_release: dummy_handle,
            work_blob_open: dummy_open,
            serial_async: dummy_fut,
            parallel_async: dummy_fut,
            sleep_async: dummy_sleep,
            on_async: dummy_on_async,
            spawn_future: dummy_spawn,
            effect_async: dummy_eff_async,
            call_rpc_async: dummy_rpc,
        };

        let ok = Callback::work_fn(|tok, _| Ok(json!({ "tok": tok })));
        let (code, _, _) = invoke(&ok, &json!(null));
        assert_eq!(code, CODE_PANIC);
        let mut out = RawBuffer::EMPTY;
        let mut cbs = RawCallbacks::EMPTY;
        let code = unsafe {
            (ok.invoke.unwrap())(
                ok.user_data,
                &VTABLE,
                99,
                RawSlice::EMPTY,
                &mut out,
                &mut cbs,
            )
        };
        assert_eq!(code, 1);
        assert_eq!(buffer::buffer_to_json(out), Some(json!({ "tok": 99 })));
        buffer::free_buffer(out);
        drop_callback(&ok);

        let err = Callback::work_fn(|_, _| Err("work err".into()));
        let mut out = RawBuffer::EMPTY;
        let code = unsafe {
            (err.invoke.unwrap())(
                err.user_data,
                &VTABLE,
                1,
                RawSlice::EMPTY,
                &mut out,
                &mut cbs,
            )
        };
        assert_eq!(code, 3);
        assert_eq!(buffer::buffer_to_string(out), "work err");
        buffer::free_buffer(out);
        drop_callback(&err);

        let boom = Callback::work_fn(|_, _| panic!("work boom"));
        let code = unsafe {
            (boom.invoke.unwrap())(
                boom.user_data,
                &VTABLE,
                1,
                RawSlice::EMPTY,
                &mut out,
                &mut cbs,
            )
        };
        assert_eq!(code, CODE_PANIC);
        drop_callback(&boom);
    }

    #[test]
    fn apply_panic_listener_none_and_empty_or_malformed_args() {
        let apply_boom = Callback::apply(|_, _| panic!("apply boom"));
        let (code, _, _) = invoke(&apply_boom, &json!({}));
        assert_eq!(code, CODE_PANIC);
        drop_callback(&apply_boom);

        let echo = Callback::listener(|_, payload| {
            if payload.is_null() {
                None
            } else {
                Some(payload.clone())
            }
        });
        let invoke_fn = echo.invoke.unwrap();
        let mut out = RawBuffer::EMPTY;
        let mut cbs = RawCallbacks::EMPTY;
        assert_eq!(
            unsafe {
                invoke_fn(
                    echo.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::EMPTY,
                    &mut out,
                    &mut cbs,
                )
            },
            0
        );
        assert_eq!(
            unsafe {
                invoke_fn(
                    echo.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::from_bytes(b"{bad json"),
                    &mut out,
                    &mut cbs,
                )
            },
            0
        );
        drop_callback(&echo);
    }

    #[test]
    fn drop_shared_and_oneshot_catch_panicking_drop() {
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("drop boom");
            }
        }
        let guard1 = PanicOnDrop;
        let shared = Callback::listener(move |_, _| {
            let _ = &guard1;
            None
        });
        drop_callback(&shared);

        let guard2 = PanicOnDrop;
        let oneshot = Disposable::new(move || {
            let _ = &guard2;
        })
        .into_raw();
        drop_callback(&oneshot);
    }
}
