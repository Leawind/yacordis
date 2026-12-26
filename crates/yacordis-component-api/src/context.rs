//! The component-side context: a thin, `Copy` wrapper over a host handle
//! that forwards every operation through the host vtable.

use serde_json::{Value, json};

use crate::abi::{BLOB_KEY, Callback, HostVTable, RawBuffer, log_level};
use crate::buffer;
use crate::callback::Disposable;
use crate::component::{Component, Inject};

/// A scoped handle onto the host runtime, as seen from inside a component.
#[derive(Clone, Copy)]
pub struct Context {
    pub(crate) env: *const HostVTable,
    pub(crate) handle: u64,
}

impl Context {
    pub(crate) fn from_raw(env: *const HostVTable, handle: u64) -> Self {
        Self { env, handle }
    }

    /// The raw host handle for this context (usable across the ABI).
    #[must_use]
    pub fn handle(&self) -> u64 {
        self.handle
    }

    fn name_buf(name: &str) -> RawBuffer {
        buffer::buffer_from_slice(name.as_bytes())
    }

    fn free(&self, buffer: RawBuffer) {
        // SAFETY: env is a valid host vtable provided at callback entry.
        unsafe { ((*self.env).free_buffer)(buffer) };
    }

    /// Register a listener. Returns a handle that removes it when
    /// disposed; it is removed automatically when the fiber unloads.
    pub fn on<F>(&self, name: &str, listener: F) -> Result<ListenerHandle, String>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        // The host frees `name_buf` inside the call (callee frees inputs).
        let name_buf = Self::name_buf(name);
        let id = unsafe { ((*self.env).on)(self.handle, name_buf, Callback::listener(listener)) };
        ListenerHandle::new(self.env, id).ok_or_else(|| "yacordis: ctx.on failed".into())
    }

    /// Register a one-shot listener.
    pub fn once<F>(&self, name: &str, listener: F) -> Result<ListenerHandle, String>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let name_buf = Self::name_buf(name);
        let id = unsafe { ((*self.env).once)(self.handle, name_buf, Callback::listener(listener)) };
        ListenerHandle::new(self.env, id).ok_or_else(|| "yacordis: ctx.once failed".into())
    }

    /// Register a revertible effect; returned disposers run in reverse
    /// order when the effect is disposed or the fiber unloads.
    pub fn effect<F>(&self, label: &str, setup: F) -> Result<EffectHandle, String>
    where
        F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
            + Send
            + 'static,
    {
        let label_buf = Self::name_buf(label);
        let id =
            unsafe { ((*self.env).effect)(self.handle, label_buf, Callback::effect_setup(setup)) };
        EffectHandle::new(self.env, id).ok_or_else(|| "yacordis: ctx.effect failed".into())
    }

    /// Provide a JSON service from this context's fiber.
    pub fn provide(&self, name: &str, value: Value) -> Result<(), String> {
        let name_buf = Self::name_buf(name);
        let value_buf = buffer::buffer_from_vec(serde_json::to_vec(&value).unwrap_or_default());
        let code = unsafe { ((*self.env).provide)(self.handle, name_buf, value_buf) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: provide `{name}` failed (code {code})"))
        }
    }

    /// Replace the value of a service provided by the same fiber.
    pub fn set(&self, name: &str, value: Value) -> Result<(), String> {
        let name_buf = Self::name_buf(name);
        let value_buf = buffer::buffer_from_vec(serde_json::to_vec(&value).unwrap_or_default());
        let code = unsafe { ((*self.env).set)(self.handle, name_buf, value_buf) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: set `{name}` failed (code {code})"))
        }
    }

    /// Set an intercept override for a JSON service: JSON values resolved
    /// through this context are merged with the intercept layers along
    /// the fiber chain, the nearest fiber winning (shallow object merge;
    /// non-object layers replace). The entry is an effect of this fiber —
    /// unload removes it — and never affects epochs or notifications.
    pub fn intercept(&self, name: &str, value: impl Into<Value>) -> Result<(), String> {
        let name_buf = Self::name_buf(name);
        let value_buf =
            buffer::buffer_from_vec(serde_json::to_vec(&value.into()).unwrap_or_default());
        let code = unsafe { ((*self.env).intercept)(self.handle, name_buf, value_buf) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: intercept `{name}` failed (code {code})"))
        }
    }

    /// Read a service as JSON; `None` when absent or not JSON-typed.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Value> {
        let name_buf = Self::name_buf(name);
        let mut out = RawBuffer::EMPTY;
        let found = unsafe { ((*self.env).get)(self.handle, name_buf, &mut out) };
        if found {
            let value = buffer::buffer_to_json(out);
            self.free(out);
            value
        } else {
            None
        }
    }

    /// Whether a service is resolvable from this context.
    #[must_use]
    pub fn has(&self, name: &str) -> bool {
        // The host frees `name_buf` inside the call (callee frees inputs).
        let name_buf = Self::name_buf(name);
        unsafe { ((*self.env).has)(self.handle, name_buf) }
    }

    /// Dispatch an event.
    pub fn emit(&self, name: &str, args: &Value) {
        let name_buf = Self::name_buf(name);
        let args_buf = buffer::buffer_from_vec(serde_json::to_vec(args).unwrap_or_default());
        unsafe { ((*self.env).emit)(self.handle, name_buf, args_buf) };
    }

    /// Dispatch with bail semantics: first non-null listener result wins.
    #[must_use]
    pub fn bail(&self, name: &str, args: &Value) -> Option<Value> {
        let name_buf = Self::name_buf(name);
        let args_buf = buffer::buffer_from_vec(serde_json::to_vec(args).unwrap_or_default());
        let mut out = RawBuffer::EMPTY;
        let filled = unsafe { ((*self.env).bail)(self.handle, name_buf, args_buf, &mut out) };
        if filled {
            let value = buffer::buffer_to_json(out);
            self.free(out);
            value
        } else {
            None
        }
    }

    /// Install a sub-component from inside this component; returns the child
    /// fiber handle (usable with [`Context::fiber_dispose`]).
    pub fn component<P: Component>(&self, component: P, config: &Value) -> Result<u64, String> {
        let manifest = build_manifest(component.name(), &component.inject(), &component.provides());
        let apply =
            Callback::apply(move |ctx, config| component.apply(ctx, config).map_err(|e| e.0));
        let config_buf = buffer::buffer_from_vec(serde_json::to_vec(config).unwrap_or_default());
        let fiber = unsafe { ((*self.env).component)(self.handle, manifest, apply, config_buf) };
        if fiber == 0 {
            Err("yacordis: child component install failed".into())
        } else {
            Ok(fiber)
        }
    }

    /// Dispose a fiber handle previously returned by [`Context::component`].
    pub fn fiber_dispose(&self, handle: u64) -> Result<bool, String> {
        let code = unsafe { ((*self.env).fiber_dispose)(handle) };
        match code {
            0 => Ok(true),
            1 => Ok(false),
            other => Err(format!("yacordis: fiber_dispose failed (code {other})")),
        }
    }

    /// Write a log line into the host's logger.
    pub fn log(&self, level: LogLevel, message: &str) {
        let target = Self::name_buf("component");
        let message_buf = Self::name_buf(message);
        unsafe { ((*self.env).log)(level as i32, target, message_buf) };
    }

    /// Run blocking work on a framework thread (I1, single scheduling domain: work is
    /// framework plumbing). The unit is an effect of this context's
    /// fiber: unload cancels and joins it before rolling back, so
    /// `work` must poll the token for timely unloads. `on_done` is
    /// invoked on the worker thread with the outcome; completion is
    /// dropped when the fiber is already gone.
    pub fn run_blocking<W, D>(&self, label: &str, work: W, on_done: D) -> Result<u64, String>
    where
        W: Fn(&WorkToken) -> Result<Value, String> + Send + Sync + 'static,
        D: Fn(&Context, WorkOutcome) + Send + Sync + 'static,
    {
        // SAFETY: env is the process-static host vtable handed to every
        // component callback.
        let env: &'static HostVTable = unsafe { &*self.env };
        let label_buf = Self::name_buf(label);
        let work_cb = Callback::work_fn(move |token_raw, env| {
            work(&WorkToken {
                raw: token_raw,
                env,
            })
        });
        let on_done_cb = Callback::listener(move |ctx, args| {
            let outcome = match args.get("tag").and_then(Value::as_str) {
                Some("done") => {
                    WorkOutcome::Done(args.get("value").cloned().unwrap_or(Value::Null))
                }
                Some("failed") => WorkOutcome::Failed(
                    args.get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                ),
                Some("panicked") => WorkOutcome::Panicked(
                    args.get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                ),
                _ => WorkOutcome::Cancelled,
            };
            on_done(ctx, outcome);
            None
        });
        let handle = unsafe { (env.run_blocking)(self.handle, label_buf, work_cb, on_done_cb) };
        if handle == 0 {
            Err("yacordis: run_blocking failed".into())
        } else {
            Ok(handle)
        }
    }

    /// Request cancellation of a work unit returned by
    /// [`Context::run_blocking`].
    pub fn cancel_work(&self, handle: u64) -> Result<(), String> {
        // SAFETY: env is a valid host vtable.
        let code = unsafe { ((*self.env).work_cancel)(handle) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: work_cancel failed (code {code})"))
        }
    }

    /// Allocate a blob of `len` zeroed host bytes ([`crate::Blob`]).
    ///
    /// The reference borrows this context and starts unpublished; write it
    /// through [`crate::Blob::as_mut_slice`] until it is serialized.
    ///
    /// `None` when the host cannot allocate it or the context is gone.
    pub fn blob(&self, len: usize) -> Option<crate::Blob<'_>> {
        let mut out = RawBuffer::EMPTY;
        // SAFETY: env is a valid host vtable.
        let handle = unsafe { ((*self.env).blob_alloc)(self.handle, len, &mut out) };
        crate::Blob::from_raw(self.env, handle, out, false)
    }

    /// Open the blob a message refers to, getting a read-only reference of
    /// one's own.
    ///
    /// `None` when `value` carries no reference or when the blob is gone.
    pub fn open(&self, value: &Value) -> Option<crate::Blob<'_>> {
        let handle = value.get(BLOB_KEY)?.as_u64()?;
        let mut out = RawBuffer::EMPTY;
        // SAFETY: env is a valid host vtable.
        let reference = unsafe { ((*self.env).blob_open)(self.handle, handle, &mut out) };
        crate::Blob::from_raw(self.env, reference, out, true)
    }
}

/// Cancellation token for a blocking work unit: polled from the worker
/// thread for timely unloads.
pub struct WorkToken {
    raw: u64,
    env: &'static HostVTable,
}

impl WorkToken {
    /// Whether unload or an explicit cancel requested this unit to stop.
    pub fn is_cancelled(&self) -> bool {
        // SAFETY: env is the process-static host vtable.
        unsafe { (self.env.work_cancelled)(self.raw) == 1 }
    }

    /// Allocate a blob of `len` zeroed host bytes ([`crate::Blob`]) for the
    /// work result.
    ///
    /// The reference borrows this token, which places it in the work unit:
    /// it starts unpublished and is written like [`Context::blob`]'s.
    ///
    /// `None` when the host cannot allocate it or the unit is gone.
    pub fn blob(&self, len: usize) -> Option<crate::Blob<'_>> {
        let mut out = RawBuffer::EMPTY;
        // SAFETY: env is the process-static host vtable.
        let handle = unsafe { ((self.env).work_blob_alloc)(self.raw, len, &mut out) };
        crate::Blob::from_raw(std::ptr::from_ref(self.env), handle, out, false)
    }

    /// Open the blob a message refers to, getting a read-only reference of
    /// one's own.
    ///
    /// `None` when `value` carries no reference or when the blob is gone.
    pub fn open(&self, value: &Value) -> Option<crate::Blob<'_>> {
        let handle = value.get(BLOB_KEY)?.as_u64()?;
        let mut out = RawBuffer::EMPTY;
        // SAFETY: env is the process-static host vtable.
        let reference = unsafe { ((self.env).work_blob_open)(self.raw, handle, &mut out) };
        crate::Blob::from_raw(self.env, reference, out, true)
    }
}

/// Outcome of a blocking work unit, delivered to the completion
/// callback.
#[derive(Clone, Debug)]
pub enum WorkOutcome {
    /// The work returned a value.
    Done(Value),
    /// Cancelled before finishing.
    Cancelled,
    /// The work returned an error.
    Failed(String),
    /// The work panicked.
    Panicked(String),
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context")
            .field("handle", &self.handle)
            .finish()
    }
}

/// Log levels passed to the host log callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum LogLevel {
    /// Verbose diagnostics.
    Debug = log_level::DEBUG,
    /// Normal operational messages.
    Info = log_level::INFO,
    /// Something looks wrong.
    Warn = log_level::WARN,
    /// An operation failed.
    Error = log_level::ERROR,
}

/// Handle that removes a listener when disposed.
pub struct ListenerHandle {
    env: *const HostVTable,
    id: u64,
}

impl ListenerHandle {
    fn new(env: *const HostVTable, id: u64) -> Option<Self> {
        (id != 0).then_some(Self { env, id })
    }

    /// Remove the listener.
    pub fn dispose(&self) -> Result<(), String> {
        // SAFETY: env is a valid host vtable.
        let code = unsafe { ((*self.env).dispose_handle)(self.id) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: listener dispose failed (code {code})"))
        }
    }
}

/// Handle that disposes an effect early.
pub struct EffectHandle {
    env: *const HostVTable,
    id: u64,
}

impl EffectHandle {
    fn new(env: *const HostVTable, id: u64) -> Option<Self> {
        (id != 0).then_some(Self { env, id })
    }

    /// Run this effect's disposers in reverse order.
    pub fn dispose(&self) -> Result<(), String> {
        // SAFETY: env is a valid host vtable.
        let code = unsafe { ((*self.env).dispose_handle)(self.id) };
        if code == 0 {
            Ok(())
        } else {
            Err(format!("yacordis: effect dispose failed (code {code})"))
        }
    }
}

/// Serialize a component manifest for the boundary.
pub(crate) fn build_manifest(
    name: Option<&str>,
    inject: &Inject,
    provides: &[String],
) -> RawBuffer {
    let required: Vec<&str> = inject.required_names().collect();
    let optional: Vec<&str> = inject.optional_names().collect();
    let doc = json!({
        "name": name,
        "inject": { "required": required, "optional": optional },
        "provides": provides,
        "abi": crate::ABI_VERSION,
    });
    buffer::buffer_from_vec(serde_json::to_vec(&doc).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::{Value, json};

    use super::{Context, LogLevel};
    use crate::abi::{ABI_VERSION, Callback, HostVTable, RawBuffer};
    use crate::buffer;
    use crate::component::ComponentResult;

    thread_local! {
        // Addresses of the output buffers not handed back yet.
        static OUTPUTS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    }

    /// The host's half of the buffer rule: the callee frees its inputs.
    fn take(buffer: RawBuffer) {
        buffer::free_buffer(buffer);
    }

    /// The host's `free_buffer`: only an output buffer may come back.
    unsafe extern "C" fn release(buffer: RawBuffer) {
        let address = buffer.ptr as usize;
        OUTPUTS.with_borrow_mut(|outputs| {
            let Some(at) = outputs.iter().position(|output| *output == address) else {
                panic!("the component side freed a buffer the host owns ({address:#x})");
            };
            outputs.swap_remove(at);
        });
        buffer::free_buffer(buffer);
    }

    /// An output buffer the host fills an out-pointer with.
    unsafe fn answer(out: *mut RawBuffer, value: &Value) {
        let buffer = buffer::buffer_from_vec(serde_json::to_vec(value).unwrap());
        OUTPUTS.with_borrow_mut(|outputs| outputs.push(buffer.ptr as usize));
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { *out = buffer };
    }

    /// Release the state of a callback the component side registered.
    unsafe fn drop_callback(callback: Callback) {
        let Some(drop_fn) = callback.drop_fn else {
            return;
        };
        // SAFETY: `user_data` is the state `drop_fn` was made for, dropped once.
        unsafe { drop_fn(callback.user_data) };
    }

    unsafe extern "C" fn log(_level: i32, target: RawBuffer, message: RawBuffer) {
        take(target);
        take(message);
    }

    unsafe extern "C" fn register(_ctx: u64, name: RawBuffer, callback: Callback) -> u64 {
        take(name);
        // SAFETY: the callback state was created by the constructors.
        unsafe { drop_callback(callback) };
        1
    }

    unsafe extern "C" fn ok(_handle: u64) -> i32 {
        0
    }

    unsafe extern "C" fn declined(_handle: u64) -> i32 {
        -1
    }

    unsafe extern "C" fn provide(_ctx: u64, name: RawBuffer, value: RawBuffer) -> i32 {
        take(name);
        take(value);
        0
    }

    unsafe extern "C" fn intercept(_ctx: u64, name: RawBuffer, value: RawBuffer) -> i32 {
        take(name);
        take(value);
        0
    }

    unsafe extern "C" fn get(_ctx: u64, name: RawBuffer, out: *mut RawBuffer) -> bool {
        take(name);
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { answer(out, &json!({ "answer": 42 })) };
        true
    }

    unsafe extern "C" fn has(_ctx: u64, name: RawBuffer) -> bool {
        take(name);
        true
    }

    unsafe extern "C" fn emit(_ctx: u64, name: RawBuffer, args: RawBuffer) {
        take(name);
        take(args);
    }

    unsafe extern "C" fn bail(
        _ctx: u64,
        name: RawBuffer,
        args: RawBuffer,
        out: *mut RawBuffer,
    ) -> bool {
        take(name);
        take(args);
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { answer(out, &json!("reply")) };
        true
    }

    unsafe extern "C" fn component(
        _ctx: u64,
        manifest: RawBuffer,
        apply: Callback,
        config: RawBuffer,
    ) -> u64 {
        take(manifest);
        // SAFETY: the callback state was created by the constructors.
        unsafe { drop_callback(apply) };
        take(config);
        3
    }

    unsafe extern "C" fn run_blocking(
        _ctx: u64,
        label: RawBuffer,
        work: Callback,
        on_done: Callback,
    ) -> u64 {
        take(label);
        // SAFETY: the callback states were created by the constructors.
        unsafe {
            drop_callback(work);
            drop_callback(on_done);
        };
        0
    }

    unsafe extern "C" fn no_blob(_handle: u64, _len: usize, _out: *mut RawBuffer) -> u64 {
        0
    }

    unsafe extern "C" fn no_open(_ctx: u64, _blob: u64, _out: *mut RawBuffer) -> u64 {
        0
    }

    /// A stand-in for the host vtable that follows the buffer rule.
    static HOST: HostVTable = HostVTable {
        abi_version: ABI_VERSION,
        free_buffer: release,
        log,
        effect: register,
        on: register,
        once: register,
        dispose_handle: ok,
        provide,
        set: provide,
        intercept,
        get,
        has,
        emit,
        bail,
        component,
        fiber_dispose: ok,
        run_blocking,
        work_cancelled: declined,
        work_cancel: declined,
        blob_alloc: no_blob,
        work_blob_alloc: no_blob,
        blob_open: no_open,
        blob_release: declined,
        work_blob_open: no_open,
    };

    #[test]
    fn wrappers_leave_inputs_to_the_host_and_free_every_output() {
        let ctx = Context::from_raw(&HOST, 7);
        ctx.on("evt", |_, _| None).expect("register a listener");
        ctx.once("evt", |_, _| None).expect("register a one-shot");
        ctx.effect("label", |_| Ok(Vec::new()))
            .expect("register an effect");
        ctx.provide("svc", json!({ "a": 1 })).expect("provide");
        ctx.set("svc", json!({ "a": 2 })).expect("set");
        ctx.intercept("svc", json!({ "a": 3 })).expect("intercept");
        assert_eq!(ctx.get("svc"), Some(json!({ "answer": 42 })));
        assert!(ctx.has("svc"));
        ctx.emit("evt", &json!([1, 2]));
        assert_eq!(ctx.bail("evt", &json!(null)), Some(json!("reply")));
        ctx.component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            &json!({}),
        )
        .expect("install a child component");
        ctx.fiber_dispose(3).expect("dispose the child");
        ctx.log(LogLevel::Info, "message");
        let _ = ctx.run_blocking("work", |_| Ok(json!(null)), |_, _| {});
        assert!(ctx.blob(16).is_none());
        assert!(ctx.open(&json!({ "$blob": 1 })).is_none());
        let token = super::WorkToken { raw: 1, env: &HOST };
        assert!(token.open(&json!({ "$blob": 1 })).is_none());
        OUTPUTS.with_borrow(|outputs| {
            assert!(
                outputs.is_empty(),
                "output buffers the wrappers read must be freed"
            );
        });
    }
}
