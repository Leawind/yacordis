//! The component-side context: a thin, `Copy` wrapper over a host handle
//! that forwards every operation through the host vtable.

use std::future::Future;
use std::num::NonZeroU64;

use serde_json::{Value, json};

use crate::abi::{
    AsyncCallback, BLOB_KEY, Callback, HostVTable, POLL_READY_ERR, POLL_READY_OK, RawBuffer,
    RawFuture, RawSlice, log_level,
};
use crate::async_abi::{HostFuture, RawFutureOutput};
use crate::buffer;
use crate::callback::Disposable;
use crate::component::{Component, ComponentResult, Inject};

/// A scoped handle onto the host runtime, as seen from inside a component.
#[derive(Clone, Copy)]
pub struct Context {
    pub(crate) env: *const HostVTable,
    pub(crate) handle: u64,
    caller: Option<NonZeroU64>,
}

// SAFETY: `HostVTable` is a static immutable function-pointer table and host
// context handles are thread-safe.
unsafe impl Send for Context {}
unsafe impl Sync for Context {}

/// A read-only view of the context that dispatched an event.
///
/// The host revokes it when the listener returns or its future completes
/// or is cancelled. Retaining a copy cannot extend its lifetime.
#[derive(Clone, Copy)]
pub struct DispatchContext(Context);

impl DispatchContext {
    /// Read a JSON service in the dispatcher's isolation group. An expired
    /// view returns `None`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Value> {
        self.0.get(name)
    }

    /// Check service availability from the dispatcher's context. An expired
    /// view returns `false`.
    #[must_use]
    pub fn has(&self, name: &str) -> bool {
        self.0.has(name)
    }
}

fn with_json_slice<R>(value: &Value, f: impl FnOnce(RawSlice) -> R) -> R {
    if value.is_null() {
        f(RawSlice::from_bytes(b"null"))
    } else {
        let bytes = serde_json::to_vec(value).unwrap_or_default();
        f(RawSlice::from_bytes(&bytes))
    }
}

impl Context {
    pub(crate) fn from_raw(env: *const HostVTable, handle: u64) -> Self {
        Self {
            env,
            handle,
            caller: None,
        }
    }

    // Capture only the registration handle. Nested listeners receive their
    // own dispatch handle on every invocation, including after a restart.
    fn for_listener(owner: u64, dispatch: &Context) -> Self {
        Self {
            env: dispatch.env,
            handle: owner,
            caller: NonZeroU64::new(dispatch.handle),
        }
    }

    /// Inside [`Self::on`], [`Self::once`] and [`Self::on_async`], read the
    /// event dispatcher's services through a temporary [`DispatchContext`].
    /// The listener's own context still belongs to the registering component.
    /// Other callbacks, including work completion, receive no caller.
    #[must_use]
    pub fn caller(&self) -> Option<DispatchContext> {
        self.caller
            .map(|id| DispatchContext(Self::from_raw(self.env, id.get())))
    }

    /// The raw host handle for this context (usable across the ABI).
    #[must_use]
    pub fn handle(&self) -> u64 {
        self.handle
    }

    fn free(&self, buffer: RawBuffer) {
        buffer::free_buffer_with(self.env, buffer);
    }

    fn last_error(&self, fallback: impl Into<String>) -> String {
        let mut out = RawBuffer::EMPTY;
        // SAFETY: env is a valid host vtable provided at callback entry.
        let filled = unsafe { ((*self.env).take_last_error)(&mut out) };
        if filled {
            let message = buffer::buffer_to_string(out);
            self.free(out);
            if !message.is_empty() {
                return message;
            }
        }
        fallback.into()
    }

    fn event_listener<F>(&self, listener: F) -> Callback
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let owner = self.handle;
        Callback::listener(move |dispatch, args| {
            listener(&Self::for_listener(owner, dispatch), args)
        })
    }

    /// Register a listener. Its context exposes the dispatcher via
    /// [`Self::caller`]. Returns a handle that removes it when
    /// disposed; it is removed automatically when the fiber unloads.
    pub fn on<F>(&self, name: &str, listener: F) -> Result<ListenerHandle, String>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let id = unsafe {
            ((*self.env).on)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                self.event_listener(listener),
            )
        };
        ListenerHandle::new(self.env, id).ok_or_else(|| self.last_error("yacordis: ctx.on failed"))
    }

    /// Register a one-shot listener with the same context as [`Self::on`].
    pub fn once<F>(&self, name: &str, listener: F) -> Result<ListenerHandle, String>
    where
        F: Fn(&Context, &Value) -> Option<Value> + Send + Sync + 'static,
    {
        let id = unsafe {
            ((*self.env).once)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                self.event_listener(listener),
            )
        };
        ListenerHandle::new(self.env, id)
            .ok_or_else(|| self.last_error("yacordis: ctx.once failed"))
    }

    /// Register a revertible effect; returned disposers run in reverse
    /// order when the effect is disposed or the fiber unloads.
    pub fn effect<F>(&self, label: &str, setup: F) -> Result<EffectHandle, String>
    where
        F: FnOnce(&Context) -> Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>
            + Send
            + 'static,
    {
        let id = unsafe {
            ((*self.env).effect)(
                self.handle,
                RawSlice::from_bytes(label.as_bytes()),
                Callback::effect_setup(setup),
            )
        };
        EffectHandle::new(self.env, id)
            .ok_or_else(|| self.last_error("yacordis: ctx.effect failed"))
    }

    /// Install a child fiber reserving all `names` before running its body.
    /// Publish each value with [`Context::set`] on the child's context.
    pub fn provide<F>(&self, names: &[&str], body: F) -> Result<u64, String>
    where
        F: Fn(&Context) -> ComponentResult + Send + Sync + 'static,
    {
        self.inject_provide(Inject::none(), names, body)
    }

    /// Install a child with declared dependencies and service reservations.
    /// The handle can be disposed with [`Context::fiber_dispose`].
    pub fn inject_provide<F>(&self, inject: Inject, names: &[&str], body: F) -> Result<u64, String>
    where
        F: Fn(&Context) -> ComponentResult + Send + Sync + 'static,
    {
        let manifest = build_manifest_bytes(None, &inject, names);
        let apply = Callback::apply(move |ctx, _| body(ctx).map_err(|e| e.0));
        self.install_child(&manifest, apply, &Value::Null)
    }

    /// Set a JSON service declared by this fiber in [`Component::provides`].
    pub fn set(&self, name: &str, value: Value) -> Result<(), String> {
        let code = with_json_slice(&value, |value_slice| unsafe {
            ((*self.env).set)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                value_slice,
            )
        });
        if code == 0 {
            Ok(())
        } else {
            Err(self.last_error(format!("yacordis: set `{name}` failed (code {code})")))
        }
    }

    /// Set an intercept override for a JSON service: JSON values resolved
    /// through this context are merged with the intercept layers along
    /// the fiber chain, the nearest fiber winning (shallow object merge;
    /// non-object layers replace). The entry is an effect of this fiber —
    /// unload removes it — and never affects epochs or notifications.
    pub fn intercept(&self, name: &str, value: impl Into<Value>) -> Result<(), String> {
        let value = value.into();
        let code = with_json_slice(&value, |value_slice| unsafe {
            ((*self.env).intercept)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                value_slice,
            )
        });
        if code == 0 {
            Ok(())
        } else {
            Err(self.last_error(format!("yacordis: intercept `{name}` failed (code {code})")))
        }
    }

    /// Read a service as JSON; `None` when absent or not JSON-typed.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Value> {
        let mut out = RawBuffer::EMPTY;
        let found = unsafe {
            ((*self.env).get)(self.handle, RawSlice::from_bytes(name.as_bytes()), &mut out)
        };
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
        unsafe { ((*self.env).has)(self.handle, RawSlice::from_bytes(name.as_bytes())) }
    }

    /// Dispatch an event.
    pub fn emit(&self, name: &str, args: &Value) {
        with_json_slice(args, |args_slice| unsafe {
            ((*self.env).emit)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                args_slice,
            );
        });
    }

    /// Dispatch with bail semantics: first non-null listener result wins.
    #[must_use]
    pub fn bail(&self, name: &str, args: &Value) -> Option<Value> {
        let mut out = RawBuffer::EMPTY;
        let filled = with_json_slice(args, |args_slice| unsafe {
            ((*self.env).bail)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                args_slice,
                &mut out,
            )
        });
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
        let manifest_bytes =
            build_manifest_bytes(component.name(), &component.inject(), &component.provides());
        let apply =
            Callback::apply(move |ctx, config| component.apply(ctx, config).map_err(|e| e.0));
        self.install_child(&manifest_bytes, apply, config)
    }

    fn install_child(
        &self,
        manifest: &[u8],
        apply: Callback,
        config: &Value,
    ) -> Result<u64, String> {
        let fiber = with_json_slice(config, |config_slice| unsafe {
            ((*self.env).component)(
                self.handle,
                RawSlice::from_bytes(manifest),
                apply,
                config_slice,
            )
        });
        if fiber == 0 {
            Err(self.last_error("yacordis: child component install failed"))
        } else {
            Ok(fiber)
        }
    }

    /// Dispose a child installed with [`Context::component`], [`Context::provide`]
    /// or [`Context::inject_provide`].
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
        unsafe {
            ((*self.env).log)(
                self.handle,
                level as i32,
                RawSlice::from_bytes(b"component"),
                RawSlice::from_bytes(message.as_bytes()),
            );
        }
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
        let handle = unsafe {
            (env.run_blocking)(
                self.handle,
                RawSlice::from_bytes(label.as_bytes()),
                work_cb,
                on_done_cb,
            )
        };
        if handle == 0 {
            Err(self.last_error("yacordis: run_blocking failed"))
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

    // -----------------------------------------------------------------
    // Host-bridged async primitives (zero runtime inside cdylib)
    // -----------------------------------------------------------------

    /// Asynchronously dispatch an event sequentially (`serial`) through the
    /// host runtime, returning the first non-null result.
    #[must_use]
    pub fn serial_async(&self, name: &str, args: &Value) -> HostFuture<Option<Value>> {
        let raw = with_json_slice(args, |args_slice| unsafe {
            ((*self.env).serial_async)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                args_slice,
            )
        });
        HostFuture::new(self.env, raw, |env, code, out| {
            if code == POLL_READY_OK && !out.ptr.is_null() {
                let value = buffer::buffer_to_json(out);
                buffer::free_buffer_with(env, out);
                value
            } else {
                if !out.ptr.is_null() {
                    buffer::free_buffer_with(env, out);
                }
                None
            }
        })
    }

    /// Asynchronously dispatch an event concurrently (`parallel`) through the
    /// host runtime.
    #[must_use]
    pub fn parallel_async(&self, name: &str, args: &Value) -> HostFuture<()> {
        let raw = with_json_slice(args, |args_slice| unsafe {
            ((*self.env).parallel_async)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                args_slice,
            )
        });
        HostFuture::new(self.env, raw, |env, _, out| {
            if !out.ptr.is_null() {
                buffer::free_buffer_with(env, out);
            }
        })
    }

    /// Fiber-scoped non-blocking sleep mediated by the host runtime.
    ///
    /// Resolves to `true` when the delay elapses, or `false` if the owning
    /// fiber unloads first.
    #[must_use]
    pub fn sleep(&self, duration_ms: u64) -> HostFuture<bool> {
        let raw = unsafe { ((*self.env).sleep_async)(self.handle, duration_ms) };
        HostFuture::new(self.env, raw, |env, code, out| {
            let elapsed = if code == POLL_READY_OK && !out.ptr.is_null() {
                buffer::buffer_to_json(out)
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true)
            } else {
                code == POLL_READY_OK
            };
            if !out.ptr.is_null() {
                buffer::free_buffer_with(env, out);
            }
            elapsed
        })
    }

    /// Register an asynchronous event listener participating in host `serial`
    /// and `parallel` dispatches. [`Self::caller`] remains available across
    /// await points until the listener finishes or is cancelled.
    pub fn on_async<F, Fut>(&self, name: &str, listener: F) -> Result<ListenerHandle, String>
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        let owner = self.handle;
        let id = unsafe {
            ((*self.env).on_async)(
                self.handle,
                RawSlice::from_bytes(name.as_bytes()),
                AsyncCallback::listener(move |dispatch, args| {
                    listener(Self::for_listener(owner, &dispatch), args)
                }),
            )
        };
        ListenerHandle::new(self.env, id)
            .ok_or_else(|| self.last_error("yacordis: ctx.on_async failed"))
    }

    /// Spawn a component future on the host's `WorkExecutor`, scoped to this
    /// fiber (cancelled and dropped on fiber unload).
    pub fn spawn<Fut>(&self, label: &str, future: Fut) -> Result<u64, String>
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let raw = RawFuture::from_output_future(self.env, async move {
            future.await;
            RawFutureOutput::Empty
        });
        let id = unsafe {
            ((*self.env).spawn_future)(self.handle, RawSlice::from_bytes(label.as_bytes()), raw)
        };
        if id == 0 {
            Err(self.last_error("yacordis: ctx.spawn failed"))
        } else {
            Ok(id)
        }
    }

    /// Register an asynchronous revertible effect on this fiber.
    #[must_use]
    pub fn effect_async<F, Fut>(
        &self,
        label: &str,
        setup: F,
    ) -> HostFuture<Result<EffectHandle, String>>
    where
        F: FnOnce(Context) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>>
            + Send
            + 'static,
    {
        let raw = unsafe {
            ((*self.env).effect_async)(
                self.handle,
                RawSlice::from_bytes(label.as_bytes()),
                AsyncCallback::effect_setup(setup),
            )
        };
        HostFuture::new(self.env, raw, |env, code, out| {
            if code == POLL_READY_OK && !out.ptr.is_null() {
                let id = buffer::buffer_to_json(out)
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                buffer::free_buffer_with(env, out);
                EffectHandle::new(env, id)
                    .ok_or_else(|| "yacordis: ctx.effect_async returned invalid handle".to_owned())
            } else if code == POLL_READY_ERR && !out.ptr.is_null() {
                let msg = buffer::buffer_to_string(out);
                buffer::free_buffer_with(env, out);
                Err(msg)
            } else {
                if !out.ptr.is_null() {
                    buffer::free_buffer_with(env, out);
                }
                Err(format!("yacordis: ctx.effect_async failed (code {code})"))
            }
        })
    }

    /// Invoke a method on a host dynamic async RPC service (`Context::call_rpc`).
    #[must_use]
    pub fn call_rpc_async(
        &self,
        service: &str,
        method: &str,
        args: &Value,
    ) -> HostFuture<Result<Value, String>> {
        let raw = with_json_slice(args, |args_slice| unsafe {
            ((*self.env).call_rpc_async)(
                self.handle,
                RawSlice::from_bytes(service.as_bytes()),
                RawSlice::from_bytes(method.as_bytes()),
                args_slice,
            )
        });
        HostFuture::new(self.env, raw, |env, code, out| {
            if code == POLL_READY_OK {
                let val = if out.ptr.is_null() {
                    Value::Null
                } else {
                    let v = buffer::buffer_to_json(out).unwrap_or(Value::Null);
                    buffer::free_buffer_with(env, out);
                    v
                };
                Ok(val)
            } else if code == POLL_READY_ERR && !out.ptr.is_null() {
                let msg = buffer::buffer_to_string(out);
                buffer::free_buffer_with(env, out);
                Err(msg)
            } else {
                if !out.ptr.is_null() {
                    buffer::free_buffer_with(env, out);
                }
                Err(format!("yacordis: call_rpc_async failed (code {code})"))
            }
        })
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
#[derive(Clone)]
pub struct ListenerHandle {
    env: *const HostVTable,
    id: u64,
}

// SAFETY: `HostVTable` is a static immutable function-pointer table and host
// handles are thread-safe.
unsafe impl Send for ListenerHandle {}
unsafe impl Sync for ListenerHandle {}

impl std::fmt::Debug for ListenerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListenerHandle")
            .field("id", &self.id)
            .finish()
    }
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
#[derive(Clone)]
pub struct EffectHandle {
    env: *const HostVTable,
    id: u64,
}

// SAFETY: `HostVTable` is a static immutable function-pointer table and host
// handles are thread-safe.
unsafe impl Send for EffectHandle {}
unsafe impl Sync for EffectHandle {}

impl std::fmt::Debug for EffectHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EffectHandle")
            .field("id", &self.id)
            .finish()
    }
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

fn build_manifest_bytes(
    name: Option<&str>,
    inject: &Inject,
    provides: &[impl serde::Serialize],
) -> Vec<u8> {
    let required: Vec<&str> = inject.required_names().collect();
    let optional: Vec<&str> = inject.optional_names().collect();
    let doc = json!({
        "name": name,
        "inject": { "required": required, "optional": optional },
        "provides": provides,
        "abi": crate::ABI_VERSION,
    });
    serde_json::to_vec(&doc).unwrap_or_default()
}

/// Serialize a component manifest for the boundary using `env`'s allocator
/// (or the local allocator when `env` is null).
pub(crate) fn build_manifest_with(
    env: *const HostVTable,
    name: Option<&str>,
    inject: &Inject,
    provides: &[String],
) -> RawBuffer {
    buffer::buffer_from_vec_with(env, build_manifest_bytes(name, inject, provides))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use serde_json::{Value, json};

    use super::{Context, LogLevel};
    use crate::abi::{
        ABI_VERSION, AsyncCallback, Callback, HostVTable, RawBuffer, RawFuture, RawSlice,
    };
    use crate::buffer;
    use crate::component::{ComponentResult, Inject};

    thread_local! {
        // Addresses of the buffers allocated through the host vtable not freed yet.
        static HOST_ALLOCS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
        // Addresses of the output buffers not handed back yet.
        static OUTPUTS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
        static LAST_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
        static CHILD_MANIFEST: RefCell<Option<Value>> = const { RefCell::new(None) };
    }

    unsafe extern "C" fn host_alloc(len: usize) -> *mut u8 {
        let ptr = buffer::alloc_buffer(len);
        HOST_ALLOCS.with_borrow_mut(|allocs| allocs.push(ptr as usize));
        ptr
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
        HOST_ALLOCS.with_borrow_mut(|allocs| {
            if let Some(at) = allocs.iter().position(|alloc| *alloc == address) {
                allocs.swap_remove(at);
            }
        });
        buffer::free_buffer(buffer);
    }

    /// An output buffer the host fills an out-pointer with.
    unsafe fn answer(out: *mut RawBuffer, value: &Value) {
        let bytes = serde_json::to_vec(value).unwrap();
        let buffer = RawBuffer {
            // SAFETY: mock host allocator tracks the returned pointer.
            ptr: unsafe { host_alloc(bytes.len()) },
            len: bytes.len(),
        };
        // SAFETY: `ptr` holds `bytes.len()` writable bytes.
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.ptr, bytes.len()) };
        OUTPUTS.with_borrow_mut(|outputs| outputs.push(buffer.ptr as usize));
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { *out = buffer };
    }

    unsafe extern "C" fn take_last_error(out: *mut RawBuffer) -> bool {
        let Some(message) = LAST_ERROR.with_borrow_mut(Option::take) else {
            return false;
        };
        let bytes = message.as_bytes();
        let buffer = RawBuffer {
            // SAFETY: mock host allocator tracks the returned pointer.
            ptr: unsafe { host_alloc(bytes.len()) },
            len: bytes.len(),
        };
        // SAFETY: `ptr` holds `bytes.len()` writable bytes.
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.ptr, bytes.len()) };
        OUTPUTS.with_borrow_mut(|outputs| outputs.push(buffer.ptr as usize));
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { *out = buffer };
        true
    }

    /// Release the state of a callback the component side registered.
    unsafe fn drop_callback(callback: Callback) {
        let Some(drop_fn) = callback.drop_fn else {
            return;
        };
        // SAFETY: `user_data` is the state `drop_fn` was made for, dropped once.
        unsafe { drop_fn(callback.user_data) };
    }

    unsafe extern "C" fn log(_ctx: u64, _level: i32, _target: RawSlice, _message: RawSlice) {}

    unsafe extern "C" fn register(_ctx: u64, _name: RawSlice, callback: Callback) -> u64 {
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

    unsafe extern "C" fn set(_ctx: u64, _name: RawSlice, _value: RawSlice) -> i32 {
        0
    }

    unsafe extern "C" fn intercept(_ctx: u64, _name: RawSlice, _value: RawSlice) -> i32 {
        0
    }

    unsafe extern "C" fn get(_ctx: u64, _name: RawSlice, out: *mut RawBuffer) -> bool {
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { answer(out, &json!({ "answer": 42 })) };
        true
    }

    unsafe extern "C" fn has(_ctx: u64, _name: RawSlice) -> bool {
        true
    }

    unsafe extern "C" fn emit(_ctx: u64, _name: RawSlice, _args: RawSlice) {}

    unsafe extern "C" fn bail(
        _ctx: u64,
        _name: RawSlice,
        _args: RawSlice,
        out: *mut RawBuffer,
    ) -> bool {
        // SAFETY: the component side always passes a valid out-pointer.
        unsafe { answer(out, &json!("reply")) };
        true
    }

    unsafe extern "C" fn component(
        _ctx: u64,
        manifest: RawSlice,
        apply: Callback,
        _config: RawSlice,
    ) -> u64 {
        // SAFETY: the caller keeps the borrowed manifest alive until return.
        let manifest = serde_json::from_slice(unsafe { manifest.as_bytes() }).ok();
        CHILD_MANIFEST.set(manifest);
        // SAFETY: the callback state was created by the constructors.
        unsafe { drop_callback(apply) };
        3
    }

    unsafe extern "C" fn run_blocking(
        _ctx: u64,
        _label: RawSlice,
        work: Callback,
        on_done: Callback,
    ) -> u64 {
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

    unsafe extern "C" fn no_future(_ctx: u64, _a: RawSlice, _b: RawSlice) -> RawFuture {
        RawFuture::EMPTY
    }

    unsafe extern "C" fn no_sleep(_ctx: u64, _ms: u64) -> RawFuture {
        RawFuture::EMPTY
    }

    unsafe extern "C" fn no_on_async(_ctx: u64, _name: RawSlice, cb: AsyncCallback) -> u64 {
        if let Some(drop_fn) = cb.drop_fn {
            unsafe { drop_fn(cb.user_data) };
        }
        1
    }

    unsafe extern "C" fn no_spawn(_ctx: u64, _label: RawSlice, fut: RawFuture) -> u64 {
        if let Some(drop_fn) = fut.drop_fn {
            unsafe { drop_fn(fut.data) };
        }
        1
    }

    unsafe extern "C" fn no_effect_async(
        _ctx: u64,
        _label: RawSlice,
        cb: AsyncCallback,
    ) -> RawFuture {
        if let Some(drop_fn) = cb.drop_fn {
            unsafe { drop_fn(cb.user_data) };
        }
        RawFuture::EMPTY
    }

    unsafe extern "C" fn no_rpc(
        _ctx: u64,
        _service: RawSlice,
        _method: RawSlice,
        _args: RawSlice,
    ) -> RawFuture {
        RawFuture::EMPTY
    }

    /// A stand-in for the host vtable that follows the buffer rule.
    static HOST: HostVTable = HostVTable {
        abi_version: ABI_VERSION,
        alloc_buffer: host_alloc,
        free_buffer: release,
        take_last_error,
        log,
        effect: register,
        on: register,
        once: register,
        dispose_handle: ok,
        set,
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
        serial_async: no_future,
        parallel_async: no_future,
        sleep_async: no_sleep,
        on_async: no_on_async,
        spawn_future: no_spawn,
        effect_async: no_effect_async,
        call_rpc_async: no_rpc,
    };

    #[test]
    fn child_provider_sends_dependencies_and_reservations_in_one_manifest() {
        let ctx = Context::from_raw(&HOST, 7);
        let child = ctx
            .inject_provide(
                Inject::new().req("db").opt("cache"),
                &["greeter", "counter"],
                |_| Ok(()),
            )
            .expect("install a provider");
        assert_eq!(child, 3);
        let doc = CHILD_MANIFEST.take().expect("child manifest");
        assert_eq!(doc["abi"], ABI_VERSION);
        assert_eq!(
            doc["inject"],
            json!({ "required": ["db"], "optional": ["cache"] })
        );
        assert_eq!(doc["provides"], json!(["greeter", "counter"]));
    }

    #[test]
    fn wrappers_leave_inputs_to_the_host_and_free_every_output() {
        let ctx = Context::from_raw(&HOST, 7);
        ctx.on("evt", |_, _| None).expect("register a listener");
        ctx.once("evt", |_, _| None).expect("register a one-shot");
        ctx.effect("label", |_| Ok(Vec::new()))
            .expect("register an effect");
        ctx.provide(&["child"], |_| Ok(()))
            .expect("install a provider");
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
        HOST_ALLOCS.with_borrow(|allocs| {
            assert!(
                allocs.is_empty(),
                "every buffer allocated through HostVTable::alloc_buffer must be freed"
            );
        });
    }

    #[test]
    fn wrappers_propagate_host_last_error_and_free_its_buffer() {
        let ctx = Context::from_raw(&HOST, 7);
        LAST_ERROR.with_borrow_mut(|slot| *slot = Some("detailed host failure".to_owned()));
        let err = ctx
            .run_blocking("work", |_| Ok(json!(null)), |_, _| {})
            .expect_err("mock run_blocking returns 0");
        assert_eq!(err, "detailed host failure");
        OUTPUTS.with_borrow(|outputs| assert!(outputs.is_empty()));
        HOST_ALLOCS.with_borrow(|allocs| assert!(allocs.is_empty()));
    }

    #[test]
    fn async_wrappers_handles_caller_and_work_token_behave_cleanly() {
        use std::future::Future;
        use std::task::{Context as TaskContext, Poll, Waker};

        fn poll_once<F: Future>(fut: F) -> F::Output {
            let mut fut = std::pin::pin!(fut);
            let mut cx = TaskContext::from_waker(Waker::noop());
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(v) => v,
                Poll::Pending => panic!("expected immediate Ready"),
            }
        }
        fn assert_send_sync<T: Send + Sync + Clone + std::fmt::Debug>() {}
        assert_send_sync::<super::ListenerHandle>();
        assert_send_sync::<super::EffectHandle>();

        let ctx = Context::from_raw(&HOST, 7);
        assert!(ctx.caller().is_none());
        let with_caller = Context::for_listener(7, &Context::from_raw(&HOST, 99));
        assert_eq!(with_caller.handle(), 7);
        let caller = with_caller.caller().expect("caller present");
        assert_eq!(caller.get("svc"), Some(json!({ "answer": 42 })));
        assert!(caller.has("svc"));

        assert_eq!(poll_once(ctx.serial_async("evt", &json!({}))), None);
        poll_once(ctx.parallel_async("evt", &json!({})));
        assert!(poll_once(ctx.sleep(10)));
        let lh = ctx
            .on_async("evt", |_, _| async { None })
            .expect("on_async");
        lh.clone().dispose().expect("dispose listener");
        assert!(format!("{lh:?}").contains("ListenerHandle"));
        assert_eq!(ctx.spawn("task", async {}).expect("spawn"), 1);
        assert!(poll_once(ctx.effect_async("eff", |_| async { Ok(Vec::new()) })).is_err());
        assert_eq!(
            poll_once(ctx.call_rpc_async("svc", "m", &json!({}))),
            Ok(Value::Null)
        );

        let token = super::WorkToken { raw: 1, env: &HOST };
        assert!(!token.is_cancelled());
        assert!(token.blob(4).is_none());
        assert_eq!(ctx.last_error("fallback"), "fallback");

        // Error-returning vtable exercises EffectHandle::dispose failure and RPC errors.
        static FAIL_HOST: HostVTable = HostVTable {
            dispose_handle: declined,
            ..HOST
        };
        let fail_ctx = Context::from_raw(&FAIL_HOST, 7);
        let lh_fail = fail_ctx.on("evt", |_, _| None).expect("listener");
        assert!(lh_fail.dispose().is_err());
        let eh_fail = fail_ctx.effect("eff", |_| Ok(Vec::new())).expect("effect");
        assert!(eh_fail.dispose().is_err());
        assert!(format!("{eh_fail:?}").contains("EffectHandle"));

        OUTPUTS.with_borrow(|outputs| assert!(outputs.is_empty()));
        HOST_ALLOCS.with_borrow(|allocs| assert!(allocs.is_empty()));
    }
}
