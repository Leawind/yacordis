//! C-ABI types shared by host and components: buffers, callbacks, vtable.
//!
//! This module is compiled into both sides; its layout is frozen by
//! [`ABI_VERSION`].

use std::os::raw::c_void;

/// Version of the ABI implemented by this crate. The host refuses to
/// load components whose exported version differs. v2 added the
/// `run_blocking`/`work_cancelled`/`work_cancel` host functions; v3
/// renamed the exported symbols from `cordis_plugin_*` to
/// `cordis_component_*` (upstream cordis#307 terminology); v4 renamed
/// them to `yacordis_component_*` when the project became yacordis; v5
/// added the blob host functions: `blob_alloc`, `work_blob_alloc`,
/// `blob_open`, `work_blob_open` and `blob_release`; v6 added the service
/// intercept host function (`intercept`); v7 added `alloc_buffer`,
/// `take_last_error`, and the `ctx` argument on `log`; v8 switched
/// synchronous read-only inputs on `HostVTable` and `RawInvoke` to
/// borrowed [`RawSlice`] views; v9 added C-ABI async poll/waker primitives
/// (`RawWakerFfi`, `RawFuture`, `AsyncCallback`) and host async vtable
/// functions (`serial_async`, `parallel_async`, `sleep_async`, `on_async`,
/// `spawn_future`, `effect_async`, `call_rpc_async`). v10 removes the
/// dynamic publication entry. Components declare all service names in
/// their manifests and publish values through [`HostVTable::set`]. v11
/// passes the dispatcher's read-only handle to event listener trampolines.
/// The component retains its registration handle separately.
pub const ABI_VERSION: u32 = 11;

/// The JSON field that references a blob: `{"$blob": <handle>, "len": <bytes>}`.
pub const BLOB_KEY: &str = "$blob";

/// A borrowed read-only byte slice crossing the boundary synchronously.
///
/// The caller keeps ownership of the backing memory for the duration of the
/// call; the callee must not free or retain the pointer past return.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawSlice {
    /// Pointer to `len` readable bytes (may be null only when `len == 0`).
    pub ptr: *const u8,
    /// Length in bytes.
    pub len: usize,
}

impl RawSlice {
    /// An empty borrowed slice.
    pub const EMPTY: RawSlice = RawSlice {
        ptr: std::ptr::null(),
        len: 0,
    };

    /// View a Rust byte slice as a [`RawSlice`].
    #[must_use]
    pub const fn from_bytes(bytes: &[u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    /// Reconstruct a Rust byte slice.
    ///
    /// # Safety
    /// When `len > 0`, `ptr` must remain valid and immutable for `'a`.
    #[must_use]
    pub unsafe fn as_bytes<'a>(self) -> &'a [u8] {
        if self.len == 0 || self.ptr.is_null() {
            return &[];
        }
        // SAFETY: caller guarantees `ptr` points to `len` readable bytes for `'a`.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

/// A heap-allocated byte buffer crossing the boundary.
///
/// Used for outputs and manifests: allocated through `HostVTable::alloc_buffer`
/// (or the component allocator for pre-vtable manifests) and freed once by the
/// caller through `HostVTable::free_buffer` (or `yacordis_component_free_buffer`
/// for pre-vtable manifests). Synchronous read-only inputs use borrowed
/// [`RawSlice`] views instead.
///
/// A `RawBuffer` a blob function fills into its `out` pointer is a view of
/// host bytes: it is released with `blob_release`, never through
/// `free_buffer`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawBuffer {
    /// Pointer to the bytes. A boundary buffer carries at least one byte, so
    /// an empty one still allocates one, and null identifies
    /// [`RawBuffer::EMPTY`], the output placeholder a callee fills in. A
    /// blob view is never null either: an empty blob is an aligned dangling
    /// pointer with no bytes behind it, which must not be read or written.
    pub ptr: *mut u8,
    /// Length in bytes.
    pub len: usize,
}

impl RawBuffer {
    /// An empty buffer to be filled by the callee.
    pub const EMPTY: RawBuffer = RawBuffer {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
}

/// A callee-owned array of [`Callback`] values (e.g. the disposers an
/// effect setup produced). Freed by the producing side's free function
/// after the consumer has copied the values out.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawCallbacks {
    /// Pointer to `len` consecutive `Callback` values.
    pub ptr: *mut Callback,
    /// Number of callbacks.
    pub len: usize,
}

impl RawCallbacks {
    /// An empty array to be filled by the callee.
    pub const EMPTY: RawCallbacks = RawCallbacks {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
}

/// Component code the host can invoke (and drop) later.
///
/// Constructed only through `crate::callback` constructors; the raw
/// struct is `Copy` so arrays of callbacks can cross the boundary.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Callback {
    /// Erased state owned by the component side.
    pub user_data: *mut c_void,
    /// Invocation entry point; `None` marks an inert placeholder.
    pub invoke: Option<RawInvoke>,
    /// Releases `user_data`; called exactly once by the host when the
    /// callback record is removed.
    pub drop_fn: Option<unsafe extern "C" fn(user_data: *mut c_void)>,
}

/// The function the host calls to execute component code.
///
/// Return codes:
///
/// - `0` — success, no output;
/// - `1` — `out_json` holds a JSON result (listener bail value);
/// - `2` — `out_callbacks` holds disposers (effect setup / apply);
/// - `3` — `out_json` holds a UTF-8 error message (failure);
/// - `-1` — the component panicked; message unavailable;
/// - `-2` — one-shot callback invoked again after completion.
///
/// # Safety (contract)
///
/// `user_data` must have been produced by this crate's constructors.
/// `env` must be the host vtable pointer the callback was registered
/// with. `args` is borrowed for the duration of the call and must not be
/// freed or retained by the callee.
///
/// For [`HostVTable::on`] and [`HostVTable::once`], `ctx` is a temporary
/// dispatch handle. Only [`HostVTable::get`] and [`HostVTable::has`] accept
/// it. Work completion callbacks still receive their registration handle.
pub type RawInvoke = unsafe extern "C" fn(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
    out_json: *mut RawBuffer,
    out_callbacks: *mut RawCallbacks,
) -> i32;

/// C-ABI waker mirroring `std::task::RawWaker` + `RawWakerVTable`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawWakerFfi {
    /// Opaque waker state owned by the producing side.
    pub data: *const c_void,
    /// Clone `data` into a new [`RawWakerFfi`].
    pub clone_fn: unsafe extern "C" fn(*const c_void) -> RawWakerFfi,
    /// Wake and consume `data`.
    pub wake_fn: unsafe extern "C" fn(*const c_void),
    /// Wake without consuming `data`.
    pub wake_by_ref_fn: unsafe extern "C" fn(*const c_void),
    /// Drop `data` without waking.
    pub drop_fn: unsafe extern "C" fn(*const c_void),
}

/// Poll return code: future is still pending.
pub const POLL_PENDING: i32 = 0;
/// Poll return code: future resolved successfully (`out_json` optionally filled).
pub const POLL_READY_OK: i32 = 1;
/// Poll return code: future resolved with disposers (`out_callbacks` filled).
pub const POLL_READY_DISPOSERS: i32 = 2;
/// Poll return code: future resolved with a UTF-8 error message in `out_json`.
pub const POLL_READY_ERR: i32 = 3;
/// Poll or teardown panicked. No output ownership transfers on this code.
/// An explicit error from poll takes precedence over a teardown panic.
pub const POLL_PANIC: i32 = -1;

/// A boxed, pinned future crossing the C ABI in either direction.
#[repr(C)]
pub struct RawFuture {
    /// Opaque state owned by the producing side (`null` for an empty/inert future).
    pub data: *mut c_void,
    /// Poll entry point returning one of `POLL_*`.
    pub poll_fn: Option<
        unsafe extern "C" fn(
            data: *mut c_void,
            waker: RawWakerFfi,
            out_json: *mut RawBuffer,
            out_callbacks: *mut RawCallbacks,
        ) -> i32,
    >,
    /// Drops `data`; called at most once when the consumer is done with the future.
    pub drop_fn: Option<unsafe extern "C" fn(data: *mut c_void)>,
}

/// Entry point that constructs a [`RawFuture`] for an asynchronous component
/// callback (`apply_async`, `on_async`, `effect_async`).
/// For [`HostVTable::on_async`], `ctx` is the same read-only dispatch handle
/// as for synchronous listeners. It expires when the future finishes or is dropped.
pub type RawAsyncStart = unsafe extern "C" fn(
    user_data: *mut c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
) -> RawFuture;

/// Asynchronous component callback whose invocation yields a [`RawFuture`].
#[repr(C)]
#[derive(Clone, Copy)]
pub struct AsyncCallback {
    /// Erased state owned by the component side.
    pub user_data: *mut c_void,
    /// Constructs a [`RawFuture`] for one invocation; `None` marks an inert placeholder.
    pub start_fn: Option<RawAsyncStart>,
    /// Releases `user_data`; called exactly once by the host when removed.
    pub drop_fn: Option<unsafe extern "C" fn(user_data: *mut c_void)>,
}

/// Functions the host exposes to components. A single static instance is
/// shared by everything the host loads; its layout is frozen by
/// [`ABI_VERSION`].
#[repr(C)]
pub struct HostVTable {
    /// Must equal [`ABI_VERSION`].
    pub abi_version: u32,
    /// Allocate a boundary buffer from the host's allocator so both sides
    /// share one heap even if a component links a static CRT.
    pub alloc_buffer: unsafe extern "C" fn(len: usize) -> *mut u8,
    /// Free any boundary buffer allocated through the host allocator.
    pub free_buffer: unsafe extern "C" fn(RawBuffer),
    /// Take the diagnostic message recorded by the most recent failing
    /// host call on the current thread; returns `true` when `out` was
    /// filled (caller frees `out` through `free_buffer`).
    pub take_last_error: unsafe extern "C" fn(out: *mut RawBuffer) -> bool,
    /// Forward a component log line into the host's logger.
    pub log: unsafe extern "C" fn(ctx: u64, level: i32, target: RawSlice, message: RawSlice),
    /// Register a revertible effect on the context's fiber; returns the
    /// effect handle id (0 on failure).
    pub effect: unsafe extern "C" fn(ctx: u64, label: RawSlice, setup: Callback) -> u64,
    /// Register a listener; returns the listener handle id (0 on failure).
    pub on: unsafe extern "C" fn(ctx: u64, name: RawSlice, listener: Callback) -> u64,
    /// Register a one-shot listener; returns the handle id (0 on failure).
    pub once: unsafe extern "C" fn(ctx: u64, name: RawSlice, listener: Callback) -> u64,
    /// Remove a listener/effect handle previously returned by `on`/`once`/`effect`.
    pub dispose_handle: unsafe extern "C" fn(handle: u64) -> i32,
    /// Set a JSON service declared and owned by the calling fiber (0 on success).
    pub set: unsafe extern "C" fn(ctx: u64, name: RawSlice, value: RawSlice) -> i32,
    /// Set an intercept override for a JSON service as an effect of the
    /// context's fiber (0 on success).
    pub intercept: unsafe extern "C" fn(ctx: u64, name: RawSlice, value: RawSlice) -> i32,
    /// Read a service as JSON; returns false when absent or not JSON.
    pub get: unsafe extern "C" fn(ctx: u64, name: RawSlice, out: *mut RawBuffer) -> bool,
    /// Whether a service is resolvable from this context.
    pub has: unsafe extern "C" fn(ctx: u64, name: RawSlice) -> bool,
    /// Dispatch an event.
    pub emit: unsafe extern "C" fn(ctx: u64, name: RawSlice, args: RawSlice),
    /// Dispatch with bail semantics; returns true when `out` was filled.
    pub bail:
        unsafe extern "C" fn(ctx: u64, name: RawSlice, args: RawSlice, out: *mut RawBuffer) -> bool,
    /// Install a sub-component (manifest + apply callback + JSON config);
    /// returns the child fiber handle id (0 on failure).
    pub component: unsafe extern "C" fn(
        ctx: u64,
        manifest: RawSlice,
        apply: Callback,
        config: RawSlice,
    ) -> u64,
    /// Dispose a fiber previously returned by `component` (0 = disposed now,
    /// 1 = already disposed, negative = error).
    pub fiber_dispose: unsafe extern "C" fn(handle: u64) -> i32,
    /// Run a work unit on a framework thread. For the `work` callback,
    /// the `ctx` argument carries the cancellation-token handle (poll it
    /// via `work_cancelled`), not a context handle. Returns the work
    /// handle id (0 on failure).
    pub run_blocking:
        unsafe extern "C" fn(ctx: u64, label: RawSlice, work: Callback, on_done: Callback) -> u64,
    /// Whether a work cancellation token (the handle passed to the work
    /// callback as `ctx`) has been cancelled: 1 = cancelled, 0 = not,
    /// negative = unknown token.
    pub work_cancelled: unsafe extern "C" fn(token: u64) -> i32,
    /// Request cancellation of a work unit returned by `run_blocking`
    /// (0 = cancelled, negative = unknown handle).
    pub work_cancel: unsafe extern "C" fn(handle: u64) -> i32,
    /// Allocate a blob of `len` zeroed host bytes for the context's fiber
    /// and fill `out` with its bytes. Returns the blob handle (0 on failure).
    pub blob_alloc: unsafe extern "C" fn(ctx: u64, len: usize, out: *mut RawBuffer) -> u64,
    /// The same for a work unit: `token` is the handle the work callback
    /// received. Returns the blob handle (0 on failure).
    pub work_blob_alloc: unsafe extern "C" fn(token: u64, len: usize, out: *mut RawBuffer) -> u64,
    /// Resolve the blob reference `handle` for the context's fiber and fill
    /// `out` with its bytes. Returns the reference the caller now holds (0
    /// on failure).
    pub blob_open: unsafe extern "C" fn(ctx: u64, handle: u64, out: *mut RawBuffer) -> u64,
    /// Release a blob reference (0 = released, negative = unknown handle).
    pub blob_release: unsafe extern "C" fn(handle: u64) -> i32,
    /// Resolve the blob reference `handle` for a work unit: `token` is the
    /// handle the work callback received. Fills `out` with the bytes and
    /// returns the reference the caller now holds (0 on failure).
    pub work_blob_open: unsafe extern "C" fn(token: u64, handle: u64, out: *mut RawBuffer) -> u64,
    /// Asynchronously dispatch an event sequentially (`serial`), returning a
    /// host-owned [`RawFuture`] that resolves with optional JSON output.
    pub serial_async: unsafe extern "C" fn(ctx: u64, name: RawSlice, args: RawSlice) -> RawFuture,
    /// Asynchronously dispatch an event concurrently (`parallel`), returning a
    /// host-owned [`RawFuture`].
    pub parallel_async: unsafe extern "C" fn(ctx: u64, name: RawSlice, args: RawSlice) -> RawFuture,
    /// Fiber-scoped non-blocking sleep for `duration_ms` milliseconds.
    pub sleep_async: unsafe extern "C" fn(ctx: u64, duration_ms: u64) -> RawFuture,
    /// Register an asynchronous event listener; returns the handle id (0 on failure).
    pub on_async: unsafe extern "C" fn(ctx: u64, name: RawSlice, listener: AsyncCallback) -> u64,
    /// Spawn a component-owned [`RawFuture`] on the host's `WorkExecutor`,
    /// scoped to the context's fiber; returns the work handle id (0 on failure).
    pub spawn_future: unsafe extern "C" fn(ctx: u64, label: RawSlice, future: RawFuture) -> u64,
    /// Register an asynchronous revertible effect; returns a host-owned
    /// [`RawFuture`] resolving with the effect handle id encoded as a JSON u64.
    pub effect_async:
        unsafe extern "C" fn(ctx: u64, label: RawSlice, setup: AsyncCallback) -> RawFuture,
    /// Invoke a method on a host dynamic async RPC service (`Context::call_rpc`).
    pub call_rpc_async: unsafe extern "C" fn(
        ctx: u64,
        service: RawSlice,
        method: RawSlice,
        args: RawSlice,
    ) -> RawFuture,
}

/// Log levels for [`HostVTable::log`].
pub mod log_level {
    /// Verbose diagnostics.
    pub const DEBUG: i32 = 0;
    /// Normal operational messages.
    pub const INFO: i32 = 1;
    /// Something looks wrong.
    pub const WARN: i32 = 2;
    /// An operation failed.
    pub const ERROR: i32 = 3;
}

/// Panic code returned by trampolines when component code panics.
pub const CODE_PANIC: i32 = -1;
/// Code returned when a one-shot callback is invoked a second time.
pub const CODE_REUSED: i32 = -2;

#[cfg(test)]
mod tests {
    use super::RawSlice;

    #[test]
    fn raw_slice_handles_empty_null_and_valid_bytes() {
        assert!(unsafe { RawSlice::EMPTY.as_bytes() }.is_empty());
        let null_with_len = RawSlice {
            ptr: std::ptr::null(),
            len: 5,
        };
        assert!(unsafe { null_with_len.as_bytes() }.is_empty());
        assert!(unsafe { RawSlice::from_bytes(b"").as_bytes() }.is_empty());
        assert_eq!(
            unsafe { RawSlice::from_bytes(b"hello").as_bytes() },
            b"hello"
        );
    }
}
