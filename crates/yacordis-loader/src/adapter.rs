//! Host-side callback wrapper and the FFI→native component adapter.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};

use serde_json::Value;
use yacordis_component_api::{
    AsyncCallback, Callback, POLL_PANIC, POLL_PENDING, POLL_READY_DISPOSERS, POLL_READY_ERR,
    POLL_READY_OK, RawBuffer, RawCallbacks, RawFuture, RawSlice,
};

use crate::frames::RootFrame;
use crate::handles::{HandleTable, HostObject};
use crate::lease::LibraryLease;
use crate::vtable::{HOST_VTABLE, handles};

// The lease of the library whose component code is executing on this
// thread. Callbacks born during an invocation (effect setups, listeners,
// child component applies) are tagged with it, so every component
// callback in the host is gated by its library's unload state.
thread_local! {
    static CURRENT_LEASE: RefCell<Option<Arc<LibraryLease>>> = const { RefCell::new(None) };
}

pub(crate) fn current_lease() -> Option<Arc<LibraryLease>> {
    CURRENT_LEASE.with(|cell| cell.borrow().clone())
}

/// Restores the previous thread-local lease on drop (panics inside
/// component code are caught by the trampolines; this covers the rest).
struct CurrentLeaseGuard(Option<Arc<LibraryLease>>);

impl CurrentLeaseGuard {
    fn set(lease: Option<Arc<LibraryLease>>) -> Self {
        Self(CURRENT_LEASE.with(|cell| cell.replace(lease)))
    }
}

impl Drop for CurrentLeaseGuard {
    fn drop(&mut self) {
        CURRENT_LEASE.with(|cell| *cell.borrow_mut() = self.0.take());
    }
}

/// The library closes its own root callbacks. All guest registrations must
/// release their state first, even if their fiber has since changed owners.
enum CallbackLease {
    Root(Arc<LibraryLease>),
    Captured(Arc<LibraryLease>),
    Untagged,
}

impl CallbackLease {
    fn capture() -> Self {
        let Some(lease) = current_lease() else {
            return Self::Untagged;
        };
        // The enclosing guest call, callback or future still pins the mapping.
        lease.inc_callback();
        Self::Captured(lease)
    }

    fn get(&self) -> Option<&Arc<LibraryLease>> {
        match self {
            Self::Root(lease) | Self::Captured(lease) => Some(lease),
            Self::Untagged => None,
        }
    }
}

impl Drop for CallbackLease {
    fn drop(&mut self) {
        // Fields drop after SendCallback / SendAsyncCallback has finished
        // the guest drop trampoline, including any nested registrations.
        if let Self::Captured(lease) = self {
            lease.dec_callback();
        }
    }
}

/// A [`Callback`] erased from component code, safe to store in host
/// structures that require `Send + Sync`.
///
/// # Safety contract
///
/// The `unsafe impl Send/Sync` is sound because the component API requires
/// every erased closure to be `Send + Sync` before construction
/// (`Callback::listener` etc. enforce it at the type level), and the
/// host only ever touches `user_data` through the component's own
/// trampolines.
///
/// Every callback is tagged with the [`LibraryLease`] of the library its
/// code lives in: invocation goes through the lease's gate (refused once
/// the library is unloaded), and the state drop is skipped instead of
/// running component code in unmapped memory.
///
/// The record sits behind a mutex only so the root apply state can be
/// disarmed atomically before its mapping is unmapped ([`FfiComponent`]
/// retains it after unload for inert installs); invocations copy the
/// three-word record out and release the lock before any component code
/// runs.
pub(crate) struct SendCallback {
    callback: Mutex<Callback>,
    lease: CallbackLease,
}

unsafe impl Send for SendCallback {}
unsafe impl Sync for SendCallback {}

impl SendCallback {
    fn from_raw(callback: Callback, lease: CallbackLease) -> Self {
        Self {
            callback: Mutex::new(callback),
            lease,
        }
    }

    /// Wrap a callback born during a component invocation on this thread;
    /// tagged with the lease that invocation belongs to.
    pub(crate) fn capture(callback: Callback) -> Self {
        Self::from_raw(callback, CallbackLease::capture())
    }

    /// Wrap the root apply callback at load time, where no invocation is
    /// in flight yet.
    pub(crate) fn rooted(callback: Callback, lease: Arc<LibraryLease>) -> Self {
        Self::from_raw(callback, CallbackLease::Root(lease))
    }

    /// Take the callback record out of the slot, leaving an inert
    /// placeholder. The caller owns releasing its state while the
    /// library's code is still mapped.
    pub(crate) fn disarm(&self) -> Callback {
        let mut slot = self.callback.lock().unwrap();
        std::mem::replace(&mut *slot, Callback::NULL)
    }

    /// Invoke the component trampoline. `ctx_handle` identifies the context
    /// the component sees inside the callback; `kind` names the call site
    /// for the unload gate's in-flight accounting.
    pub(crate) fn invoke(&self, kind: &'static str, ctx_handle: u64, args: &Value) -> Invocation {
        let lease = self.lease.get();
        if lease.is_some_and(|lease| lease.is_closed()) {
            return Invocation::Failed("component library is unloaded".into());
        }
        let callback = *self.callback.lock().unwrap();
        if callback.invoke.is_none() {
            let message = if lease.is_some_and(|lease| lease.is_closed()) {
                "component library is unloaded"
            } else {
                "callback has no entry point"
            };
            return Invocation::Failed(message.into());
        }
        let mut frame = RootFrame::enter();
        // Borrowed input slice: caller keeps ownership for the call duration;
        // output buffers are freed here after reading.
        let owned_args = if args.is_null() {
            None
        } else {
            Some(serde_json::to_vec(args).unwrap_or_default())
        };
        let args_slice = match &owned_args {
            Some(bytes) => RawSlice::from_bytes(bytes),
            None => RawSlice::from_bytes(b"null"),
        };
        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        // The thread-local lease covers the whole call, including the
        // return-code handling: callbacks born there (the disposers of an
        // effect setup) must join this lease too.
        let _current = CurrentLeaseGuard::set(lease.cloned());
        let code = match lease {
            None => Self::call(
                &callback,
                ctx_handle,
                args_slice,
                &mut out_json,
                &mut out_callbacks,
            ),
            Some(lease) => {
                let Some(_gate) = lease.enter(kind) else {
                    return Invocation::Failed("component library is unloaded".into());
                };
                // The gate closes when the trampoline returns; everything
                // after (buffer frees, callback copies) runs no component
                // code, only the shared allocator.
                Self::call(
                    &callback,
                    ctx_handle,
                    args_slice,
                    &mut out_json,
                    &mut out_callbacks,
                )
            }
        };
        let invocation = match code {
            0 => Invocation::Ok(None),
            1 => {
                let value = yacordis_component_api::buffer_to_json(out_json);
                free_component_buffer(lease, out_json);
                Invocation::Ok(value)
            }
            2 => {
                let disposers = copy_callbacks(out_callbacks);
                free_component_buffer(lease, callbacks_as_buffer(out_callbacks));
                Invocation::Disposers(disposers)
            }
            3 => {
                let message = yacordis_component_api::buffer_to_string(out_json);
                free_component_buffer(lease, out_json);
                Invocation::Failed(message)
            }
            yacordis_component_api::CODE_PANIC => {
                Invocation::Failed("component code panicked".into())
            }
            other => Invocation::Failed(format!("component callback returned code {other}")),
        };
        if let Invocation::Ok(value) = &invocation {
            frame.returned(value.as_ref());
        }
        invocation
    }

    /// The raw boundary call. Separate so the gate setup reads linearly.
    fn call(
        callback: &Callback,
        ctx_handle: u64,
        args_slice: RawSlice,
        out_json: &mut RawBuffer,
        out_callbacks: &mut RawCallbacks,
    ) -> i32 {
        let invoke = callback.invoke.expect("entry point checked by the caller");
        // SAFETY: user_data/invoke come from a live component callback; the
        // vtable pointer is our own static.
        unsafe {
            (invoke)(
                callback.user_data,
                &HOST_VTABLE,
                ctx_handle,
                args_slice,
                out_json,
                out_callbacks,
            )
        }
    }
}

impl Drop for SendCallback {
    fn drop(&mut self) {
        let callback = self.disarm();
        if callback.drop_fn.is_none() {
            return;
        }
        match self.lease.get() {
            None => release_disarmed_state(callback),
            Some(lease) => {
                // A closed gate skips the drop: the component-side state
                // box leaks (shared-heap bytes) instead of running code in
                // unmapped memory. On every compliant path the gate is
                // still open here.
                if let Some(_gate) = lease.enter("callback drop") {
                    let _current = CurrentLeaseGuard::set(Some(lease.clone()));
                    release_disarmed_state(callback);
                }
            }
        }
    }
}

/// Release the component-side state of a disarmed callback.
///
/// The caller must still have the owning library mapped and must have
/// removed the record from its slot, so this is the single drop of the
/// state. Contexts that release through [`LibraryLease::close`] call this
/// after closing the gate and before unmapping; ordinary callback drops
/// call it inside the gate entry.
pub(crate) fn release_disarmed_state(callback: Callback) {
    let Some(drop_fn) = callback.drop_fn else {
        return;
    };
    // The drop runs component code, so blob references it mints need a
    // frame to be settled in.
    let _frame = RootFrame::enter();
    // SAFETY: user_data is owned by the disarmed callback record and this
    // is its single `drop_fn` call.
    unsafe { drop_fn(callback.user_data) };
}

/// Release the component-side state of a disarmed async callback.
pub(crate) fn release_disarmed_async_state(callback: AsyncCallback) {
    let Some(drop_fn) = callback.drop_fn else {
        return;
    };
    let _frame = RootFrame::enter();
    // SAFETY: `user_data` is owned by the disarmed callback record and this
    // is its single `drop_fn` call.
    unsafe { drop_fn(callback.user_data) };
}

/// A component-owned [`RawFuture`] wrapped for polling on the host's async
/// executor, gated by its owning [`LibraryLease`].
pub(crate) struct SendFuture {
    raw: RawFuture,
    lease: Option<Arc<LibraryLease>>,
    pinned_blobs: crate::blobs::Minted,
    done: bool,
}

// SAFETY: `RawFuture::from_output_future` requires the underlying future to be
// `Send + 'static`, and every poll/drop passes through the owning lease gate.
unsafe impl Send for SendFuture {}

impl SendFuture {
    pub(crate) fn new(raw: RawFuture, lease: Option<Arc<LibraryLease>>) -> Self {
        if let Some(lease) = &lease {
            lease.inc_future();
        }
        Self {
            raw,
            lease,
            pinned_blobs: Vec::new(),
            done: false,
        }
    }

    fn settle_blobs(&mut self, frame: RootFrame, returned: Option<&Value>) {
        let mut returned_ids = Vec::new();
        if let Some(value) = returned {
            yacordis_component_api::visit_blobs(value, &mut |id| returned_ids.push(id));
        }
        let mut all_pinned = std::mem::take(&mut self.pinned_blobs);
        all_pinned.extend(frame.suspend());
        if !all_pinned.is_empty() || !returned_ids.is_empty() {
            crate::blobs::blobs().frame_exit(all_pinned, &returned_ids);
        }
    }
}

impl Future for SendFuture {
    type Output = Invocation;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Invocation::Ok(None));
        }
        let Some(poll_fn) = self.raw.poll_fn else {
            self.done = true;
            return Poll::Ready(Invocation::Ok(None));
        };
        if self.lease.as_ref().is_some_and(|lease| lease.is_closed()) {
            self.done = true;
            let pinned = std::mem::take(&mut self.pinned_blobs);
            if !pinned.is_empty() {
                crate::blobs::blobs().frame_exit(pinned, &[]);
            }
            return Poll::Ready(Invocation::Failed("component library is unloaded".into()));
        }
        let frame = RootFrame::enter();
        let _current = CurrentLeaseGuard::set(self.lease.clone());
        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        let raw_waker = yacordis_component_api::raw_waker_from_std(cx.waker());
        let code = match &self.lease {
            None => unsafe { poll_fn(self.raw.data, raw_waker, &mut out_json, &mut out_callbacks) },
            Some(lease) => {
                let Some(_gate) = lease.enter("async poll") else {
                    // Drop the unused owned waker before returning.
                    unsafe { (raw_waker.drop_fn)(raw_waker.data) };
                    self.done = true;
                    self.settle_blobs(frame, None);
                    return Poll::Ready(Invocation::Failed("component library is unloaded".into()));
                };
                unsafe { poll_fn(self.raw.data, raw_waker, &mut out_json, &mut out_callbacks) }
            }
        };
        match code {
            POLL_PENDING => {
                self.pinned_blobs.extend(frame.suspend());
                Poll::Pending
            }
            POLL_READY_OK => {
                self.done = true;
                let value = if out_json.ptr.is_null() {
                    None
                } else {
                    let v = yacordis_component_api::buffer_to_json(out_json);
                    free_component_buffer(self.lease.as_ref(), out_json);
                    v
                };
                self.settle_blobs(frame, value.as_ref());
                Poll::Ready(Invocation::Ok(value))
            }
            POLL_READY_DISPOSERS => {
                self.done = true;
                let disposers = copy_callbacks(out_callbacks);
                free_component_buffer(self.lease.as_ref(), callbacks_as_buffer(out_callbacks));
                self.settle_blobs(frame, None);
                Poll::Ready(Invocation::Disposers(disposers))
            }
            POLL_READY_ERR => {
                self.done = true;
                let message = yacordis_component_api::buffer_to_string(out_json);
                free_component_buffer(self.lease.as_ref(), out_json);
                self.settle_blobs(frame, None);
                Poll::Ready(Invocation::Failed(message))
            }
            POLL_PANIC => {
                self.done = true;
                self.settle_blobs(frame, None);
                Poll::Ready(Invocation::Failed("component async future panicked".into()))
            }
            other => {
                self.done = true;
                self.settle_blobs(frame, None);
                Poll::Ready(Invocation::Failed(format!(
                    "component async future returned code {other}"
                )))
            }
        }
    }
}

impl Drop for SendFuture {
    fn drop(&mut self) {
        let raw = std::mem::replace(&mut self.raw, RawFuture::EMPTY);
        if let Some(drop_fn) = raw.drop_fn {
            match &self.lease {
                None => {
                    let _frame = RootFrame::enter();
                    unsafe { drop_fn(raw.data) };
                }
                Some(lease) => {
                    if let Some(_gate) = lease.enter("async drop") {
                        let _current = CurrentLeaseGuard::set(self.lease.clone());
                        let _frame = RootFrame::enter();
                        unsafe { drop_fn(raw.data) };
                    }
                }
            }
        }
        let pinned = std::mem::take(&mut self.pinned_blobs);
        if !pinned.is_empty() {
            crate::blobs::blobs().frame_exit(pinned, &[]);
        }
        if let Some(lease) = &self.lease {
            lease.dec_future();
        }
    }
}

/// An [`AsyncCallback`] erased from component code, safe to store in host
/// structures that require `Send + Sync`.
pub(crate) struct SendAsyncCallback {
    callback: Mutex<AsyncCallback>,
    lease: CallbackLease,
}

unsafe impl Send for SendAsyncCallback {}
unsafe impl Sync for SendAsyncCallback {}

impl SendAsyncCallback {
    fn from_raw(callback: AsyncCallback, lease: CallbackLease) -> Self {
        Self {
            callback: Mutex::new(callback),
            lease,
        }
    }

    pub(crate) fn capture(callback: AsyncCallback) -> Self {
        Self::from_raw(callback, CallbackLease::capture())
    }

    pub(crate) fn rooted(callback: AsyncCallback, lease: Arc<LibraryLease>) -> Self {
        Self::from_raw(callback, CallbackLease::Root(lease))
    }

    pub(crate) fn disarm(&self) -> AsyncCallback {
        let mut slot = self.callback.lock().unwrap();
        std::mem::replace(&mut *slot, AsyncCallback::NULL)
    }

    pub(crate) fn start(
        &self,
        kind: &'static str,
        ctx_handle: u64,
        args: &Value,
    ) -> Result<SendFuture, String> {
        let lease = self.lease.get();
        if lease.is_some_and(|lease| lease.is_closed()) {
            return Err("component library is unloaded".into());
        }
        let callback = *self.callback.lock().unwrap();
        let Some(start_fn) = callback.start_fn else {
            let message = if lease.is_some_and(|lease| lease.is_closed()) {
                "component library is unloaded"
            } else {
                "async callback has no entry point"
            };
            return Err(message.into());
        };
        let _frame = RootFrame::enter();
        let owned_args = if args.is_null() {
            None
        } else {
            Some(serde_json::to_vec(args).unwrap_or_default())
        };
        let args_slice = match &owned_args {
            Some(bytes) => RawSlice::from_bytes(bytes),
            None => RawSlice::from_bytes(b"null"),
        };
        let _current = CurrentLeaseGuard::set(lease.cloned());
        let future = match lease {
            None => {
                let raw_future =
                    unsafe { start_fn(callback.user_data, &HOST_VTABLE, ctx_handle, args_slice) };
                SendFuture::new(raw_future, None)
            }
            Some(lease) => {
                let Some(_gate) = lease.enter(kind) else {
                    return Err("component library is unloaded".into());
                };
                let raw_future =
                    unsafe { start_fn(callback.user_data, &HOST_VTABLE, ctx_handle, args_slice) };
                // Increment `active_futures` while `_gate` is still held so
                // `LibraryLease::close` cannot observe zero in-flight and zero
                // active futures in between.
                SendFuture::new(raw_future, Some(Arc::clone(lease)))
            }
        };
        Ok(future)
    }
}

impl Drop for SendAsyncCallback {
    fn drop(&mut self) {
        let callback = self.disarm();
        if callback.drop_fn.is_none() {
            return;
        }
        match self.lease.get() {
            None => release_disarmed_async_state(callback),
            Some(lease) => {
                if let Some(_gate) = lease.enter("async callback drop") {
                    let _current = CurrentLeaseGuard::set(Some(lease.clone()));
                    release_disarmed_async_state(callback);
                }
            }
        }
    }
}

/// What a component trampoline answered with.
pub(crate) enum Invocation {
    Ok(Option<Value>),
    Disposers(Vec<yacordis::Disposer>),
    Failed(String),
}

fn copy_callbacks(raw: RawCallbacks) -> Vec<yacordis::Disposer> {
    if raw.ptr.is_null() || raw.len == 0 {
        return Vec::new();
    }
    // SAFETY: producer contract — `len` consecutive initialized Callbacks.
    let callbacks = unsafe { std::slice::from_raw_parts(raw.ptr, raw.len) };
    callbacks
        .iter()
        .map(|callback| {
            let this = SendCallback::capture(*callback);
            Box::new(move || {
                let _ = this.invoke("disposer", 0, &Value::Null);
            }) as yacordis::Disposer
        })
        .collect()
}

fn free_component_buffer(lease: Option<&Arc<LibraryLease>>, buffer: RawBuffer) {
    if buffer.ptr.is_null() {
        return;
    }
    if let Some(lease) = lease {
        lease.note_buffer_free();
    }
    yacordis_component_api::free_buffer(buffer);
}

fn callbacks_as_buffer(raw: RawCallbacks) -> RawBuffer {
    RawBuffer {
        ptr: raw.ptr.cast::<u8>(),
        len: raw.len * std::mem::size_of::<Callback>(),
    }
}

/// Adapter presenting a dynamically loaded component as a native
/// `Arc<dyn yacordis::Component>`.
///
/// Dropping the last adapter of a library releases the library's lease:
/// with every fiber disposed, the library unmaps (through an explicit
/// unload or the last owner's drop). While any fiber holds an adapter,
/// the lease keeps the library mapped.
pub struct FfiComponent {
    name: Option<String>,
    inject: yacordis::Inject,
    provides: Vec<String>,
    apply: SendCallback,
    apply_async: Option<SendAsyncCallback>,
    /// Fiber id → context handle, so a stashed component-side context
    /// stays valid across reloads of the same fiber.
    ctx_handles: Mutex<HashMap<u64, u64>>,
}

impl FfiComponent {
    fn new(
        name: Option<String>,
        inject: yacordis::Inject,
        provides: Vec<String>,
        apply: SendCallback,
        apply_async: Option<SendAsyncCallback>,
    ) -> Self {
        Self {
            name,
            inject,
            provides,
            apply,
            apply_async,
            ctx_handles: Mutex::new(HashMap::new()),
        }
    }

    /// Create the adapter and register it with its lease as a live
    /// component instance (unload evidence). The lease itself is pinned by
    /// the apply callback — while any adapter is alive, the library stays
    /// mapped.
    pub(crate) fn create(
        name: Option<String>,
        inject: yacordis::Inject,
        provides: Vec<String>,
        apply: SendCallback,
        apply_async: Option<SendAsyncCallback>,
        lease: Arc<LibraryLease>,
    ) -> Arc<Self> {
        let adapter = Arc::new(FfiComponent::new(
            name,
            inject,
            provides,
            apply,
            apply_async,
        ));
        // A concurrent registration prunes entries with no strong refs.
        // Only publish a weak pointer once construction has finished.
        lease.register_adapter(Arc::downgrade(&adapter));
        adapter
    }

    /// Disarm the root apply callback state so unload can release it while
    /// the library is still mapped. The adapter stays usable after unload
    /// as an inert component (`apply` fails with the unloaded error).
    pub(crate) fn disarm_apply(&self) -> Callback {
        self.apply.disarm()
    }

    /// Disarm the optional root async apply callback state before unmap.
    pub(crate) fn disarm_apply_async(&self) -> Option<AsyncCallback> {
        self.apply_async.as_ref().map(SendAsyncCallback::disarm)
    }

    pub(crate) fn context_handle(&self, ctx: &yacordis::Context, handles: &HandleTable) -> u64 {
        let fiber_id = ctx.fiber().id().unwrap_or(0);
        let mut cached = self.ctx_handles.lock().unwrap();
        if let Some(&id) = cached.get(&fiber_id) {
            // Keep the numeric handle stable across reloads while refreshing
            // the underlying execution-scoped `Context` for async rollback.
            if handles.context_alive(id) && handles.refresh_context(id, ctx.clone()) {
                return id;
            }
            cached.remove(&fiber_id);
        }
        cached.retain(|_, existing_id| handles.context_alive(*existing_id));
        let id = handles.insert(HostObject::Context(ctx.clone()));
        cached.insert(fiber_id, id);
        id
    }
}

impl yacordis::Component for FfiComponent {
    fn fiber_owner(&self) -> Option<yacordis::ComponentOwner> {
        // An adapter obtained after unmapping remains inert. Its apply
        // path reports the historical "unloaded" failure without guest code.
        self.apply
            .lease
            .get()
            .filter(|lease| !lease.is_closed())
            .map(|lease| lease.fibers.owner())
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    fn inject(&self) -> yacordis::Inject {
        self.inject.clone()
    }

    fn provides(&self) -> Vec<String> {
        self.provides.clone()
    }

    fn apply(&self, ctx: &yacordis::Context, config: &Value) -> yacordis::ComponentResult {
        let ctx_handle = self.context_handle(ctx, handles());
        // Runs inside the core's effect-collection scope, so every
        // registration the component body makes through the vtable lands in
        // this fiber's effect list automatically.
        match self.apply.invoke("apply", ctx_handle, config) {
            Invocation::Ok(_) => Ok(()),
            Invocation::Disposers(disposers) => {
                // The apply channel does not carry disposers; if a component
                // produces them anyway, revert immediately.
                for disposer in disposers {
                    disposer();
                }
                Ok(())
            }
            Invocation::Failed(message) => Err(yacordis::ComponentError::new(message)),
        }
    }

    fn apply_async(
        &self,
        ctx: yacordis::Context,
        config: Value,
        _parsed: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> yacordis::MaybeAsync<'static, yacordis::ComponentResult> {
        let Some(apply_async) = &self.apply_async else {
            return yacordis::MaybeAsync::Ready(self.apply(&ctx, &config));
        };
        let ctx_handle = self.context_handle(&ctx, handles());
        let future = match apply_async.start("apply_async", ctx_handle, &config) {
            Ok(future) => future,
            Err(message) => {
                return yacordis::MaybeAsync::Ready(Err(yacordis::ComponentError::new(message)));
            }
        };
        yacordis::MaybeAsync::Pending(Box::pin(async move {
            match future.await {
                Invocation::Ok(_) => Ok(()),
                Invocation::Disposers(disposers) => {
                    for disposer in disposers {
                        disposer();
                    }
                    Ok(())
                }
                Invocation::Failed(message) => Err(yacordis::ComponentError::new(message)),
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;
    use yacordis_component_api::Context;

    use super::*;

    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn raw_apply_drop_panic_must_not_commit_a_staged_service() {
        use yacordis_component_api::{HostVTable, RawFutureOutput};

        // Exercise the ABI directly, without the AsyncComponent trampoline.
        struct Apply(u64);
        impl Future for Apply {
            type Output = RawFutureOutput;

            fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Self::Output> {
                let ctx = handles().get_context(self.0).unwrap();
                Poll::Ready(match ctx.set("staged", Arc::new(json!(42))) {
                    Ok(()) => RawFutureOutput::Empty,
                    Err(err) => RawFutureOutput::Error(err.to_string()),
                })
            }
        }
        impl Drop for Apply {
            fn drop(&mut self) {
                panic!("raw apply drop");
            }
        }
        unsafe extern "C" fn start(
            _: *mut std::ffi::c_void,
            env: *const HostVTable,
            handle: u64,
            _: RawSlice,
        ) -> RawFuture {
            RawFuture::from_output_future(env, Apply(handle))
        }

        let _serial = crate::blobs::serial_blob_tests();
        let component = FfiComponent::new(
            None,
            yacordis::Inject::none(),
            vec!["staged".into()],
            SendCallback::capture(Callback::NULL),
            Some(SendAsyncCallback::capture(AsyncCallback {
                start_fn: Some(start),
                ..AsyncCallback::NULL
            })),
        );
        let ctx = yacordis::Context::new();
        let owner = ctx.component(component, Value::Null).unwrap();
        let outcome = owner.settle(std::time::Duration::from_secs(3));
        assert!(!ctx.has("staged"), "a failed apply published its service");
        assert_eq!(outcome.state, yacordis::FiberState::Failed);
        assert!(
            owner
                .error()
                .unwrap()
                .contains("component async future panicked")
        );
        owner.dispose();
        handles().sweep_dead_contexts();
    }

    #[test]
    fn disarmed_callback_state_is_released_exactly_once() {
        let _serial = crate::blobs::serial_blob_tests();
        let drops = Arc::new(AtomicUsize::new(0));
        let guard = DropCounter(Arc::clone(&drops));
        let callback = Callback::apply(move |_: &Context, _: &Value| {
            let _ = &guard;
            Ok(())
        });
        let send = SendCallback::capture(callback);
        let invocation = send.invoke("apply", 0, &json!(null));
        assert!(
            matches!(invocation, Invocation::Ok(None)),
            "the live callback runs"
        );

        let raw = send.disarm();
        assert_eq!(
            drops.load(Ordering::SeqCst),
            0,
            "disarming defers the state release to the caller"
        );
        drop(send);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            0,
            "the disarmed placeholder must not release the state again"
        );
        release_disarmed_state(raw);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            1,
            "the controller releases the disarmed state exactly once"
        );
    }
}
