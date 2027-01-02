//! C-ABI async poll/waker bridge (`RawWakerFfi`, `RawFuture`, `AsyncCallback`,
//! and [`HostFuture`]).
//!
//! Designed to be 100% runtime-agnostic and Miri-clean: every cross-boundary
//! pointer has strict single-owner `Box::into_raw` / `Box::from_raw` lifetime
//! semantics with zero aliasing UB.

use std::future::Future;
use std::marker::PhantomData;
use std::os::raw::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll, RawWaker, RawWakerVTable, Waker};

use serde_json::Value;

use crate::abi::{
    AsyncCallback, HostVTable, POLL_PANIC, POLL_PENDING, POLL_READY_DISPOSERS, POLL_READY_ERR,
    POLL_READY_OK, RawBuffer, RawCallbacks, RawFuture, RawSlice, RawWakerFfi,
};
use crate::buffer;
use crate::callback::Disposable;
use crate::context::Context;

// ---------------------------------------------------------------------
// Bidirectional Waker <-> RawWakerFfi conversion
// ---------------------------------------------------------------------

unsafe extern "C" fn std_waker_clone(data: *const c_void) -> RawWakerFfi {
    // SAFETY: `data` is a live `Box<Waker>` produced by `raw_waker_from_std`.
    let waker = unsafe { &*data.cast::<Waker>() };
    raw_waker_from_std(waker)
}

unsafe extern "C" fn std_waker_wake(data: *const c_void) {
    // SAFETY: `data` is an owned `Box<Waker>` consumed exactly once here.
    let waker = unsafe { Box::from_raw(data.cast_mut().cast::<Waker>()) };
    waker.wake();
}

unsafe extern "C" fn std_waker_wake_by_ref(data: *const c_void) {
    // SAFETY: `data` is a live `Box<Waker>`.
    let waker = unsafe { &*data.cast::<Waker>() };
    waker.wake_by_ref();
}

unsafe extern "C" fn std_waker_drop(data: *const c_void) {
    // SAFETY: `data` is an owned `Box<Waker>` dropped once here.
    unsafe {
        drop(Box::from_raw(data.cast_mut().cast::<Waker>()));
    }
}

/// Convert a Rust [`Waker`] into an owned C-ABI [`RawWakerFfi`].
///
/// The receiver must eventually call either `wake_fn` or `drop_fn` exactly once.
#[must_use]
pub fn raw_waker_from_std(waker: &Waker) -> RawWakerFfi {
    let boxed = Box::new(waker.clone());
    RawWakerFfi {
        data: Box::into_raw(boxed).cast::<c_void>(),
        clone_fn: std_waker_clone,
        wake_fn: std_waker_wake,
        wake_by_ref_fn: std_waker_wake_by_ref,
        drop_fn: std_waker_drop,
    }
}

const FFI_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    ffi_waker_clone,
    ffi_waker_wake,
    ffi_waker_wake_by_ref,
    ffi_waker_drop,
);

unsafe fn ffi_waker_clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` is a live `Box<RawWakerFfi>`.
    let raw = unsafe { &*data.cast::<RawWakerFfi>() };
    let cloned = unsafe { (raw.clone_fn)(raw.data) };
    let boxed = Box::new(cloned);
    RawWaker::new(Box::into_raw(boxed).cast::<()>(), &FFI_WAKER_VTABLE)
}

unsafe fn ffi_waker_wake(data: *const ()) {
    // SAFETY: `data` is an owned `Box<RawWakerFfi>` consumed once here.
    let raw = unsafe { Box::from_raw(data.cast_mut().cast::<RawWakerFfi>()) };
    unsafe { (raw.wake_fn)(raw.data) };
}

unsafe fn ffi_waker_wake_by_ref(data: *const ()) {
    // SAFETY: `data` is a live `Box<RawWakerFfi>`.
    let raw = unsafe { &*data.cast::<RawWakerFfi>() };
    unsafe { (raw.wake_by_ref_fn)(raw.data) };
}

unsafe fn ffi_waker_drop(data: *const ()) {
    // SAFETY: `data` is an owned `Box<RawWakerFfi>` dropped once here.
    let raw = unsafe { Box::from_raw(data.cast_mut().cast::<RawWakerFfi>()) };
    unsafe { (raw.drop_fn)(raw.data) };
}

/// Convert an owned C-ABI [`RawWakerFfi`] into a Rust [`Waker`].
///
/// # Safety
/// `raw` must be a valid owned [`RawWakerFfi`] whose function pointers remain
/// valid for the lifetime of the returned [`Waker`].
#[must_use]
pub unsafe fn std_waker_from_raw(raw: RawWakerFfi) -> Waker {
    let boxed = Box::new(raw);
    let raw_waker = RawWaker::new(Box::into_raw(boxed).cast::<()>(), &FFI_WAKER_VTABLE);
    // SAFETY: `FFI_WAKER_VTABLE` obeys every `RawWakerVTable` contract.
    unsafe { Waker::from_raw(raw_waker) }
}

// ---------------------------------------------------------------------
// RawFuture constructors (erasing Rust futures for the C ABI)
// ---------------------------------------------------------------------

/// Outcome produced when an erased [`RawFuture`] resolves.
pub enum RawFutureOutput {
    /// Resolved with no payload (`POLL_READY_OK`, `out_json` untouched).
    Empty,
    /// Resolved with a JSON value (`POLL_READY_OK`, `out_json` filled).
    Json(Value),
    /// Resolved with disposer callbacks (`POLL_READY_DISPOSERS`).
    Disposers(Vec<Disposable>),
    /// Resolved with a UTF-8 error message (`POLL_READY_ERR`).
    Error(String),
}

// An `async move { map(future.await) }` adapter would drop the user future
// inside poll, losing its output (including any disposers) if Drop panics.
struct MapOutput<F, M> {
    future: F,
    map: M,
}

impl<F: Future, M: Fn(F::Output) -> RawFutureOutput + Copy> Future for MapOutput<F, M> {
    type Output = RawFutureOutput;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let map = self.map;
        // SAFETY: the inner future stays pinned until the adapter drops in place.
        let future = unsafe { self.map_unchecked_mut(|this| &mut this.future) };
        future.poll(cx).map(map)
    }
}

struct ErasedFutureState {
    env: *const HostVTable,
    future: Option<Pin<Box<dyn Future<Output = RawFutureOutput> + Send>>>,
}

// SAFETY: `HostVTable` is a static immutable function-pointer table and the
// boxed future is `Send`.
unsafe impl Send for ErasedFutureState {}

impl ErasedFutureState {
    fn drop_future(&mut self) -> std::thread::Result<()> {
        // Retire the slot before calling user Drop, even if it unwinds.
        let future = self.future.take();
        catch_unwind(AssertUnwindSafe(|| drop(future)))
    }
}

unsafe extern "C" fn poll_erased_future(
    data: *mut c_void,
    waker: RawWakerFfi,
    out_json: *mut RawBuffer,
    out_callbacks: *mut RawCallbacks,
) -> i32 {
    // SAFETY: `waker` is an owned `RawWakerFfi` handed in for this poll call.
    let waker = unsafe { std_waker_from_raw(waker) };
    // SAFETY: `data` is a live `ErasedFutureState` owned by this `RawFuture`.
    let state = unsafe { &mut *data.cast::<ErasedFutureState>() };
    let Some(future) = state.future.as_mut() else {
        return POLL_READY_OK;
    };
    let mut cx = TaskContext::from_waker(&waker);
    let poll = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
    match poll {
        Ok(Poll::Pending) => POLL_PENDING,
        Ok(Poll::Ready(output)) => {
            // Keep an explicit poll error. If Drop invalidates a successful
            // setup, the host cannot accept callbacks alongside POLL_PANIC.
            if state.drop_future().is_err() && !matches!(output, RawFutureOutput::Error(_)) {
                if let RawFutureOutput::Disposers(disposables) = output {
                    for disposable in disposables.into_iter().rev() {
                        disposable.rollback(state.env);
                    }
                }
                return POLL_PANIC;
            }
            match output {
                RawFutureOutput::Empty => POLL_READY_OK,
                RawFutureOutput::Json(value) => {
                    let bytes = serde_json::to_vec(&value).unwrap_or_default();
                    if !out_json.is_null() {
                        // SAFETY: caller passed a valid out-pointer.
                        unsafe {
                            *out_json = buffer::buffer_from_vec_with(state.env, bytes);
                        }
                    }
                    POLL_READY_OK
                }
                RawFutureOutput::Disposers(disposables) => {
                    if !out_callbacks.is_null() && !disposables.is_empty() {
                        let len = disposables.len();
                        let byte_len = len * std::mem::size_of::<crate::abi::Callback>();
                        let ptr = buffer::alloc_buffer_with(state.env, byte_len)
                            .cast::<crate::abi::Callback>();
                        if !ptr.is_null() {
                            let raw_cbs: Vec<crate::abi::Callback> =
                                disposables.into_iter().map(Disposable::into_raw).collect();
                            // SAFETY: `ptr` has capacity for `len` `Callback` values.
                            unsafe {
                                std::ptr::copy_nonoverlapping(raw_cbs.as_ptr(), ptr, len);
                                *out_callbacks = RawCallbacks { ptr, len };
                            }
                        }
                    }
                    POLL_READY_DISPOSERS
                }
                RawFutureOutput::Error(msg) => {
                    if !out_json.is_null() {
                        // SAFETY: caller passed a valid out-pointer.
                        unsafe {
                            *out_json = buffer::buffer_from_slice_with(state.env, msg.as_bytes());
                        }
                    }
                    POLL_READY_ERR
                }
            }
        }
        Err(_) => {
            let _ = state.drop_future();
            POLL_PANIC
        }
    }
}

unsafe extern "C" fn drop_erased_future(data: *mut c_void) {
    // SAFETY: `data` was created by `RawFuture::from_output_future` and is
    // dropped at most once.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
        drop(Box::from_raw(data.cast::<ErasedFutureState>()));
    }));
}

impl RawFuture {
    /// An inert placeholder future (`null` data and no function pointers).
    pub const EMPTY: RawFuture = RawFuture {
        data: std::ptr::null_mut(),
        poll_fn: None,
        drop_fn: None,
    };

    /// Erase a `Future<Output = RawFutureOutput>` into a C-ABI [`RawFuture`].
    #[must_use]
    pub fn from_output_future<F>(env: *const HostVTable, future: F) -> RawFuture
    where
        F: Future<Output = RawFutureOutput> + Send + 'static,
    {
        let state = Box::new(ErasedFutureState {
            env,
            future: Some(Box::pin(future)),
        });
        RawFuture {
            data: Box::into_raw(state).cast::<c_void>(),
            poll_fn: Some(poll_erased_future),
            drop_fn: Some(drop_erased_future),
        }
    }

    pub(crate) fn from_mapped_future<F, M>(env: *const HostVTable, future: F, map: M) -> Self
    where
        F: Future + Send + 'static,
        M: Fn(F::Output) -> RawFutureOutput + Copy + Send + 'static,
    {
        Self::from_output_future(env, MapOutput { future, map })
    }

    /// Construct a [`RawFuture`] that immediately resolves with an error message.
    #[must_use]
    pub fn ready_err(env: *const HostVTable, message: impl Into<String>) -> RawFuture {
        let message = message.into();
        Self::from_output_future(env, async move { RawFutureOutput::Error(message) })
    }
}

// ---------------------------------------------------------------------
// AsyncCallback constructors
// ---------------------------------------------------------------------

impl AsyncCallback {
    /// Inert placeholder callback.
    pub const NULL: AsyncCallback = AsyncCallback {
        user_data: std::ptr::null_mut(),
        start_fn: None,
        drop_fn: None,
    };

    /// Erase an asynchronous event listener into an [`AsyncCallback`].
    pub fn listener<F, Fut>(f: F) -> AsyncCallback
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Value>> + Send + 'static,
    {
        unsafe extern "C" fn start<F, Fut>(
            user_data: *mut c_void,
            env: *const HostVTable,
            ctx: u64,
            args: RawSlice,
        ) -> RawFuture
        where
            F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = Option<Value>> + Send + 'static,
        {
            // SAFETY: `user_data` is a live `Box<F>`.
            let f = unsafe { &*user_data.cast::<F>() };
            let bytes = unsafe { args.as_bytes() };
            let payload = if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(bytes).unwrap_or(Value::Null)
            };
            let context = Context::from_raw(env, ctx);
            match catch_unwind(AssertUnwindSafe(|| f(context, payload))) {
                Ok(fut) => RawFuture::from_mapped_future(env, fut, |value| {
                    value.map_or(RawFutureOutput::Empty, RawFutureOutput::Json)
                }),
                Err(_) => RawFuture::ready_err(env, "async listener panicked"),
            }
        }
        unsafe extern "C" fn drop_cb<F>(user_data: *mut c_void) {
            // SAFETY: `user_data` was boxed by `AsyncCallback::listener`.
            let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
                drop(Box::from_raw(user_data.cast::<F>()));
            }));
        }
        AsyncCallback {
            user_data: Box::into_raw(Box::new(f)).cast::<c_void>(),
            start_fn: Some(start::<F, Fut>),
            drop_fn: Some(drop_cb::<F>),
        }
    }

    /// Erase an asynchronous effect setup closure into an [`AsyncCallback`].
    pub fn effect_setup<F, Fut>(f: F) -> AsyncCallback
    where
        F: FnOnce(Context) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>>
            + Send
            + 'static,
    {
        struct OneShot<F>(std::sync::Mutex<Option<F>>);
        unsafe extern "C" fn start<F, Fut>(
            user_data: *mut c_void,
            env: *const HostVTable,
            ctx: u64,
            _args: RawSlice,
        ) -> RawFuture
        where
            F: FnOnce(Context) -> Fut + Send + 'static,
            Fut: Future<Output = Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>>
                + Send
                + 'static,
        {
            // SAFETY: `user_data` is a live `OneShot<F>`.
            let state = unsafe { &*user_data.cast::<OneShot<F>>() };
            let Some(f) = state
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            else {
                return RawFuture::ready_err(env, "async effect setup already invoked");
            };
            let context = Context::from_raw(env, ctx);
            match catch_unwind(AssertUnwindSafe(|| f(context))) {
                Ok(fut) => RawFuture::from_mapped_future(env, fut, |result| match result {
                    Ok(disposables) => RawFutureOutput::Disposers(disposables),
                    Err(err) => RawFutureOutput::Error(err.to_string()),
                }),
                Err(_) => RawFuture::ready_err(env, "async effect setup panicked"),
            }
        }
        unsafe extern "C" fn drop_cb<F>(user_data: *mut c_void) {
            // SAFETY: `user_data` was boxed by `AsyncCallback::effect_setup`.
            let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
                drop(Box::from_raw(user_data.cast::<OneShot<F>>()));
            }));
        }
        AsyncCallback {
            user_data: Box::into_raw(Box::new(OneShot(std::sync::Mutex::new(Some(f)))))
                .cast::<c_void>(),
            start_fn: Some(start::<F, Fut>),
            drop_fn: Some(drop_cb::<F>),
        }
    }
}

// ---------------------------------------------------------------------
// Component-side HostFuture<T> wrapper around a host-returned RawFuture
// ---------------------------------------------------------------------

/// Component-side future driving a host-owned [`RawFuture`] across the C ABI.
///
/// Dropping the future before completion cancels the host operation by calling
/// `RawFuture::drop_fn`.
pub struct HostFuture<T> {
    env: *const HostVTable,
    raw: RawFuture,
    decode: fn(*const HostVTable, i32, RawBuffer) -> T,
    done: bool,
    _marker: PhantomData<T>,
}

// SAFETY: `HostVTable` is a static immutable table and host `RawFuture`s are `Send`.
unsafe impl<T> Send for HostFuture<T> {}
impl<T> Unpin for HostFuture<T> {}

impl<T> HostFuture<T> {
    pub(crate) fn new(
        env: *const HostVTable,
        raw: RawFuture,
        decode: fn(*const HostVTable, i32, RawBuffer) -> T,
    ) -> Self {
        Self {
            env,
            raw,
            decode,
            done: false,
            _marker: PhantomData,
        }
    }
}

impl<T> Future for HostFuture<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<T> {
        let this = self.as_mut().get_mut();
        if this.done {
            panic!("HostFuture polled after completion");
        }
        let Some(poll_fn) = this.raw.poll_fn else {
            this.done = true;
            return Poll::Ready((this.decode)(this.env, POLL_READY_OK, RawBuffer::EMPTY));
        };
        let raw_waker = raw_waker_from_std(cx.waker());
        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        // SAFETY: `this.raw.data` is live until `drop_fn` runs on Drop.
        let code = unsafe { poll_fn(this.raw.data, raw_waker, &mut out_json, &mut out_callbacks) };
        if code == POLL_PENDING {
            Poll::Pending
        } else {
            this.done = true;
            Poll::Ready((this.decode)(this.env, code, out_json))
        }
    }
}

impl<T> Drop for HostFuture<T> {
    fn drop(&mut self) {
        if let Some(drop_fn) = self.raw.drop_fn.take() {
            // SAFETY: `self.raw.data` is owned by `HostFuture` and dropped once.
            unsafe { drop_fn(self.raw.data) };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Wake;

    use super::*;

    struct TestWake(AtomicUsize);
    impl Wake for TestWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn raw_waker_ffi_round_trip_is_miri_clean() {
        let counter = Arc::new(TestWake(AtomicUsize::new(0)));
        let std_waker = Waker::from(Arc::clone(&counter));
        let ffi = raw_waker_from_std(&std_waker);
        let bridged = unsafe { std_waker_from_raw(ffi) };
        let cloned = bridged.clone();
        cloned.wake_by_ref();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        cloned.wake();
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
        drop(bridged);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn raw_future_pending_wake_ready_and_early_drop() {
        struct PendingOnce {
            ready: Arc<AtomicBool>,
            waker_slot: Arc<Mutex<Option<Waker>>>,
            dropped: Arc<AtomicBool>,
        }
        impl Future for PendingOnce {
            type Output = RawFutureOutput;
            fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<RawFutureOutput> {
                if self.ready.load(Ordering::SeqCst) {
                    Poll::Ready(RawFutureOutput::Json(serde_json::json!({ "ok": 42 })))
                } else {
                    *self.waker_slot.lock().unwrap() = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        }
        impl Drop for PendingOnce {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let ready = Arc::new(AtomicBool::new(false));
        let waker_slot = Arc::new(Mutex::new(None));
        let dropped = Arc::new(AtomicBool::new(false));
        let raw = RawFuture::from_output_future(
            std::ptr::null(),
            PendingOnce {
                ready: Arc::clone(&ready),
                waker_slot: Arc::clone(&waker_slot),
                dropped: Arc::clone(&dropped),
            },
        );
        let mut host_fut = HostFuture::new(std::ptr::null(), raw, |env, code, buf| {
            assert_eq!(code, POLL_READY_OK);
            let val = buffer::buffer_to_json(buf);
            buffer::free_buffer_with(env, buf);
            val
        });

        let wake_count = Arc::new(TestWake(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&wake_count));
        let mut cx = TaskContext::from_waker(&waker);
        assert!(matches!(
            Pin::new(&mut host_fut).poll(&mut cx),
            Poll::Pending
        ));

        ready.store(true, Ordering::SeqCst);
        waker_slot.lock().unwrap().take().unwrap().wake();
        assert_eq!(wake_count.0.load(Ordering::SeqCst), 1);

        match Pin::new(&mut host_fut).poll(&mut cx) {
            Poll::Ready(val) => assert_eq!(val, Some(serde_json::json!({ "ok": 42 }))),
            Poll::Pending => panic!("expected Ready"),
        }
        drop(host_fut);
        assert!(dropped.load(Ordering::SeqCst));

        // Early drop (cancellation) drops the inner future without panicking.
        let dropped2 = Arc::new(AtomicBool::new(false));
        let raw2 = RawFuture::from_output_future(
            std::ptr::null(),
            PendingOnce {
                ready: Arc::new(AtomicBool::new(false)),
                waker_slot: Arc::new(Mutex::new(None)),
                dropped: Arc::clone(&dropped2),
            },
        );
        let host_fut2 = HostFuture::new(std::ptr::null(), raw2, |_, _, _| ());
        drop(host_fut2);
        assert!(dropped2.load(Ordering::SeqCst));
    }

    #[test]
    fn raw_future_isolates_panics() {
        let raw = RawFuture::from_output_future(std::ptr::null(), async {
            panic!("boom in async component");
        });
        let mut host_fut = HostFuture::new(std::ptr::null(), raw, |_, code, _| code);
        let waker = Waker::from(Arc::new(TestWake(AtomicUsize::new(0))));
        let mut cx = TaskContext::from_waker(&waker);
        match Pin::new(&mut host_fut).poll(&mut cx) {
            Poll::Ready(code) => assert_eq!(code, POLL_PANIC),
            Poll::Pending => panic!("expected POLL_PANIC"),
        }
    }

    fn poll_raw(raw: &RawFuture) -> (i32, RawBuffer, RawCallbacks) {
        let mut out = RawBuffer::EMPTY;
        let mut cbs = RawCallbacks::EMPTY;
        let code = unsafe {
            (raw.poll_fn.unwrap())(
                raw.data,
                raw_waker_from_std(Waker::noop()),
                &mut out,
                &mut cbs,
            )
        };
        (code, out, cbs)
    }

    fn drop_raw(raw: RawFuture) {
        if let Some(d) = raw.drop_fn {
            unsafe { d(raw.data) };
        }
    }

    #[test]
    fn raw_future_drop_panic_preserves_poll_errors_and_rolls_back_unpublished_outputs() {
        struct PanicOnDrop(Option<RawFutureOutput>, Arc<AtomicUsize>);
        impl Future for PanicOnDrop {
            type Output = RawFutureOutput;

            fn poll(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Self::Output> {
                Poll::Ready(self.0.take().expect("poll failed"))
            }
        }
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::SeqCst);
                panic!("drop failed");
            }
        }

        let (record, steps) = std::sync::mpsc::channel();
        let last = record.clone();
        let cleanup = vec![
            Disposable::new(move || record.send(1).unwrap()),
            Disposable::new(move || {
                last.send(2).unwrap();
                panic!("cleanup failed");
            }),
        ];
        for (output, expected) in [
            (None, POLL_PANIC),
            (
                Some(RawFutureOutput::Error("original".into())),
                POLL_READY_ERR,
            ),
            (Some(RawFutureOutput::Json(Value::Bool(true))), POLL_PANIC),
            (Some(RawFutureOutput::Disposers(cleanup)), POLL_PANIC),
        ] {
            let drops = Arc::new(AtomicUsize::new(0));
            let raw = RawFuture::from_output_future(
                std::ptr::null(),
                PanicOnDrop(output, Arc::clone(&drops)),
            );
            let (code, out, callbacks) = poll_raw(&raw);
            assert_eq!(code, expected);
            assert!(callbacks.ptr.is_null() && callbacks.len == 0);
            if code == POLL_READY_ERR {
                assert_eq!(buffer::buffer_to_string(out), "original");
                buffer::free_buffer(out);
            } else {
                assert!(out.ptr.is_null() && out.len == 0);
            }
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            assert_eq!(poll_raw(&raw).0, POLL_READY_OK);
            drop_raw(raw);
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }
        assert_eq!(steps.try_iter().collect::<Vec<_>>(), [2, 1]);
    }

    #[test]
    fn raw_future_variants_repoll_and_null_out_pointers() {
        // Empty + re-poll after ready
        let empty =
            RawFuture::from_output_future(std::ptr::null(), async { RawFutureOutput::Empty });
        assert_eq!(poll_raw(&empty).0, POLL_READY_OK);
        assert_eq!(poll_raw(&empty).0, POLL_READY_OK);
        drop_raw(empty);

        // Disposers (0 and 2)
        let disp0 = RawFuture::from_output_future(std::ptr::null(), async {
            RawFutureOutput::Disposers(Vec::new())
        });
        let (code, _, cbs) = poll_raw(&disp0);
        assert_eq!(code, POLL_READY_DISPOSERS);
        assert!(cbs.ptr.is_null());
        drop_raw(disp0);

        let hits = Arc::new(AtomicUsize::new(0));
        let disp2 = RawFuture::from_output_future(std::ptr::null(), {
            let hits = Arc::clone(&hits);
            async move {
                let h1 = Arc::clone(&hits);
                let h2 = Arc::clone(&hits);
                RawFutureOutput::Disposers(vec![
                    Disposable::new(move || {
                        h1.fetch_add(1, Ordering::SeqCst);
                    }),
                    Disposable::new(move || {
                        h2.fetch_add(2, Ordering::SeqCst);
                    }),
                ])
            }
        });
        let (code, _, cbs) = poll_raw(&disp2);
        assert_eq!(code, POLL_READY_DISPOSERS);
        assert_eq!(cbs.len, 2);
        for cb in unsafe { std::slice::from_raw_parts(cbs.ptr, cbs.len) } {
            let mut out = RawBuffer::EMPTY;
            let mut inner = RawCallbacks::EMPTY;
            assert_eq!(
                unsafe {
                    (cb.invoke.unwrap())(
                        cb.user_data,
                        std::ptr::null(),
                        0,
                        RawSlice::EMPTY,
                        &mut out,
                        &mut inner,
                    )
                },
                0
            );
            unsafe { (cb.drop_fn.unwrap())(cb.user_data) };
        }
        buffer::free_buffer(RawBuffer {
            ptr: cbs.ptr.cast::<u8>(),
            len: cbs.len * std::mem::size_of::<crate::abi::Callback>(),
        });
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        drop_raw(disp2);

        // ready_err + null out pointers
        let err = RawFuture::ready_err(std::ptr::null(), "boom");
        let code = unsafe {
            (err.poll_fn.unwrap())(
                err.data,
                raw_waker_from_std(Waker::noop()),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(code, POLL_READY_ERR);
        drop_raw(err);

        // RawFuture::EMPTY in HostFuture resolves immediately.
        let mut empty_host = HostFuture::new(std::ptr::null(), RawFuture::EMPTY, |_, code, _| code);
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut empty_host).poll(&mut cx),
            Poll::Ready(POLL_READY_OK)
        ));
    }

    #[test]
    fn async_callbacks_cover_success_error_reuse_and_panics() {
        let poll_and_drop = |raw: RawFuture| {
            let result = poll_raw(&raw);
            drop_raw(raw);
            result
        };

        let l =
            AsyncCallback::listener(|_, v| async move { if v.is_null() { None } else { Some(v) } });
        let start = l.start_fn.unwrap();
        let (code, _, _) =
            poll_and_drop(unsafe { start(l.user_data, std::ptr::null(), 0, RawSlice::EMPTY) });
        assert_eq!(code, POLL_READY_OK);
        let (code, out, _) = poll_and_drop(unsafe {
            start(l.user_data, std::ptr::null(), 0, RawSlice::from_bytes(b"7"))
        });
        assert_eq!(code, POLL_READY_OK);
        assert_eq!(buffer::buffer_to_json(out), Some(serde_json::json!(7)));
        buffer::free_buffer(out);
        unsafe { (l.drop_fn.unwrap())(l.user_data) };

        let l_panic = AsyncCallback::listener(|_, _| -> std::future::Ready<Option<Value>> {
            panic!("start boom")
        });
        let (code, out, _) = poll_and_drop(unsafe {
            (l_panic.start_fn.unwrap())(l_panic.user_data, std::ptr::null(), 0, RawSlice::EMPTY)
        });
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(buffer::buffer_to_string(out), "async listener panicked");
        buffer::free_buffer(out);
        unsafe { (l_panic.drop_fn.unwrap())(l_panic.user_data) };

        let eff = AsyncCallback::effect_setup(|_| async { Ok(vec![Disposable::new(|| {})]) });
        let (code, _, cbs) = poll_and_drop(unsafe {
            (eff.start_fn.unwrap())(eff.user_data, std::ptr::null(), 0, RawSlice::EMPTY)
        });
        assert_eq!(code, POLL_READY_DISPOSERS);
        assert_eq!(cbs.len, 1);
        let cb = unsafe { &*cbs.ptr };
        unsafe { (cb.drop_fn.unwrap())(cb.user_data) };
        buffer::free_buffer(RawBuffer {
            ptr: cbs.ptr.cast::<u8>(),
            len: std::mem::size_of::<crate::abi::Callback>(),
        });
        // Re-invoke returns error
        let (code, out, _) = poll_and_drop(unsafe {
            (eff.start_fn.unwrap())(eff.user_data, std::ptr::null(), 0, RawSlice::EMPTY)
        });
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(
            buffer::buffer_to_string(out),
            "async effect setup already invoked"
        );
        buffer::free_buffer(out);
        unsafe { (eff.drop_fn.unwrap())(eff.user_data) };

        let eff_err = AsyncCallback::effect_setup(|_| async { Err("nope".into()) });
        let (code, out, _) = poll_and_drop(unsafe {
            (eff_err.start_fn.unwrap())(eff_err.user_data, std::ptr::null(), 0, RawSlice::EMPTY)
        });
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(buffer::buffer_to_string(out), "nope");
        buffer::free_buffer(out);
        unsafe { (eff_err.drop_fn.unwrap())(eff_err.user_data) };

        let eff_panic = AsyncCallback::effect_setup(
            |_| -> std::future::Ready<
                Result<Vec<Disposable>, Box<dyn std::error::Error + Send + Sync>>,
            > { panic!("eff start boom") },
        );
        let (code, out, _) = poll_and_drop(unsafe {
            (eff_panic.start_fn.unwrap())(eff_panic.user_data, std::ptr::null(), 0, RawSlice::EMPTY)
        });
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(buffer::buffer_to_string(out), "async effect setup panicked");
        buffer::free_buffer(out);
        unsafe { (eff_panic.drop_fn.unwrap())(eff_panic.user_data) };
    }

    #[test]
    fn raw_waker_ffi_multi_clone_out_of_order_drop() {
        let counter = Arc::new(TestWake(AtomicUsize::new(0)));
        let w0 =
            unsafe { std_waker_from_raw(raw_waker_from_std(&Waker::from(Arc::clone(&counter)))) };
        let w1 = w0.clone();
        let w2 = w1.clone();
        let w3 = w0.clone();
        drop(w1);
        w3.wake_by_ref();
        drop(w0);
        w2.wake();
        drop(w3);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
    }
}
