//! Blobs: host-owned byte regions that cross the boundary by reference.
//!
//! JSON remains the message format. A blob appears in a message as a
//! reference, `{"$blob": <handle>, "len": <bytes>}`, so bulk data such as
//! pixels, samples or frames is neither encoded as text nor copied through
//! the buffer protocol: the producer writes straight into host memory and
//! every reader maps the same bytes.
//!
//! ```
//! use yacordis_component_api::prelude::*;
//!
//! fn decode(ctx: &Context, width: usize, height: usize) -> Option<Value> {
//!     let mut pixels = ctx.blob(width * height * 4)?;
//!     pixels.as_mut_slice().fill(0);
//!     Some(json!({ "width": width, "height": height, "pixels": pixels }))
//! }
//! ```
//!
//! # Lifetime
//!
//! A [`Blob`] borrows the [`Context`](crate::Context) or
//! [`WorkToken`](crate::WorkToken) it was obtained through, so the value it
//! borrows stays put while the reference is held.
//!
//! The host settles the references a component creates or opens when the
//! outermost component callback on that thread ends; a nested callback
//! settles nothing on its own. The bytes are pinned for the same span,
//! whatever happens to the reference in between, so a [`Blob`] is readable
//! while its borrow is held.
//!
//! A reference carried by a value a callback returns is kept for the
//! receiver: the first reader adopts it, and a returned reference nobody
//! reads is reclaimed when the producing fiber is disposed.
//!
//! What outlives a callback is only what the host holds: its own
//! `HostBlob`, and the returned references not yet adopted. A component that
//! keeps a copy of its [`Context`](crate::Context) and creates a reference
//! from it after the callback ended leaves that convention; the host pins
//! bytes for the callback, not for the copy.
//!
//! # Aliasing
//!
//! References to one blob alias the same bytes, so at most one holder writes.
//! Only the callback that created the blob may write, and only until its
//! reference is first serialized: serialization publishes the reference, and
//! from then on every holder, the creator included, reads only. A blob
//! obtained from [`Context::open`](crate::Context::open) is published from
//! the start.
//!
//! # Work units
//!
//! Inside a work callback the [`WorkToken`](crate::WorkToken) is the
//! context: [`WorkToken::open`](crate::WorkToken::open) reads a blob and
//! [`WorkToken::blob`](crate::WorkToken::blob) allocates the result.

use std::cell::Cell;
use std::marker::PhantomData;

use serde::Serialize;
use serde::ser::SerializeStruct;
use serde_json::Value;

use crate::abi::{BLOB_KEY, HostVTable, RawBuffer};

/// A reference to host-owned bytes; see the [module docs](self) for how long
/// it lives and when it may be written.
///
/// Deliberately neither `Clone` nor `Copy`: [`Blob::release`] consumes the
/// reference it ends.
pub struct Blob<'a> {
    env: *const HostVTable,
    handle: u64,
    ptr: *mut u8,
    len: usize,
    published: Cell<bool>,
    // Binds the reference to the borrow checker's view of the callback.
    caller: PhantomData<&'a ()>,
}

impl<'a> Blob<'a> {
    pub(crate) fn from_raw(
        env: *const HostVTable,
        handle: u64,
        bytes: RawBuffer,
        published: bool,
    ) -> Option<Self> {
        if handle == 0 || bytes.ptr.is_null() {
            return None;
        }
        Some(Self {
            env,
            handle,
            ptr: bytes.ptr,
            len: bytes.len,
            published: Cell::new(published),
            caller: PhantomData,
        })
    }

    /// Length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The bytes, as the producer left them.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the host keeps `len` initialized bytes at `ptr` for as
        // long as this reference lives.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// The bytes of a blob this callback created, for writing.
    ///
    /// # Panics
    ///
    /// Panics once the reference has been serialized: publishing it makes
    /// every holder a reader. A blob from [`Context::open`](crate::Context::open)
    /// is published from the start and can never be written.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        assert!(
            !self.published.get(),
            "yacordis: a blob cannot be written after its reference has been serialized"
        );
        // SAFETY: as `as_slice`; the assert keeps this the only writer of
        // the bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    /// Release this reference before the callback ends. Slices derived from
    /// it must not be used afterwards.
    pub fn release(self) {
        // SAFETY: `env` is a valid host vtable; `self` is consumed, so the
        // handle is released exactly once.
        unsafe { ((*self.env).blob_release)(self.handle) };
    }
}

impl Serialize for Blob<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Publishing first: whatever the serializer does with the fields, the
        // bytes are shared from here on.
        self.published.set(true);
        let mut reference = serializer.serialize_struct("Blob", 2)?;
        reference.serialize_field(BLOB_KEY, &self.handle)?;
        reference.serialize_field("len", &self.len)?;
        reference.end()
    }
}

impl std::fmt::Debug for Blob<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The handle stays out of the output: a creator that may still write
        // cannot assemble a reference by hand, which would publish nothing
        // and let a reader overlap the writer.
        f.debug_struct("Blob")
            .field("len", &self.len)
            .field("published", &self.published.get())
            .finish()
    }
}

/// Call `visit` with the handle of every blob reference in `value`.
pub fn visit_blobs(value: &Value, visit: &mut impl FnMut(u64)) {
    match value {
        Value::Object(fields) => {
            if let Some(handle) = fields.get(BLOB_KEY).and_then(Value::as_u64) {
                visit(handle);
            }
            // The object carrying a reference may carry further ones.
            for field in fields.values() {
                visit_blobs(field, visit);
            }
        }
        Value::Array(items) => {
            for item in items {
                visit_blobs(item, visit);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{BLOB_KEY, Blob, visit_blobs};
    use crate::abi::RawBuffer;

    #[test]
    fn every_reference_in_a_value_is_visited_once() {
        let value = json!({
            "pixels": { "$blob": 3, "len": 1 },
            "nested": [{ "frame": { "$blob": 4, "len": 2 } }, 7],
            "text": "$blob",
            "shaped": { "other": 5 },
        });
        let mut visited = Vec::new();
        visit_blobs(&value, &mut |handle| visited.push(handle));
        visited.sort_unstable();
        assert_eq!(visited, [3, 4]);
        assert_eq!(BLOB_KEY, "$blob");
    }

    #[test]
    fn a_reference_nested_in_a_reference_is_visited_too() {
        let value = json!({
            "pixels": { "$blob": 8, "len": 4, "meta": { "next": { "$blob": 9, "len": 1 } } },
        });
        let mut visited = Vec::new();
        visit_blobs(&value, &mut |handle| visited.push(handle));
        visited.sort_unstable();
        assert_eq!(visited, [8, 9]);
    }

    #[test]
    fn serializing_publishes_so_the_creator_reads_only() {
        let mut bytes = [7u8; 4];
        let raw = RawBuffer {
            ptr: bytes.as_mut_ptr(),
            len: bytes.len(),
        };
        // No host call is made, so the vtable is never dereferenced.
        let mut blob = Blob::from_raw(std::ptr::null(), 1, raw, false).expect("a local reference");
        blob.as_mut_slice().fill(9);
        assert_eq!(
            serde_json::to_value(&blob).unwrap(),
            json!({ "$blob": 1, "len": 4 })
        );
        let written = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            blob.as_mut_slice();
        }));
        assert!(written.is_err(), "a published reference must reject writes");
        assert_eq!(blob.as_slice(), &bytes);
    }

    #[test]
    fn blob_rejects_invalid_raw_handles_and_releases_once() {
        use crate::abi::{ABI_VERSION, AsyncCallback, Callback, HostVTable, RawFuture, RawSlice};
        use std::sync::atomic::{AtomicU64, Ordering};

        static RELEASED: AtomicU64 = AtomicU64::new(0);
        unsafe extern "C" fn blob_release(handle: u64) -> i32 {
            RELEASED.store(handle, Ordering::SeqCst);
            0
        }
        unsafe extern "C" fn dummy_alloc(_: usize) -> *mut u8 {
            std::ptr::null_mut()
        }
        unsafe extern "C" fn dummy_free(_: RawBuffer) {}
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
        static HOST: HostVTable = HostVTable {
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
            blob_release,
            work_blob_open: dummy_open,
            serial_async: dummy_fut,
            parallel_async: dummy_fut,
            sleep_async: dummy_sleep,
            on_async: dummy_on_async,
            spawn_future: dummy_spawn,
            effect_async: dummy_eff_async,
            call_rpc_async: dummy_rpc,
        };

        let mut buf = [0u8; 2];
        assert!(Blob::from_raw(std::ptr::null(), 0, RawBuffer::EMPTY, false).is_none());
        assert!(
            Blob::from_raw(
                std::ptr::null(),
                1,
                RawBuffer {
                    ptr: std::ptr::null_mut(),
                    len: 0,
                },
                false,
            )
            .is_none()
        );
        assert!(
            Blob::from_raw(
                std::ptr::null(),
                0,
                RawBuffer {
                    ptr: buf.as_mut_ptr(),
                    len: 2,
                },
                false,
            )
            .is_none()
        );

        let empty = Blob::from_raw(
            &HOST,
            42,
            RawBuffer {
                ptr: std::ptr::NonNull::<u8>::dangling().as_ptr(),
                len: 0,
            },
            true,
        )
        .expect("zero-len dangling non-null blob");
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(empty.as_slice().is_empty());
        let dbg = format!("{empty:?}");
        assert!(dbg.contains("published: true"));
        assert!(!dbg.contains("42"));
        empty.release();
        assert_eq!(RELEASED.load(Ordering::SeqCst), 42);
    }
}
