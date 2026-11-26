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
}
