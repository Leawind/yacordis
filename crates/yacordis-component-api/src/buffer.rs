//! Boundary buffer allocation.
//!
//! Buffers use the process's `malloc`/`free` (both binaries link the one
//! libc instance), so **either side may free a buffer regardless of
//! which side allocated it**. The only rule is: free exactly once.
//! Component closure state, by contrast, is ordinary Rust heap memory and
//! stays owned by the side that created it (hence `Callback::drop_fn`).

use std::os::raw::c_void;

use serde_json::Value;

use crate::abi::{HostVTable, RawBuffer};

unsafe extern "C" {
    fn malloc(size: usize) -> *mut c_void;
    fn free(ptr: *mut c_void);
}

/// Allocate a `len`-byte boundary buffer (never null; 0 allocates 1 byte).
///
/// # Panics
/// Panics if the system allocator returns null.
#[must_use]
pub fn alloc_buffer(len: usize) -> *mut u8 {
    // SAFETY: `malloc` with a non-zero size; null-checked below.
    let ptr = unsafe { malloc(len.max(1)) }.cast::<u8>();
    if ptr.is_null() {
        panic!("yacordis: boundary buffer allocation failed");
    }
    ptr
}

/// Free a boundary buffer (from either side). Null pointers are ignored,
/// so `RawBuffer::EMPTY` is safe to pass.
pub fn free_buffer(buffer: RawBuffer) {
    if buffer.ptr.is_null() {
        return;
    }
    // SAFETY: `ptr` came from `malloc` in this module and is freed once.
    unsafe { free(buffer.ptr.cast::<c_void>()) };
}

/// Copy `data` into a freshly allocated boundary buffer.
#[must_use]
pub fn buffer_from_vec(data: Vec<u8>) -> RawBuffer {
    buffer_from_slice(&data)
}

/// Copy a slice into a freshly allocated boundary buffer.
#[must_use]
pub fn buffer_from_slice(data: &[u8]) -> RawBuffer {
    let ptr = alloc_buffer(data.len());
    // SAFETY: `ptr` is valid for `data.len()` bytes, which `data` initializes.
    unsafe {
        std::ptr::copy_nonoverlapping(data.as_ptr(), ptr, data.len());
    }
    RawBuffer {
        ptr,
        len: data.len(),
    }
}

/// Allocate a boundary buffer using the host allocator when `env` is set,
/// falling back to the local allocator for standalone calls (manifests and
/// unit tests without a host vtable).
#[must_use]
pub(crate) fn alloc_buffer_with(env: *const HostVTable, len: usize) -> *mut u8 {
    if env.is_null() {
        alloc_buffer(len)
    } else {
        // SAFETY: non-null host vtable handed to the callback by the host.
        unsafe { ((*env).alloc_buffer)(len) }
    }
}

/// Free a boundary buffer using the host allocator when `env` is set.
pub(crate) fn free_buffer_with(env: *const HostVTable, buffer: RawBuffer) {
    if buffer.ptr.is_null() {
        return;
    }
    if env.is_null() {
        free_buffer(buffer);
    } else {
        // SAFETY: non-null host vtable handed to the callback by the host.
        unsafe { ((*env).free_buffer)(buffer) };
    }
}

/// Copy `data` into a boundary buffer owned by `env`'s allocator (or the
/// local allocator when `env` is null).
#[must_use]
pub(crate) fn buffer_from_slice_with(env: *const HostVTable, data: &[u8]) -> RawBuffer {
    let ptr = alloc_buffer_with(env, data.len());
    if ptr.is_null() {
        if data.is_empty() {
            return RawBuffer::EMPTY;
        }
        panic!("yacordis: boundary buffer allocation failed");
    }
    if !data.is_empty() {
        // SAFETY: `ptr` is non-null and valid for `data.len()` bytes, which `data` initializes.
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr, data.len());
        }
    }
    RawBuffer {
        ptr,
        len: data.len(),
    }
}

/// Copy `data` into a boundary buffer owned by `env`'s allocator (or the
/// local allocator when `env` is null).
#[must_use]
pub(crate) fn buffer_from_vec_with(env: *const HostVTable, data: Vec<u8>) -> RawBuffer {
    buffer_from_slice_with(env, &data)
}

/// Parse a boundary buffer as JSON without copying it. Does **not** free
/// the buffer; the consumer keeps ownership.
#[must_use]
pub fn buffer_to_json(buffer: RawBuffer) -> Option<Value> {
    if buffer.ptr.is_null() || buffer.len == 0 {
        return None;
    }
    // SAFETY: the producer contract guarantees `len` readable bytes.
    let bytes = unsafe { std::slice::from_raw_parts(buffer.ptr, buffer.len) };
    serde_json::from_slice(bytes).ok()
}

/// Copy a boundary buffer into an owned `Vec`. Does **not** free the
/// buffer; the consumer keeps ownership.
#[must_use]
pub fn buffer_into_vec(buffer: RawBuffer) -> Vec<u8> {
    if buffer.ptr.is_null() || buffer.len == 0 {
        return Vec::new();
    }
    // SAFETY: the producer contract guarantees `len` readable bytes.
    unsafe { std::slice::from_raw_parts(buffer.ptr, buffer.len).to_vec() }
}

/// Read a boundary buffer as UTF-8, replacing invalid sequences.
#[must_use]
pub fn buffer_to_string(buffer: RawBuffer) -> String {
    String::from_utf8_lossy(&buffer_into_vec(buffer)).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boundary_buffers_round_trip_and_handle_empty_inputs() {
        let bytes = vec![0, 0xff, b'a'];
        let buffer = buffer_from_vec(bytes.clone());
        assert!(!buffer.ptr.is_null());
        assert_eq!(buffer.len, 3);
        assert_eq!(buffer_into_vec(buffer), bytes);
        free_buffer(buffer);

        let empty = buffer_from_vec(Vec::new());
        assert!(!empty.ptr.is_null(), "empty buffers still own one byte");
        assert_eq!(empty.len, 0);
        assert!(buffer_into_vec(empty).is_empty());
        free_buffer(empty);

        let invalid = buffer_from_vec(vec![0xff, b'a']);
        assert_eq!(buffer_to_string(invalid), "\u{fffd}a");
        free_buffer(invalid);

        free_buffer(RawBuffer::EMPTY);
        assert!(buffer_to_json(RawBuffer::EMPTY).is_none());
        assert!(
            buffer_to_json(RawBuffer {
                ptr: std::ptr::null_mut(),
                len: 16,
            })
            .is_none()
        );
        assert!(
            buffer_into_vec(RawBuffer {
                ptr: std::ptr::null_mut(),
                len: 16,
            })
            .is_empty()
        );
        let bad_json = buffer_from_slice(b"{not-json");
        assert!(buffer_to_json(bad_json).is_none());
        free_buffer(bad_json);
    }
}
