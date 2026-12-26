//! The apply callback's heap-allocated state is freed through `drop_fn`.
//!
//! One test per binary on purpose: the allocator counts allocations on the
//! test thread, and a sibling test running in parallel on another thread
//! could not disturb a thread-local counter — but keeping this binary to a
//! single case also keeps the allocator hook obviously scoped.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;
use yacordis_component_api::prelude::*;
use yacordis_component_api::{__apply_callback, RawBuffer, RawCallbacks, buffer_from_vec};

thread_local! {
    /// Bytes currently allocated and not yet freed on this thread.
    static LIVE_BYTES: Cell<isize> = const { Cell::new(0) };
}

struct CountingAllocator;

fn count(delta: isize) {
    let _ = LIVE_BYTES.try_with(|live| live.set(live.get() + delta));
}

// SAFETY: delegates every operation to the system allocator; the counter is
// bookkeeping only and never allocates itself.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: same layout contract as the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: same layout contract as the system allocator.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        // SAFETY: `ptr` came from the system allocator with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size as isize - layout.size() as isize);
        // SAFETY: `ptr` came from the system allocator with `layout`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn live_bytes() -> isize {
    LIVE_BYTES.with(Cell::get)
}

static APPLIES: AtomicUsize = AtomicUsize::new(0);

struct StaticComponent;

impl Component for StaticComponent {
    fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
        APPLIES.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

static COMPONENT: StaticComponent = StaticComponent;

#[test]
fn apply_callback_drop_fn_frees_its_heap_state_once() {
    let before = live_bytes();
    let callback = __apply_callback(&COMPONENT);
    let allocated = live_bytes();
    assert!(
        allocated > before,
        "the apply callback state must be heap-allocated (before={before}, after={allocated})"
    );
    let drop_fn = callback.drop_fn.expect("apply callback advertises drop_fn");

    let invoke = callback.invoke.expect("apply callback has an entry point");
    let mut out_json = RawBuffer::EMPTY;
    let mut out_callbacks = RawCallbacks::EMPTY;
    // SAFETY: the callback record is live and the vtable pointer is unused
    // by this component body; the trampoline frees `args` itself.
    let code = unsafe {
        invoke(
            callback.user_data,
            std::ptr::null(),
            0,
            buffer_from_vec(b"null".to_vec()),
            &mut out_json,
            &mut out_callbacks,
        )
    };
    assert_eq!(code, 0, "the apply trampoline must succeed");
    assert_eq!(APPLIES.load(Ordering::SeqCst), 1);
    assert!(out_json.ptr.is_null(), "no output on success");

    // SAFETY: the host drops the callback record exactly once.
    unsafe { drop_fn(callback.user_data) };
    assert_eq!(
        live_bytes(),
        before,
        "drop_fn must free the boxed state without leaking or double-freeing"
    );
}
