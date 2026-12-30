//! Per-thread record of the blob references a root component callback
//! minted, so a callback's return settles them: everything it minted is
//! released there unless the return value carries it.
//!
//! The record holds the bytes as well as the handle. A table entry can go
//! away while the callback is still running (a disposal, a re-run effect
//! batch, a release, a sweep), and the component's `Blob` would then point
//! at freed bytes; pinning one `Arc` per minted reference keeps them valid
//! until the root callback returns, which is the end of the borrow the
//! component API allows.

use std::cell::RefCell;
use std::sync::Arc;

use serde_json::Value;
use yacordis_component_api::visit_blobs;

use crate::blobs::{BlobData, Minted, blobs};

thread_local! {
    // How many component callbacks are nested on this thread, and the
    // references the outermost one minted with their pinned bytes.
    static FRAME: RefCell<(usize, Minted)> = const { RefCell::new((0, Vec::new())) };
}

/// Entered by every component callback; the outermost one on a thread owns
/// the record.
pub(crate) struct RootFrame {
    root: bool,
    settled: bool,
    returned: Vec<u64>,
}

impl RootFrame {
    pub(crate) fn enter() -> Self {
        let root = FRAME.with(|slot| {
            let mut frame = slot.borrow_mut();
            frame.0 += 1;
            frame.0 == 1
        });
        Self {
            root,
            settled: false,
            returned: Vec::new(),
        }
    }

    /// Keep every blob reference `value` carries alive for the receiver.
    pub(crate) fn returned(&mut self, value: Option<&Value>) {
        if !self.root {
            return;
        }
        let Some(value) = value else {
            return;
        };
        // Only references recorded as minted can be kept, so an empty
        // record leaves the walk nothing to find.
        if FRAME.with(|slot| slot.borrow().1.is_empty()) {
            return;
        }
        visit_blobs(value, &mut |handle| self.returned.push(handle));
    }

    /// Leave this thread-local frame without settling minted references,
    /// returning them so an async future can keep them pinned across `.await`.
    pub(crate) fn suspend(mut self) -> Minted {
        self.settled = true;
        FRAME.with(|slot| {
            let mut frame = slot.borrow_mut();
            frame.0 -= 1;
            if self.root {
                std::mem::take(&mut frame.1)
            } else {
                Vec::new()
            }
        })
    }
}

impl Drop for RootFrame {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let minted = FRAME.with(|slot| {
            let mut frame = slot.borrow_mut();
            frame.0 -= 1;
            if self.root {
                std::mem::take(&mut frame.1)
            } else {
                Vec::new()
            }
        });
        // Settle the record outside the thread-local borrow: releasing a
        // reference can drop the last `Context` of a dead fiber and run
        // component code.
        if self.root {
            blobs().frame_exit(minted, &self.returned);
        }
    }
}

/// Record a reference minted by the root callback running on this thread,
/// pinning `data` until that callback returns.
pub(crate) fn minted(handle: u64, data: &Arc<BlobData>) {
    FRAME.with(|slot| {
        let mut frame = slot.borrow_mut();
        if frame.0 > 0 {
            frame.1.push((handle, Arc::clone(data)));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobs::{blobs, serial_blob_tests};
    use yacordis::Context;

    #[test]
    fn nested_frame_defers_settlement_and_suspend_transfers_pins() {
        let _serial = serial_blob_tests();
        let ctx = Context::new();
        let outer = RootFrame::enter();
        let (id, _, _) = blobs().allocate(8, &ctx).expect("allocate");
        {
            let _inner = RootFrame::enter();
            assert_eq!(blobs().len(), 1);
        }
        assert_eq!(blobs().len(), 1, "inner frame must not settle outer mints");
        let suspended = outer.suspend();
        assert_eq!(suspended.len(), 1);
        assert_eq!(suspended[0].0, id);
        assert_eq!(blobs().len(), 1, "suspend leaves blob live across await");
        blobs().frame_exit(suspended, &[]);
        assert_eq!(blobs().len(), 0);
    }
}
