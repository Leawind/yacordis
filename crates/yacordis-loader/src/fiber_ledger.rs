//! Shared by the dynamic-library and process adapters. One lease can have
//! fibers in many runtimes, while two leases in one runtime are independent.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use yacordis::{FiberHandle, FiberState};

use crate::UnloadError;

#[derive(Default)]
struct Entries {
    fibers: BTreeMap<u64, (FiberHandle, String)>,
    sweep_at: usize,
}

impl Entries {
    fn sweep(&mut self) {
        self.fibers
            .retain(|_, (handle, _)| handle.state() != FiberState::Disposed);
        self.sweep_at = self.fibers.len().saturating_mul(2).max(64);
    }
}

/// Internal lifecycle ledger shared with yacordis-ipc.
#[derive(Default)]
pub struct FiberLedger(Mutex<Entries>);

impl FiberLedger {
    /// Remember an install, amortizing removal of old weak handles.
    pub fn register(&self, handle: FiberHandle, name: Option<String>) {
        let mut entries = self.0.lock().unwrap();
        if entries.fibers.len() >= entries.sweep_at {
            entries.sweep();
        }
        entries.fibers.insert(
            handle.id().unwrap(),
            (handle, name.unwrap_or_else(|| "unnamed".to_owned())),
        );
    }

    /// Transfer ownership after replacement. Never hold two ledger locks at
    /// once, or acquire a fiber lock under a ledger lock.
    pub fn adopt_from(&self, source: &Self, handles: &[FiberHandle]) {
        let mut moved: Vec<_> = handles
            .iter()
            .map(|h| {
                (
                    h.id().unwrap(),
                    (h.clone(), h.name().unwrap_or_else(|| "unnamed".into())),
                )
            })
            .collect();
        {
            let mut entries = source.0.lock().unwrap();
            for (id, entry) in &mut moved {
                if let Some(old) = entries.fibers.remove(id) {
                    *entry = old;
                }
            }
        }
        let mut entries = self.0.lock().unwrap();
        entries.fibers.extend(moved);
        entries.sweep();
    }

    /// Snapshot without holding the ledger while waiting or running cleanup.
    pub fn snapshot(&self) -> Vec<FiberHandle> {
        let mut entries = self.0.lock().unwrap();
        entries.sweep();
        entries
            .fibers
            .values()
            .map(|(handle, _)| handle.clone())
            .collect()
    }

    /// Wait for transitions on this lease only, bounded across the entire
    /// snapshot. The final check under the entry gate remains authoritative.
    pub fn settle(&self) {
        if yacordis::executing_lifecycle_op() {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        for handle in self.snapshot() {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            handle.settle(remaining);
        }
    }

    /// Async equivalent of the lease-local settle barrier.
    pub async fn settle_async(&self) {
        if yacordis::executing_lifecycle_op() {
            return;
        }
        for handle in self.snapshot() {
            handle.settled().await;
        }
    }

    /// Recheck under the entry gate to catch registrations racing a wait.
    pub fn check_empty(&self) -> Result<(), UnloadError> {
        let mut entries = self.0.lock().unwrap();
        entries.sweep();
        if entries.fibers.is_empty() {
            return Ok(());
        }
        let fibers = entries
            .fibers
            .iter()
            .map(|(id, (handle, name))| format!("{name}#{id} ({})", handle.state().as_str()))
            .collect();
        Err(UnloadError::FibersAlive { fibers })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use yacordis::Context;

    #[test]
    fn ledger_tracks_adopts_and_sweeps_disposed_fibers() {
        let root = Context::new();
        let f1 = root.provide(&["a"], |_| Ok(())).unwrap();
        let f2 = root.provide(&["b"], |_| Ok(())).unwrap();

        let src = FiberLedger::default();
        let dst = FiberLedger::default();
        src.register(f1.clone(), Some("first".into()));
        src.register(f2.clone(), None);
        assert_eq!(src.snapshot().len(), 2);
        assert!(matches!(
            src.check_empty(),
            Err(UnloadError::FibersAlive { fibers }) if fibers.len() == 2
        ));

        dst.adopt_from(&src, std::slice::from_ref(&f1));
        assert_eq!(src.snapshot().len(), 1);
        assert_eq!(dst.snapshot().len(), 1);
        assert!(matches!(
            dst.check_empty(),
            Err(UnloadError::FibersAlive { fibers }) if fibers[0].starts_with("first#")
        ));

        f1.dispose();
        assert!(dst.check_empty().is_ok());
        assert_eq!(dst.snapshot().len(), 0);
        f2.dispose();
        assert!(src.check_empty().is_ok());
    }
}
