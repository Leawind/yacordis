//! Unload diagnostics for a core-owned binding index. Adapters provide the
//! owner, but only the registry can change membership.

use std::time::{Duration, Instant};

use yacordis::{ComponentOwner, OwnedFiber};

use crate::UnloadError;

/// Lifecycle evidence shared with the IPC adapter.
#[derive(Default)]
pub struct FiberLedger(ComponentOwner);

impl FiberLedger {
    /// Owner exposed by every adapter of this runtime.
    pub fn owner(&self) -> ComponentOwner {
        self.0.clone()
    }

    /// Stop new installations before taking the disconnect snapshot.
    pub fn seal(&self) {
        self.0.seal();
    }

    /// Current bindings. Disposing an old snapshot cannot affect a successor.
    pub fn snapshot(&self) -> Vec<OwnedFiber> {
        self.0.snapshot()
    }

    /// Wait at most thirty seconds across this lease's current bindings.
    pub fn settle(&self) {
        if yacordis::executing_lifecycle_op() {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        for binding in self.snapshot() {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            binding.settle(remaining);
        }
    }

    /// Async equivalent of the lease-local settle barrier.
    pub async fn settle_async(&self) {
        if yacordis::executing_lifecycle_op() {
            return;
        }
        for binding in self.snapshot() {
            binding.settle_async().await;
        }
    }

    /// Format a refusal after releasing the entry gate. Temporarily pinning
    /// a fiber for diagnostics can run its adapter's destructor on release.
    pub fn blockers(bindings: &[OwnedFiber]) -> UnloadError {
        let fibers = bindings
            .iter()
            .map(|binding| match binding.inspect() {
                Some((name, state)) => format!("{name}#{} ({})", binding.id(), state.as_str()),
                None => format!("#{} (binding retired during unload)", binding.id()),
            })
            .collect();
        UnloadError::FibersAlive { fibers }
    }

    /// Close admission only after all other unload checks passed. Retry if a
    /// late binding retired between the failed seal and diagnostics.
    pub fn close_if_empty(&self) -> Result<(), Vec<OwnedFiber>> {
        while !self.0.seal_if_empty() {
            let bindings = self.snapshot();
            if !bindings.is_empty() {
                return Err(bindings);
            }
        }
        Ok(())
    }
}
