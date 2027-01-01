//! Membership of fibers backed by an external runtime. The registry and
//! fiber lock serialize publication. The owner index only stores weak
//! handles and never enters the registry, a fiber or guest code under lock.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::fiber::Fiber;
use crate::{CordisError, FiberHandle};

#[derive(Default)]
struct Members {
    sealed: bool,
    fibers: BTreeMap<u64, OwnedFiber>,
}

/// An installation domain shared by the adapters of one external runtime.
/// A clone names the same domain. Native components normally need no owner.
#[derive(Clone, Default)]
pub struct ComponentOwner(Arc<Mutex<Members>>);

/// A weak reference to one specific binding of a fiber to a runtime.
/// Replacing the component invalidates the binding, including A → B → A.
#[derive(Clone)]
pub struct OwnedFiber {
    handle: FiberHandle,
    generation: u64,
}

impl ComponentOwner {
    /// Stop accepting installations and replacements. This does not prevent
    /// in-flight cleanup from finishing or imply that the runtime is unloaded.
    pub fn seal(&self) {
        self.0.lock().unwrap().sealed = true;
    }

    /// Whether the runtime no longer admits new component bindings.
    pub fn is_sealed(&self) -> bool {
        self.0.lock().unwrap().sealed
    }

    /// Capture the current bindings, in installation order, without keeping
    /// the underlying fibers alive. Snapshot entries cannot dispose successors.
    pub fn snapshot(&self) -> Vec<OwnedFiber> {
        self.0.lock().unwrap().fibers.values().cloned().collect()
    }

    /// Close admission only if no current binding would be abandoned.
    pub fn seal_if_empty(&self) -> bool {
        let mut members = self.0.lock().unwrap();
        if !members.fibers.is_empty() {
            return false;
        }
        members.sealed = true;
        true
    }

    // Only the core may create or retire bindings. Generation is local to
    // a fiber whose id is unique across all contexts in the process.
    pub(crate) fn bind(&self, fiber: &Arc<Fiber>, generation: u64) -> Result<(), CordisError> {
        let mut members = self.0.lock().unwrap();
        if members.sealed {
            return Err(CordisError::InactiveContext {
                action: "bind a component from a disconnected or unloaded runtime",
                fiber: Some(fiber.name.clone()),
            });
        }
        members.fibers.insert(
            fiber.id,
            OwnedFiber {
                handle: FiberHandle {
                    fiber: Arc::downgrade(fiber),
                    id: fiber.id,
                },
                generation,
            },
        );
        Ok(())
    }

    pub(crate) fn unbind(&self, id: u64, generation: u64) {
        let mut members = self.0.lock().unwrap();
        // An in-domain replacement has already overwritten the old entry.
        if members
            .fibers
            .get(&id)
            .is_some_and(|f| f.generation == generation)
        {
            members.fibers.remove(&id);
        }
    }
}

impl OwnedFiber {
    /// The stable identity of the original fiber.
    pub fn id(&self) -> u64 {
        self.handle.id
    }

    /// Name and state for unload diagnostics. The binding does not expose
    /// an unguarded handle that would also control a future replacement.
    pub fn inspect(&self) -> Option<(String, crate::FiberState)> {
        let fiber = self.handle.upgrade()?;
        let inner = fiber.inner.lock().unwrap();
        if inner.component_generation != self.generation {
            return None;
        }
        let name = fiber
            .runtime()
            .map_or_else(|| fiber.name.clone(), |r| r.name.clone());
        Some((name, fiber.state()))
    }

    /// Request disposal only if the captured binding is still current.
    /// The generation comparison and disposal claim use the same fiber lock.
    pub fn dispose(&self) -> bool {
        let Some(fiber) = self.handle.upgrade() else {
            return false;
        };
        fiber.dispose_generation(self.generation)
    }

    /// Wait for a stable state or a change of owner, bounded by `timeout`.
    pub fn settle(&self, timeout: Duration) {
        if let Some(fiber) = self.handle.upgrade() {
            fiber.settle_generation(Some(self.generation), timeout);
        }
    }

    /// Asynchronously wait for a stable state or a change of owner.
    pub async fn settle_async(&self) {
        if let Some(fiber) = self.handle.upgrade() {
            fiber.settled_generation(Some(self.generation)).await;
        }
    }
}
