//! Host-side handle table: u64 ids the component sees, real cordis objects
//! the host keeps.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, RwLock};

use yacordis::{Context, EffectHandle, FiberHandle, WorkHandle};

pub(crate) enum HostObject {
    Context(Context),
    // Never grant a listener the ability to register work on the emitter.
    Dispatch(Context),
    Fiber(FiberHandle),
    Effect(EffectHandle),
    Work(WorkHandle),
}

impl HostObject {
    fn is_live(&self) -> bool {
        match self {
            HostObject::Context(ctx) | HostObject::Dispatch(ctx) => ctx.fiber_alive(),
            HostObject::Effect(effect) => effect.is_alive(),
            HostObject::Fiber(fiber) => !fiber.is_disposed(),
            HostObject::Work(work) => !work.is_finished(),
        }
    }
}

const SWEEP_FLOOR: usize = 64;

struct TableState {
    map: HashMap<u64, HostObject>,
    sweep_at: usize,
}

fn next_sweep_at(len: usize) -> usize {
    (len * 2).max(SWEEP_FLOOR)
}

fn sweep_locked(state: &mut TableState) -> Vec<HostObject> {
    let dead: Vec<u64> = state
        .map
        .iter()
        .filter_map(|(id, object)| (!object.is_live()).then_some(*id))
        .collect();
    let removed: Vec<HostObject> = dead
        .into_iter()
        .filter_map(|id| state.map.remove(&id))
        .collect();
    state.sweep_at = next_sweep_at(state.map.len());
    removed
}

pub(crate) struct HandleTable {
    next: AtomicU64,
    state: RwLock<TableState>,
}

/// One dispatch, including all polls of an asynchronous listener. No
/// registration or library lease is attached to the dispatcher's handle.
pub(crate) struct DispatchGuard<'a> {
    table: &'a HandleTable,
    id: u64,
}

impl DispatchGuard<'_> {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
}

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        // Release the context outside the lock. It can own the last runtime reference.
        let removed = self.table.state.write().unwrap().map.remove(&self.id);
        drop(removed);
    }
}

impl HandleTable {
    fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
            state: RwLock::new(TableState {
                map: HashMap::new(),
                sweep_at: SWEEP_FLOOR,
            }),
        }
    }

    /// The process-global handle table (components are process-wide).
    pub(crate) fn global() -> &'static Self {
        static HANDLES: OnceLock<HandleTable> = OnceLock::new();
        HANDLES.get_or_init(Self::new)
    }

    pub(crate) fn insert(&self, object: HostObject) -> u64 {
        let id = self.next_id();
        let removed = {
            let mut state = self.state.write().unwrap();
            let removed = if state.map.len() >= state.sweep_at {
                sweep_locked(&mut state)
            } else {
                Vec::new()
            };
            state.map.insert(id, object);
            removed
        };
        drop(removed);
        crate::blobs::blobs().sweep_if_due();
        id
    }

    pub(crate) fn dispatch(&self, ctx: Context) -> DispatchGuard<'_> {
        // Scoped entries are removed by their guard and never need to
        // trigger an unrelated sweep of persistent handles or blobs.
        let id = self.next_id();
        self.state
            .write()
            .unwrap()
            .map
            .insert(id, HostObject::Dispatch(ctx));
        DispatchGuard { table: self, id }
    }

    /// A fresh handle id. Ids are never reused, so a stale one resolves to
    /// nothing.
    pub(crate) fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn len(&self) -> usize {
        self.state.read().unwrap().map.len()
    }

    pub(crate) fn context_alive(&self, id: u64) -> bool {
        let state = self.state.read().unwrap();
        matches!(state.map.get(&id), Some(HostObject::Context(ctx)) if ctx.fiber_alive())
    }

    /// Replace the execution-scoped [`Context`] stored behind an existing
    /// `HostObject::Context` handle so stashed handles stay aligned across
    /// reloads and async rollbacks.
    pub(crate) fn refresh_context(&self, id: u64, ctx: Context) -> bool {
        let previous = {
            let mut state = self.state.write().unwrap();
            match state.map.get_mut(&id) {
                Some(HostObject::Context(slot)) => Some(std::mem::replace(slot, ctx)),
                _ => None,
            }
        };
        let refreshed = previous.is_some();
        drop(previous);
        refreshed
    }

    /// Remove a `HostObject::Context` entry without touching other handle kinds.
    pub(crate) fn remove_context(&self, id: u64) -> bool {
        let removed = {
            let mut state = self.state.write().unwrap();
            if matches!(state.map.get(&id), Some(HostObject::Context(_))) {
                state.map.remove(&id)
            } else {
                None
            }
        };
        let existed = removed.is_some();
        drop(removed);
        existed
    }

    /// Drop every handle whose underlying object is no longer live (dead
    /// contexts, disposed effects/fibers, finished work units), and sweep
    /// the blob table if due. Safe: stale handles resolve to nothing.
    pub(crate) fn sweep_dead_contexts(&self) {
        let removed = {
            let mut state = self.state.write().unwrap();
            sweep_locked(&mut state)
        };
        // Drop handles outside the table lock: a dropped context may tear
        // down its whole runtime.
        drop(removed);
        crate::blobs::blobs().sweep_if_due();
    }

    /// Look up a context handle. Entries whose fiber has been torn down
    /// are garbage-collected on sight, so the table cannot grow without
    /// bound across install/dispose cycles.
    pub(crate) fn get_context(&self, id: u64) -> Option<Context> {
        self.lookup_context(id, false)
    }

    /// Only the service read operations may accept a dispatcher's handle.
    pub(crate) fn get_read_context(&self, id: u64) -> Option<Context> {
        self.lookup_context(id, true)
    }

    fn lookup_context(&self, id: u64, allow_dispatch: bool) -> Option<Context> {
        {
            let state = self.state.read().unwrap();
            match state.map.get(&id) {
                Some(HostObject::Dispatch(ctx)) if allow_dispatch => {
                    return ctx.fiber_alive().then(|| ctx.clone());
                }
                Some(HostObject::Context(ctx)) if ctx.fiber_alive() => return Some(ctx.clone()),
                Some(HostObject::Context(_)) => {}
                _ => return None,
            }
        }
        let removed = {
            let mut state = self.state.write().unwrap();
            match state.map.get(&id) {
                Some(HostObject::Context(ctx)) if ctx.fiber_alive() => return Some(ctx.clone()),
                Some(HostObject::Context(_)) => state.map.remove(&id),
                _ => None,
            }
        };
        drop(removed);
        None
    }

    /// Remove a lifecycle handle (`Effect`, `Fiber`, or `Work`), returning the
    /// owned object. `Context` and `Dispatch` handles are left untouched.
    pub(crate) fn take_lifecycle(&self, id: u64) -> Option<LifecycleHandle> {
        let removed = {
            let mut state = self.state.write().unwrap();
            if !matches!(
                state.map.get(&id),
                Some(HostObject::Effect(_) | HostObject::Fiber(_) | HostObject::Work(_))
            ) {
                return None;
            }
            state.map.remove(&id)?
        };
        match removed {
            HostObject::Effect(e) => Some(LifecycleHandle::Effect(e)),
            HostObject::Fiber(f) => Some(LifecycleHandle::Fiber(f)),
            HostObject::Work(w) => Some(LifecycleHandle::Work(w)),
            HostObject::Context(_) | HostObject::Dispatch(_) => None,
        }
    }

    /// Remove a `Work` handle without disturbing any other handle kind.
    /// Returns `Err(-1)` when `id` names a non-work handle, `Err(-2)` when absent.
    pub(crate) fn take_work(&self, id: u64) -> Result<WorkHandle, i32> {
        let removed = {
            let mut state = self.state.write().unwrap();
            match state.map.get(&id) {
                Some(HostObject::Work(_)) => state.map.remove(&id),
                Some(_) => return Err(-1),
                None => return Err(-2),
            }
        };
        match removed {
            Some(HostObject::Work(w)) => Ok(w),
            _ => Err(-2),
        }
    }

    /// Dispose-time audit (I2, resource ownership — host half): remove every context
    /// handle bound to `fiber_id` and return how many were collected.
    /// `get_context` garbage-collects on sight; this closes the hole of
    /// handles never queried again after their fiber goes away.
    ///
    /// This relies on fiber ids being process-global (`Core::next_fiber_id`):
    /// with per-runtime counters, a dispose in one runtime would collect
    /// another runtime's live context handles. Contexts keep the id of the
    /// fiber they were derived from after that fiber is gone, so the audit
    /// still matches dead contexts; `sweep_dead_contexts` uses the weak
    /// liveness check to collect them at the next sweep point.
    ///
    /// The blob table keeps its own audit, which callers run with the id the
    /// entries recorded.
    pub(crate) fn audit_fiber(&self, fiber_id: u64) -> usize {
        let removed: Vec<HostObject> = {
            let mut state = self.state.write().unwrap();
            let stale: Vec<u64> = state
                .map
                .iter()
                .filter_map(|(id, object)| match object {
                    HostObject::Context(ctx) | HostObject::Dispatch(ctx) => {
                        let bound = ctx.fiber().id().unwrap_or(u64::MAX);
                        (bound == fiber_id).then_some(*id)
                    }
                    _ => None,
                })
                .collect();
            stale
                .into_iter()
                .filter_map(|id| state.map.remove(&id))
                .collect()
        };
        let count = removed.len();
        drop(removed);
        count
    }
}

pub(crate) enum LifecycleHandle {
    Effect(EffectHandle),
    Fiber(FiberHandle),
    Work(WorkHandle),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Barrier, Mutex};

    #[test]
    fn concurrent_get_context_sweeps_dead_handle_safely_under_rwlock() {
        let root = Context::new();
        let live_slot: Arc<Mutex<Option<Context>>> = Arc::default();
        let dead_slot: Arc<Mutex<Option<Context>>> = Arc::default();
        let live_cap = live_slot.clone();
        let dead_cap = dead_slot.clone();

        let live_fiber = root
            .component(
                move |c: &Context, _: &serde_json::Value| {
                    *live_cap.lock().unwrap() = Some(c.clone());
                    Ok(())
                },
                json!(null),
            )
            .expect("live child");
        let dead_fiber = root
            .component(
                move |c: &Context, _: &serde_json::Value| {
                    *dead_cap.lock().unwrap() = Some(c.clone());
                    Ok(())
                },
                json!(null),
            )
            .expect("dead child");

        let table = Arc::new(HandleTable::new());
        let live_id = table.insert(HostObject::Context(
            live_slot.lock().unwrap().take().unwrap(),
        ));
        let dead_id = table.insert(HostObject::Context(
            dead_slot.lock().unwrap().take().unwrap(),
        ));
        dead_fiber.dispose();

        let barrier = Arc::new(Barrier::new(8));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let table = table.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..50 {
                        assert!(table.get_context(live_id).is_some());
                        assert!(table.get_context(dead_id).is_none());
                    }
                });
            }
        });
        assert_eq!(table.len(), 1);
        live_fiber.dispose();
    }

    #[test]
    fn handle_kind_guards_refresh_and_audits_preserve_unrelated_entries() {
        let root = Context::new();
        let table = HandleTable::new();
        let ctx_id = table.insert(HostObject::Context(root.clone()));
        let eff = root.on("evt", |_, _| None).unwrap();
        let eff_id = table.insert(HostObject::Effect(eff.clone()));
        let child = root.provide(&["svc"], |_| Ok(())).unwrap();
        let child_id = child.id().unwrap();
        let fiber_id = table.insert(HostObject::Fiber(child.clone()));
        let dispatch = table.dispatch(root.clone());

        assert!(table.take_lifecycle(ctx_id).is_none());
        assert!(table.get_context(ctx_id).is_some());
        assert!(table.take_lifecycle(dispatch.id()).is_none());
        assert!(table.get_read_context(dispatch.id()).is_some());

        assert_eq!(table.take_work(eff_id).err(), Some(-1));
        assert_eq!(table.take_work(fiber_id).err(), Some(-1));
        assert_eq!(table.take_work(ctx_id).err(), Some(-1));
        assert_eq!(table.take_work(999_999).err(), Some(-2));
        assert!(!table.remove_context(eff_id));
        assert!(!table.refresh_context(eff_id, root.clone()));

        assert!(table.refresh_context(ctx_id, root.isolate("x")));
        assert!(table.remove_context(ctx_id));
        assert!(table.get_context(ctx_id).is_none());

        drop(dispatch);
        assert!(matches!(
            table.take_lifecycle(eff_id),
            Some(LifecycleHandle::Effect(_))
        ));
        assert!(matches!(
            table.take_lifecycle(fiber_id),
            Some(LifecycleHandle::Fiber(_))
        ));

        let dead_slot: Arc<Mutex<Option<Context>>> = Arc::default();
        let cap = Arc::clone(&dead_slot);
        let dead_fiber = root
            .component(
                move |c: &Context, _: &serde_json::Value| {
                    *cap.lock().unwrap() = Some(c.clone());
                    Ok(())
                },
                json!(null),
            )
            .unwrap();
        let dead_fid = dead_fiber.id().unwrap();
        let _ = table.insert(HostObject::Context(
            dead_slot.lock().unwrap().take().unwrap(),
        ));
        dead_fiber.dispose();
        assert_eq!(table.audit_fiber(dead_fid), 1);
        assert_eq!(table.audit_fiber(dead_fid), 0);
        assert_eq!(table.audit_fiber(child_id), 0);
        eff.dispose();
        child.dispose();
        table.sweep_dead_contexts();
        assert_eq!(table.len(), 0);
    }
}
