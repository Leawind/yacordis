//! Session lease and unload gate mirroring `yacordis-loader::lease`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use yacordis::{FiberHandle, FiberState};
use yacordis_loader::UnloadError;

use crate::component::IpcComponent;

struct GateState {
    closed: bool,
    in_flight: HashMap<&'static str, usize>,
}

/// Tracks active invocations, installed fibers, and component adapters for one
/// out-of-process component host session.
pub(crate) struct SessionLease {
    gate: Mutex<GateState>,
    adapters: Mutex<Vec<Weak<IpcComponent>>>,
    fibers: Mutex<Vec<(FiberHandle, String)>>,
}

impl SessionLease {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: Mutex::new(GateState {
                closed: false,
                in_flight: HashMap::new(),
            }),
            adapters: Mutex::new(Vec::new()),
            fibers: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.gate.lock().unwrap().closed
    }

    pub(crate) fn enter(&self, kind: &'static str) -> Option<EntryGuard<'_>> {
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            return None;
        }
        *gate.in_flight.entry(kind).or_insert(0) += 1;
        Some(EntryGuard { lease: self, kind })
    }

    pub(crate) fn enter_owned(self: &Arc<Self>, kind: &'static str) -> Option<OwnedEntryGuard> {
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            return None;
        }
        *gate.in_flight.entry(kind).or_insert(0) += 1;
        Some(OwnedEntryGuard {
            lease: Arc::clone(self),
            kind,
        })
    }

    pub(crate) fn register_adapter(&self, adapter: Weak<IpcComponent>) {
        let mut adapters = self.adapters.lock().unwrap();
        adapters.retain(|entry| entry.strong_count() > 0);
        adapters.push(adapter);
    }

    pub(crate) fn register_fiber(&self, handle: FiberHandle, name: Option<String>) {
        let mut fibers = self.fibers.lock().unwrap();
        fibers.retain(|(existing, _)| existing.state() != FiberState::Disposed);
        fibers.push((handle, name.unwrap_or_else(|| "unnamed".to_owned())));
    }

    /// Snapshot all tracked fibers that have not yet reached `Disposed`.
    pub(crate) fn snapshot_live_fibers(&self) -> Vec<FiberHandle> {
        let mut fibers = self.fibers.lock().unwrap();
        fibers.retain(|(existing, _)| existing.state() != FiberState::Disposed);
        fibers.iter().map(|(handle, _)| handle.clone()).collect()
    }

    pub(crate) fn adopt_fibers_from(&self, source: &SessionLease, handles: &[FiberHandle]) {
        let fallback_names: Vec<String> = handles
            .iter()
            .map(|handle| handle.name().unwrap_or_else(|| "unnamed".to_owned()))
            .collect();
        let adopted: Vec<(FiberHandle, String)> = {
            let mut source_fibers = source.fibers.lock().unwrap();
            source_fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
            handles
                .iter()
                .enumerate()
                .map(|(index, handle)| {
                    let id = handle.id();
                    match source_fibers.iter().position(|(entry, _)| entry.id() == id) {
                        Some(position) => source_fibers.remove(position),
                        None => (handle.clone(), fallback_names[index].clone()),
                    }
                })
                .collect()
        };
        let mut target_fibers = self.fibers.lock().unwrap();
        target_fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
        for entry in adopted {
            if !target_fibers
                .iter()
                .any(|(existing, _)| existing.id() == entry.0.id())
            {
                target_fibers.push(entry);
            }
        }
    }

    pub(crate) fn check_in_flight(&self) -> Result<(), UnloadError> {
        let gate = self.gate.lock().unwrap();
        if gate.in_flight.is_empty() {
            Ok(())
        } else {
            Err(UnloadError::InFlight {
                calls: format_in_flight(&gate.in_flight),
            })
        }
    }

    /// Atomically verify quiet state and close the gate.
    ///
    /// Returns `Ok(true)` if this call closed the gate, `Ok(false)` if it was
    /// already closed, or `Err(UnloadError)` naming what blocked unloading.
    pub(crate) fn try_close(&self, root_adapter: &Arc<IpcComponent>) -> Result<bool, UnloadError> {
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            return Ok(false);
        }
        if !gate.in_flight.is_empty() {
            return Err(UnloadError::InFlight {
                calls: format_in_flight(&gate.in_flight),
            });
        }
        {
            let mut fibers = self.fibers.lock().unwrap();
            fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
            if !fibers.is_empty() {
                let names = fibers
                    .iter()
                    .map(|(handle, name)| format_fiber(handle, name))
                    .collect();
                return Err(UnloadError::FibersAlive { fibers: names });
            }
        }
        {
            let mut adapters = self.adapters.lock().unwrap();
            adapters.retain(|entry| entry.strong_count() > 0);
            let mut alive = Vec::new();
            for weak in adapters.iter() {
                if let Some(arc) = weak.upgrade() {
                    let is_root = Arc::ptr_eq(&arc, root_adapter);
                    if !is_root {
                        alive.push(arc.display_name());
                    } else if Arc::strong_count(root_adapter) > 2 {
                        // One reference in `IpcComponentHost`, one temporary
                        // `arc` upgraded here; anything more is held outside.
                        alive.push(arc.display_name());
                    }
                }
            }
            if !alive.is_empty() {
                return Err(UnloadError::ComponentsAlive { components: alive });
            }
        }
        gate.closed = true;
        Ok(true)
    }

    /// Force the gate closed during drop cleanup without refusing.
    pub(crate) fn force_close(&self) {
        self.gate.lock().unwrap().closed = true;
    }
}

pub(crate) struct EntryGuard<'a> {
    lease: &'a SessionLease,
    kind: &'static str,
}

impl Drop for EntryGuard<'_> {
    fn drop(&mut self) {
        let mut gate = self.lease.gate.lock().unwrap();
        if let Some(count) = gate.in_flight.get_mut(self.kind) {
            *count -= 1;
            if *count == 0 {
                gate.in_flight.remove(self.kind);
            }
        }
    }
}

pub(crate) struct OwnedEntryGuard {
    lease: Arc<SessionLease>,
    kind: &'static str,
}

impl Drop for OwnedEntryGuard {
    fn drop(&mut self) {
        let mut gate = self.lease.gate.lock().unwrap();
        if let Some(count) = gate.in_flight.get_mut(self.kind) {
            *count -= 1;
            if *count == 0 {
                gate.in_flight.remove(self.kind);
            }
        }
    }
}

fn format_in_flight(map: &HashMap<&'static str, usize>) -> Vec<String> {
    let mut entries: Vec<_> = map.iter().map(|(k, v)| (*k, *v)).collect();
    entries.sort_by_key(|(k, _)| *k);
    entries
        .into_iter()
        .map(|(k, v)| format!("{k} × {v}"))
        .collect()
}

fn format_fiber(handle: &FiberHandle, name: &str) -> String {
    let state = handle.state().as_str();
    match handle.id() {
        Some(id) => format!("{name}#{id} ({state})"),
        None => format!("{name} ({state})"),
    }
}
