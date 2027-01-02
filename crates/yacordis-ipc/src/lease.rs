//! Session lease and unload gate mirroring `yacordis-loader::lease`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use yacordis_loader::{FiberLedger, UnloadError};

use crate::component::IpcComponent;

struct GateState {
    closed: bool,
    in_flight: HashMap<&'static str, usize>,
}

/// Tracks active invocations, installed fibers, and component adapters for one
/// out-of-process component host session.
pub(crate) struct SessionLease {
    gate: Mutex<GateState>,
    // A registration on a dispatching fiber can outlive all of our adapters.
    // Clones are issued only inside a gated host call and dropped without
    // taking the gate, including when a caller tears down its own effects.
    caller_registrations: Arc<()>,
    adapters: Mutex<Vec<Weak<IpcComponent>>>,
    pub(crate) fibers: FiberLedger,
    pub(crate) disconnect: OnceLock<crate::DisconnectInfo>,
}

impl SessionLease {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: Mutex::new(GateState {
                closed: false,
                in_flight: HashMap::new(),
            }),
            caller_registrations: Arc::new(()),
            adapters: Mutex::new(Vec::new()),
            fibers: FiberLedger::default(),
            disconnect: OnceLock::new(),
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

    pub(crate) fn retain_caller_registration(&self) -> Arc<()> {
        self.caller_registrations.clone()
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
        // An upgraded adapter could become the last reference while we
        // inspect it. Its callback destructor may re-enter the gate.
        let mut inspected = Vec::new();
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            return Ok(false);
        }
        if !gate.in_flight.is_empty() {
            return Err(UnloadError::InFlight {
                calls: format_in_flight(&gate.in_flight),
            });
        }
        let bindings = self.fibers.snapshot();
        if !bindings.is_empty() {
            drop(gate);
            return Err(FiberLedger::blockers(&bindings));
        }
        let registrations = Arc::strong_count(&self.caller_registrations) - 1;
        if registrations != 0 {
            return Err(UnloadError::CallerRegistrationsAlive {
                count: registrations,
            });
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
                    inspected.push(arc);
                }
            }
            if !alive.is_empty() {
                return Err(UnloadError::ComponentsAlive { components: alive });
            }
        }
        if let Err(bindings) = self.fibers.close_if_empty() {
            drop(gate);
            return Err(FiberLedger::blockers(&bindings));
        }
        gate.closed = true;
        Ok(true)
    }

    /// Force the gate closed during drop cleanup without refusing.
    pub(crate) fn force_close(&self) {
        self.fibers.seal();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::PROTOCOL_VERSION;
    use yacordis::{Context, Inject};

    #[test]
    fn session_lease_blocks_in_flight_caller_regs_and_closes_idempotently() {
        let lease = SessionLease::new();
        let g = lease.enter("listener").expect("open");
        assert!(matches!(
            lease.check_in_flight(),
            Err(UnloadError::InFlight { calls }) if calls == vec!["listener × 1"]
        ));
        let owned = lease.enter_owned("async").expect("owned");
        drop(g);
        assert!(matches!(
            lease.check_in_flight(),
            Err(UnloadError::InFlight { calls }) if calls == vec!["async × 1"]
        ));
        drop(owned);
        assert!(lease.check_in_flight().is_ok());

        // Dummy root adapter for try_close check.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::net::TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        let closer = server.try_clone().unwrap();
        let child = if cfg!(windows) {
            std::process::Command::new("cmd")
                .args(["/C", "exit", "0"])
                .spawn()
                .unwrap()
        } else {
            std::process::Command::new("true").spawn().unwrap()
        };
        let session = crate::session::IpcSession::start(
            Arc::clone(&lease),
            Box::new(std::io::BufReader::new(server.try_clone().unwrap())),
            Box::new(server),
            Arc::new(move || {
                let _ = closer.shutdown(std::net::Shutdown::Both);
            }),
            child,
            crate::session::GuestOutput::default(),
            1024,
            None,
            std::time::Duration::from_secs(1),
            None,
            None,
        )
        .unwrap();
        let root = IpcComponent::create_root(
            Some("root".into()),
            Inject::required(&["absent"]),
            Vec::new(),
            Arc::clone(&session),
            &lease,
        );

        let reg = lease.retain_caller_registration();
        assert!(matches!(
            lease.try_close(&root),
            Err(UnloadError::CallerRegistrationsAlive { count: 1 })
        ));
        drop(reg);

        let ctx = Context::new();
        let fiber = ctx
            .component_dyn(root.clone(), serde_json::Value::Null)
            .unwrap();
        assert!(matches!(
            lease.try_close(&root),
            Err(UnloadError::FibersAlive { .. })
        ));
        fiber.dispose();

        assert!(lease.try_close(&root).unwrap());
        assert!(!lease.try_close(&root).unwrap());
        assert!(lease.enter("after").is_none());
        let _ = (client, PROTOCOL_VERSION);
        session.shutdown(std::time::Duration::from_millis(100));
    }
}
