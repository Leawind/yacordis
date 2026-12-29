//! Fiber-scoped ownership of declared service names. Publications still have
//! an execution-specific uid, so a restart invalidates committed bindings
//! without allowing another provider to steal a name during cleanup.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use crate::component::Inject;
use crate::context::{Core, ServiceKey};
use crate::error::{ComponentError, CordisError};
use crate::fiber::{Fiber, ServiceImpl, drive_ops};

pub(crate) fn validate(inject: &Inject, provides: &[String]) -> Result<(), CordisError> {
    for (i, (name, _, expected)) in inject.entries.iter().enumerate() {
        if provides.iter().any(|key| key == name) {
            return Err(ComponentError::new(format!(
                "cannot inject and provide the same service `{name}`"
            ))
            .into());
        }
        if expected.is_some()
            && inject.entries[..i]
                .iter()
                .any(|(other, _, ty)| other == name && ty.is_some() && ty != expected)
        {
            return Err(ComponentError::new(format!(
                "incompatible native types required for service `{name}`"
            ))
            .into());
        }
    }
    Ok(())
}

type Candidates = BTreeMap<u64, Weak<Fiber>>;

/// Lock order is fiber inner → table → publication store. Never enter a
/// fiber, invoke a component or run a disposer under the table lock.
#[derive(Default)]
pub(crate) struct Table {
    owners: HashMap<ServiceKey, (u64, Arc<str>)>,
    waiters: HashMap<ServiceKey, Candidates>,
}

impl Table {
    pub(crate) fn owner(&self, key: &ServiceKey) -> Option<u64> {
        self.owners.get(key).map(|(id, _)| *id)
    }

    fn occupied(&self, core: &Core, key: &ServiceKey, id: u64) -> bool {
        if let Some((current, _)) = self.owners.get(key) {
            return *current != id;
        }
        // Undeclared dynamic providers hold a name only while published.
        core.store
            .load()
            .get(key)
            .is_some_and(|slot| slot.owner_id != id)
    }

    fn collect(&self, key: &ServiceKey, out: &mut Candidates) {
        if let Some(waiters) = self.waiters.get(key) {
            out.extend(waiters.iter().map(|(&id, fiber)| (id, fiber.clone())));
        }
    }

    pub(crate) fn owns(&self, key: &ServiceKey, id: u64) -> bool {
        self.owners.get(key).is_some_and(|(owner, _)| *owner == id)
    }
}

/// Serialize the check against simultaneous dynamic publications and
/// declarative acquisitions. A collision doesn't copy the service store.
pub(crate) fn publish(
    core: &Core,
    key: ServiceKey,
    value: Arc<ServiceImpl>,
) -> Result<(), CordisError> {
    let table = core.claims.lock().unwrap();
    if let Some((id, name)) = table.owners.get(&key) {
        if *id != value.owner_id {
            return Err(CordisError::ServiceConflict {
                name: value.name.clone(),
                owner: name.to_string(),
            });
        }
    }
    if let Some(existing) = core.store.load().get(&key) {
        return Err(CordisError::ServiceConflict {
            name: value.name.clone(),
            owner: existing.owner_name.clone(),
        });
    }
    core.store.update(|store| {
        store.insert(key, value);
    });
    Ok(())
}

/// Keys from the last reconciliation, including the old keys across a
/// replacement until its previous execution finishes tearing down.
pub(crate) struct Claims {
    keys: Vec<ServiceKey>,
    granted: bool,
    dirty: bool,
}

impl Claims {
    pub(crate) fn new(has_names: bool) -> Self {
        Self {
            keys: Vec::new(),
            granted: !has_names,
            dirty: has_names,
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.dirty = true;
    }

    pub(crate) fn granted(&self) -> bool {
        self.granted && !self.dirty
    }

    pub(crate) fn conflicts(&self, fiber: &Fiber) -> Vec<String> {
        if self.granted || self.keys.is_empty() {
            return Vec::new();
        }
        let Some(core) = fiber.core.get().and_then(Weak::upgrade) else {
            return Vec::new();
        };
        let table = core.claims.lock().unwrap();
        self.keys
            .iter()
            .filter(|key| table.occupied(&core, key, fiber.id))
            .map(|key| key.name.to_string())
            .collect()
    }
}

/// Replace the complete set of reservations atomically, or hold none.
/// A failed fiber still owns its names and can recover in place.
pub(crate) fn reconcile(core: &Arc<Core>, fiber: &Fiber) -> bool {
    let mut candidates = Candidates::new();
    let granted = {
        let mut inner = fiber.lock_inner();
        if inner.loading || inner.unloading || inner.deps.committed.is_some() {
            return false;
        }
        if inner.claims.granted() && (!inner.disposed || inner.claims.keys.is_empty()) {
            return false;
        }
        let retry = !inner.disposed && !inner.claims.dirty;
        let mut keys = Vec::new();
        if !inner.disposed && !retry {
            for name in &inner.provides {
                let key = ServiceKey::new(name.as_str(), fiber.isolate.label(name));
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        let mut table = core.claims.lock().unwrap();
        // A previous waiter may have reclaimed a key already. The request
        // and its wait-list entries remain valid, so this path allocates nothing.
        if retry {
            if inner
                .claims
                .keys
                .iter()
                .any(|key| table.occupied(core, key, fiber.id))
            {
                return false;
            }
            keys = inner.claims.keys.clone();
        }
        let granted = retry || !keys.iter().any(|key| table.occupied(core, key, fiber.id));
        for key in &inner.claims.keys {
            if inner.claims.granted {
                if !granted || !keys.contains(key) {
                    table.owners.remove(key);
                    table.collect(key, &mut candidates);
                }
            } else if let Some(waiters) = table.waiters.get_mut(key) {
                waiters.remove(&fiber.id);
                if waiters.is_empty() {
                    table.waiters.remove(key);
                }
            }
        }
        if granted && !keys.is_empty() {
            let name: Arc<str> = Arc::from(fiber.name.as_str());
            for key in &keys {
                table.owners.insert(key.clone(), (fiber.id, name.clone()));
            }
        } else if !granted {
            let weak = Arc::downgrade(&fiber.strong());
            for key in &keys {
                table
                    .waiters
                    .entry(key.clone())
                    .or_default()
                    .insert(fiber.id, weak.clone());
            }
        }
        inner.claims = Claims {
            keys,
            granted,
            dirty: false,
        };
        granted && !inner.disposed
    };
    wake(core, candidates);
    granted
}

/// A dynamic publication also blocks a declarative request. Only retry
/// requests for names that no longer have a declared owner.
pub(crate) fn withdrawn(core: &Arc<Core>, key: &ServiceKey) {
    let mut candidates = Candidates::new();
    {
        let table = core.claims.lock().unwrap();
        if !table.owners.contains_key(key) {
            table.collect(key, &mut candidates);
        }
    }
    wake(core, candidates);
}

fn wake(core: &Arc<Core>, candidates: Candidates) {
    if candidates.is_empty() {
        return;
    }
    let mut ops = Vec::new();
    for fiber in candidates.into_values().filter_map(|weak| weak.upgrade()) {
        if reconcile(core, &fiber) {
            ops.extend(fiber.refresh_ops());
        }
    }
    drive_ops(ops);
    crate::diagnose::report_cycles(core);
}
