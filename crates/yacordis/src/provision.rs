//! Fiber-scoped ownership of declared service names. Publications still have
//! an execution-specific uid, so a restart invalidates committed bindings
//! without allowing another provider to steal a name during cleanup.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use crate::component::Inject;
use crate::context::Core;
use crate::error::{ComponentError, CordisError};
use crate::fiber::{Fiber, drive_ops};
use crate::isolate::{IsolateLabel, ServiceKey, ServiceKeyRef, ServiceLookup};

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

/// Lock order is fiber inner → table. Never enter a
/// fiber, invoke a component or run a disposer under the table lock.
#[derive(Default)]
pub(crate) struct Table {
    owners: HashMap<ServiceKey, (u64, Arc<str>)>,
    waiters: HashMap<ServiceKey, Candidates>,
    // A queued notification can outlive the reservation. Only the queue
    // owns the record, so the index cannot keep an old provider alive.
    withdrawals: HashMap<ServiceKey, Weak<Withdrawal>>,
}

pub(crate) struct Withdrawal {
    pub owner: Arc<Fiber>,
    pub touched: Vec<(String, IsolateLabel)>,
}

impl Withdrawal {
    pub(crate) fn enqueue(
        core: &Core,
        owner: &Fiber,
        touched: Vec<(String, IsolateLabel)>,
    ) -> Arc<Self> {
        let notification = Arc::new(Self {
            owner: owner.strong(),
            touched,
        });
        let mut inner = owner.inner.lock().unwrap();
        let mut table = core.claims.lock().unwrap();
        for (name, label) in &notification.touched {
            let lookup = ServiceLookup(name, *label);
            let (key, _) = table
                .owners
                .get_key_value(&lookup as &dyn ServiceKeyRef)
                .expect("withdrawal precedes reservation release");
            let key = key.clone();
            table.withdrawals.insert(key, Arc::downgrade(&notification));
        }
        inner.claims.withdrawal_cursor = 0;
        notification
    }

    /// Either the original batch or a successor claims the entire notification.
    /// An old queue entry must never consume a later withdrawal of the same name.
    pub(crate) fn claim(&self, core: &Core) -> bool {
        let mut table = core.claims.lock().unwrap();
        let (name, label) = &self.touched[0];
        let key = ServiceLookup(name, *label);
        if !table
            .withdrawals
            .get(&key as &dyn ServiceKeyRef)
            .is_some_and(|pending| std::ptr::eq(pending.as_ptr(), self))
        {
            return false;
        }
        table.remove_withdrawal(self);
        true
    }
}

impl Table {
    fn remove_withdrawal(&mut self, withdrawal: &Withdrawal) {
        for (name, label) in &withdrawal.touched {
            let key = ServiceLookup(name, *label);
            self.withdrawals.remove(&key as &dyn ServiceKeyRef);
        }
    }

    pub(crate) fn owner(&self, key: &ServiceKey) -> Option<u64> {
        self.owners.get(key).map(|(id, _)| *id)
    }

    fn occupied(&self, key: &ServiceKey, id: u64) -> bool {
        self.owner(key).is_some_and(|owner| owner != id)
    }

    pub(crate) fn missing_slot(&self, name: &str, label: IsolateLabel) -> CordisError {
        let lookup = ServiceLookup(name, label);
        match self.owners.get(&lookup as &dyn ServiceKeyRef) {
            Some((_, owner)) => CordisError::ForeignService {
                name: name.into(),
                owner: owner.to_string(),
            },
            None => CordisError::NotProvided { name: name.into() },
        }
    }

    fn collect(&self, key: &ServiceKey, out: &mut Candidates) {
        if let Some(waiters) = self.waiters.get(key) {
            out.extend(waiters.iter().map(|(&id, fiber)| (id, fiber.clone())));
        }
    }
}

/// Keys from the last reconciliation, including the old keys across a
/// replacement until its previous execution finishes tearing down.
pub(crate) struct Claims {
    keys: Vec<ServiceKey>,
    granted: bool,
    dirty: bool,
    // Resume the scan after each callback. A single provider may take over
    // names from several earlier providers in the same activation.
    withdrawal_cursor: usize,
}

impl Claims {
    pub(crate) fn new(has_names: bool) -> Self {
        Self {
            keys: Vec::new(),
            granted: !has_names,
            dirty: has_names,
            withdrawal_cursor: 0,
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.dirty = true;
    }

    pub(crate) fn granted(&self) -> bool {
        self.granted && !self.dirty
    }

    pub(crate) fn granted_keys(&self) -> &[ServiceKey] {
        debug_assert!(self.granted());
        &self.keys
    }

    pub(crate) fn has_pending_withdrawal(&self) -> bool {
        self.withdrawal_cursor < self.keys.len()
    }

    pub(crate) fn take_withdrawal(&mut self, core: &Core) -> Option<Arc<Withdrawal>> {
        if !self.has_pending_withdrawal() {
            return None;
        }
        let mut table = core.claims.lock().unwrap();
        while let Some(key) = self.keys.get(self.withdrawal_cursor) {
            self.withdrawal_cursor += 1;
            if let Some(record) = table.withdrawals.get(key).and_then(Weak::upgrade) {
                table.remove_withdrawal(&record);
                return Some(record);
            }
        }
        None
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
            .filter(|key| table.occupied(key, fiber.id))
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
                .any(|key| table.occupied(key, fiber.id))
            {
                return false;
            }
            keys = inner.claims.keys.clone();
        }
        let granted = retry || !keys.iter().any(|key| table.occupied(key, fiber.id));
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
        let withdrawal_cursor = if granted && !table.withdrawals.is_empty() {
            keys.iter()
                .position(|key| table.withdrawals.contains_key(key))
                .unwrap_or(keys.len())
        } else {
            keys.len()
        };
        inner.claims = Claims {
            keys,
            granted,
            dirty: false,
            withdrawal_cursor,
        };
        granted && !inner.disposed
    };
    wake(core, candidates);
    granted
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
