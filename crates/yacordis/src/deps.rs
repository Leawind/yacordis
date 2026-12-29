//! Dependency declarations and the staged/committed service views.
//!
//! A fiber stages the currently available implementations of its declared
//! service names. While an execution is loaded, it holds the required
//! bindings it committed to in a separate view; that view is retained
//! through teardown so the old execution keeps reading its dependencies
//! after they have been withdrawn from the store.

use std::any::TypeId;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::component::Inject;
use crate::context::Core;
use crate::effect::panic_message;
use crate::fiber::{Fiber, ServiceImpl};
use crate::isolate::{ServiceKeyRef, ServiceLookup};

/// Borrow just the requested names. The callback can re-enter the runtime,
/// so retain the exact publication and readiness revision it examined.
struct Candidate<'a> {
    name: &'a str,
    expected: Option<TypeId>,
    binding: Option<Arc<ServiceImpl>>,
    revision: u64,
    eligible: bool,
}

impl Candidate<'_> {
    fn evaluate(&mut self, core: &Arc<Core>, fiber: &Fiber) {
        self.binding = core.store_impl(self.name, fiber.isolate.label(self.name));
        let Some(binding) = self.binding.as_ref() else {
            return;
        };
        self.revision = binding.check_revision.load(Ordering::Acquire);
        let Some(owner) = binding.owner.upgrade() else {
            return;
        };
        if owner.id != fiber.id && !owner.is_ready() {
            return;
        }
        if self.expected.is_some() || binding.check.get().is_some() {
            let Some(value) = binding.get_value() else {
                return;
            };
            if self
                .expected
                .is_some_and(|ty| value.as_ref().type_id() != ty)
            {
                return;
            }
            if let Some(check) = binding.check.get() {
                let caller = fiber.ctx();
                match catch_unwind(AssertUnwindSafe(|| check(value.as_ref(), &caller))) {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(payload) => {
                        crate::registry::report_error(
                            core,
                            &owner,
                            format!(
                                "service `{}` check panicked: {}",
                                self.name,
                                panic_message(&payload)
                            ),
                        );
                        return;
                    }
                }
            }
        }
        self.eligible = true;
    }

    fn is_current(&self, current: Option<&Arc<ServiceImpl>>) -> bool {
        match (&self.binding, current) {
            (None, None) => true,
            (Some(checked), Some(now)) => {
                Arc::ptr_eq(checked, now)
                    && now.check_revision.load(Ordering::Acquire) == self.revision
            }
            _ => false,
        }
    }
}

impl Fiber {
    /// Resolve dependencies outside locks, then commit only results still
    /// current after potentially reentrant service checks.
    pub(crate) fn stage_services<'a>(
        &self,
        core: &Arc<Core>,
        names: impl IntoIterator<Item = &'a String>,
    ) -> bool {
        let mut candidates = Vec::new();
        {
            let inner = self.inner.lock().unwrap();
            if inner.disposed {
                return false;
            }
            for name in names {
                if !inner.deps.declares(name)
                    || candidates.iter().any(|c: &Candidate<'_>| c.name == name)
                {
                    continue;
                }
                candidates.push(Candidate {
                    name,
                    expected: inner.deps.inject.required_type(name),
                    binding: None,
                    revision: 0,
                    eligible: false,
                });
            }
        }
        if candidates.is_empty() {
            return false;
        }
        for candidate in &mut candidates {
            candidate.evaluate(core, self);
        }
        // Drop publications, replaced bindings and the snapshot outside
        // the fiber lock. A value destructor can call back into the host.
        let mut deferred = Vec::new();
        let mut inner = self.lock_inner();
        if inner.disposed {
            return false;
        }
        let store = core.store.load();
        let mut changed = false;
        for candidate in &mut candidates {
            let name = candidate.name;
            let key = ServiceLookup(name, self.isolate.label(name));
            if !candidate.is_current(store.get(&key as &dyn ServiceKeyRef))
                || !inner.deps.declares(name)
                || inner.deps.inject.required_type(name) != candidate.expected
            {
                continue;
            }
            let binding = if candidate.eligible {
                candidate.binding.take()
            } else {
                None
            };
            let (did_change, old) = inner.deps.stage(name, binding);
            changed |= did_change;
            deferred.extend(old);
        }
        drop(inner);
        changed
    }
}

pub(crate) type CommittedMap = HashMap<Arc<str>, Arc<ServiceImpl>>;

pub(crate) struct DependencyState {
    pub inject: Inject,
    /// Available implementations for the names currently declared in `inject`.
    pub staged: HashMap<Arc<str>, Arc<ServiceImpl>>,
    /// Required implementations held by the active execution. `None` while no
    /// execution is loaded.
    pub committed: Option<CommittedMap>,
    /// Set whenever `committed` changes so `FiberInnerGuard` swaps the
    /// lock-free `ArcSwapOption` projection after updating `inner`.
    committed_dirty: bool,
    owner_id: u64,
}

impl DependencyState {
    pub(crate) fn new(inject: Inject, owner_id: u64) -> Self {
        Self {
            inject,
            staged: HashMap::new(),
            committed: None,
            committed_dirty: false,
            owner_id,
        }
    }

    pub(crate) fn has_required(&self) -> bool {
        self.inject.iter().any(|(_, required)| required)
    }

    pub(crate) fn take_committed_dirty(&mut self) -> bool {
        std::mem::replace(&mut self.committed_dirty, false)
    }

    fn track_impl(&self, impl_: &Arc<ServiceImpl>) {
        if impl_.owner_id != self.owner_id {
            impl_.add_dependent(self.owner_id);
        }
    }

    fn untrack_impl(&self, impl_: &Arc<ServiceImpl>) {
        if impl_.owner_id != self.owner_id {
            impl_.remove_dependent(self.owner_id);
        }
    }

    fn untrack_map(&self, map: &CommittedMap) {
        for impl_ in map.values() {
            self.untrack_impl(impl_);
        }
    }

    /// Unique declared names in declaration order.
    pub(crate) fn inject_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for (name, _) in self.inject.iter() {
            if !names.iter().any(|seen| seen == name) {
                names.push(name.to_owned());
            }
        }
        names
    }

    /// Unique required names, sorted so declaration reordering does not alter
    /// the activation signature.
    pub(crate) fn required_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for (name, required) in self.inject.iter() {
            if required && !names.iter().any(|seen| seen == name) {
                names.push(name.to_owned());
            }
        }
        names.sort();
        names
    }

    pub(crate) fn declares(&self, name: &str) -> bool {
        self.inject.iter().any(|(declared, _)| declared == name)
    }

    /// Update one staged binding; returns whether the view changed and the
    /// replaced implementation (if any) so the caller can drop it after
    /// releasing the fiber lock.
    pub(crate) fn stage(
        &mut self,
        name: &str,
        impl_: Option<Arc<ServiceImpl>>,
    ) -> (bool, Option<Arc<ServiceImpl>>) {
        match (self.staged.get(name), impl_) {
            (Some(old), Some(new)) if Arc::ptr_eq(old, &new) => (false, None),
            (None, None) => (false, None),
            (_, Some(new)) => (true, self.staged.insert(Arc::from(name), new)),
            (Some(_), None) => (true, self.staged.remove(name)),
        }
    }

    /// Keep the current execution when every required name still resolves to
    /// the exact implementation it already holds. Removed declarations are
    /// dropped from the committed view. Returns the replaced committed map so
    /// the caller can drop it after releasing the fiber lock.
    pub(crate) fn try_commit_active(&mut self) -> Result<Option<CommittedMap>, ()> {
        let Some(prev) = self.committed.as_ref() else {
            return Err(());
        };
        let mut next = HashMap::new();
        for name in self.required_names() {
            let Some(impl_) = self.staged.get(name.as_str()) else {
                return Err(());
            };
            match prev.get(name.as_str()) {
                Some(held) if Arc::ptr_eq(held, impl_) => {
                    next.insert(Arc::from(name.as_str()), impl_.clone());
                }
                _ => return Err(()),
            }
        }
        let unchanged = prev.len() == next.len()
            && prev
                .iter()
                .all(|(k, v)| next.get(k).is_some_and(|n| Arc::ptr_eq(v, n)));
        if unchanged {
            return Ok(None);
        }
        let old = self.committed.replace(next);
        self.committed_dirty = true;
        if let (Some(prev), Some(next)) = (&old, &self.committed) {
            for (name, impl_) in prev {
                let kept = next
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, impl_));
                if !kept {
                    self.untrack_impl(impl_);
                }
            }
        }
        Ok(old)
    }

    /// Commit a fresh execution when every required name is staged. Optional
    /// names never block activation and are resolved dynamically.
    pub(crate) fn try_commit_inactive(&mut self) -> bool {
        if self.committed.is_some() {
            return false;
        }
        let mut next = HashMap::new();
        for name in self.required_names() {
            let Some(impl_) = self.staged.get(name.as_str()) else {
                return false;
            };
            next.insert(Arc::from(name.as_str()), impl_.clone());
        }
        for impl_ in next.values() {
            self.track_impl(impl_);
        }
        self.committed = Some(next);
        self.committed_dirty = true;
        true
    }

    pub(crate) fn clear_execution(&mut self) -> Option<CommittedMap> {
        let prev = self.committed.take();
        if let Some(map) = &prev {
            self.committed_dirty = true;
            self.untrack_map(map);
        }
        prev
    }

    fn epoch_from(&self, map: Option<&CommittedMap>) -> Option<Vec<u64>> {
        let map = map?;
        let mut out = Vec::new();
        for name in self.required_names() {
            let impl_ = map.get(name.as_str())?;
            out.push(impl_.owner_id);
            out.push(impl_.uid);
        }
        Some(out)
    }

    pub(crate) fn committed_epoch(&self) -> Option<Vec<u64>> {
        self.epoch_from(self.committed.as_ref())
    }

    pub(crate) fn staged_epoch(&self) -> Option<Vec<u64>> {
        self.epoch_from(Some(&self.staged))
    }
}

impl Drop for DependencyState {
    fn drop(&mut self) {
        if let Some(map) = self.committed.take() {
            self.untrack_map(&map);
        }
    }
}
