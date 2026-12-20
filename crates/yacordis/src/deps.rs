//! Dependency declarations and the staged/committed service views.
//!
//! A fiber stages the currently available implementations of its declared
//! service names. While an execution is loaded, it holds the required
//! bindings it committed to in a separate view; that view is retained
//! through teardown so the old execution keeps reading its dependencies
//! after they have been withdrawn from the store.

use std::collections::HashMap;
use std::sync::Arc;

use crate::component::Inject;
use crate::fiber::ServiceImpl;

pub(crate) struct DependencyState {
    pub inject: Inject,
    /// Available implementations for the names currently declared in `inject`.
    pub staged: HashMap<String, Arc<ServiceImpl>>,
    /// Required implementations held by the active execution. `None` while no
    /// execution is loaded.
    pub committed: Option<HashMap<String, Arc<ServiceImpl>>>,
    owner_id: u64,
}

impl DependencyState {
    pub(crate) fn new(inject: Inject, owner_id: u64) -> Self {
        Self {
            inject,
            staged: HashMap::new(),
            committed: None,
            owner_id,
        }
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

    fn untrack_map(&self, map: &HashMap<String, Arc<ServiceImpl>>) {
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
            (_, Some(new)) => (true, self.staged.insert(name.to_owned(), new)),
            (Some(_), None) => (true, self.staged.remove(name)),
        }
    }

    /// Keep the current execution when every required name still resolves to
    /// the exact implementation it already holds. Removed declarations are
    /// dropped from the committed view. Returns the replaced committed map so
    /// the caller can drop it after releasing the fiber lock.
    pub(crate) fn try_commit_active(
        &mut self,
    ) -> Result<Option<HashMap<String, Arc<ServiceImpl>>>, ()> {
        let Some(prev) = self.committed.as_ref() else {
            return Err(());
        };
        let mut next = HashMap::new();
        for name in self.required_names() {
            let Some(impl_) = self.staged.get(&name) else {
                return Err(());
            };
            match prev.get(&name) {
                Some(held) if Arc::ptr_eq(held, impl_) => {
                    next.insert(name, impl_.clone());
                }
                _ => return Err(()),
            }
        }
        let old = self.committed.replace(next);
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
            let Some(impl_) = self.staged.get(&name) else {
                return false;
            };
            next.insert(name, impl_.clone());
        }
        for impl_ in next.values() {
            self.track_impl(impl_);
        }
        self.committed = Some(next);
        true
    }

    pub(crate) fn clear_execution(&mut self) -> Option<HashMap<String, Arc<ServiceImpl>>> {
        let prev = self.committed.take();
        if let Some(map) = &prev {
            self.untrack_map(map);
        }
        prev
    }

    fn epoch_from(&self, map: Option<&HashMap<String, Arc<ServiceImpl>>>) -> Option<Vec<u64>> {
        let map = map?;
        let mut out = Vec::new();
        for name in self.required_names() {
            let impl_ = map.get(&name)?;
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
