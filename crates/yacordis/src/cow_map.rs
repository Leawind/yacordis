//! Copy-on-write map with wait-free reads and serialized writes.
//!
//! Writes clone the map under a mutex, swap the snapshot atomically, and
//! drop the previous snapshot *after* releasing the write lock so value
//! destructors can safely re-enter the runtime.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use arc_swap::{ArcSwap, Guard};

pub(crate) struct CowMap<K, V> {
    write: Mutex<()>,
    snap: ArcSwap<HashMap<K, V>>,
}

impl<K, V> Default for CowMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> CowMap<K, V> {
    pub(crate) fn new() -> Self {
        Self {
            write: Mutex::new(()),
            snap: ArcSwap::from_pointee(HashMap::new()),
        }
    }

    pub(crate) fn load(&self) -> Guard<Arc<HashMap<K, V>>> {
        self.snap.load()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.snap.load().is_empty()
    }
}

impl<K, V> CowMap<K, V>
where
    K: Eq + Hash,
{
    pub(crate) fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
        V: Clone,
    {
        self.snap.load().get(key).cloned()
    }

    pub(crate) fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.snap.load().contains_key(key)
    }
}

impl<K, V> CowMap<K, V>
where
    K: Clone,
    V: Clone,
{
    pub(crate) fn update<R>(&self, f: impl FnOnce(&mut HashMap<K, V>) -> R) -> R {
        let (result, old) = {
            let _guard = self.write.lock().unwrap();
            let current = self.snap.load_full();
            let mut next = (*current).clone();
            let result = f(&mut next);
            let old = self.snap.swap(Arc::new(next));
            (result, old)
        };
        // Drop previous snapshot outside the write lock so value destructors
        // may re-enter the map or runtime without deadlocking.
        drop(old);
        result
    }
}
