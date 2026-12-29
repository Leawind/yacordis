//! Service labels, per-context isolation boundaries and borrowing store keys.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// An opaque label for sharing one service between independent contexts.
///
/// Copy the label into each [`crate::Context::isolate_with`] call for the same
/// service. Labels have meaning only within a runtime. Each service name
/// has its own namespace, so a label can never alias two different names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IsolateLabel(u64);

impl IsolateLabel {
    pub(crate) const SHARED: Self = Self(0);

    /// Create a fresh label, distinct from the default shared group.
    pub fn new() -> Self {
        Self(Self::reserve(1))
    }

    fn reserve(count: u64) -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut start = NEXT.load(Ordering::Relaxed);
        loop {
            let end = start
                .checked_add(count)
                .expect("isolation labels exhausted");
            match NEXT.compare_exchange_weak(start, end, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return start,
                Err(current) => start = current,
            }
        }
    }
}

impl Default for IsolateLabel {
    /// Create a fresh label, equivalent to [`IsolateLabel::new`].
    fn default() -> Self {
        Self::new()
    }
}

/// Maps a bridge's local 32-bit identifiers to isolation labels.
///
/// Create one namespace per independent source of identifiers (for example,
/// an IPC session). Each namespace reserves a disjoint range of IDs without
/// allocating a table or retaining any of the guest's labels.
#[derive(Clone, Copy, Debug)]
pub struct IsolateNamespace(u64);

impl IsolateNamespace {
    /// Create a new namespace, independent of all existing labels.
    pub fn new() -> Self {
        Self(IsolateLabel::reserve(1 << 32))
    }

    /// The same local ID always denotes the same label within this namespace.
    pub fn label(&self, id: u32) -> IsolateLabel {
        IsolateLabel(self.0 + u64::from(id))
    }
}

impl Default for IsolateNamespace {
    fn default() -> Self {
        Self::new()
    }
}

// Rejoining a label shares the service, but does not inherit an ancestor's
// committed dependency through an explicit isolation boundary.
#[derive(Clone, Copy)]
struct Isolation {
    label: IsolateLabel,
    boundary: IsolateLabel,
}

/// Name → isolation map, carried by contexts and captured by fibers at
/// install time. Un-isolated contexts allocate nothing.
#[derive(Clone, Default)]
pub(crate) struct IsolateMap(Option<Arc<HashMap<Arc<str>, Isolation>>>);

impl IsolateMap {
    pub(crate) fn label(&self, name: &str) -> IsolateLabel {
        self.0
            .as_ref()
            .and_then(|map| map.get(name))
            .map_or(IsolateLabel::SHARED, |slot| slot.label)
    }

    pub(crate) fn same_scope(&self, other: &Self, name: &str) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) if Arc::ptr_eq(a, b) => true,
            _ => {
                let boundary = |m: &Self| {
                    m.0.as_ref()
                        .and_then(|map| map.get(name))
                        .map(|s| s.boundary)
                };
                boundary(self) == boundary(other)
            }
        }
    }

    pub(crate) fn isolated(&self, name: &str, label: Option<IsolateLabel>) -> Self {
        let boundary = IsolateLabel::new();
        let isolation = Isolation {
            label: label.unwrap_or(boundary),
            boundary,
        };
        let mut labels = self.0.as_deref().cloned().unwrap_or_default();
        if let Some(slot) = labels.get_mut(name) {
            *slot = isolation;
        } else {
            labels.insert(Arc::from(name), isolation);
        }
        Self(Some(Arc::new(labels)))
    }
}

/// Borrowed view over a `(name, label)` store key so lookups never allocate.
pub(crate) trait ServiceKeyRef {
    fn name(&self) -> &str;
    fn label(&self) -> IsolateLabel;
}

impl PartialEq for dyn ServiceKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.label() == other.label() && self.name() == other.name()
    }
}

impl Eq for dyn ServiceKeyRef + '_ {}

impl Hash for dyn ServiceKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.label().hash(state);
        self.name().hash(state);
    }
}

/// Store key: a service name **within one isolation group**.
#[derive(Clone, Debug)]
pub(crate) struct ServiceKey {
    pub name: Arc<str>,
    pub label: IsolateLabel,
}

impl ServiceKey {
    pub(crate) fn new(name: impl Into<Arc<str>>, label: IsolateLabel) -> Self {
        Self {
            name: name.into(),
            label,
        }
    }
}

impl ServiceKeyRef for ServiceKey {
    fn name(&self) -> &str {
        &self.name
    }

    fn label(&self) -> IsolateLabel {
        self.label
    }
}

impl PartialEq for ServiceKey {
    fn eq(&self, other: &Self) -> bool {
        (self as &dyn ServiceKeyRef) == (other as &dyn ServiceKeyRef)
    }
}

impl Eq for ServiceKey {}

impl Hash for ServiceKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self as &dyn ServiceKeyRef).hash(state);
    }
}

impl<'a> Borrow<dyn ServiceKeyRef + 'a> for ServiceKey {
    fn borrow(&self) -> &(dyn ServiceKeyRef + 'a) {
        self
    }
}

pub(crate) struct ServiceLookup<'a>(pub(crate) &'a str, pub(crate) IsolateLabel);

impl ServiceKeyRef for ServiceLookup<'_> {
    fn name(&self) -> &str {
        self.0
    }

    fn label(&self) -> IsolateLabel {
        self.1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::hash_map::DefaultHasher;

    #[test]
    fn service_key_and_lookup_hash_identically() {
        let label = IsolateLabel::new();
        let owned = ServiceKey::new("database", label);
        let lookup = ServiceLookup("database", label);
        let mut h1 = DefaultHasher::new();
        owned.hash(&mut h1);
        let mut h2 = DefaultHasher::new();
        (&lookup as &dyn ServiceKeyRef).hash(&mut h2);
        assert_eq!(h1.finish(), h2.finish());

        let mut map = HashMap::new();
        map.insert(owned, 42usize);
        assert_eq!(map.get(&lookup as &dyn ServiceKeyRef), Some(&42));
        let other_label = ServiceLookup("database", IsolateLabel::SHARED);
        assert_eq!(map.get(&other_label as &dyn ServiceKeyRef), None);
    }
}
