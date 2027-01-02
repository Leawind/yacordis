//! Component registry: identity-keyed runtimes aggregating installed fibers
//! (cordis `RegistryService`).

use std::any::TypeId;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, ThreadId};

use crate::component::{Component, ComponentIdentity};
use crate::context::{Context, Core, FiberHandle};
use crate::effect::{EffectHandle, attach_effect_ctx};
use crate::error::format_component_stack;
use crate::fiber::{Fiber, FiberInner, FiberState};
use crate::isolate::{IsolateLabel, ServiceKey, ServiceKeyRef, ServiceLookup};

/// Listener for errors that cannot be returned to the caller.
pub(crate) type ErrorListener = Arc<dyn Fn(&Context, &FiberHandle, &str) + Send + Sync>;

struct ErrorHook {
    id: u64,
    live: Arc<AtomicBool>,
    listener: ErrorListener,
}

/// Identity of a component in the registry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ComponentKey {
    /// Erased `Arc<dyn Component>` data pointer.
    Ptr(usize),
    /// Stateless typed component (`#[component]` unit struct).
    Type(TypeId),
    /// Explicit string key.
    Key(Arc<str>),
}

pub(crate) fn component_key(component: &Arc<dyn Component>) -> ComponentKey {
    match component.identity() {
        ComponentIdentity::Instance => {
            ComponentKey::Ptr(Arc::as_ptr(component) as *const () as usize)
        }
        ComponentIdentity::Type(type_id) => ComponentKey::Type(type_id),
        ComponentIdentity::Key(key) => ComponentKey::Key(Arc::from(key.as_ref())),
    }
}

/// Immutable identity metadata. A fiber holds a weak backlink for replacement
/// and removal, never a strong reference to its own membership list.
pub(crate) struct Runtime {
    pub key: ComponentKey,
    pub name: String,
}

/// All membership mutations are serialized by the registry lock.
struct Members {
    runtime: Arc<Runtime>,
    fibers: Vec<Arc<Fiber>>,
}

/// A metadata callback can replace its own proposed component. Only that
/// callback's thread should resolve the proposal before validation commits.
struct Proposal {
    thread: ThreadId,
    fiber: Weak<Fiber>,
    key: ComponentKey,
}

#[derive(Default)]
pub(crate) struct Registry {
    map: HashMap<ComponentKey, Members>,
    proposals: Vec<Proposal>,
    /// Exact service binding → subscribers in installation order.
    inject_index: HashMap<ServiceKey, BTreeMap<u64, Weak<Fiber>>>,
    /// Only a provider with at least one required dependency can be in
    /// a cycle. A leaf subscriber should never add work to diagnostics.
    cycle_index: BTreeMap<u64, Weak<Fiber>>,
    /// Component error listeners (upstream `ComponentRegistry` error event).
    error_hooks: Vec<ErrorHook>,
}

impl Registry {
    fn link(&mut self, key: ComponentKey, name: &str, fiber: &Arc<Fiber>) {
        let members = self.map.entry(key).or_insert_with_key(|key| Members {
            runtime: Arc::new(Runtime {
                key: key.clone(),
                name: name.to_owned(),
            }),
            fibers: Vec::new(),
        });
        *fiber.runtime.write().unwrap() = Arc::downgrade(&members.runtime);
        members.fibers.push(fiber.clone());
    }

    /// Detach exactly this membership. A stale request must never remove a
    /// different group that was subsequently created under the same key.
    fn unlink(&mut self, fiber: &Arc<Fiber>, runtime: &Arc<Runtime>) {
        let Some(members) = self.map.get_mut(&runtime.key) else {
            return;
        };
        if !Arc::ptr_eq(&members.runtime, runtime) {
            return;
        }
        members.fibers.retain(|f| !Arc::ptr_eq(f, fiber));
        if members.fibers.is_empty() {
            self.map.remove(&runtime.key);
        }
    }

    /// Called once per new fiber, after all user metadata callbacks return.
    pub fn install(
        &mut self,
        key: ComponentKey,
        fiber: &Arc<Fiber>,
        owner: Option<crate::ComponentOwner>,
    ) -> Result<(), crate::CordisError> {
        let mut inner = fiber.inner.lock().unwrap();
        if let Some(owner) = owner {
            owner.bind(fiber, inner.component_generation)?;
            inner.owner = Some(owner);
        }
        self.link(key, &fiber.name, fiber);
        self.index_cycle_candidate(fiber, &inner);
        for (name, _) in inner.deps.declarations() {
            self.subscribe(fiber, name);
        }
        Ok(())
    }

    fn index_cycle_candidate(&mut self, fiber: &Arc<Fiber>, inner: &FiberInner) {
        if !inner.provides.is_empty() && inner.deps.has_required() {
            self.cycle_index.insert(fiber.id, Arc::downgrade(fiber));
        } else {
            self.cycle_index.remove(&fiber.id);
        }
    }

    pub fn cycle_candidates(&self) -> Vec<Arc<Fiber>> {
        self.cycle_index
            .values()
            .filter_map(Weak::upgrade)
            .filter(|fiber| fiber.state() == FiberState::Pending)
            .collect()
    }

    fn subscribe(&mut self, fiber: &Arc<Fiber>, name: &str) {
        let key = ServiceKey::new(name, fiber.isolate.label(name));
        self.inject_index
            .entry(key)
            .or_default()
            .insert(fiber.id, Arc::downgrade(fiber));
    }

    fn unsubscribe(&mut self, fiber: &Fiber, name: &str) {
        let lookup = ServiceLookup(name, fiber.isolate.label(name));
        let key = &lookup as &dyn ServiceKeyRef;
        if let Some(list) = self.inject_index.get_mut(key) {
            list.remove(&fiber.id);
            if list.is_empty() {
                self.inject_index.remove(key);
            }
        }
    }

    /// Update both indexes in the same critical section as the declaration
    /// swap, even if only a required flag or a provided name changed.
    pub fn replace_declarations(
        &mut self,
        fiber: &Arc<Fiber>,
        inner: &FiberInner,
        old_names: &[String],
        new_names: &[String],
    ) {
        self.index_cycle_candidate(fiber, inner);
        if old_names == new_names {
            return;
        }
        for name in old_names {
            if !new_names.contains(name) {
                self.unsubscribe(fiber, name);
            }
        }
        for name in new_names {
            if !old_names.contains(name) {
                self.subscribe(fiber, name);
            }
        }
    }

    /// Membership owns every live subscriber. Removal unregisters subscriptions
    /// under this same lock, so readers never need to prune the list.
    pub fn injectors_of(
        &self,
        name: &str,
        label: IsolateLabel,
    ) -> impl Iterator<Item = Arc<Fiber>> + '_ {
        let lookup = ServiceLookup(name, label);
        self.inject_index
            .get(&lookup as &dyn ServiceKeyRef)
            .into_iter()
            .flat_map(|list| list.values().filter_map(Weak::upgrade))
    }

    fn fibers(&self) -> impl Iterator<Item = &Arc<Fiber>> {
        self.map.values().flat_map(|members| &members.fibers)
    }

    pub fn all_fibers(&self) -> Vec<Arc<Fiber>> {
        self.fibers().cloned().collect()
    }

    pub fn handles(&self) -> Vec<FiberHandle> {
        self.fibers()
            .map(|fiber| FiberHandle {
                id: fiber.id,
                fiber: Arc::downgrade(fiber),
            })
            .collect()
    }

    /// Capture the binding, not just the component key. While an earlier
    /// member awaits apply, a later one may move away and back to this key.
    pub fn fibers_of(&self, key: &ComponentKey) -> Option<Vec<(Arc<Fiber>, u64)>> {
        let capture = |fiber: &Arc<Fiber>| {
            let generation = fiber.inner.lock().unwrap().component_generation;
            (fiber.clone(), generation)
        };
        let mut members = self
            .map
            .get(key)
            .map(|members| members.fibers.iter().map(capture).collect::<Vec<_>>())
            .unwrap_or_default();
        let me = thread::current().id();
        for proposal in self.proposals.iter().filter(|p| p.thread == me) {
            members.retain(|(f, _)| proposal.fiber.as_ptr() != Arc::as_ptr(f));
            if &proposal.key == key {
                members.extend(proposal.fiber.upgrade().as_ref().map(capture));
            }
        }
        (!members.is_empty()).then_some(members)
    }

    /// Recheck a snapshot after acquiring the lifecycle gate. Nested
    /// replacements see only the innermost proposal for this fiber.
    pub fn propose(&mut self, fiber: &Arc<Fiber>, from: &ComponentKey, to: &ComponentKey) -> bool {
        let me = thread::current().id();
        let current = self
            .proposals
            .iter()
            .rev()
            .find(|p| p.thread == me && p.fiber.as_ptr() == Arc::as_ptr(fiber));
        let matches = match current {
            Some(p) => p.key == *from,
            None => fiber.runtime().is_some_and(|r| r.key == *from),
        };
        if matches {
            self.proposals.push(Proposal {
                thread: me,
                fiber: Arc::downgrade(fiber),
                key: to.clone(),
            });
        }
        matches
    }

    pub fn finish_proposal(&mut self, fiber: &Arc<Fiber>) {
        let me = thread::current().id();
        if let Some(index) = self
            .proposals
            .iter()
            .rposition(|p| p.thread == me && p.fiber.as_ptr() == Arc::as_ptr(fiber))
        {
            self.proposals.remove(index);
        }
    }

    /// Introspection view for `Context::installed_components`.
    pub(crate) fn summaries(&self) -> Vec<crate::context::ComponentSummary> {
        let mut out: Vec<_> = self
            .map
            .values()
            .map(|members| crate::context::ComponentSummary {
                name: Some(members.runtime.name.clone()),
                fibers: members
                    .fibers
                    .iter()
                    .map(|fiber| crate::context::FiberSummary {
                        id: fiber.id,
                        name: fiber.name.clone(),
                        state: fiber.state(),
                    })
                    .collect(),
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// A committed nested replacement supersedes every outer proposal.
    pub(crate) fn move_fiber(&mut self, fiber: &Arc<Fiber>, key: ComponentKey, name: &str) {
        self.proposals
            .retain(|p| p.fiber.as_ptr() != Arc::as_ptr(fiber));
        let Some(old) = fiber.runtime() else { return };
        if old.key != key {
            self.unlink(fiber, &old);
            self.link(key, name, fiber);
        }
    }
}

/// Remove a disposed fiber, its subscriptions and its empty group atomically.
pub(crate) fn remove_fiber(core: &Arc<Core>, fiber: &Arc<Fiber>) {
    let mut registry = core.registry.lock().unwrap();
    let Some(runtime) = fiber.runtime() else {
        return;
    };
    {
        let inner = fiber.inner.lock().unwrap();
        for (name, _) in inner.deps.declarations() {
            registry.unsubscribe(fiber, name);
        }
    }
    registry.cycle_index.remove(&fiber.id);
    registry
        .proposals
        .retain(|p| p.fiber.as_ptr() != Arc::as_ptr(fiber));
    registry.unlink(fiber, &runtime);
    *fiber.runtime.write().unwrap() = Weak::new();
}

/// Register an error listener owned by `fiber`. The listener is removed
/// when the returned effect is disposed or the fiber unloads.
pub(crate) fn on_error(ctx: &Context, fiber: &Arc<Fiber>, listener: ErrorListener) -> EffectHandle {
    let core = &ctx.core;
    let id = core.next_hook_id();
    let live = Arc::new(AtomicBool::new(true));
    {
        let mut registry = core.registry.lock().unwrap();
        registry.error_hooks.push(ErrorHook {
            id,
            live: live.clone(),
            listener,
        });
    }
    let core2 = Arc::downgrade(core);
    let handle = EffectHandle::new("ctx.on_component_error()", fiber);
    handle.push(Box::new(move || {
        live.store(false, Ordering::Release);
        let Some(core) = core2.upgrade() else {
            return;
        };
        let removed = {
            let mut registry = core.registry.lock().unwrap();
            registry
                .error_hooks
                .iter()
                .position(|hook| hook.id == id)
                .map(|index| registry.error_hooks.remove(index))
        };
        // Drop the user closure outside the registry lock so its
        // destructor may re-enter the runtime without deadlocking.
        drop(removed);
    }));
    attach_effect_ctx(ctx, fiber, handle.clone());
    handle
}

/// Report an error that cannot be returned to the caller, escaping from
/// listener failures. Listener failures are swallowed: reporting never
/// recurses or interrupts cleanup.
pub(crate) fn report_error(core: &Arc<Core>, fiber: &Arc<Fiber>, message: impl Into<String>) {
    let mut message = message.into();
    let listeners: Vec<(Arc<AtomicBool>, ErrorListener)> = {
        let registry = core.registry.lock().unwrap();
        if registry.error_hooks.is_empty() {
            return;
        }
        registry
            .error_hooks
            .iter()
            .map(|hook| (hook.live.clone(), hook.listener.clone()))
            .collect()
    };
    let stack = fiber.component_stack();
    if !stack.is_empty() && !message.contains(" (at ") {
        let formatted = format_component_stack(&stack);
        message.push_str(" (at ");
        message.push_str(&formatted);
        message.push(')');
    }
    let ctx = fiber.ctx();
    let handle = FiberHandle {
        fiber: Arc::downgrade(fiber),
        id: fiber.id,
    };
    for (live, listener) in listeners {
        if !live.load(Ordering::Acquire) {
            continue;
        }
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            listener(&ctx, &handle, &message);
        }));
    }
}

/// Report from a context whose fiber may already be gone.
pub(crate) fn report_context_error(core: &Arc<Core>, ctx: &Context, message: impl Into<String>) {
    if let Some(fiber) = ctx.fiber.upgrade() {
        report_error(core, &fiber, message);
    }
}
