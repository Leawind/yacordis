//! Component registry: identity-keyed runtimes aggregating installed fibers
//! (cordis `RegistryService`).

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::component::{Component, ComponentIdentity};
use crate::context::{Context, Core, FiberHandle};
use crate::effect::{EffectHandle, attach_effect};
use crate::error::format_component_stack;
use crate::fiber::Fiber;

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

pub(crate) struct Runtime {
    pub key: ComponentKey,
    /// Component name, reported by [`Registry::summaries`].
    pub name: String,
    pub fibers: Mutex<Vec<Arc<Fiber>>>,
}

#[derive(Default)]
pub(crate) struct Registry {
    map: HashMap<ComponentKey, Arc<Runtime>>,
    /// name → fibers injecting it (required or optional). Notify walks
    /// this index; entries are weak and
    /// pruned on sight, disposal unregisters explicitly.
    inject_index: HashMap<String, Vec<Weak<Fiber>>>,
    /// Component error listeners (upstream `ComponentRegistry` error event).
    error_hooks: Vec<ErrorHook>,
}

impl Registry {
    pub fn entry(&mut self, key: ComponentKey, name: String) -> Arc<Runtime> {
        self.map
            .entry(key.clone())
            .or_insert_with(|| {
                Arc::new(Runtime {
                    key,
                    name,
                    fibers: Mutex::new(Vec::new()),
                })
            })
            .clone()
    }

    /// Index a fiber under every name it injects. Called at install and
    /// whenever `replace_component` swaps the declared inject.
    pub fn register_injects(&mut self, fiber: &Arc<Fiber>) {
        for (name, _) in fiber.inject_names() {
            let list = self.inject_index.entry(name).or_default();
            if !list
                .iter()
                .any(|weak| weak.upgrade().as_ref().map(|f| f.id) == Some(fiber.id))
            {
                list.push(Arc::downgrade(fiber));
            }
        }
    }

    /// Update the index after a fiber's declaration changes. Uses the name
    /// lists captured around the declaration swap so stale entries are
    /// removed even though the fiber already exposes its new inject.
    pub fn replace_injects(
        &mut self,
        fiber: &Arc<Fiber>,
        old_names: &[String],
        new_names: &[String],
    ) {
        for name in old_names {
            if new_names.iter().any(|other| other == name) {
                continue;
            }
            if let Some(list) = self.inject_index.get_mut(name.as_str()) {
                list.retain(|weak| weak.upgrade().as_ref().map(|f| f.id) != Some(fiber.id));
                if list.is_empty() {
                    self.inject_index.remove(name.as_str());
                }
            }
        }
        for name in new_names {
            if old_names.iter().any(|other| other == name) {
                continue;
            }
            let list = self.inject_index.entry(name.clone()).or_default();
            if !list
                .iter()
                .any(|weak| weak.upgrade().as_ref().map(|f| f.id) == Some(fiber.id))
            {
                list.push(Arc::downgrade(fiber));
            }
        }
    }

    /// Drop a fiber from the inject index (dispose, or inject swap).
    pub fn unregister_fiber(&mut self, fiber: &Arc<Fiber>) {
        for (name, _) in fiber.inject_names() {
            if let Some(list) = self.inject_index.get_mut(name.as_str()) {
                list.retain(|weak| weak.upgrade().as_ref().map(|f| f.id) != Some(fiber.id));
                if list.is_empty() {
                    self.inject_index.remove(name.as_str());
                }
            }
        }
    }

    /// Fibers injecting `name`, with stale weak entries pruned.
    pub fn injectors_of(&mut self, name: &str) -> Vec<Arc<Fiber>> {
        let Some(list) = self.inject_index.get_mut(name) else {
            return Vec::new();
        };
        list.retain(|weak| weak.upgrade().is_some());
        if list.is_empty() {
            self.inject_index.remove(name);
            return Vec::new();
        }
        list.iter().filter_map(|weak| weak.upgrade()).collect()
    }

    pub fn all_fibers(&self) -> Vec<Arc<Fiber>> {
        let mut out = Vec::new();
        for runtime in self.map.values() {
            out.extend(runtime.fibers.lock().unwrap().iter().cloned());
        }
        out
    }

    /// Snapshot of the fibers installed from one component identity.
    pub fn fibers_of(&self, key: &ComponentKey) -> Option<Vec<Arc<Fiber>>> {
        self.map
            .get(key)
            .map(|runtime| runtime.fibers.lock().unwrap().clone())
    }

    /// Introspection view for `Context::installed_components`.
    pub(crate) fn summaries(&self) -> Vec<crate::context::ComponentSummary> {
        let mut out: Vec<_> = self
            .map
            .values()
            .map(|runtime| crate::context::ComponentSummary {
                name: Some(runtime.name.clone()),
                fibers: runtime
                    .fibers
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|fiber| crate::context::FiberSummary {
                        id: fiber.id,
                        name: fiber.name.clone(),
                        state: fiber.state(),
                    })
                    .collect(),
            })
            .collect();
        out.sort_by_key(|summary| summary.name.clone().unwrap_or_default());
        out
    }

    fn remove(&mut self, key: &ComponentKey) {
        self.map.remove(key);
    }
}

/// Remove a disposed fiber from its runtime and the inject index; drop
/// the runtime entry when the last fiber goes away.
pub(crate) fn remove_fiber(core: &Arc<Core>, fiber: &Arc<Fiber>) {
    let runtime = match fiber.runtime() {
        Some(runtime) => runtime,
        None => return,
    };
    // Lock discipline: registry before per-runtime fiber lists — the same
    // order as the introspection paths, never the reverse.
    let mut registry = core.registry.lock().unwrap();
    registry.unregister_fiber(fiber);
    let now_empty = {
        let mut fibers = runtime.fibers.lock().unwrap();
        fibers.retain(|f| !Arc::ptr_eq(f, fiber));
        fibers.is_empty()
    };
    if now_empty {
        // Re-check under the registry lock: a concurrent install may have
        // added a fiber to this runtime in the meantime.
        if runtime.fibers.lock().unwrap().is_empty() {
            registry.remove(&runtime.key);
        }
    }
}

/// Move a fiber to the runtime of its (new) component identity
/// (`registry.replace` bookkeeping). The old runtime entry is dropped
/// when the last fiber leaves it. No-op when the identity is unchanged.
pub(crate) fn move_fiber(
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    new_key: ComponentKey,
    new_name: String,
) {
    if fiber.runtime().is_some_and(|old| old.key == new_key) {
        return;
    }
    let new_runtime = {
        let mut registry = core.registry.lock().unwrap();
        registry.entry(new_key, new_name)
    };
    if let Some(old) = fiber.runtime() {
        if old.key != new_runtime.key {
            let now_empty = {
                let mut fibers = old.fibers.lock().unwrap();
                fibers.retain(|f| !Arc::ptr_eq(f, fiber));
                fibers.is_empty()
            };
            if now_empty {
                let mut registry = core.registry.lock().unwrap();
                // Re-check under the registry lock: a concurrent install
                // may have added a fiber to this runtime in the meantime.
                if old.fibers.lock().unwrap().is_empty() {
                    registry.remove(&old.key);
                }
            }
        }
    }
    *fiber.runtime.write().unwrap() = Some(new_runtime.clone());
    let mut fibers = new_runtime.fibers.lock().unwrap();
    if !fibers.iter().any(|f| Arc::ptr_eq(f, fiber)) {
        fibers.push(fiber.clone());
    }
}

/// Register an error listener owned by `fiber`. The listener is removed
/// when the returned effect is disposed or the fiber unloads.
pub(crate) fn on_error(
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    listener: ErrorListener,
) -> EffectHandle {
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
    attach_effect(fiber, handle.clone());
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
