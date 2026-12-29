//! Service registry: provide / set / get / notify (cordis `ReflectService`).
//!
//! Services live in a copy-on-write store keyed by `(name, isolate label)`;
//! reads are wait-free and allocation-free. Each entry records the owning
//! fiber so withdrawing the provider reverts the registration and deactivates
//! dependents.

use std::any::Any;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use arc_swap::ArcSwap;
use serde_json::Value;

use crate::async_rt::AsyncSignal;
use crate::context::{Context, Core, IsolateLabel, ServiceKey, ServiceKeyRef, ServiceLookup};
use crate::effect::{EffectHandle, attach_effect_ctx};
use crate::error::CordisError;
use crate::events;
use crate::fiber::{Fiber, InterceptValue, ServiceImpl, drive_ops};
use crate::service::InterceptableService;

/// Provide a service from `ctx`'s fiber, within `ctx`'s isolation group.
/// The withdrawal disposer routes into the fiber's current effect batch
/// (i.e. the component body that called us).
pub(crate) fn provide(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    value: Arc<dyn Any + Send + Sync>,
) -> Result<(), CordisError> {
    provide_checked(core, ctx, fiber, name, value, None)
}

pub(crate) fn provide_checked(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    value: Arc<dyn Any + Send + Sync>,
    check: Option<crate::service::ServiceCheck>,
) -> Result<(), CordisError> {
    let label = ctx.isolate_label(&name);
    check_service_value(core, &name, label, &value)?;
    let name_arc: Arc<str> = Arc::from(name.as_str());
    let impl_ = Arc::new(ServiceImpl {
        uid: crate::fiber::next_service_uid(),
        name: name.clone(),
        value: ArcSwap::from_pointee(value),
        check,
        check_revision: Default::default(),
        owner: Arc::downgrade(fiber),
        owner_id: fiber.id,
        owner_name: fiber.name.clone(),
        label,
        dependents: Mutex::new(std::collections::HashSet::new()),
        dependents_signal: AsyncSignal::new(),
    });
    let key = ServiceKey::new(name_arc, label);

    crate::provision::publish(core, key, impl_.clone())?;

    fiber.note_provided(&name, label, impl_.clone());

    let handle = EffectHandle::new(format!("ctx.provide({name})"), fiber);
    let disposer: crate::effect::Disposer = {
        let core = Arc::downgrade(core);
        let fiber = Arc::downgrade(fiber);
        let impl_ = impl_.clone();
        Box::new(move || {
            if let Some(core) = core.upgrade() {
                withdraw(&core, &fiber, &impl_);
            }
        })
    };
    handle.push(disposer);
    attach_effect_ctx(ctx, fiber, handle);

    // Providing while already active (e.g. from an event listener) takes
    // effect immediately; during a body run, activation notifies instead.
    if fiber.is_ready() {
        notify(core, &[(name, label)]);
    }
    Ok(())
}

/// Remove the given provisions of one fiber from the store and return the
/// service keys that actually changed. Used when a provider starts unloading,
/// before its dependent cleanup runs.
pub(crate) fn withdraw_provisions(
    core: &Arc<Core>,
    provisions: &[Arc<ServiceImpl>],
) -> Vec<(String, IsolateLabel)> {
    if provisions.is_empty() {
        return Vec::new();
    }
    let mut touched = Vec::new();
    core.store.update(|store| {
        for impl_ in provisions {
            let lookup = ServiceLookup(&impl_.name, impl_.label);
            let matches = store
                .get(&lookup as &dyn ServiceKeyRef)
                .map(|current| Arc::ptr_eq(current, impl_))
                .unwrap_or(false);
            if matches {
                store.remove(&lookup as &dyn ServiceKeyRef);
                touched.push((impl_.name.clone(), impl_.label));
            }
        }
    });
    touched
}

fn withdraw(core: &Arc<Core>, fiber: &Weak<Fiber>, impl_: &Arc<ServiceImpl>) {
    // A withdrawn provider whose fiber is already gone has nothing left
    // to withdraw: its store entry and notification both die with it.
    let Some(owner) = fiber.upgrade() else {
        return;
    };
    let key = ServiceKey::new(impl_.name.as_str(), impl_.label);
    // A normal unload already withdrew the entire batch. Avoid cloning
    // the store once more per disposer in that common case.
    let removed = core
        .store
        .get(&key)
        .is_some_and(|current| Arc::ptr_eq(&current, impl_))
        && core.store.update(|store| {
            if store
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, impl_))
            {
                store.remove(&key);
                true
            } else {
                false
            }
        });
    if removed {
        notify(core, &[(impl_.name.clone(), impl_.label)]);
    }
    impl_.wait_for_dependents(&crate::fiber::active_fiber_lifecycles());
    owner.note_withdrawn(impl_);
    crate::provision::withdrawn(core, &key);
}

/// Replace the value of a service owned by the current fiber.
pub(crate) fn set(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    value: Arc<dyn Any + Send + Sync>,
) -> Result<(), CordisError> {
    let label = ctx.isolate_label(name);
    let Some(impl_) = core.store_impl(name, label) else {
        let key = ServiceKey::new(name, label);
        let reserved = core.claims.lock().unwrap().owns(&key, ctx.fiber_id);
        if !reserved {
            return Err(CordisError::NotProvided {
                name: name.to_owned(),
            });
        }
        let fiber = ctx.active_fiber("publish a declared service")?;
        return provide(core, ctx, &fiber, name.to_owned(), value);
    };
    let owner = impl_
        .owner
        .upgrade()
        .ok_or_else(|| CordisError::NotProvided {
            name: name.to_owned(),
        })?;
    if ctx.fiber_id != owner.id || !ctx.fiber_alive() {
        return Err(CordisError::ForeignService {
            name: name.to_owned(),
            owner: impl_.owner_name.clone(),
        });
    }
    check_service_value(core, name, label, &value)?;
    let recheck =
        impl_.check.is_some() || impl_.get_value().as_ref().type_id() != value.as_ref().type_id();
    impl_.set_value(value);
    if recheck && owner.is_ready() {
        ctx.notify_service(name);
    }
    Ok(())
}

fn resolve_declared(ctx: &Context, name: &str, label: IsolateLabel) -> Option<Arc<ServiceImpl>> {
    let own = ctx.fiber.upgrade()?;
    if let Some(impl_) = own.resolve_own_impl(name, label) {
        return Some(impl_);
    }
    let mut current = own.parent.as_ref().and_then(Weak::upgrade);
    let mut hops = 0;
    while let Some(fiber) = current {
        if let Some(impl_) = fiber.resolve_committed_impl(name, label) {
            return Some(impl_);
        }
        current = fiber.parent.as_ref().and_then(Weak::upgrade);
        hops += 1;
        if hops > 4096 {
            break;
        }
    }
    None
}

/// Resolve a service: declared/provided bindings retained by the requesting
/// fiber chain win (so an unloading execution still reads its old declared
/// dependencies); otherwise the store entry under the context's isolation
/// label must belong to a ready provider or to the requesting fiber itself.
pub(crate) fn resolve(core: &Arc<Core>, ctx: &Context, name: &str) -> Option<Arc<ServiceImpl>> {
    let label = ctx.isolate_label(name);
    if core.active_committed_fibers.load(Ordering::Acquire) > 0 {
        if let Some(impl_) = resolve_declared(ctx, name, label) {
            return Some(impl_);
        }
    } else if let Some(own) = ctx.fiber.upgrade() {
        if own.has_provisions() {
            if let Some(impl_) = own.resolve_own_impl(name, label) {
                return Some(impl_);
            }
        }
    }
    let impl_ = core.store_impl(name, label)?;
    let owner = impl_.owner.upgrade()?;
    if owner.is_ready() || (ctx.fiber_id == owner.id && ctx.fiber_alive()) {
        Some(impl_)
    } else {
        None
    }
}

pub(crate) fn resolve_value(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
) -> Option<Arc<dyn Any + Send + Sync>> {
    let base = resolve(core, ctx, name).map(|impl_| impl_.get_value())?;
    if core.active_intercept_entries.load(Ordering::Acquire) == 0 || !base.is::<Value>() {
        return Some(base);
    }
    apply_intercepts(core, ctx, name, base)
}

/// Register a JSON intercept override on the current fiber. The entry is an
/// effect: unloading the fiber removes only its own entry, restoring any
/// earlier override on the same fiber. Only JSON services observe this channel.
pub(crate) fn set_intercept(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    value: Value,
) -> Result<(), CordisError> {
    push_intercept_entry(
        core,
        ctx,
        fiber,
        Arc::from(name.as_str()),
        InterceptValue::Json(value),
        format!("ctx.intercept({name})"),
    )
}

/// Register a strongly-typed intercept metadata override for an
/// [`InterceptableService`].
pub(crate) fn set_service_intercept<S: InterceptableService>(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    value: S::Intercept,
) -> Result<(), CordisError> {
    push_intercept_entry(
        core,
        ctx,
        fiber,
        Arc::from(S::NAME),
        InterceptValue::Typed(Arc::new(value)),
        format!("ctx.intercept_service({})", S::NAME),
    )
}

fn push_intercept_entry(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: Arc<str>,
    value: InterceptValue,
    label: String,
) -> Result<(), CordisError> {
    let id = core.next_hook_id();
    let key = ServiceKey::new(name.clone(), ctx.isolate_label(&name));
    fiber.push_intercept(core, key.clone(), id, value);
    let handle = EffectHandle::new(label, fiber);
    let cleanup_fiber = Arc::downgrade(fiber);
    let cleanup_core = Arc::downgrade(core);
    handle.push(Box::new(move || {
        if let Some(fiber) = cleanup_fiber.upgrade() {
            fiber.remove_intercept(cleanup_core.upgrade().as_deref(), &key, id);
        }
    }));
    attach_effect_ctx(ctx, fiber, handle);
    Ok(())
}

/// Collect and merge typed intercept layers for an [`InterceptableService`],
/// ordered from farthest ancestor (lowest precedence) to nearest fiber
/// (highest precedence).
pub(crate) fn resolve_service_intercept<S: InterceptableService>(
    core: &Arc<Core>,
    ctx: &Context,
) -> Option<S::Intercept> {
    if core.active_intercept_entries.load(Ordering::Acquire) == 0 {
        return None;
    }
    let mut collected: Vec<Arc<S::Intercept>> = Vec::new();
    let label = ctx.isolate_label(S::NAME);
    let mut current = ctx.fiber.upgrade();
    let mut hops = 0;
    while let Some(fiber) = current {
        if let Some(InterceptValue::Typed(any)) = fiber.get_intercept(S::NAME, label) {
            if let Ok(typed) = any.downcast::<S::Intercept>() {
                collected.push(typed);
            }
        }
        current = fiber.parent.as_ref().and_then(Weak::upgrade);
        hops += 1;
        if hops > 4096 {
            break;
        }
    }
    if collected.is_empty() {
        return None;
    }
    let refs: Vec<&S::Intercept> = collected.iter().rev().map(|v| v.as_ref()).collect();
    Some(S::merge_intercept(&refs))
}

/// Register a value schema for a JSON service. Every provide/set in this
/// fiber's isolation group must satisfy the active schema. The
/// registration is an effect that removes only its own entry on dispose.
pub(crate) fn provide_schema(
    core: &Arc<Core>,
    ctx: &Context,
    fiber: &Arc<Fiber>,
    name: String,
    schema: crate::schema::Schema,
) -> Result<(), CordisError> {
    let label = ctx.isolate_label(&name);
    let key = ServiceKey::new(name.as_str(), label);
    let id = core.next_hook_id();
    core.service_schemas.update(|schemas| {
        schemas.entry(key.clone()).or_default().push((id, schema));
    });
    let handle = EffectHandle::new(format!("ctx.provide_schema({name})"), fiber);
    let core = Arc::downgrade(core);
    handle.push(Box::new(move || {
        let Some(core) = core.upgrade() else {
            return;
        };
        core.service_schemas.update(|schemas| {
            if let Some(stack) = schemas.get_mut(&key) {
                stack.retain(|(entry_id, _)| *entry_id != id);
                if stack.is_empty() {
                    schemas.remove(&key);
                }
            }
        });
    }));
    attach_effect_ctx(ctx, fiber, handle);
    Ok(())
}

/// Enforce a registered service value schema (JSON services only —
/// typed services bypass, mirroring intercepts).
fn check_service_value(
    core: &Arc<Core>,
    name: &str,
    label: IsolateLabel,
    value: &Arc<dyn Any + Send + Sync>,
) -> Result<(), CordisError> {
    if core.service_schemas.is_empty() {
        return Ok(());
    }
    let schema = {
        let lookup = ServiceLookup(name, label);
        core.service_schemas
            .load()
            .get(&lookup as &dyn ServiceKeyRef)
            .and_then(|stack| stack.last().map(|(_, schema)| schema.clone()))
    };
    let Some(schema) = schema else {
        return Ok(());
    };
    let Ok(json_value) = value.clone().downcast::<Value>() else {
        return Ok(());
    };
    let diagnostics = schema.validate(&json_value);
    if diagnostics.is_empty() {
        return Ok(());
    }
    Err(CordisError::ComponentError(crate::error::ComponentError(
        format!(
            "service `{name}` rejected: {}",
            diagnostics
                .iter()
                .map(|d| d.to_string())
                .collect::<Vec<_>>()
                .join("; ")
        )
        .into(),
    )))
}

/// Collect JSON intercept values for `name` along the fiber chain, nearest
/// fiber first.
fn collect_intercepts(ctx: &Context, name: &str) -> Vec<Value> {
    let mut values = Vec::new();
    let label = ctx.isolate_label(name);
    let mut current = ctx.fiber.upgrade();
    let mut hops = 0;
    while let Some(fiber) = current {
        if let Some(InterceptValue::Json(value)) = fiber.get_intercept(name, label) {
            values.push(value);
        }
        current = fiber.parent.as_ref().and_then(Weak::upgrade);
        hops += 1;
        if hops > 4096 {
            // Malformed parent chain: stop rather than spin forever.
            break;
        }
    }
    values
}

/// Intercept view (upstream PR #90/#206 + `Config.merge` parity): JSON
/// services are merged with the intercept layers along the fiber chain,
/// nearest fiber winning. Nested objects merge recursively (using a
/// registered `provide_schema` when present); non-object layers replace.
fn apply_intercepts(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
    base: Arc<dyn Any + Send + Sync>,
) -> Option<Arc<dyn Any + Send + Sync>> {
    let layers = collect_intercepts(ctx, name);
    if layers.is_empty() {
        return Some(base);
    }
    let Ok(base_value) = base.clone().downcast::<Value>() else {
        return Some(base);
    };
    let schema = if core.service_schemas.is_empty() {
        None
    } else {
        let lookup = ServiceLookup(name, ctx.isolate_label(name));
        core.service_schemas
            .load()
            .get(&lookup as &dyn ServiceKeyRef)
            .and_then(|stack| stack.last().map(|(_, s)| s.clone()))
    };
    // Fold farthest → nearest so the nearest fiber wins.
    let mut merged = (*base_value).clone();
    for layer in layers.iter().rev() {
        merged = match &schema {
            Some(s) => s.merge(&merged, layer),
            None => crate::schema::merge_config(&merged, layer),
        };
    }
    Some(Arc::new(merged))
}

/// Recompute dependencies of every fiber injecting any of the touched
/// `(name, label)` services, drive their activation transitions, and
/// announce each change on `internal/service`. Fibers in other isolation
/// groups are never disturbed.
pub(crate) fn notify(core: &Arc<Core>, touched: &[(String, IsolateLabel)]) {
    // Activation changes readiness without replacing the implementation.
    // Invalidate observations made before that transition, including those
    // suspended in a user-supplied check on another dependency.
    for (name, label) in touched {
        if let Some(binding) = core.store_impl(name, *label) {
            binding.check_revision.fetch_add(1, Ordering::AcqRel);
        }
    }
    // Each key already has subscribers ordered by fiber id. For a batch,
    // gather only the exact bindings touched on each fiber and refresh once.
    let mut targets = {
        let registry = core.registry.lock().unwrap();
        let mut out = Vec::new();
        for (name, label) in touched {
            out.extend(
                registry
                    .injectors_of(name, *label)
                    .map(|fiber| (fiber, name)),
            );
        }
        out
    };
    if touched.len() > 1 {
        targets.sort_by_key(|(fiber, _)| fiber.id);
    }
    let mut ops = Vec::new();
    for group in targets.chunk_by(|a, b| a.0.id == b.0.id) {
        let fiber = &group[0].0;
        if fiber.stage_services(core, group.iter().map(|(_, name)| *name)) {
            ops.extend(fiber.refresh_ops());
        }
    }
    drop(targets);
    drive_ops(ops);

    for (name, label) in touched {
        events::emit_service(core, name, *label);
    }

    // Service availability changed: pending fibers may now form (or
    // break) a declared-provides dependency cycle.
    crate::diagnose::report_cycles(core);
}
