//! Service registry: set / get / notify (cordis `ReflectService`).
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

pub(crate) struct Publication {
    pub(crate) data: Arc<dyn Any + Send + Sync>,
    // An RPC endpoint must outlive the effect that wrote the metadata and
    // retire with that value, including when replaced by an ordinary write.
    _endpoint: Option<Box<events::Subscription>>,
}

pub(crate) enum Write {
    Plain,
    Checked(crate::service::ServiceCheck),
    Rpc(String, events::HookFn),
}

/// A value belongs to the execution of the fiber that reserved its name.
/// The fiber lock serializes first writes with each other and with withdrawal.
/// Once that lock is released the value destructor and consumers can re-enter.
pub(crate) fn set(
    ctx: &Context,
    name: &str,
    value: Arc<dyn Any + Send + Sync>,
    write: Write,
) -> Result<(), CordisError> {
    let core = &ctx.core;
    let label = ctx.isolate_label(name);
    let fiber = ctx.current_fiber().ok_or(CordisError::InactiveContext {
        action: "set a service",
        fiber: None,
    })?;
    check_service_value(core, name, label, &value)?;
    let publish = || {
        let (check, endpoint) = match write {
            Write::Plain => (None, None),
            Write::Checked(check) => (Some(check), None),
            Write::Rpc(event, handler) => (
                None,
                Some(Box::new(events::rpc_subscription(
                    ctx, &fiber, &event, handler,
                ))),
            ),
        };
        (
            Arc::new(Publication {
                data: value,
                _endpoint: endpoint,
            }),
            check,
        )
    };
    let mut inner = fiber.lock_inner();
    if !inner.is_live() || !inner.claims.granted() {
        return Err(CordisError::InactiveContext {
            action: "set a service",
            fiber: Some(fiber.name.clone()),
        });
    }
    let ready = inner.is_ready();
    if let Some(binding) = core.store_impl(name, label) {
        if binding.owner_id != fiber.id {
            drop(inner);
            return Err(CordisError::ForeignService {
                name: name.into(),
                owner: binding.owner_name.clone(),
            });
        }
        let (publication, check) = publish();
        if let Some(check) = check {
            let _ = binding.check.set(check);
        }
        let ty = publication.data.as_ref().type_id();
        let previous = binding.value.swap(publication);
        let recheck = binding.check.get().is_some() || previous.data.as_ref().type_id() != ty;
        drop(inner);
        drop(previous);
        if ready && recheck {
            ctx.notify_service(name);
        }
        return Ok(());
    }

    let key = core
        .claims
        .lock()
        .unwrap()
        .owned_key(name, label, fiber.id)?;
    let (publication, check) = publish();
    let binding = Arc::new(ServiceImpl {
        uid: crate::fiber::next_service_uid(),
        name: name.to_owned(),
        value: ArcSwap::from(publication),
        check: check.map(Into::into).unwrap_or_default(),
        check_revision: Default::default(),
        owner: Arc::downgrade(&fiber),
        owner_id: fiber.id,
        owner_name: fiber.name.clone(),
        label,
        dependents: Mutex::new(std::collections::HashSet::new()),
        dependents_signal: AsyncSignal::new(),
    });
    inner.provisions.push(binding.clone());
    core.store.update(|store| {
        store.insert(key, binding);
    });
    drop(inner);
    if ready {
        ctx.notify_service(name);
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

/// Register a value schema for a JSON service. Every write in this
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
