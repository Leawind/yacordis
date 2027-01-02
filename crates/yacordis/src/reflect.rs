//! Service registry: set / get / notify (cordis `ReflectService`).
//!
//! Services live in a copy-on-write store keyed by `(name, isolate label)`;
//! reads are wait-free and allocation-free. Each entry records the owning
//! fiber so withdrawing the provider reverts the registration and deactivates
//! dependents.

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arc_swap::ArcSwapOption;
use serde_json::Value;

use crate::async_rt::AsyncSignal;
use crate::context::{Context, Core};
use crate::effect::{EffectHandle, attach_effect_ctx};
use crate::error::CordisError;
use crate::events;
use crate::fiber::{Fiber, InterceptValue, ServiceImpl, drive_ops};
use crate::isolate::{IsolateLabel, ServiceKey, ServiceKeyRef, ServiceLookup};
use crate::provision::Withdrawal;
use crate::service::InterceptableService;

pub(crate) struct Publication {
    pub(crate) data: Arc<dyn Any + Send + Sync>,
    // An RPC endpoint must outlive the effect that wrote the metadata and
    // retire with that value, including when replaced by an ordinary write.
    pub(crate) endpoint: Option<Box<events::RpcEndpoint>>,
}

/// Whichever happens first wins. Withdrawal before the write stores None,
/// otherwise the write stores a weak reference to its exact publication.
pub(crate) type PublicationReceipt = OnceLock<Option<Weak<Publication>>>;

pub(crate) enum Write {
    Plain,
    Checked(crate::service::ServiceCheck),
    Rpc(String, events::HookFn),
}

/// A name-only dependency tracks the execution, even before its first
/// assignment. Install the entire set in one store update.
pub(crate) fn install_slots(
    core: &Arc<Core>,
    fiber: &Arc<Fiber>,
    keys: &[ServiceKey],
) -> Vec<Arc<ServiceImpl>> {
    if keys.is_empty() {
        return Vec::new();
    }
    let slots: Vec<_> = keys
        .iter()
        .map(|key| {
            Arc::new(ServiceImpl {
                uid: crate::fiber::next_service_uid(),
                name: key.name.to_string(),
                value: ArcSwapOption::empty(),
                check: Default::default(),
                check_revision: Default::default(),
                owner: Arc::downgrade(fiber),
                owner_id: fiber.id,
                owner_name: fiber.name.clone(),
                label: key.label,
                dependents: Mutex::new(std::collections::HashSet::new()),
                dependents_signal: AsyncSignal::new(),
            })
        })
        .collect();
    core.store.update(|store| {
        for (key, slot) in keys.iter().zip(&slots) {
            let previous = store.insert(key.clone(), slot.clone());
            debug_assert!(previous.is_none());
        }
    });
    slots
}

pub(crate) fn set(
    ctx: &Context,
    name: &str,
    value: Arc<dyn Any + Send + Sync>,
    write: Write,
) -> Result<(), CordisError> {
    publish(ctx, name, value, write, None)
}

pub(crate) fn publish(
    ctx: &Context,
    name: &str,
    value: Arc<dyn Any + Send + Sync>,
    write: Write,
    receipt: Option<&PublicationReceipt>,
) -> Result<(), CordisError> {
    let core = &ctx.core;
    let label = ctx.isolate_label(name);
    let fiber = ctx.current_fiber().ok_or(CordisError::InactiveContext {
        action: "set a service",
        fiber: None,
    })?;
    let inner = fiber.lock_inner();
    if !inner.is_live() || !inner.claims.granted() || ctx.setup_cancelled() {
        return Err(CordisError::InactiveContext {
            action: "set a service",
            fiber: Some(fiber.name.clone()),
        });
    }
    let Some(binding) = core.store_impl(name, label) else {
        return Err(core.claims.lock().unwrap().missing_slot(name, label));
    };
    if binding.owner_id != fiber.id {
        drop(inner);
        return Err(CordisError::ForeignService {
            name: name.into(),
            owner: binding.owner_name.clone(),
        });
    }
    // Validate against registered JSON schemas after verifying liveness and
    // slot ownership so dead or foreign contexts never report schema errors.
    drop(inner);
    check_service_value(core, name, label, &value)?;
    let inner = fiber.lock_inner();
    if !inner.is_live() || !inner.claims.granted() || ctx.setup_cancelled() {
        return Err(CordisError::InactiveContext {
            action: "set a service",
            fiber: Some(fiber.name.clone()),
        });
    }
    let Some(binding) = core.store_impl(name, label) else {
        return Err(core.claims.lock().unwrap().missing_slot(name, label));
    };
    if binding.owner_id != fiber.id {
        drop(inner);
        return Err(CordisError::ForeignService {
            name: name.into(),
            owner: binding.owner_name.clone(),
        });
    }
    let endpoint = match write {
        Write::Plain => None,
        Write::Checked(check) => {
            let _ = binding.check.set(check);
            None
        }
        Write::Rpc(event, handler) => Some(Box::new(events::rpc_subscription(
            ctx, &fiber, &event, handler,
        ))),
    };
    let ty = value.as_ref().type_id();
    let publication = Arc::new(Publication {
        data: value,
        endpoint,
    });
    if receipt.is_some_and(|receipt| receipt.set(Some(Arc::downgrade(&publication))).is_err()) {
        // The registration was cancelled before publication. Drop the RPC
        // subscription after releasing the owner lock.
        drop(inner);
        return Err(crate::error::ComponentError::new("RPC publication revoked").into());
    }
    let previous = binding.value.swap(Some(publication));
    let ready = inner.is_ready();
    let recheck = ready
        && (binding.check.get().is_some()
            || previous
                .as_ref()
                .is_none_or(|old| old.data.as_ref().type_id() != ty));
    // Both the previous value's destructor and the consumers can re-enter.
    drop(inner);
    drop(previous);
    if recheck {
        ctx.notify_service(name);
    }
    if ready {
        events::emit_publication(ctx, name);
    }
    Ok(())
}

/// Revoke one writer's value without releasing the caller's reservation.
/// The weak receipt prevents address reuse, including for identical metadata.
pub(crate) fn revoke(ctx: &Context, name: &str, receipt: &Weak<Publication>) {
    let Some(fiber) = ctx.current_fiber() else {
        return;
    };
    let inner = fiber.lock_inner();
    let label = ctx.isolate_label(name);
    let Some(slot) = ctx.core.store_impl(name, label) else {
        return;
    };
    if slot.owner_id != fiber.id {
        drop(inner);
        return;
    }
    // All writes to this slot take the same owner lock. Do not drop the
    // subscription or invoke dependency callbacks while holding it.
    let replaced = slot.value.compare_and_swap(receipt.as_ptr(), None);
    let removed = replaced
        .as_ref()
        .is_some_and(|p| std::ptr::eq(Arc::as_ptr(p), receipt.as_ptr()));
    let ready = inner.is_ready();
    drop(inner);
    drop(replaced);
    if removed && ready {
        ctx.notify_service(name);
        events::emit_publication(ctx, name);
    }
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

fn resolve_declared(ctx: &Context, own: &Fiber, name: &str) -> Option<Arc<ServiceImpl>> {
    if let Some(impl_) = own.resolve_committed_impl(name, &ctx.isolate) {
        return Some(impl_);
    }
    let mut current = own.parent.as_ref().and_then(Weak::upgrade);
    let mut hops = 0;
    while let Some(fiber) = current {
        if let Some(impl_) = fiber.resolve_committed_impl(name, &ctx.isolate) {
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

/// Keep a provider's own and a consumer's committed bindings readable during
/// teardown. A loading publication also admits direct reads by descendants
/// in its service realm. Dependency staging still requires a ready provider.
pub(crate) fn resolve(core: &Arc<Core>, ctx: &Context, name: &str) -> Option<Arc<ServiceImpl>> {
    let own = ctx.fiber.upgrade()?;
    let label = ctx.isolate_label(name);
    if ctx.registry_view {
        let slot = core.store_impl(name, label)?;
        return (own.state() != crate::fiber::FiberState::Disposed
            && slot.owner.upgrade()?.is_ready())
        .then_some(slot);
    }
    if own.has_provisions() {
        if let Some(impl_) = own.resolve_own_impl(name, label) {
            return Some(impl_);
        }
    }
    if core.active_committed_fibers.load(Ordering::Acquire) > 0 {
        if let Some(impl_) = resolve_declared(ctx, &own, name) {
            return Some(impl_);
        }
    }
    let impl_ = core.store_impl(name, label)?;
    if own.state() == crate::fiber::FiberState::Disposed {
        return None;
    }
    let owner = impl_.owner.upgrade()?;
    if owner.is_ready() || own.id == owner.id {
        return Some(impl_);
    }
    // Only a still-loading provider needs this extra walk. The store lookup
    // already matched the label, so no ancestor provision locks are needed.
    if owner.state() != crate::fiber::FiberState::Loading {
        return None;
    }
    let mut parent = own.parent.as_ref().and_then(Weak::upgrade);
    while let Some(fiber) = parent {
        if fiber.id == owner.id {
            return Some(impl_);
        }
        parent = fiber.parent.as_ref().and_then(Weak::upgrade);
    }
    None
}

pub(crate) fn resolve_value(
    core: &Arc<Core>,
    ctx: &Context,
    name: &str,
) -> Option<Arc<dyn Any + Send + Sync>> {
    let base = resolve(core, ctx, name)?.get_value()?;
    view_value(ctx, name, base)
}

/// Apply the caller's view to an already selected value. Resolving the
/// name again here could swap a bound read to a newer publication.
pub(crate) fn view_value(
    ctx: &Context,
    name: &str,
    base: Arc<dyn Any + Send + Sync>,
) -> Option<Arc<dyn Any + Send + Sync>> {
    let core = &ctx.core;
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

// Nested synchronous notifications share the outermost batch of their
// runtime. Independent threads never have to wait on another callback.
thread_local! {
    static BATCHES: RefCell<Vec<Batch>> = const { RefCell::new(Vec::new()) };
}

struct Batch {
    core: *const Core,
    queue: VecDeque<Change>,
}

enum Change {
    Activate(Arc<Fiber>, u64),
    Withdraw(Arc<Withdrawal>),
}

impl Withdrawal {
    pub(crate) fn announce(&self) {
        let ctx = self.owner.ctx();
        batch(&ctx.core, || announce(&ctx, &self.touched, false));
    }
}

fn current_batch<T>(core: &Core, f: impl FnOnce(&mut Batch) -> T) -> Option<T> {
    BATCHES.with_borrow_mut(|batches| {
        batches
            .iter_mut()
            .rev()
            .find(|batch| std::ptr::eq(batch.core, core))
            .map(f)
    })
}

pub(crate) fn in_batch(core: &Core) -> bool {
    current_batch(core, |_| ()).is_some()
}

pub(crate) fn queue_activation(core: &Arc<Core>, fiber: &Fiber, generation: u64) -> bool {
    current_batch(core, |batch| {
        batch
            .queue
            .push_back(Change::Activate(fiber.strong(), generation));
    })
    .is_some()
}

fn batch(core: &Arc<Core>, notify: impl FnOnce()) {
    if in_batch(core) {
        return notify();
    }
    struct Guard<'a>(&'a Core);
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            // Release the index for discarded entries on unwind. Drop all
            // captures outside the thread-local borrow.
            if let Some(batch) = BATCHES.with_borrow_mut(Vec::pop) {
                for change in batch.queue {
                    if let Change::Withdraw(withdrawal) = change {
                        withdrawal.claim(self.0);
                    }
                }
            }
        }
    }
    BATCHES.with_borrow_mut(|batches| {
        batches.push(Batch {
            core: Arc::as_ptr(core),
            queue: VecDeque::new(),
        })
    });
    let guard = Guard(core);
    notify();
    while let Some(change) = current_batch(core, |batch| batch.queue.pop_front()).flatten() {
        match change {
            Change::Activate(fiber, generation) => fiber.publish_queued(core, generation),
            Change::Withdraw(withdrawal) => {
                if withdrawal.claim(core) {
                    withdrawal.announce();
                }
            }
        }
    }
    drop(guard);
    crate::diagnose::report_cycles(core);
}

fn announce(ctx: &Context, touched: &[(String, IsolateLabel)], refresh: bool) {
    for (name, _) in touched {
        events::emit_readiness(ctx, name);
    }
    if refresh {
        refresh_subscribers(&ctx.core, touched);
    }
    for (name, _) in touched {
        events::emit_service(ctx, name);
        events::emit_publication(ctx, name);
    }
}

pub(crate) fn notify_withdrawal(
    core: &Arc<Core>,
    owner: &Fiber,
    touched: Vec<(String, IsolateLabel)>,
) {
    if in_batch(core) {
        // Consumers must release committed bindings before a synchronous
        // provider can return. Observers receive the withdrawal in FIFO order.
        let withdrawal = Withdrawal::enqueue(core, owner, touched);
        current_batch(core, |batch| {
            batch.queue.push_back(Change::Withdraw(withdrawal.clone()))
        });
        refresh_subscribers(core, &withdrawal.touched);
    } else {
        notify_publications(&owner.ctx(), &touched);
    }
}

/// Activation and withdrawal affect both dependency readiness and the
/// publication visible to observers. A manual readiness check only affects
/// the former.
pub(crate) fn notify_publications(ctx: &Context, touched: &[(String, IsolateLabel)]) {
    batch(&ctx.core, || {
        invalidate(&ctx.core, touched);
        announce(ctx, touched, true);
    });
}

/// A readiness check belongs to the host's service stream. Only transitions
/// into and out of the ready set produce Cordis `internal/service` events.
pub(crate) fn notify(ctx: &Context, touched: &[(String, IsolateLabel)]) {
    batch(&ctx.core, || {
        invalidate(&ctx.core, touched);
        refresh_subscribers(&ctx.core, touched);
        for (name, _) in touched {
            events::emit_service(ctx, name);
        }
    });
}

fn invalidate(core: &Arc<Core>, touched: &[(String, IsolateLabel)]) {
    // Activation changes readiness without replacing the implementation.
    // Invalidate observations made before that transition, including those
    // suspended in a user-supplied check on another dependency.
    for (name, label) in touched {
        if let Some(binding) = core.store_impl(name, *label) {
            binding.check_revision.fetch_add(1, Ordering::AcqRel);
        }
    }
}

pub(crate) fn refresh_subscribers(core: &Arc<Core>, touched: &[(String, IsolateLabel)]) {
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
    let mut affected = Vec::new();
    for group in targets.chunk_by(|a, b| a.0.id == b.0.id) {
        let fiber = &group[0].0;
        if fiber.stage_services(core, group.iter().map(|(_, name)| *name)) {
            affected.push(fiber);
        }
    }
    for fiber in affected {
        // Refresh claims the transition. A nested withdrawal must still be
        // able to claim and drain any later subscriber in this batch.
        drive_ops(fiber.refresh_ops());
    }
    drop(targets);

    // Service availability changed: pending fibers may now form (or
    // break) a declared-provides dependency cycle.
    crate::diagnose::report_cycles(core);
}
