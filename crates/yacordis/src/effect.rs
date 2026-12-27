//! Revertible effects: the temporal composability primitive.
//!
//! A cordis context transformation carries its own inverse: setup code
//! registers disposers while it runs, and the runtime guarantees they are
//! executed in reverse registration order when the surrounding scope is
//! unloaded. Event listeners, provided services and child components are all
//! built on this single mechanism.
//!
//! Nesting matches cordis v4: an effect registered while another effect's
//! setup runs is claimed by the outer effect — disposing the outer one
//! reverts the inner as well. On fiber unload everything flattens to
//! strict reverse registration order.

use std::any::Any;
use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, ThreadId};

use serde_json::Value;

use crate::component::Component;
use crate::context::Context;
use crate::error::{ComponentError, CordisError};
use crate::fiber::Fiber;

/// A single cleanup function recorded by an effect.
///
/// Disposers must not panic; panics are caught at the disposal site,
/// reported through the component error event, and the remaining
/// disposers still run.
pub type Disposer = Box<dyn FnOnce() + Send>;

/// What an effect setup hands back to the runtime in addition to the
/// disposers it recorded through the context.
#[derive(Default)]
pub enum EffectOutcome {
    /// No cleanup required.
    #[default]
    None,
    /// A single disposer.
    One(Disposer),
    /// Several disposers, disposed in reverse order.
    Many(Vec<Disposer>),
}

impl From<Disposer> for EffectOutcome {
    fn from(d: Disposer) -> Self {
        EffectOutcome::One(d)
    }
}

impl From<Option<Disposer>> for EffectOutcome {
    fn from(d: Option<Disposer>) -> Self {
        match d {
            Some(d) => EffectOutcome::One(d),
            None => EffectOutcome::None,
        }
    }
}

impl From<Vec<Disposer>> for EffectOutcome {
    fn from(mut v: Vec<Disposer>) -> Self {
        match v.len() {
            0 => EffectOutcome::None,
            1 => EffectOutcome::One(v.pop().expect("len == 1")),
            _ => EffectOutcome::Many(v),
        }
    }
}

impl From<()> for EffectOutcome {
    fn from((): ()) -> Self {
        EffectOutcome::None
    }
}

impl EffectOutcome {
    pub(crate) fn into_disposers(self) -> Vec<Disposer> {
        match self {
            EffectOutcome::None => Vec::new(),
            EffectOutcome::One(d) => vec![d],
            EffectOutcome::Many(v) => v,
        }
    }
}

/// Run disposers in reverse order, collecting panic messages so one
/// failing disposer cannot skip the remaining cleanup.
pub(crate) fn run_disposers(disposers: Vec<Disposer>) -> Vec<String> {
    let mut errors = Vec::new();
    for disposer in disposers.into_iter().rev() {
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(disposer)) {
            errors.push(panic_message(&payload));
        }
    }
    errors
}

pub(crate) fn panic_message(payload: &Box<dyn Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

#[derive(Default)]
struct EffectData {
    disposers: Vec<Disposer>,
    started: bool,
    finished: bool,
    owner: Option<ThreadId>,
}

struct EffectInner {
    data: Mutex<EffectData>,
    signal: Condvar,
    started: AtomicBool,
    finished: AtomicBool,
    label: Cow<'static, str>,
    fiber: Weak<Fiber>,
}

struct FinishGuard<'a> {
    inner: &'a EffectInner,
}

impl Drop for FinishGuard<'_> {
    fn drop(&mut self) {
        let mut data = self.inner.data.lock().unwrap();
        data.finished = true;
        data.owner = None;
        self.inner.finished.store(true, Ordering::Release);
        self.inner.signal.notify_all();
        drop(data);
        if let Some(fiber) = self.inner.fiber.upgrade() {
            fiber.mark_batches_dirty();
        }
    }
}

/// A handle that disposes one effect early, before its fiber unloads.
///
/// Disposing twice is a no-op. Concurrent calls wait for the first
/// teardown to finish; a call from inside that teardown returns without
/// waiting for itself. After the owning scope unloads, the handle does
/// nothing: the effect has already been reverted.
#[derive(Clone)]
pub struct EffectHandle {
    inner: Arc<EffectInner>,
}

impl EffectHandle {
    pub(crate) fn new(label: impl Into<Cow<'static, str>>, fiber: &Arc<Fiber>) -> Self {
        Self {
            inner: Arc::new(EffectInner {
                data: Mutex::new(EffectData::default()),
                signal: Condvar::new(),
                started: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                label: label.into(),
                fiber: Arc::downgrade(fiber),
            }),
        }
    }

    /// The label this effect was registered with.
    pub fn label(&self) -> &str {
        &self.inner.label
    }

    /// Whether this effect has not been disposed yet.
    pub fn is_alive(&self) -> bool {
        !self.inner.started.load(Ordering::Acquire)
    }

    /// Whether the teardown has finished.
    pub(crate) fn is_finished(&self) -> bool {
        self.inner.finished.load(Ordering::Acquire)
    }

    /// Run this effect's disposers in reverse order and wait for a
    /// teardown another thread already started. Panicking disposers are
    /// isolated; once all have run, their failures are reported through
    /// the component error event.
    pub fn dispose(&self) {
        if self.inner.finished.load(Ordering::Acquire) {
            return;
        }
        let me = thread::current().id();
        let disposers = {
            let mut data = self.inner.data.lock().unwrap();
            loop {
                if data.finished {
                    return;
                }
                if !data.started {
                    data.started = true;
                    data.owner = Some(me);
                    self.inner.started.store(true, Ordering::Release);
                    break std::mem::take(&mut data.disposers);
                }
                if data.owner == Some(me) {
                    return;
                }
                data = self.inner.signal.wait(data).unwrap();
            }
        };
        let _finish = FinishGuard { inner: &self.inner };
        let errors = run_disposers(disposers);
        if errors.is_empty() {
            return;
        }
        let Some(fiber) = self.inner.fiber.upgrade() else {
            return;
        };
        let detail = if errors.len() == 1 {
            errors[0].clone()
        } else {
            format!("{} disposers panicked: {}", errors.len(), errors.join("; "))
        };
        let ctx = fiber.ctx();
        crate::registry::report_error(
            &ctx.core,
            &fiber,
            format!(
                "disposers of effect `{}` failed: {detail}",
                self.inner.label
            ),
        );
    }

    pub(crate) fn push(&self, disposer: Disposer) {
        self.inner.data.lock().unwrap().disposers.push(disposer);
    }

    pub(crate) fn push_all(&self, disposers: Vec<Disposer>) {
        if !disposers.is_empty() {
            self.inner.data.lock().unwrap().disposers.extend(disposers);
        }
    }
}

impl std::fmt::Debug for EffectHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EffectHandle")
            .field("label", &self.inner.label)
            .field("alive", &self.is_alive())
            .finish()
    }
}

/// Disposers recorded while a setup/body runs on fiber F are funneled
/// into the innermost open effect batch of F. The stack is thread-local
/// because execution is synchronous: whoever started the effect finishes
/// it on the same thread.
struct EffectScope {
    fiber_id: u64,
    handle: EffectHandle,
}

thread_local! {
    static SCOPES: RefCell<Vec<EffectScope>> = const { RefCell::new(Vec::new()) };
}

fn innermost_scope_of(fiber_id: u64) -> Option<EffectHandle> {
    SCOPES.with(|s| {
        s.borrow()
            .iter()
            .rev()
            .find(|scope| scope.fiber_id == fiber_id)
            .map(|scope| scope.handle.clone())
    })
}

/// Attach a fully-built effect to its fiber: claimed by the enclosing
/// effect when one is open, otherwise appended to the fiber's effect
/// list.
pub(crate) fn attach_effect(fiber: &Arc<Fiber>, handle: EffectHandle) {
    match innermost_scope_of(fiber.id()) {
        Some(enclosing) => {
            let claimed = handle.clone();
            enclosing.push(Box::new(move || claimed.dispose()));
        }
        None => fiber.push_effect_batch(handle),
    }
}

/// Open an effect batch for a component body run and collect everything it
/// records.
pub(crate) struct ScopeGuard;

impl ScopeGuard {
    pub(crate) fn collect<T>(fiber: &Arc<Fiber>, f: impl FnOnce() -> T) -> (EffectHandle, T) {
        let handle = EffectHandle::new("component body", fiber);
        SCOPES.with(|s| {
            s.borrow_mut().push(EffectScope {
                fiber_id: fiber.id(),
                handle: handle.clone(),
            });
        });
        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
        SCOPES.with(|s| {
            s.borrow_mut().pop();
        });
        match out {
            Ok(value) => (handle, value),
            Err(payload) => {
                handle.dispose();
                std::panic::resume_unwind(payload);
            }
        }
    }
}

/// Invoke a component body, converting panics into component errors so a broken
/// component fails its own fiber.
pub(crate) fn run_component_apply(
    component: &Arc<dyn Component>,
    ctx: &Context,
    config: &Value,
    parsed: Option<&(dyn Any + Send + Sync)>,
) -> Result<(), ComponentError> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        component.apply_resolved(ctx, config, parsed)
    }));
    match result {
        Ok(inner) => inner,
        Err(payload) => Err(ComponentError(
            format!("component panicked: {}", panic_message(&payload)).into(),
        )),
    }
}

impl Context {
    /// Register a revertible effect on the current fiber.
    ///
    /// The setup runs immediately; every disposer it records — directly
    /// or through nested `on`/`provide`/`effect` calls on the same fiber —
    /// is collected. Disposers run in reverse registration order when the
    /// effect is disposed or its fiber unloads.
    ///
    /// A setup that returns `Err` has whatever it already recorded
    /// reverted; the error surfaces as [`CordisError::ComponentError`].
    ///
    /// Returns [`CordisError::InactiveContext`] if the current fiber is
    /// disposed or unloading.
    pub fn effect<E>(
        &self,
        label: impl Into<Cow<'static, str>>,
        setup: impl FnOnce(&Context) -> Result<E, Box<dyn std::error::Error + Send + Sync>>,
    ) -> Result<EffectHandle, CordisError>
    where
        E: Into<EffectOutcome>,
    {
        let fiber = self.active_fiber("register an effect")?;
        let handle = EffectHandle::new(label, &fiber);

        SCOPES.with(|s| {
            s.borrow_mut().push(EffectScope {
                fiber_id: fiber.id(),
                handle: handle.clone(),
            });
        });
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| setup(self)));
        SCOPES.with(|s| {
            s.borrow_mut().pop();
        });

        match outcome {
            Ok(Ok(effect)) => {
                handle.push_all(effect.into().into_disposers());
                attach_effect(&fiber, handle.clone());
                Ok(handle)
            }
            Ok(Err(err)) => {
                // Setup failed: revert whatever it already recorded.
                handle.dispose();
                Err(CordisError::ComponentError(ComponentError(err)))
            }
            Err(payload) => {
                handle.dispose();
                std::panic::resume_unwind(payload);
            }
        }
    }
}
