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
//! reverts the inner as well. Explicit [`Context::scope`] carries the active
//! scope across `.await` points and threads; synchronous `ctx.effect()` also
//! maintains a thread-local fallback so closures capturing an outer `Context`
//! continue to nest identically.

use std::any::Any;
use std::borrow::Cow;
use std::cell::RefCell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll};
use std::thread::{self, ThreadId};

use crate::async_rt::{AsyncSignal, BoxFuture, MaybeAsync, block_on_local, catch_future_panic};
use crate::context::Context;
use crate::error::{ComponentError, CordisError};
use crate::fiber::Fiber;

/// A single synchronous cleanup function recorded by an effect.
///
/// Disposers must not panic; panics are caught at the disposal site,
/// reported through the component error event, and the remaining
/// disposers still run.
pub type Disposer = Box<dyn FnOnce() + Send>;

/// A single asynchronous cleanup function recorded by an effect.
pub type AsyncDisposer = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// A cleanup function that may complete synchronously or suspend asynchronously.
pub(crate) type MaybeAsyncDisposer = Box<dyn FnOnce() -> MaybeAsync<'static, ()> + Send>;

pub(crate) enum DisposerKind {
    Sync(Disposer),
    Async(AsyncDisposer),
    MaybeAsync(MaybeAsyncDisposer),
    Child(EffectHandle),
}

/// What an effect setup hands back to the runtime in addition to the
/// disposers it recorded through the context.
#[derive(Default)]
pub enum EffectOutcome {
    /// No cleanup required.
    #[default]
    None,
    /// A single synchronous disposer.
    One(Disposer),
    /// Several synchronous disposers, disposed in reverse order.
    Many(Vec<Disposer>),
    /// A single asynchronous disposer.
    AsyncOne(AsyncDisposer),
    /// Several asynchronous disposers, disposed in reverse order.
    AsyncMany(Vec<AsyncDisposer>),
    /// A single disposer that may complete synchronously or asynchronously.
    MaybeAsyncOne(MaybeAsyncDisposer),
}

impl From<Disposer> for EffectOutcome {
    fn from(d: Disposer) -> Self {
        EffectOutcome::One(d)
    }
}

impl From<AsyncDisposer> for EffectOutcome {
    fn from(d: AsyncDisposer) -> Self {
        EffectOutcome::AsyncOne(d)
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

impl From<Vec<AsyncDisposer>> for EffectOutcome {
    fn from(mut v: Vec<AsyncDisposer>) -> Self {
        match v.len() {
            0 => EffectOutcome::None,
            1 => EffectOutcome::AsyncOne(v.pop().expect("len == 1")),
            _ => EffectOutcome::AsyncMany(v),
        }
    }
}

impl From<()> for EffectOutcome {
    fn from((): ()) -> Self {
        EffectOutcome::None
    }
}

impl EffectOutcome {
    /// Construct an outcome from a disposer that may finish synchronously or
    /// return an async future.
    pub fn from_maybe_async<F>(f: F) -> Self
    where
        F: FnOnce() -> MaybeAsync<'static, ()> + Send + 'static,
    {
        EffectOutcome::MaybeAsyncOne(Box::new(f))
    }

    pub(crate) fn into_kinds(self) -> Vec<DisposerKind> {
        match self {
            EffectOutcome::None => Vec::new(),
            EffectOutcome::One(d) => vec![DisposerKind::Sync(d)],
            EffectOutcome::Many(v) => v.into_iter().map(DisposerKind::Sync).collect(),
            EffectOutcome::AsyncOne(d) => vec![DisposerKind::Async(d)],
            EffectOutcome::AsyncMany(v) => v.into_iter().map(DisposerKind::Async).collect(),
            EffectOutcome::MaybeAsyncOne(d) => vec![DisposerKind::MaybeAsync(d)],
        }
    }
}

thread_local! {
    /// Active effect disposals currently executing on this thread so re-entrant
    /// `dispose()` / `dispose_async()` inside an async disposer never deadlocks.
    static ACTIVE_EFFECT_DISPOSALS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

struct ActiveDisposalGuard(u64);

impl ActiveDisposalGuard {
    fn enter(id: u64) -> Self {
        ACTIVE_EFFECT_DISPOSALS.with(|stack| stack.borrow_mut().push(id));
        Self(id)
    }

    fn contains(id: u64) -> bool {
        ACTIVE_EFFECT_DISPOSALS.with(|stack| stack.borrow().contains(&id))
    }
}

impl Drop for ActiveDisposalGuard {
    fn drop(&mut self) {
        ACTIVE_EFFECT_DISPOSALS.with(|stack| {
            let mut stack = stack.borrow_mut();
            if let Some(pos) = stack.iter().rposition(|entry| *entry == self.0) {
                stack.remove(pos);
            }
        });
    }
}

struct GuardedDisposalFuture<F> {
    id: u64,
    inner: F,
}

impl<F: Future> Future for GuardedDisposalFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        // SAFETY: `inner` is projected without moving it.
        let id = self.id;
        let inner = unsafe { self.map_unchecked_mut(|this| &mut this.inner) };
        let _guard = ActiveDisposalGuard::enter(id);
        inner.poll(cx)
    }
}

/// Diagnostic snapshot of a live effect and its nested children
/// (Cordis v4 `fiber.getEffects()`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectMetadata {
    /// The label this effect was registered with.
    pub label: String,
    /// Nested child effects still alive under this effect.
    pub children: Vec<EffectMetadata>,
}

/// Run disposers in reverse order synchronously while possible, upgrading to a
/// `BoxFuture` on the first asynchronous disposer (Cordis v4 `drain` parity).
pub(crate) fn run_disposers_maybe_async(
    mut disposers: Vec<DisposerKind>,
) -> MaybeAsync<'static, Vec<String>> {
    let mut errors = Vec::new();
    while let Some(item) = disposers.pop() {
        match item {
            DisposerKind::Sync(disposer) => {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(disposer)) {
                    errors.push(panic_message(&payload));
                }
            }
            DisposerKind::Child(child) => match child.dispose_maybe_async() {
                MaybeAsync::Ready(()) => {}
                MaybeAsync::Pending(first) => {
                    return MaybeAsync::Pending(Box::pin(drain_async_disposers(
                        first, disposers, errors,
                    )));
                }
            },
            DisposerKind::MaybeAsync(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(MaybeAsync::Ready(())) => {}
                Ok(MaybeAsync::Pending(first)) => {
                    return MaybeAsync::Pending(Box::pin(drain_async_disposers(
                        first, disposers, errors,
                    )));
                }
                Err(payload) => errors.push(panic_message(&payload)),
            },
            DisposerKind::Async(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(first) => {
                    return MaybeAsync::Pending(Box::pin(drain_async_disposers(
                        first, disposers, errors,
                    )));
                }
                Err(payload) => errors.push(panic_message(&payload)),
            },
        }
    }
    MaybeAsync::Ready(errors)
}

async fn drain_async_disposers(
    first: BoxFuture<'static, ()>,
    mut remaining: Vec<DisposerKind>,
    mut errors: Vec<String>,
) -> Vec<String> {
    async fn run(future: BoxFuture<'static, ()>) -> thread::Result<()> {
        catch_future_panic(future).await.map_err(|err| err.payload)
    }

    if let Err(payload) = run(first).await {
        errors.push(panic_message(&payload));
    }
    while let Some(item) = remaining.pop() {
        let result = match item {
            DisposerKind::Sync(disposer) => catch_unwind(AssertUnwindSafe(disposer)),
            DisposerKind::Child(child) => run(child.dispose_async()).await,
            DisposerKind::MaybeAsync(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(MaybeAsync::Ready(())) => Ok(()),
                Ok(MaybeAsync::Pending(fut)) => run(fut).await,
                Err(payload) => Err(payload),
            },
            DisposerKind::Async(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(fut) => run(fut).await,
                Err(payload) => Err(payload),
            },
        };
        if let Err(payload) = result {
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
    disposers: Vec<DisposerKind>,
    started: bool,
    finished: bool,
    owner: Option<ThreadId>,
}

impl EffectData {
    fn remove_child(&mut self, id: u64) -> bool {
        let Some(index) = self
            .disposers
            .iter()
            .rposition(|item| matches!(item, DisposerKind::Child(child) if child.id() == id))
        else {
            return false;
        };
        self.disposers.remove(index);
        true
    }
}

struct EffectInner {
    id: u64,
    data: Mutex<EffectData>,
    signal: AsyncSignal,
    started: AtomicBool,
    finished: AtomicBool,
    collecting: AtomicBool,
    label: Cow<'static, str>,
    fiber: Weak<Fiber>,
}

fn next_effect_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

struct FinishGuard {
    inner: Arc<EffectInner>,
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        {
            let mut data = self.inner.data.lock().unwrap();
            data.finished = true;
            data.owner = None;
            self.inner.finished.store(true, Ordering::Release);
        }
        self.inner.signal.notify_all();
        if let Some(fiber) = self.inner.fiber.upgrade() {
            fiber.mark_batches_dirty();
        }
    }
}

fn report_disposer_errors(inner: &EffectInner, errors: Vec<String>) {
    if errors.is_empty() {
        return;
    }
    let Some(fiber) = inner.fiber.upgrade() else {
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
        format!("disposers of effect `{}` failed: {detail}", inner.label),
    );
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

/// An emitter may be captured by one of its own listeners. Remember the
/// registration scope without retaining the scope and its disposers.
#[derive(Clone)]
pub(crate) struct WeakEffectHandle(Weak<EffectInner>);

impl WeakEffectHandle {
    pub(crate) fn upgrade(&self) -> Option<EffectHandle> {
        let scope = EffectHandle {
            inner: self.0.upgrade()?,
        };
        // A suspended setup still carries its scope if the owning execution
        // ended. Dropping that scope here would rebind an emitter to a successor.
        scope
            .inner
            .collecting
            .load(Ordering::Acquire)
            .then_some(scope)
    }
}

impl EffectHandle {
    pub(crate) fn downgrade(&self) -> WeakEffectHandle {
        WeakEffectHandle(Arc::downgrade(&self.inner))
    }

    pub(crate) fn new(label: impl Into<Cow<'static, str>>, fiber: &Arc<Fiber>) -> Self {
        Self::build(label, fiber, false)
    }

    pub(crate) fn new_open(label: impl Into<Cow<'static, str>>, fiber: &Arc<Fiber>) -> Self {
        Self::build(label, fiber, true)
    }

    fn build(label: impl Into<Cow<'static, str>>, fiber: &Arc<Fiber>, collecting: bool) -> Self {
        Self {
            inner: Arc::new(EffectInner {
                id: next_effect_id(),
                data: Mutex::new(EffectData::default()),
                signal: AsyncSignal::new(),
                started: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                collecting: AtomicBool::new(collecting),
                label: label.into(),
                fiber: Arc::downgrade(fiber),
            }),
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.inner.id
    }

    pub(crate) fn is_collecting(&self) -> bool {
        self.inner.collecting.load(Ordering::Acquire) && !self.inner.started.load(Ordering::Acquire)
    }

    /// A completed setup releases its collection scope. Teardown that wins
    /// before completion keeps it marked so late registrations are rejected.
    pub(crate) fn setup_cancelled(&self) -> bool {
        self.inner.started.load(Ordering::Acquire) && self.inner.collecting.load(Ordering::Acquire)
    }

    pub(crate) fn close_collection(&self) {
        self.inner.collecting.store(false, Ordering::Release);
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

    pub(crate) fn belongs_to(&self, fiber: &Arc<Fiber>) -> bool {
        self.inner.fiber.as_ptr() == Arc::as_ptr(fiber)
    }

    pub(crate) fn metadata(&self) -> Option<EffectMetadata> {
        if !self.is_alive() {
            return None;
        }
        let children = {
            let data = self.inner.data.lock().unwrap();
            if data.started {
                return None;
            }
            data.disposers
                .iter()
                .filter_map(|item| match item {
                    DisposerKind::Child(child) => child.metadata(),
                    _ => None,
                })
                .collect()
        };
        Some(EffectMetadata {
            label: self.inner.label.to_string(),
            children,
        })
    }

    /// Detach a child effect with matching `target_id` from this effect's
    /// disposer tree without disposing it (supports `FiberHandle::leak`).
    pub(crate) fn detach_child(&self, target_id: u64) -> bool {
        let mut data = self.inner.data.lock().unwrap();
        if data.started {
            return false;
        }
        if data.remove_child(target_id) {
            return true;
        }
        let children: Vec<EffectHandle> = data
            .disposers
            .iter()
            .filter_map(|item| match item {
                DisposerKind::Child(child) => Some(child.clone()),
                _ => None,
            })
            .collect();
        drop(data);
        children
            .into_iter()
            .any(|child| child.detach_child(target_id))
    }

    /// Dispose this effect synchronously if all disposers are synchronous, or
    /// return a `BoxFuture` if any disposer is asynchronous or another thread
    /// is currently disposing it.
    pub(crate) fn dispose_maybe_async(&self) -> MaybeAsync<'static, ()> {
        if self.inner.finished.load(Ordering::Acquire) {
            return MaybeAsync::Ready(());
        }
        let me = thread::current().id();
        let claimed = {
            let mut data = self.inner.data.lock().unwrap();
            if data.finished {
                return MaybeAsync::Ready(());
            }
            if !data.started {
                data.started = true;
                data.owner = Some(me);
                self.inner.started.store(true, Ordering::Release);
                Some(std::mem::take(&mut data.disposers))
            } else if data.owner == Some(me) || ActiveDisposalGuard::contains(self.inner.id) {
                return MaybeAsync::Ready(());
            } else {
                None
            }
        };
        let Some(disposers) = claimed else {
            let inner = Arc::clone(&self.inner);
            return MaybeAsync::Pending(Box::pin(async move {
                inner
                    .signal
                    .wait_async_until(|| inner.finished.load(Ordering::Acquire).then_some(()))
                    .await;
            }));
        };
        let finish = FinishGuard {
            inner: Arc::clone(&self.inner),
        };
        let run_result = {
            let _active = ActiveDisposalGuard::enter(self.inner.id);
            run_disposers_maybe_async(disposers)
        };
        match run_result {
            MaybeAsync::Ready(errors) => {
                drop(finish);
                report_disposer_errors(&self.inner, errors);
                MaybeAsync::Ready(())
            }
            MaybeAsync::Pending(fut) => {
                // Async teardown may migrate across threads; release the sync
                // thread-owner marker so other waiters do not misread it.
                self.inner.data.lock().unwrap().owner = None;
                let inner = Arc::clone(&self.inner);
                let id = inner.id;
                MaybeAsync::Pending(Box::pin(async move {
                    let errors = GuardedDisposalFuture { id, inner: fut }.await;
                    drop(finish);
                    report_disposer_errors(&inner, errors);
                }))
            }
        }
    }

    /// Asynchronously dispose this effect, awaiting any async disposers
    /// without blocking the calling thread. Once started, teardown continues
    /// even if the returned waiter is dropped.
    pub fn dispose_async(&self) -> BoxFuture<'static, ()> {
        match self.dispose_maybe_async() {
            MaybeAsync::Ready(()) => Box::pin(async {}),
            MaybeAsync::Pending(fut) => {
                let core = self
                    .inner
                    .fiber
                    .upgrade()
                    .and_then(|f| f.core.get()?.upgrade());
                crate::lifecycle::drive(core.as_ref(), fut).into_future()
            }
        }
    }

    /// Run this effect's disposers in reverse order and wait for a
    /// teardown another thread already started. Panicking disposers are
    /// isolated; once all have run, their failures are reported through
    /// the component error event.
    pub fn dispose(&self) {
        match self.dispose_maybe_async() {
            MaybeAsync::Ready(()) => {}
            MaybeAsync::Pending(fut) => {
                let core = self
                    .inner
                    .fiber
                    .upgrade()
                    .and_then(|f| f.core.get().and_then(Weak::upgrade));
                if core.as_ref().is_some_and(|c| c.must_yield()) {
                    drop(crate::lifecycle::drive(core.as_ref(), fut));
                } else {
                    block_on_local(fut);
                }
            }
        }
    }

    pub(crate) fn push(&self, disposer: Disposer) {
        self.inner
            .data
            .lock()
            .unwrap()
            .disposers
            .push(DisposerKind::Sync(disposer));
    }

    pub(crate) fn push_maybe_async(&self, disposer: MaybeAsyncDisposer) {
        self.inner
            .data
            .lock()
            .unwrap()
            .disposers
            .push(DisposerKind::MaybeAsync(disposer));
    }

    fn push_child(&self, child: EffectHandle) {
        let mut data = self.inner.data.lock().unwrap();
        if data.started {
            // Teardown claimed the batch between selecting it and attaching.
            drop(data);
            child.dispose();
        } else {
            data.disposers.push(DisposerKind::Child(child));
        }
    }

    /// Link a child component and its cascade handle as one registration.
    /// The caller holds the registry lock, and commit only updates its indexes.
    pub(crate) fn register_component(
        &self,
        parent: &Fiber,
        handle: EffectHandle,
        commit: impl FnOnce() -> Result<(), CordisError>,
    ) -> Result<(), CordisError> {
        let mut data = self.inner.data.lock().unwrap();
        if data.started || !parent.is_live() {
            return Err(CordisError::InactiveContext {
                action: "install a component",
                fiber: Some(parent.name.clone()),
            });
        }
        commit()?;
        data.disposers.push(DisposerKind::Child(handle));
        Ok(())
    }

    /// Commit the setup result against teardown. Disposers returned after the
    /// batch was drained still need the normal panic-safe cleanup path.
    fn finish_setup(&self, fiber: &Arc<Fiber>, outcome: EffectOutcome) -> Result<(), EffectHandle> {
        let disposers = outcome.into_kinds();
        let mut data = self.inner.data.lock().unwrap();
        if data.started {
            drop(data);
            let late = Self::new(self.inner.label.clone(), fiber);
            late.inner.data.lock().unwrap().disposers = disposers;
            return Err(late);
        }
        data.disposers.extend(disposers);
        self.close_collection();
        Ok(())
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

thread_local! {
    // Capturing the outer context in a synchronous setup still registers
    // effects with the innermost open scope for that same fiber.
    static SCOPES: RefCell<Vec<EffectHandle>> = const { RefCell::new(Vec::new()) };
}

/// All registrations use the same innermost collecting scope.
pub(crate) fn attach_effect_ctx(ctx: &Context, fiber: &Arc<Fiber>, handle: EffectHandle) {
    let _ = attach_effect(ctx.scope.as_ref(), fiber, handle);
}

/// An explicit scope survives suspension. A synchronous nested effect may
/// have been entered later through a captured context. Compare allocation
/// identity because the root fiber in every runtime has id zero.
pub(crate) fn collecting_scope(
    scope: Option<&EffectHandle>,
    fiber: &Arc<Fiber>,
) -> Option<EffectHandle> {
    SCOPES.with(|scopes| {
        let scopes = scopes.borrow();
        let local = scopes
            .iter()
            .rev()
            .find(|s| s.belongs_to(fiber) && s.is_collecting());
        // A scoped registration racing cancellation must go through push_child
        // on the old scope, which rolls it back when disposal already started.
        scope
            .filter(|s| s.belongs_to(fiber) && s.inner.collecting.load(Ordering::Acquire))
            .into_iter()
            .chain(local)
            .max_by_key(|scope| scope.id())
            .cloned()
    })
}

/// Return the actual enclosing batch, including a nested thread-local scope.
pub(crate) fn attach_effect(
    scope: Option<&EffectHandle>,
    fiber: &Arc<Fiber>,
    handle: EffectHandle,
) -> Option<EffectHandle> {
    let parent = collecting_scope(scope, fiber);
    match &parent {
        Some(enclosing) => enclosing.push_child(handle),
        None => fiber.push_effect_batch(handle),
    }
    parent
}

/// A self-retiring registration must not keep its own disposer or parent
/// alive. The parent can stop collecting before the registration fires.
pub(crate) struct EffectRegistration {
    effect: Weak<EffectInner>,
    parent: Option<Weak<EffectInner>>,
}

impl EffectRegistration {
    pub(crate) fn new(handle: &EffectHandle, parent: Option<&EffectHandle>) -> Self {
        Self {
            effect: Arc::downgrade(&handle.inner),
            parent: parent.map(|scope| Arc::downgrade(&scope.inner)),
        }
    }

    pub(crate) fn retire(&self) {
        let Some(inner) = self.effect.upgrade() else {
            return;
        };
        let effect = EffectHandle { inner };
        effect.dispose();
        // Disposal runs outside both locks. Teardown may already have
        // taken the batch, in which case it owns the remaining handle.
        if let Some(parent) = &self.parent {
            if let Some(parent) = parent.upgrade() {
                parent.data.lock().unwrap().remove_child(effect.id());
            }
        } else if let Some(fiber) = effect.inner.fiber.upgrade() {
            fiber.prune_finished_batches();
        }
    }
}

/// Open a synchronous effect batch for a component body run and collect
/// everything it records.
pub(crate) struct ScopeGuard;

impl ScopeGuard {
    pub(crate) fn collect_into<T>(
        fiber: &Arc<Fiber>,
        handle: &EffectHandle,
        f: impl FnOnce() -> T,
    ) -> T {
        debug_assert_eq!(handle.inner.fiber.as_ptr(), Arc::as_ptr(fiber));
        SCOPES.with(|s| s.borrow_mut().push(handle.clone()));
        let out = catch_unwind(AssertUnwindSafe(f));
        SCOPES.with(|s| {
            s.borrow_mut().pop();
        });
        match out {
            Ok(value) => value,
            Err(payload) => {
                handle.close_collection();
                handle.dispose();
                std::panic::resume_unwind(payload);
            }
        }
    }
}

/// Drop guard rolling back an in-flight `effect_async` if its future is
/// dropped (cancelled) before completion.
struct AsyncEffectCancelGuard {
    handle: Option<EffectHandle>,
}

impl Drop for AsyncEffectCancelGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take().filter(EffectHandle::is_alive) {
            handle.dispose();
        }
    }
}

impl Context {
    fn begin_effect(
        &self,
        label: impl Into<Cow<'static, str>>,
    ) -> Result<(Arc<Fiber>, EffectHandle), CordisError> {
        let fiber = self.active_fiber("register an effect")?;
        let handle = EffectHandle::new_open(label, &fiber);
        // Setup may suspend, replace its own component or trigger dependency
        // withdrawal. Its nested resources belong to this execution immediately.
        attach_effect_ctx(self, &fiber, handle.clone());
        if !handle.is_alive() {
            return Err(CordisError::InactiveContext {
                action: "register an effect",
                fiber: Some(fiber.name.clone()),
            });
        }
        Ok((fiber, handle))
    }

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
    /// disposed or unloading, including when setup retires its own execution.
    pub fn effect<E>(
        &self,
        label: impl Into<Cow<'static, str>>,
        setup: impl FnOnce(&Context) -> Result<E, Box<dyn std::error::Error + Send + Sync>>,
    ) -> Result<EffectHandle, CordisError>
    where
        E: Into<EffectOutcome>,
    {
        let (fiber, handle) = self.begin_effect(label)?;
        let inner_ctx = self.with_scope(handle.clone());

        SCOPES.with(|s| s.borrow_mut().push(handle.clone()));
        let outcome = catch_unwind(AssertUnwindSafe(|| setup(&inner_ctx).map(Into::into)));
        SCOPES.with(|s| {
            s.borrow_mut().pop();
        });
        match outcome {
            Ok(Ok(effect)) => {
                if let Err(late) = handle.finish_setup(&fiber, effect) {
                    late.dispose();
                    return Err(CordisError::InactiveContext {
                        action: "finish an effect",
                        fiber: Some(fiber.name.clone()),
                    });
                }
                Ok(handle)
            }
            Ok(Err(err)) => {
                handle.dispose();
                Err(CordisError::ComponentError(ComponentError(err)))
            }
            Err(payload) => {
                handle.dispose();
                std::panic::resume_unwind(payload);
            }
        }
    }

    /// Register an asynchronous revertible effect on the current fiber.
    ///
    /// Nested registrations made through the scoped [`Context`] passed to
    /// `setup` are collected into this effect across `.await` points and
    /// threads. If `setup` returns `Err`, panics, or its future is dropped
    /// before completion, everything already registered is rolled back in
    /// reverse order. If the owning execution ends during setup, registrations
    /// are revoked immediately. A later successful result runs its own cleanup
    /// and returns [`CordisError::InactiveContext`].
    pub async fn effect_async<E, F, Fut>(
        &self,
        label: impl Into<Cow<'static, str>>,
        setup: F,
    ) -> Result<EffectHandle, CordisError>
    where
        E: Into<EffectOutcome>,
        F: FnOnce(Context) -> Fut,
        Fut: Future<Output = Result<E, Box<dyn std::error::Error + Send + Sync>>> + Send,
    {
        let (fiber, handle) = self.begin_effect(label)?;
        let inner_ctx = self.with_scope(handle.clone());
        let mut cancel_guard = AsyncEffectCancelGuard {
            handle: Some(handle.clone()),
        };

        let outcome = catch_future_panic(setup(inner_ctx)).await;
        match outcome {
            Ok(Ok(effect)) => {
                let finished = handle.finish_setup(&fiber, effect.into());
                let _ = cancel_guard.handle.take();
                if let Err(late) = finished {
                    late.dispose_async().await;
                    return Err(CordisError::InactiveContext {
                        action: "finish an async effect",
                        fiber: Some(fiber.name.clone()),
                    });
                }
                Ok(handle)
            }
            Ok(Err(err)) => {
                let _ = cancel_guard.handle.take();
                handle.dispose_async().await;
                Err(CordisError::ComponentError(ComponentError(err)))
            }
            Err(failure) => {
                let msg = panic_message(&failure.payload);
                // Drop can fail after setup returned its final disposer. It
                // belongs at the head of this scope's rollback, even then.
                if let Some(Ok(effect)) = failure.output {
                    if let Err(late) = handle.finish_setup(&fiber, effect.into()) {
                        late.dispose_async().await;
                    }
                }
                let _ = cancel_guard.handle.take();
                handle.dispose_async().await;
                Err(CordisError::ComponentError(ComponentError::new(format!(
                    "async effect panicked: {msg}"
                ))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn consumed_once_listeners_release_child_effects_before_the_parent() {
        let ctx = Context::new();
        let mut children = Vec::new();
        let parent = ctx
            .effect("long-lived", |scope| {
                for _ in 0..32 {
                    // The captured context still registers under the collecting
                    // parent. Each listener fires while that parent is open.
                    let child = ctx.once("tick", |_, _| None)?;
                    children.push(Arc::downgrade(&child.inner));
                    scope.emit("tick", &Value::Null);
                }
                let late = scope.once("later", |_, _| None)?;
                children.push(Arc::downgrade(&late.inner));
                Ok(())
            })
            .unwrap();
        ctx.emit("later", &Value::Null);
        assert!(parent.is_alive());
        assert_eq!(
            children
                .iter()
                .filter(|weak| weak.upgrade().is_some())
                .count(),
            0
        );
    }
}
