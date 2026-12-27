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

use crate::async_rt::{AsyncSignal, BoxFuture, MaybeAsync, block_on_local};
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

struct CatchUnwindPoll<F>(F);

impl<F: Future> Future for CatchUnwindPoll<F> {
    type Output = Result<F::Output, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        // SAFETY: `CatchUnwindPoll` never moves its inner future and has no Drop.
        let inner = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(panic_message(&payload))),
        }
    }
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
    if let Err(msg) = CatchUnwindPoll(first).await {
        errors.push(msg);
    }
    while let Some(item) = remaining.pop() {
        match item {
            DisposerKind::Sync(disposer) => {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(disposer)) {
                    errors.push(panic_message(&payload));
                }
            }
            DisposerKind::Child(child) => {
                if let Err(msg) = CatchUnwindPoll(child.dispose_async()).await {
                    errors.push(msg);
                }
            }
            DisposerKind::MaybeAsync(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(MaybeAsync::Ready(())) => {}
                Ok(MaybeAsync::Pending(fut)) => {
                    if let Err(msg) = CatchUnwindPoll(fut).await {
                        errors.push(msg);
                    }
                }
                Err(payload) => errors.push(panic_message(&payload)),
            },
            DisposerKind::Async(f) => match catch_unwind(AssertUnwindSafe(f)) {
                Ok(fut) => {
                    if let Err(msg) = CatchUnwindPoll(fut).await {
                        errors.push(msg);
                    }
                }
                Err(payload) => errors.push(panic_message(&payload)),
            },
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

impl EffectHandle {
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

    /// Dispose this effect synchronously if all disposers are synchronous, or
    /// return a `BoxFuture` if any disposer is asynchronous or another thread
    /// is currently disposing it.
    pub(crate) fn dispose_maybe_async(&self) -> MaybeAsync<'static, ()> {
        self.close_collection();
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
            } else if data.owner == Some(me) {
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
        match run_disposers_maybe_async(disposers) {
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
                MaybeAsync::Pending(Box::pin(async move {
                    let errors = fut.await;
                    drop(finish);
                    report_disposer_errors(&inner, errors);
                }))
            }
        }
    }

    /// Asynchronously dispose this effect, awaiting any async disposers
    /// without blocking the calling thread.
    pub fn dispose_async(&self) -> BoxFuture<'static, ()> {
        self.dispose_maybe_async().into_future()
    }

    /// Run this effect's disposers in reverse order and wait for a
    /// teardown another thread already started. Panicking disposers are
    /// isolated; once all have run, their failures are reported through
    /// the component error event.
    pub fn dispose(&self) {
        match self.dispose_maybe_async() {
            MaybeAsync::Ready(()) => {}
            MaybeAsync::Pending(fut) => {
                let on_executor = self
                    .inner
                    .fiber
                    .upgrade()
                    .and_then(|f| f.core.get().and_then(Weak::upgrade))
                    .is_some_and(|core| core.is_executor_thread());
                if on_executor {
                    if let Some(core) = self
                        .inner
                        .fiber
                        .upgrade()
                        .and_then(|f| f.core.get().and_then(Weak::upgrade))
                    {
                        let pending = crate::fiber::PendingOp::new_async(Some(&core));
                        let exec = core.work.executor();
                        let id = core.work.next_work_id();
                        let cancelled = Arc::new(AtomicBool::new(false));
                        let _ = exec.spawn_future(
                            id,
                            cancelled,
                            Box::pin(async move {
                                fut.await;
                                drop(pending);
                            }),
                        );
                    }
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

    pub(crate) fn push_child(&self, child: EffectHandle) {
        self.inner
            .data
            .lock()
            .unwrap()
            .disposers
            .push(DisposerKind::Child(child));
    }

    pub(crate) fn push_all_kinds(&self, disposers: Vec<DisposerKind>) {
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

/// Thread-local fallback stack used only during synchronous `ctx.effect()`
/// and synchronous component body execution, so closures capturing an outer
/// `Context` still attach nested registrations to the innermost open effect.
struct EffectScope {
    fiber_id: u64,
    handle: EffectHandle,
}

thread_local! {
    static SCOPES: RefCell<Vec<EffectScope>> = const { RefCell::new(Vec::new()) };
}

fn innermost_tls_scope_of(fiber_id: u64) -> Option<EffectHandle> {
    SCOPES.with(|s| {
        s.borrow()
            .iter()
            .rev()
            .find(|scope| scope.fiber_id == fiber_id && scope.handle.is_collecting())
            .map(|scope| scope.handle.clone())
    })
}

/// Attach a fully-built effect to its fiber using explicit `ctx.scope` first
/// (async-safe across threads and `.await` points), falling back to the
/// synchronous thread-local scope when a sync closure captured an outer
/// `Context`.
pub(crate) fn attach_effect_ctx(ctx: &Context, fiber: &Arc<Fiber>, handle: EffectHandle) {
    let ctx_scope = ctx.scope.as_ref().filter(|s| s.is_collecting()).cloned();
    let tls_scope = innermost_tls_scope_of(fiber.id());
    let chosen = match (ctx_scope, tls_scope) {
        (Some(a), Some(b)) => {
            if b.id() > a.id() {
                Some(b)
            } else {
                Some(a)
            }
        }
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    match chosen {
        Some(enclosing) => enclosing.push_child(handle),
        None => fiber.push_effect_batch(handle),
    }
}

/// Attach a fully-built effect when no scoped `Context` is available.
pub(crate) fn attach_effect(fiber: &Arc<Fiber>, handle: EffectHandle) {
    match innermost_tls_scope_of(fiber.id()) {
        Some(enclosing) => enclosing.push_child(handle),
        None => fiber.push_effect_batch(handle),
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
        SCOPES.with(|s| {
            s.borrow_mut().push(EffectScope {
                fiber_id: fiber.id(),
                handle: handle.clone(),
            });
        });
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
        if let Some(handle) = self.handle.take() {
            handle.close_collection();
            handle.dispose();
        }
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
        let handle = EffectHandle::new_open(label, &fiber);
        let inner_ctx = self.with_scope(handle.clone());

        SCOPES.with(|s| {
            s.borrow_mut().push(EffectScope {
                fiber_id: fiber.id(),
                handle: handle.clone(),
            });
        });
        let outcome = catch_unwind(AssertUnwindSafe(|| setup(&inner_ctx)));
        SCOPES.with(|s| {
            s.borrow_mut().pop();
        });
        handle.close_collection();

        match outcome {
            Ok(Ok(effect)) => {
                handle.push_all_kinds(effect.into().into_kinds());
                attach_effect_ctx(self, &fiber, handle.clone());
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
    /// reverse order.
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
        let fiber = self.active_fiber("register an async effect")?;
        let handle = EffectHandle::new_open(label, &fiber);
        let inner_ctx = self.with_scope(handle.clone());
        let mut cancel_guard = AsyncEffectCancelGuard {
            handle: Some(handle.clone()),
        };

        let outcome = CatchUnwindPoll(setup(inner_ctx)).await;
        handle.close_collection();

        match outcome {
            Ok(Ok(effect)) => {
                let _ = cancel_guard.handle.take();
                handle.push_all_kinds(effect.into().into_kinds());
                attach_effect_ctx(self, &fiber, handle.clone());
                Ok(handle)
            }
            Ok(Err(err)) => {
                let _ = cancel_guard.handle.take();
                handle.dispose_async().await;
                Err(CordisError::ComponentError(ComponentError(err)))
            }
            Err(msg) => {
                let _ = cancel_guard.handle.take();
                handle.dispose_async().await;
                Err(CordisError::ComponentError(ComponentError::new(format!(
                    "async effect panicked: {msg}"
                ))))
            }
        }
    }
}
