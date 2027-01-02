//! A caller can stop waiting for a transition without cancelling its cleanup.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use crate::async_rt::{AsyncSignal, BoxFuture, MaybeAsync, block_on_local};
use crate::context::Core;
use crate::fiber::{Fiber, FiberActivityGuard, PendingOp};

thread_local! {
    static POLLING: Cell<bool> = const { Cell::new(false) };
    static DEFERRED: RefCell<Vec<Box<dyn FnOnce()>>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn polling() -> bool {
    POLLING.get()
}

// The initial poll can run on any host thread. Nested service withdrawal
// must yield even if the host executor doesn't recognize the polling thread.
fn poll_transition<T>(
    operation: &mut BoxFuture<'_, T>,
    cx: &mut Context<'_>,
    inherited_fibers: &[Weak<Fiber>],
) -> Poll<T> {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            POLLING.set(self.0);
        }
    }
    let _inherited = FiberActivityGuard::inherit(inherited_fibers);
    let _restore = Restore(POLLING.replace(true));
    operation.as_mut().poll(cx)
}

struct Completion<T> {
    value: Mutex<Option<Result<T, Box<dyn Any + Send>>>>,
    signal: AsyncSignal,
}

/// Start a transition whose caller cannot join it. A synchronous reentrant
/// call gets one more inline poll once the outer lifecycle releases its
/// bindings. Only a still-suspended transition needs the executor.
pub(crate) fn start<T: Send + 'static>(
    core: &Arc<Core>,
    mut operation: BoxFuture<'static, T>,
) -> Option<T> {
    if core.must_yield() {
        return match drive(Some(core), operation) {
            MaybeAsync::Ready(value) => Some(value),
            MaybeAsync::Pending(_) => None,
        };
    }
    debug_assert!(crate::fiber::in_fiber_lifecycle());
    let pending = PendingOp::new_async(Some(core));
    if let Poll::Ready(value) =
        poll_transition(&mut operation, &mut Context::from_waker(Waker::noop()), &[])
    {
        return Some(value);
    }
    let owner = core.clone();
    DEFERRED.with(|queue| {
        queue.borrow_mut().push(Box::new(move || {
            drop(drive(Some(&owner), operation));
            drop(pending);
        }));
    });
    None
}

pub(crate) fn resume_deferred() {
    for resume in DEFERRED.with(RefCell::take) {
        resume();
    }
}

/// Synchronous transitions finish on the caller. On suspension the executor
/// takes ownership of the *same* pinned future. The caller only holds a
/// single-use receipt. No work unit is attached to the fiber being drained.
pub(crate) fn drive<T: Send + 'static>(
    core: Option<&Arc<Core>>,
    mut operation: BoxFuture<'static, T>,
) -> MaybeAsync<'static, T> {
    let pending = PendingOp::new_async(core);
    let inherited = crate::fiber::active_fiber_lifecycles();
    if let Poll::Ready(result) =
        poll_transition(&mut operation, &mut Context::from_waker(Waker::noop()), &[])
    {
        return MaybeAsync::Ready(result);
    }
    let completion = Arc::new(Completion {
        value: Mutex::new(None),
        signal: AsyncSignal::new(),
    });
    let sender = completion.clone();
    let keep_alive = core.cloned();
    let task = Box::pin(async move {
        let outcome = poll_fn(|cx| {
            match catch_unwind(AssertUnwindSafe(|| {
                poll_transition(&mut operation, cx, &inherited)
            })) {
                Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
                Ok(Poll::Pending) => Poll::Pending,
                Err(payload) => Poll::Ready(Err(payload)),
            }
        })
        .await;
        *sender.value.lock().unwrap() = Some(outcome);
        drop(keep_alive);
        drop(pending);
        sender.signal.notify_all();
    });
    submit(core, task);
    MaybeAsync::Pending(Box::pin(async move {
        match completion
            .signal
            .wait_async_until(|| completion.value.lock().unwrap().take())
            .await
        {
            Ok(value) => value,
            Err(payload) => resume_unwind(payload),
        }
    }))
}

/// The host may reject submissions (e.g. during shutdown). Only transfer
/// the continuation once the executor actually takes it, so a rejection
/// cannot silently discard a stack of remaining disposers.
pub(crate) fn submit(core: Option<&Arc<Core>>, task: BoxFuture<'static, ()>) {
    let task = if let Some(core) = core {
        let slot = Arc::new(Mutex::new(Some(task)));
        let queued = slot.clone();
        let result = core.work.executor().spawn_future(
            core.work.next_work_id(),
            Arc::new(AtomicBool::new(false)),
            Box::pin(async move {
                let task = queued.lock().unwrap().take();
                if let Some(task) = task {
                    task.await;
                }
            }),
        );
        let Err(err) = result else { return };
        eprintln!("[yacordis] executor rejected teardown, using recovery thread: {err}");
        let Some(task) = slot.lock().unwrap().take() else {
            return;
        };
        task
    } else {
        task
    };
    std::thread::Builder::new()
        .name("yacordis-teardown".into())
        .spawn(move || block_on_local(task))
        .expect("could not schedule teardown recovery");
}

/// Keep public asynchronous methods lazy until the first poll.
pub(crate) fn owned<T: Send + 'static>(
    core: &Arc<Core>,
    operation: BoxFuture<'static, T>,
) -> BoxFuture<'static, T> {
    let core = core.clone();
    Box::pin(async move { drive(Some(&core), operation).resolve().await })
}
