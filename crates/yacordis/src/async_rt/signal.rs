//! The same notification algorithm runs with std in the core and with
//! Loom synchronization primitives in the interleaving tests.
use super::sync::{Condvar, Mutex};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::{Duration, Instant};

struct SignalState {
    generation: u64,
    // A task can be polling several independent waits on this signal.
    // A waker is therefore not an identity for a single registration.
    next_id: u64,
    wakers: BTreeMap<u64, Waker>,
}

/// Generation-based notification primitive supporting both blocking
/// (`Condvar`) and non-blocking async (`Waker`) waiters without lost wakeups
/// or lock-order inversions.
pub(crate) struct AsyncSignal {
    state: Mutex<SignalState>,
    cv: Condvar,
}

impl Default for AsyncSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl AsyncSignal {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(SignalState {
                generation: 0,
                next_id: 0,
                wakers: BTreeMap::new(),
            }),
            cv: Condvar::new(),
        }
    }

    /// Wake all synchronous and asynchronous waiters.
    pub(crate) fn notify_all(&self) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state.generation = state.generation.wrapping_add(1);
            self.cv.notify_all();
            std::mem::take(&mut state.wakers)
        };
        for waker in wakers.into_values() {
            waker.wake();
        }
    }

    /// Block until `check()` returns `Some(value)` or `timeout` elapses.
    /// `check` is never invoked while holding `AsyncSignal`'s internal lock.
    pub(crate) fn wait_sync_until<R>(
        &self,
        mut check: impl FnMut() -> Option<R>,
        timeout: Duration,
    ) -> Option<R> {
        if let Some(value) = check() {
            return Some(value);
        }
        let started = Instant::now();
        loop {
            let gen_before = self.state.lock().unwrap().generation;
            if let Some(value) = check() {
                return Some(value);
            }
            let elapsed = started.elapsed();
            if elapsed >= timeout {
                return None;
            }
            let remaining = timeout
                .saturating_sub(elapsed)
                .min(Duration::from_secs(3600));
            let state = self.state.lock().unwrap();
            if state.generation != gen_before {
                continue;
            }
            let (_guard, _) = self.cv.wait_timeout(state, remaining).unwrap();
        }
    }

    /// Asynchronously wait until `check()` returns `Some(value)`.
    /// `check` is never invoked while holding `AsyncSignal`'s internal lock.
    pub(crate) fn wait_async_until<'a, F, R>(&'a self, check: F) -> WaitSignal<'a, F>
    where
        F: FnMut() -> Option<R> + Unpin,
    {
        WaitSignal {
            signal: self,
            registration: None,
            check,
        }
    }
}

pub(crate) struct WaitSignal<'a, F> {
    signal: &'a AsyncSignal,
    registration: Option<u64>,
    check: F,
}

impl<F> WaitSignal<'_, F> {
    fn unregister(&mut self) {
        if let Some(id) = self.registration.take() {
            // The last waker may own a task whose destructor re-enters us.
            let removed = self.signal.state.lock().unwrap().wakers.remove(&id);
            drop(removed);
        }
    }
}

impl<F> Drop for WaitSignal<'_, F> {
    fn drop(&mut self) {
        self.unregister();
    }
}

impl<F, R> Future for WaitSignal<'_, F>
where
    F: FnMut() -> Option<R> + Unpin,
{
    type Output = R;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let generation = this.signal.state.lock().unwrap().generation;
            if let Some(value) = (this.check)() {
                this.unregister();
                return Poll::Ready(value);
            }

            // Run executor code (including clone and drop) outside the lock.
            let waker = cx.waker().clone();
            let mut state = this.signal.state.lock().unwrap();
            if state.generation != generation {
                continue;
            }
            // Never recycle an id on notification. An earlier waiter may
            // still be dropped after a new generation has registered.
            let id = *this.registration.get_or_insert_with(|| {
                let id = state.next_id;
                state.next_id = id.wrapping_add(1);
                id
            });
            let previous = state.wakers.insert(id, waker);
            drop(state);
            drop(previous);
            return Poll::Pending;
        }
    }
}
