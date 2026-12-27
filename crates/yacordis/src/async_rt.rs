//! Runtime-agnostic async primitives shared across the core.
//!
//! Everything here builds solely on `std::future` and `std::task` so `yacordis`
//! imposes zero external async runtime dependencies while interoperating
//! seamlessly with Tokio or any host-supplied [`crate::WorkExecutor`].

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

/// Heap-allocated, pinned, `Send` future used across erased trait boundaries
/// (`Component`, `EventBus`, `Service`, `WorkExecutor`).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Result of an operation that may complete synchronously with zero heap
/// allocation or suspend asynchronously as a [`BoxFuture`].
pub enum MaybeAsync<'a, T> {
    /// Completed immediately on the calling thread without allocating a future.
    Ready(T),
    /// Suspended work to be polled to completion.
    Pending(BoxFuture<'a, T>),
}

impl<'a, T> MaybeAsync<'a, T> {
    /// Whether the value is already available synchronously.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready(_))
    }

    /// Transform the resolved value, preserving the synchronous fast path.
    pub fn map<U>(self, f: impl FnOnce(T) -> U + Send + 'a) -> MaybeAsync<'a, U>
    where
        T: Send + 'a,
    {
        match self {
            Self::Ready(value) => MaybeAsync::Ready(f(value)),
            Self::Pending(fut) => MaybeAsync::Pending(Box::pin(async move { f(fut.await) })),
        }
    }

    /// Resolve to the output asynchronously.
    pub async fn resolve(self) -> T {
        match self {
            Self::Ready(value) => value,
            Self::Pending(fut) => fut.await,
        }
    }

    /// Convert into a boxed future.
    pub fn into_future(self) -> BoxFuture<'a, T>
    where
        T: Send + 'a,
    {
        match self {
            Self::Ready(value) => Box::pin(async move { value }),
            Self::Pending(fut) => fut,
        }
    }
}

struct SignalState {
    generation: u64,
    wakers: Vec<Waker>,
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
                wakers: Vec::new(),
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
        for waker in wakers {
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
            check,
        }
    }
}

pub(crate) struct WaitSignal<'a, F> {
    signal: &'a AsyncSignal,
    check: F,
}

impl<F, R> Future for WaitSignal<'_, F>
where
    F: FnMut() -> Option<R> + Unpin,
{
    type Output = R;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        loop {
            let gen_before = self.signal.state.lock().unwrap().generation;
            if let Some(value) = (self.check)() {
                return Poll::Ready(value);
            }
            let mut state = self.signal.state.lock().unwrap();
            if state.generation != gen_before {
                continue;
            }
            let waker = cx.waker();
            if !state
                .wakers
                .iter()
                .any(|existing| existing.will_wake(waker))
            {
                state.wakers.push(waker.clone());
            }
            return Poll::Pending;
        }
    }
}

/// Concurrently drives a collection of boxed futures to completion.
pub(crate) struct JoinAll<'a, T> {
    futures: Vec<Option<BoxFuture<'a, T>>>,
    outputs: Vec<Option<T>>,
    remaining: usize,
}

impl<'a, T> JoinAll<'a, T> {
    pub(crate) fn new(futures: Vec<BoxFuture<'a, T>>) -> Self {
        let len = futures.len();
        let mut outputs = Vec::with_capacity(len);
        outputs.resize_with(len, || None);
        Self {
            futures: futures.into_iter().map(Some).collect(),
            outputs,
            remaining: len,
        }
    }
}

impl<T: Unpin> Future for JoinAll<'_, T> {
    type Output = Vec<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.remaining == 0 {
            return Poll::Ready(
                std::mem::take(&mut this.outputs)
                    .into_iter()
                    .map(|item| item.expect("all outputs ready"))
                    .collect(),
            );
        }
        for i in 0..this.futures.len() {
            let Some(fut) = this.futures[i].as_mut() else {
                continue;
            };
            if let Poll::Ready(output) = fut.as_mut().poll(cx) {
                this.futures[i] = None;
                this.outputs[i] = Some(output);
                this.remaining -= 1;
            }
        }
        if this.remaining == 0 {
            Poll::Ready(
                std::mem::take(&mut this.outputs)
                    .into_iter()
                    .map(|item| item.expect("all outputs ready"))
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    }
}

struct ThreadParkWaker(Thread);

impl Wake for ThreadParkWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Drive a future to completion on the current OS thread. Used only on
/// non-executor threads when a synchronous API must finish an async teardown.
pub(crate) fn block_on_local<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = Waker::from(Arc::new(ThreadParkWaker(thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}
