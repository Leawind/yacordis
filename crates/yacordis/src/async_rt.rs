//! Runtime-agnostic async primitives shared across the core.
//!
//! Everything here builds solely on `std::future` and `std::task` so `yacordis`
//! imposes zero external async runtime dependencies while interoperating
//! seamlessly with Tokio or any host-supplied [`crate::WorkExecutor`].

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{self, Arc};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::{self, Thread};

mod signal;
pub(crate) use signal::AsyncSignal;

/// Heap-allocated, pinned, `Send` future used across erased trait boundaries
/// (`Component`, `EventBus`, `Service`, `WorkExecutor`).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) struct FuturePanic<T> {
    pub payload: Box<dyn std::any::Any + Send>,
    // A successful setup may already have handed us resources to roll back
    // by the time its destructor fails.
    pub output: Option<T>,
}

/// Isolate a user future's poll and destructor separately. Construct the
/// guard before handing the future to any adapter that awaits it.
pub(crate) fn catch_future_panic<F: Future>(
    future: F,
) -> impl Future<Output = Result<F::Output, FuturePanic<F::Output>>> {
    CatchFuturePanic(Some(future))
}

struct CatchFuturePanic<F>(Option<F>);

impl<F: Future> Future for CatchFuturePanic<F> {
    type Output = Result<F::Output, FuturePanic<F::Output>>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        // SAFETY: both completion and cancellation drop the future in place.
        // Neither path moves it out of the pinned option.
        let mut slot = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        let inner = slot.as_mut().as_pin_mut().expect("polled after completion");
        let result = match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(value)) => Ok(value),
            Err(payload) => Err(payload),
        };

        // End the poll's unwind before running user Drop. Report only the
        // original panic if both operations fail.
        let cleanup = catch_unwind(AssertUnwindSafe(|| slot.set(None)));
        Poll::Ready(match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(value), Err(payload)) => Err(FuturePanic {
                payload,
                output: Some(value),
            }),
            (Err(payload), _) => Err(FuturePanic {
                payload,
                output: None,
            }),
        })
    }
}

impl<F> Drop for CatchFuturePanic<F> {
    fn drop(&mut self) {
        // Cancellation can itself happen during unwinding, including before
        // the first poll. Do not run error callbacks from this destructor.
        if self.0.is_some() {
            let _ = catch_unwind(AssertUnwindSafe(|| self.0 = None));
        }
    }
}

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

/// Drive a future to completion on a non-executor host thread for
/// synchronous teardown or a blocking RPC call.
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
