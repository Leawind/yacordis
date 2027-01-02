//! Check the production signal with Loom controlling the locks, condition
//! variable and state publication. Only the executor's waker uses std::Arc,
//! as required by std::task::Wake. Record all observable wakes via Loom.

use loom::sync;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

#[path = "../src/async_rt/signal.rs"]
mod signal;
use signal::AsyncSignal;

struct Task(AtomicBool);

impl Wake for Task {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

fn task() -> (std::sync::Arc<Task>, Waker) {
    let task = std::sync::Arc::new(Task(AtomicBool::new(false)));
    let waker = Waker::from(task.clone());
    (task, waker)
}

#[test]
fn publish_during_check_or_registration_cannot_strand_a_waiter() {
    loom::model(|| {
        let state = Arc::new((AsyncSignal::new(), AtomicBool::new(false)));
        let writer = state.clone();
        let work = thread::spawn(move || {
            writer.1.store(true, Ordering::Release);
            writer.0.notify_all();
        });
        let (task, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = std::pin::pin!(
            state
                .0
                .wait_async_until(|| state.1.load(Ordering::Acquire).then_some(()))
        );
        let pending = wait.as_mut().poll(&mut cx).is_pending();
        work.join().unwrap();
        if pending {
            assert!(task.0.load(Ordering::Acquire), "missed notification");
            assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
        }
    });
}

#[test]
fn blocking_waiter_cannot_miss_publication_around_condvar_wait() {
    loom::model(|| {
        let state = Arc::new((AsyncSignal::new(), AtomicBool::new(false)));
        let writer = state.clone();
        let work = thread::spawn(move || {
            writer.1.store(true, Ordering::Release);
            writer.0.notify_all();
        });
        // Loom models a condition wait without a timer. A missed notification
        // deadlocks the model instead of being hidden by a periodic retry.
        let result = state.0.wait_sync_until(
            || state.1.load(Ordering::Acquire).then_some(()),
            Duration::from_secs(60),
        );
        assert_eq!(result, Some(()));
        work.join().unwrap();
    });
}

#[test]
fn stale_cancellation_cannot_remove_a_new_waiter_during_notification() {
    loom::model(|| {
        let signal = Arc::new(AsyncSignal::new());
        let other = signal.clone();
        let old = thread::spawn(move || {
            let mut old = Box::pin(other.wait_async_until(|| None::<()>));
            assert!(
                old.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            thread::yield_now();
            drop(old);
        });
        signal.notify_all();
        let (task, waker) = task();
        let mut new = std::pin::pin!(signal.wait_async_until(|| None::<()>));
        assert!(
            new.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        old.join().unwrap();
        signal.notify_all();
        assert!(task.0.load(Ordering::Acquire));
    });
}

#[test]
fn dropping_a_task_may_notify_the_same_signal() {
    struct Reentrant(Arc<AsyncSignal>);
    impl Wake for Reentrant {
        fn wake(self: std::sync::Arc<Self>) {
            panic!("cancelled waiter was still registered");
        }
    }
    impl Drop for Reentrant {
        fn drop(&mut self) {
            self.0.notify_all();
        }
    }
    loom::model(|| {
        let signal = Arc::new(AsyncSignal::new());
        let (observer, waker) = task();
        let mut first = std::pin::pin!(signal.wait_async_until(|| None::<()>));
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let mut second = Box::pin(signal.wait_async_until(|| None::<()>));
        let reentrant = Waker::from(std::sync::Arc::new(Reentrant(signal.clone())));
        assert!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(&reentrant))
                .is_pending()
        );
        drop(reentrant);
        drop(second);
        assert!(observer.0.load(Ordering::Acquire));
    });
}
