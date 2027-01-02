#![allow(dead_code)]

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context as TaskContext, Poll, Wake, Waker};

// Only run in a dedicated child with a 32 MiB old generation. Cap the
// allocation even if a launcher silently ignores the requested V8 limit.
pub const OOM: &str = r#"const keep=globalThis.retained=[]
    for(let n=0;n<160;++n) keep.push(new Array(65536).fill(n))
    throw Error('V8 did not hit its requested heap limit')"#;

struct ThreadWaker(std::thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

pub fn block_on<F: Future>(fut: F) -> F::Output {
    wait_for_future(fut, None)
}

#[track_caller]
pub fn block_on_timeout<F: Future>(fut: F, timeout: std::time::Duration) -> F::Output {
    wait_for_future(fut, Some(std::time::Instant::now() + timeout))
}

#[track_caller]
fn wait_for_future<F: Future>(fut: F, deadline: Option<std::time::Instant>) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => match deadline {
                Some(end) => {
                    let remaining = end
                        .checked_duration_since(std::time::Instant::now())
                        .expect("test future stalled");
                    std::thread::park_timeout(remaining);
                }
                None => std::thread::park(),
            },
        }
    }
}

pub struct TempPluginDir {
    path: PathBuf,
}

impl TempPluginDir {
    pub fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("yacordis-node-test-{label}-{pid}-{id}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp plugin dir");
        Self { path }
    }

    pub fn write(&self, name: &str, contents: &str) -> PathBuf {
        let file = self.path.join(name);
        std::fs::write(&file, contents).expect("write fixture");
        file
    }
}

impl Drop for TempPluginDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
