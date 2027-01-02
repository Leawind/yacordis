use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::Value;

use super::IpcOptions;

/// A guest-reported process.memoryUsage() sample. All sizes are bytes.
/// This is diagnostic data from the guest, not a trusted accounting source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeMemoryUsage {
    /// Process id reported by the Node runner.
    pub pid: u32,
    /// Resident memory across the process.
    pub rss: u64,
    /// Allocated V8 heap.
    pub heap_total: u64,
    /// Used V8 heap.
    pub heap_used: u64,
    /// Native memory associated with JS objects.
    pub external: u64,
    /// ArrayBuffer and Buffer memory, already counted in external.
    pub array_buffers: u64,
}

impl NodeMemoryUsage {
    fn parse(message: &str) -> Option<Self> {
        let sample: Value = serde_json::from_str(message).ok()?;
        Some(Self {
            pid: sample["pid"].as_u64()?.try_into().ok()?,
            rss: sample["rss"].as_u64()?,
            heap_total: sample["heapTotal"].as_u64()?,
            heap_used: sample["heapUsed"].as_u64()?,
            external: sample["external"].as_u64()?,
            array_buffers: sample["arrayBuffers"].as_u64()?,
        })
    }
}

/// Optional, rate-limited Node memory sampler. At most one sample can be in
/// flight per process. No sampler or log wrapper is installed by default.
#[derive(Clone)]
pub struct MemoryMonitor {
    interval_ms: u32,
    observe: Arc<dyn Fn(NodeMemoryUsage) + Send + Sync>,
}

impl MemoryMonitor {
    /// Use an interval clamped to 100..=2,147,483,647 ms. Observers run on
    /// the host's IPC background thread and should return promptly.
    pub fn new(
        interval: Duration,
        observe: impl Fn(NodeMemoryUsage) + Send + Sync + 'static,
    ) -> Self {
        Self {
            interval_ms: interval.as_millis().clamp(100, i32::MAX as u128) as u32,
            observe: Arc::new(observe),
        }
    }

    pub(super) fn attach(&self, command: &mut Command, ipc: &mut IpcOptions) {
        // Use the existing background log channel without reserving a global
        // application log target or changing the language-neutral protocol.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let tag = format!(
            "yacordis/node/memory/{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        command.arg(self.interval_ms.to_string()).arg(&tag);
        let observe = self.observe.clone();
        let downstream = ipc.log_sink.take();
        ipc.log_sink = Some(Arc::new(move |level, target, msg| {
            if level == i32::MIN && target == tag {
                if let Some(sample) = NodeMemoryUsage::parse(msg) {
                    let _ =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observe(sample)));
                    return;
                }
            }
            if let Some(sink) = &downstream {
                sink(level, target, msg);
            } else {
                eprintln!("[{target}] {msg}");
            }
        }));
    }
}
