//! Process-isolated residue test for Node.js IPC components.
//!
//! One test function on purpose: `yacordis::test_support::live_objects()` is
//! process-global, so parallel sibling tests in the same binary would race
//! the baseline.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::{Context, FiberState};
use yacordis_node::NodeLoader;

struct TempPluginDir {
    path: PathBuf,
}

impl TempPluginDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("yacordis-node-residue-{label}-{pid}-{id}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp plugin dir");
        Self { path }
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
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

#[test]
fn node_ipc_lifecycle_leaves_no_core_or_fiber_residue() {
    let dir = TempPluginDir::new("lifecycle");
    let timer_path = dir.write(
        "timer.mjs",
        r#"
export const name = 'residue-timer'
export function apply(ctx) {
  const pending = new Set()
  const track = (promise) => {
    const settled = promise.catch(() => {})
    pending.add(settled)
    void settled.then(() => pending.delete(settled))
  }
  const timer = setInterval(() => {
    track(ctx.emit('tick', { ok: true }))
  }, 15)
  ctx.fiber.signal.addEventListener('abort', () => {
    clearInterval(timer)
    track(ctx.emit('aborted', { ok: true }))
  })
  return async () => {
    clearInterval(timer)
    while (pending.size > 0) {
      await Promise.all([...pending])
    }
  }
}
"#,
    );
    let provider_path = dir.write(
        "rpc_provider.mjs",
        r#"
export const name = 'residue-provider'
export const provides = ['calc']
export function apply(ctx) {
  ctx.setRpc('calc', {
    async add(a, b) {
      return a + b
    },
    async track(label) {
      this.caller.set(`tracked/${label}`, { owner: label })
      return { attached: true }
    },
  })
}
"#,
    );
    let consumer_path = dir.write(
        "rpc_consumer.mjs",
        r#"
export const name = 'residue-consumer'
export const inject = ['calc']
export const provides = ['consumer/result', 'tracked/alice']
export async function apply(ctx) {
  const calc = ctx.service('calc')
  const sum = await calc.add(19, 23)
  const tracked = await calc.track('alice')
  ctx.set('consumer/result', { sum, tracked })
}
"#,
    );

    // Warm up one-off runtime allocations before recording the baseline.
    {
        let warm = Context::new();
        drop(warm);
        yacordis::quiesce();
    }
    let baseline = yacordis::test_support::live_objects();

    {
        let ctx = Context::new();
        let aborted = Arc::new(Mutex::new(false));
        let aborted_clone = Arc::clone(&aborted);
        ctx.on("aborted", move |_, _| {
            *aborted_clone.lock().unwrap() = true;
            None
        })
        .unwrap();

        let timer_host = NodeLoader::load_file(&timer_path).unwrap();
        let timer_fiber = timer_host.install(&ctx, json!({})).unwrap();
        assert_eq!(timer_fiber.state(), FiberState::Active);

        let provider = NodeLoader::load_file(&provider_path).unwrap();
        let consumer = NodeLoader::load_file(&consumer_path).unwrap();
        let f_provider = provider.install(&ctx, json!({})).unwrap();
        let f_consumer = consumer.install(&ctx, json!({})).unwrap();
        assert_eq!(f_provider.state(), FiberState::Active);
        assert_eq!(f_consumer.state(), FiberState::Active);
        assert_eq!(
            *ctx.get::<Value>("consumer/result").unwrap(),
            json!({ "sum": 42, "tracked": { "attached": true } })
        );
        assert!(ctx.has("tracked/alice"));

        f_consumer.dispose();
        assert!(!ctx.has("tracked/alice"));
        f_provider.dispose();
        consumer.unload().unwrap();
        provider.unload().unwrap();

        timer_fiber.dispose();
        assert!(*aborted.lock().unwrap(), "fiber.signal should abort");
        timer_host.unload().unwrap();
    }

    yacordis::quiesce();
    assert_eq!(
        yacordis::test_support::live_objects(),
        baseline,
        "Node IPC lifecycle must leave no live Core or Fiber behind"
    );
}
