//! No sibling tests may schedule another timeout in this process. Every
//! async call below must wake even when it is the last entry in the queue.

mod common;

use std::sync::mpsc;
use std::time::{Duration, Instant};

use common::{TempPluginDir, block_on};
use serde_json::json;
use yacordis::{Context, FiberState};
use yacordis_node::{NodeLoader, NodeOptions};

#[test]
fn call_timeout_and_disposer_timeout_prevent_hung_plugin_deadlock() {
    let dir = TempPluginDir::new("timeouts");
    let entry = dir.write(
        "hanger.mjs",
        r#"
export const name = 'hanger-plugin'
export function apply(ctx) {
  ctx.on('hang/sync', async () => {
    await new Promise(() => {})
    return { never: true }
  })
  ctx.on('hang/async', async () => {
    await new Promise(() => {})
    return { never: true }
  })
  return async () => {
    await new Promise(() => {})
  }
}
"#,
    );

    let opts = NodeOptions::default()
        .with_call_timeout(Duration::from_millis(200))
        .with_disposer_timeout(Duration::from_millis(200));

    let ctx = Context::new();
    let host = NodeLoader::load_with_options(&entry, &opts).expect("load hanger");
    // A deadline outside the executor also detects a permanently lost wake.
    let (done, finished) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        block_on(async {
            let fiber = host.install_async(&ctx, json!({})).await.expect("install");
            assert_eq!(fiber.state(), FiberState::Active);

            let t0 = Instant::now();
            let sync_res = ctx.bail("hang/sync", &json!({}));
            assert_eq!(sync_res, None, "hung sync call must time out");
            assert!(
                t0.elapsed() < Duration::from_secs(3),
                "sync call timeout took too long: {:?}",
                t0.elapsed()
            );

            let t1 = Instant::now();
            let async_res = ctx.serial("hang/async", &json!({})).await;
            assert_eq!(async_res, None, "hung async call must time out");
            assert!(
                t1.elapsed() < Duration::from_secs(3),
                "async call timeout took too long: {:?}",
                t1.elapsed()
            );

            let t2 = Instant::now();
            fiber.dispose_async().await;
            host.unload_async().await.expect("unload after timeout");
            assert!(
                t2.elapsed() < Duration::from_secs(3),
                "disposer timeout + unload took too long: {:?}",
                t2.elapsed()
            );
        });
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(10))
        .expect("isolated IPC timeout stalled");
    worker.join().unwrap();
}
