//! Multi-cycle stability soak test for `yacordis-node` / `yacordis-ipc`.
//!
//! One test function on purpose: process-global `live_objects()`, `live_blobs()`,
//! RSS memory, and idle CPU time are measured without sibling test interference.

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use serde_json::json;
use yacordis::{Context, FiberState};
use yacordis_loader::blobs::{self, HostBlob};
use yacordis_node::{NodeLoader, UnloadError};

struct ThreadWaker(std::thread::Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => std::thread::park(),
        }
    }
}

struct TempPluginDir {
    path: PathBuf,
}

impl TempPluginDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("yacordis-node-soak-{label}-{pid}-{id}"));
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

#[cfg(target_os = "linux")]
fn current_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    None
}

#[cfg(windows)]
fn current_rss_kib() -> Option<u64> {
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut core::ffi::c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut core::ffi::c_void,
            ppsmem_counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    let mut counters = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        page_fault_count: 0,
        peak_working_set_size: 0,
        working_set_size: 0,
        quota_peak_paged_pool_usage: 0,
        quota_paged_pool_usage: 0,
        quota_peak_non_paged_pool_usage: 0,
        quota_non_paged_pool_usage: 0,
        pagefile_usage: 0,
        peak_pagefile_usage: 0,
    };
    let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb) };
    if ok != 0 {
        Some((counters.working_set_size / 1024) as u64)
    } else {
        None
    }
}

#[cfg(target_os = "macos")]
fn current_rss_kib() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(out.stdout)
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

#[cfg(not(any(target_os = "linux", windows, target_os = "macos")))]
fn current_rss_kib() -> Option<u64> {
    None
}

#[cfg(windows)]
fn process_cpu_time() -> Option<Duration> {
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut core::ffi::c_void;
        fn GetProcessTimes(
            process: *mut core::ffi::c_void,
            creation: *mut FileTime,
            exit: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
    }

    let mut creation = FileTime::default();
    let mut exit = FileTime::default();
    let mut kernel = FileTime::default();
    let mut user = FileTime::default();
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    };
    if ok == 0 {
        return None;
    }
    let to_100ns = |ft: FileTime| ((ft.high as u64) << 32) | (ft.low as u64);
    let total_100ns = to_100ns(kernel).saturating_add(to_100ns(user));
    Some(Duration::from_nanos(total_100ns.saturating_mul(100)))
}

#[cfg(target_os = "linux")]
fn process_cpu_time() -> Option<Duration> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let after_comm = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(Duration::from_millis(
        utime.saturating_add(stime).saturating_mul(10),
    ))
}

#[cfg(not(any(target_os = "linux", windows)))]
fn process_cpu_time() -> Option<Duration> {
    None
}

async fn unload_with_retry(host: &yacordis_node::IpcComponentHost) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match host.unload_async().await {
            Ok(()) => return,
            Err(UnloadError::InFlight { .. }) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(err) => panic!("unexpected unload error: {err:?}"),
        }
    }
}

#[test]
#[ignore = "slow: multi-cycle Node IPC fiber churn and subprocess respawn soak"]
fn repeated_node_ipc_cycles_keep_memory_cpu_blobs_and_objects_stable() {
    const FIBER_CYCLES: u64 = 50;
    const SUBPROCESS_CYCLES: u64 = 15;

    let dir = TempPluginDir::new("stability");
    let v1_path = dir.write(
        "v1.mjs",
        r#"
export const name = 'soak-v1'
export const provides = ['soak-svc']
export function apply(ctx, config) {
  ctx.provideService('soak-svc', {
    async echo(n) {
      return { ver: 1, n, tag: config.tag }
    },
  })
  ctx.on('soak/blob', async (args) => {
    const bytes = await ctx.readBlob(args.blob)
    const out = await ctx.writeBlob(bytes)
    return { blob: out }
  })
}
"#,
    );
    let v2_path = dir.write(
        "v2.mjs",
        r#"
export const name = 'soak-v2'
export const provides = ['soak-svc']
export function apply(ctx, config) {
  ctx.provideService('soak-svc', {
    async echo(n) {
      return { ver: 2, n, tag: config.tag }
    },
  })
}
"#,
    );
    let timer_path = dir.write(
        "timer.mjs",
        r#"
export const name = 'soak-timer'
export function apply(ctx) {
  const timer = setInterval(() => {
    ctx.emit('soak/tick', { ok: true })
  }, 15)
  ctx.fiber.signal.addEventListener('abort', () => {
    clearInterval(timer)
    ctx.emit('soak/aborted', { ok: true })
  })
  return () => clearInterval(timer)
}
"#,
    );

    block_on(async {
        // Warm up one full Node subprocess lifecycle before sampling baseline.
        {
            let warm_ctx = Context::new();
            let warm_host = NodeLoader::load_file(&v1_path).expect("warm load");
            let warm_fiber = warm_host
                .install_async(&warm_ctx, json!({ "tag": 0 }))
                .await
                .expect("warm install");
            warm_fiber.dispose_async().await;
            warm_host.unload_async().await.expect("warm unload");
        }
        yacordis::quiesce_async().await;

        let baseline_objects = yacordis::test_support::live_objects();
        let rss_before = current_rss_kib();
        let started = Instant::now();

        // Phase 1: 50 in-host fiber install/RPC/blob/hot-replace/dispose cycles.
        {
            let ctx = Context::new();
            let host_v1 = NodeLoader::load_file(&v1_path).expect("load v1");
            let host_v2 = NodeLoader::load_file(&v2_path).expect("load v2");

            for round in 0..FIBER_CYCLES {
                let fiber = host_v1
                    .install_async(&ctx, json!({ "tag": round }))
                    .await
                    .expect("install v1");
                assert_eq!(fiber.state(), FiberState::Active);

                let reply = ctx
                    .call_rpc("soak-svc", "echo", json!(round))
                    .await
                    .expect("rpc v1");
                assert_eq!(reply, json!({ "ver": 1, "n": round, "tag": round }));

                let host_blob = HostBlob::new(&ctx, vec![round as u8; 4096]).expect("host blob");
                let blob_reply = ctx
                    .serial("soak/blob", &json!({ "blob": host_blob.reference() }))
                    .await
                    .expect("blob reply");
                let returned = blobs::take(&blob_reply["blob"]).expect("take returned blob");
                assert_eq!(returned.len(), 4096);
                drop(returned);
                drop(host_blob);

                if round % 5 == 0 {
                    let replaced = host_v1
                        .replace_in_async(&ctx, &host_v2)
                        .await
                        .expect("replace v1 -> v2");
                    assert_eq!(replaced.len(), 1);
                    let reply_v2 = ctx
                        .call_rpc("soak-svc", "echo", json!(round))
                        .await
                        .expect("rpc v2");
                    assert_eq!(reply_v2, json!({ "ver": 2, "n": round, "tag": round }));
                }

                assert!(fiber.dispose_async().await);
            }

            unload_with_retry(&host_v1).await;
            unload_with_retry(&host_v2).await;
            assert_eq!(yacordis_loader::live_blobs(), 0);
        }

        // Phase 2: 15 full Node subprocess spawn/tick/abort/unload cycles.
        for _ in 0..SUBPROCESS_CYCLES {
            let ctx = Context::new();
            let ticked = Arc::new(AtomicBool::new(false));
            let ticked_c = Arc::clone(&ticked);
            ctx.on("soak/tick", move |_, _| {
                ticked_c.store(true, Ordering::Release);
                None
            })
            .expect("on tick");

            let aborted = Arc::new(Mutex::new(false));
            let aborted_c = Arc::clone(&aborted);
            ctx.on("soak/aborted", move |_, _| {
                *aborted_c.lock().unwrap() = true;
                None
            })
            .expect("on aborted");

            let host = NodeLoader::load_file(&timer_path).expect("spawn timer node");
            let fiber = host.install_async(&ctx, json!({})).await.expect("install");

            let tick_deadline = Instant::now() + Duration::from_secs(3);
            while !ticked.load(Ordering::Acquire) && Instant::now() < tick_deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(ticked.load(Ordering::Acquire), "expected background tick");

            assert!(fiber.dispose_async().await);
            let abort_deadline = Instant::now() + Duration::from_secs(2);
            while !*aborted.lock().unwrap() && Instant::now() < abort_deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(*aborted.lock().unwrap(), "expected abort signal");

            unload_with_retry(&host).await;
        }

        yacordis::quiesce_async().await;
        let elapsed = started.elapsed();
        let objects_after = yacordis::test_support::live_objects();
        let rss_after = current_rss_kib();
        let blobs_after = yacordis_loader::live_blobs();

        let cpu_start = process_cpu_time();
        std::thread::sleep(Duration::from_millis(250));
        let cpu_end = process_cpu_time();
        let idle_cpu = cpu_start.zip(cpu_end).map(|(a, b)| b.saturating_sub(a));

        println!(
            "[node_soak] fiber_cycles={FIBER_CYCLES} subprocess_cycles={SUBPROCESS_CYCLES} elapsed={elapsed:?} objects={baseline_objects:?}->{objects_after:?} blobs={blobs_after} rss_kib={rss_before:?}->{rss_after:?} idle_cpu_250ms={idle_cpu:?}"
        );

        assert_eq!(
            objects_after, baseline_objects,
            "Node IPC soak must leave zero leaked Core or Fiber instances"
        );
        assert_eq!(blobs_after, 0, "all cross-language blobs must be reclaimed");
        if let (Some(before), Some(after)) = (rss_before, rss_after) {
            let delta = after.saturating_sub(before);
            assert!(
                delta < 24 * 1024,
                "RSS grew by {delta} KiB across Node IPC soak ({before} -> {after} KiB)"
            );
        }
        if let Some(cpu) = idle_cpu {
            assert!(
                cpu < Duration::from_millis(50),
                "idle CPU over 250ms was {cpu:?}, suggesting leaked threads"
            );
        }
    });
}
