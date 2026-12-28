//! Long-cycle stability soak test for `yacordis` core.
//!
//! One test function on purpose: process-global `live_objects()`, RSS memory,
//! and idle CPU time are measured without interference from parallel sibling
//! tests.

use std::future::Future;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;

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
    // Fields after ')': state(0) ppid(1) ... utime(11) stime(12)
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    let ticks = utime.saturating_add(stime);
    // Standard USER_HZ = 100 on Linux (10 ms per tick).
    Some(Duration::from_millis(ticks.saturating_mul(10)))
}

#[cfg(not(any(target_os = "linux", windows)))]
fn process_cpu_time() -> Option<Duration> {
    None
}

struct AsyncConsumer;

impl AsyncComponent for AsyncConsumer {
    fn name(&self) -> Option<&str> {
        Some("soak-consumer")
    }

    fn inject(&self) -> Inject {
        Inject::required(&["soak/cfg", "soak/rpc"])
    }

    fn provides(&self) -> Vec<String> {
        vec!["soak/out".to_owned()]
    }

    fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
        Box::pin(async move {
            let tag = config["tag"].as_u64().unwrap_or(0);
            ctx.intercept("soak/cfg", json!({ "seen": tag }))?;
            ctx.effect("soak/cleanup", |_| Ok(EffectOutcome::One(Box::new(|| {}))))?;
            ctx.on_async("soak/ping", move |_, args| async move {
                Some(json!({ "pong": args["n"], "tag": tag }))
            })?;
            let reply = ctx
                .call_rpc("soak/rpc", "echo", json!({ "tag": tag }))
                .await?;
            ctx.provide("soak/out", Arc::new(reply))?;
            Ok(())
        })
    }
}

struct ParkedAsync;

impl AsyncComponent for ParkedAsync {
    fn name(&self) -> Option<&str> {
        Some("soak-parked")
    }

    fn apply(&self, ctx: Context, _config: Value) -> BoxFuture<'static, ComponentResult> {
        Box::pin(async move {
            ctx.provide("soak/partial", Arc::new(json!(true)))?;
            std::future::pending::<()>().await;
            Ok(())
        })
    }
}

async fn run_one_cycle(ctx: &Context, round: u64) {
    let provider = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                c.provide("soak/cfg", Arc::new(json!({ "round": round })))?;
                c.provide_rpc(
                    "soak/rpc",
                    Arc::new(|_caller, method, args| {
                        Box::pin(async move {
                            if method == "echo" {
                                Ok(args)
                            } else {
                                Err(ComponentError::new("unknown method"))
                            }
                        })
                    }),
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install provider");

    let consumer = ctx
        .component_async(AsyncAdapter::new(AsyncConsumer), json!({ "tag": round }))
        .await
        .expect("install async consumer");
    assert_eq!(consumer.state(), FiberState::Active);

    let serial_reply = ctx.serial("soak/ping", &json!({ "n": round })).await;
    assert_eq!(serial_reply, Some(json!({ "pong": round, "tag": round })));
    ctx.parallel("soak/ping", &json!({ "n": round })).await;

    if round % 10 == 0 {
        consumer
            .update_async(json!({ "tag": round + 1 }))
            .await
            .expect("update_async");
        assert_eq!(consumer.state(), FiberState::Active);

        // Exercise mid-load async cancellation and partial rollback.
        let parked = ctx
            .component(AsyncAdapter::new(ParkedAsync), json!(null))
            .expect("install parked");
        assert!(parked.dispose_async().await);
        assert!(!ctx.has("soak/partial"));
    }

    assert!(consumer.dispose_async().await);
    assert!(provider.dispose_async().await);
}

#[test]
#[ignore = "slow: 1000-cycle async/sync/RPC/cancel soak with RSS and idle-CPU checks"]
fn repeated_lifecycle_cycles_keep_memory_cpu_and_objects_stable() {
    const WARMUP: u64 = 50;
    const CYCLES: u64 = 1_000;

    block_on(async {
        let ctx = Context::new();
        for round in 0..WARMUP {
            run_one_cycle(&ctx, round).await;
        }
        yacordis::quiesce_async().await;

        let baseline_objects = yacordis::test_support::live_objects();
        let baseline_batches = yacordis::test_support::effect_batches(&ctx);
        let rss_before = current_rss_kib();
        let started = Instant::now();

        for round in WARMUP..(WARMUP + CYCLES) {
            run_one_cycle(&ctx, round).await;
        }
        yacordis::quiesce_async().await;

        let elapsed = started.elapsed();
        let objects_after = yacordis::test_support::live_objects();
        let batches_after = yacordis::test_support::effect_batches(&ctx);
        let rss_after = current_rss_kib();

        let cpu_start = process_cpu_time();
        std::thread::sleep(Duration::from_millis(250));
        let cpu_end = process_cpu_time();
        let idle_cpu = cpu_start.zip(cpu_end).map(|(a, b)| b.saturating_sub(a));

        println!(
            "[soak_stability] cycles={CYCLES} elapsed={elapsed:?} objects={baseline_objects:?}->{objects_after:?} batches={baseline_batches}->{batches_after} rss_kib={rss_before:?}->{rss_after:?} idle_cpu_250ms={idle_cpu:?}"
        );

        assert_eq!(
            objects_after, baseline_objects,
            "1000 lifecycle cycles must not leak Core or Fiber instances"
        );
        assert!(
            batches_after <= baseline_batches + 1,
            "parent fiber must retire spent cascade batches: {baseline_batches} -> {batches_after}"
        );
        assert!(
            ctx.provided_services().is_empty(),
            "all services must be withdrawn: {:?}",
            ctx.provided_services()
        );
        if let (Some(before), Some(after)) = (rss_before, rss_after) {
            let delta = after.saturating_sub(before);
            assert!(
                delta < 16 * 1024,
                "RSS grew by {delta} KiB across {CYCLES} cycles ({before} -> {after} KiB)"
            );
        }
        if let Some(cpu) = idle_cpu {
            assert!(
                cpu < Duration::from_millis(50),
                "idle CPU time over 250ms was {cpu:?}, suggesting leaked spinning threads"
            );
        }
    });
}
