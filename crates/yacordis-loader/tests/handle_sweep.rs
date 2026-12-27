//! Context handles must not outlive their fiber: the process-global
//! table is swept at component activity and at library unload, so the
//! lifecycle `install → use → dispose → unload` leaves no residue in a
//! long-running host.
//!
//! This file is deliberately a single test: the handle table is
//! process-global, and a test binary of its own keeps the assertions
//! deterministic against sibling tests running in parallel elsewhere.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::json;
use yacordis::prelude::*;
use yacordis_loader::{BuildOptions, Loader};

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/demo-component")
}

fn unique_artifact(test: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../target/handle-sweep-test")
        .join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let options = BuildOptions {
        offline: true,
        lint: false,
        target_dir: Some(dir.clone()),
    };
    let artifact = Loader::build(fixture_dir(), &options).expect("build the demo component");
    let unique = dir.join("demo-under-test.cdylib");
    std::fs::copy(&artifact, &unique).expect("copy the artifact");
    unique
}

#[test]
fn dispose_and_unload_leave_no_stale_context_handles() {
    let artifact = unique_artifact("sweep");
    let component = Loader::load_file(&artifact).expect("load");
    let ctx = Context::new();
    ctx.provide("database", Arc::new(json!({ "uri": "pg://host/test" })))
        .expect("provide");

    // The table starts out clean; dead contexts retain the id of the fiber
    // they belonged to instead of collapsing to an unknown key.
    assert_eq!(
        yacordis_loader::audit_fiber_handles(u64::MAX),
        0,
        "fresh process, clean table"
    );

    let handle = component
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install");
    assert!(handle.is_active());
    let first_id = handle.id().expect("fiber id stays available");
    assert_eq!(
        yacordis_loader::audit_fiber_handles(u64::MAX),
        0,
        "the installed fiber's context handle is alive, not residue"
    );

    // Host-side disposal leaves the stale context in the table; it is
    // still attributed to the fiber's retained id, so a dispose-time audit
    // can collect it without the fiber object being alive.
    handle.dispose();
    assert_eq!(handle.id(), Some(first_id), "id survives disposal");
    assert_eq!(
        yacordis_loader::audit_fiber_handles(first_id),
        1,
        "the dead fiber's context handle is matched by its retained id"
    );
    assert_eq!(
        yacordis_loader::audit_fiber_handles(first_id),
        0,
        "the audit collected the stale handle"
    );

    // A second fiber is disposed without an explicit audit; unloading is
    // the lifecycle's final step and sweeps dead contexts through the weak
    // liveness check, not through a strong reference to the fiber.
    let second = component
        .install(&ctx, json!({ "greeting": "bye" }))
        .expect("install again");
    let second_id = second.id().expect("fiber id stays available");
    assert!(second.is_active());
    second.dispose();
    assert_eq!(second.id(), Some(second_id), "id survives disposal");
    component.unload().expect("unload");
    assert_eq!(
        yacordis_loader::audit_fiber_handles(second_id),
        0,
        "unload swept the stale handle: no residue pins the runtime"
    );
    assert!(file_is_writable(&artifact), "unmap released the file lock");

    // Third cycle: components that register effects, listeners, children,
    // and blocking work without manually disposing their returned handles
    // must still leave the global handle table and runtime count clean.
    drop(ctx);
    let (cores_before, fibers_before) = yacordis::test_support::live_objects();
    let handles_before = yacordis_loader::live_handles();
    {
        let third_component = Loader::load_file(&artifact).expect("load third");
        let third_ctx = Context::new();
        third_ctx
            .provide("database", Arc::new(json!({ "uri": "pg://host/test" })))
            .expect("provide");
        let log_path = artifact.with_extension("sweep-work.log");
        let _ = std::fs::remove_file(&log_path);
        let third_handle = third_component
            .install(
                &third_ctx,
                json!({
                    "greeting": "work",
                    "log": log_path.to_str().unwrap(),
                    "work_delay_ms": 20,
                    "child": true,
                }),
            )
            .expect("install third");
        assert!(third_handle.is_active());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            if log.contains("work-done") {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "demo blocking work did not finish in time"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        third_handle.dispose();
        third_component.unload().expect("unload third");
    }
    assert_eq!(
        yacordis_loader::live_handles(),
        handles_before,
        "dispose and unload must reclaim Effect/Fiber/Work handles too"
    );
    assert_eq!(
        yacordis::test_support::live_objects(),
        (cores_before, fibers_before),
        "stale handles must not pin the runtime Core or Fibers"
    );
}

fn file_is_writable(path: &Path) -> bool {
    std::fs::OpenOptions::new().write(true).open(path).is_ok()
}
