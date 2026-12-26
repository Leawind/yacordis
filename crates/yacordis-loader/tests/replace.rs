//! `ComponentLibrary::replace_in` replaces the installed fibers of one
//! library with another library's component in place and transfers the
//! unload ledger, so the old library can unmap while the replacement keeps
//! serving the same fibers.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::{BuildOptions, Loader, UnloadError};

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/demo-component")
}

fn build_options() -> BuildOptions {
    BuildOptions {
        offline: true,
        lint: false,
        target_dir: Some(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../target/loader-integration"),
        ),
    }
}

fn unique_artifact(test: &str) -> PathBuf {
    let artifact = Loader::build(fixture_dir(), &build_options()).expect("build demo component");
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../target/replace-test")
        .join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let unique = dir.join(format!("demo.{}", std::env::consts::DLL_EXTENSION));
    std::fs::copy(&artifact, &unique).expect("copy artifact");
    unique
}

#[test]
fn replace_in_preserves_identity_and_config_and_transfers_unload_ownership() {
    let artifact = unique_artifact("transfer");
    let old = Loader::load_file(&artifact).expect("load old library");
    let replacement = Loader::load_file(&artifact).expect("load replacement library");
    let ctx = Context::new();
    ctx.provide("database", Arc::new(json!({ "uri": "pg://replace" })))
        .expect("provide database");

    let handle = old
        .install(&ctx, json!({ "greeting": "before" }))
        .expect("install old component");
    assert!(handle.is_active());
    let fiber_id = handle.id().expect("fiber id");
    handle
        .update(json!({ "greeting": "custom" }))
        .expect("update config");

    let replaced = Arc::new(AtomicUsize::new(0));
    {
        let replaced = Arc::clone(&replaced);
        ctx.component_events()
            .on("replace", move |_, _| {
                replaced.fetch_add(1, Ordering::SeqCst);
                None
            })
            .expect("watch replace events");
    }

    let handles = old
        .replace_in(&ctx, &replacement)
        .expect("replace in place");
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].id(), Some(fiber_id));
    assert_eq!(handle.id(), Some(fiber_id), "fiber identity is preserved");
    assert!(
        handle.is_active(),
        "the replacement body runs on the same fiber: {:?}",
        handle.snapshot()
    );
    assert_eq!(
        handle.config(),
        Some(json!({ "greeting": "custom" })),
        "the raw config survives the replacement"
    );
    assert_eq!(
        ctx.get::<Value>("greeter").expect("greeter service")["greeting"],
        json!("custom")
    );
    assert_eq!(
        ctx.bail("greet", &json!({ "who": "world" })),
        Some(json!({ "text": "custom, world (db: pg://replace)" }))
    );
    assert_eq!(
        replaced.load(Ordering::SeqCst),
        1,
        "the replacement re-runs the body through the replace cascade"
    );

    // The replacement now owns the fiber: its unload proof names it.
    match replacement.unload() {
        Err(UnloadError::FibersAlive { fibers }) => {
            assert_eq!(fibers.len(), 1, "{fibers:?}");
            assert!(fibers[0].starts_with("demo-greeter#"), "{fibers:?}");
        }
        other => panic!("expected FibersAlive from the replacement, got {other:?}"),
    }

    // The old library no longer holds any fiber and unmaps while the
    // replacement keeps serving the same fiber.
    old.unload().expect("old library unloads after replace_in");
    assert!(old.is_unloaded());
    assert!(handle.is_active());
    assert_eq!(
        ctx.bail("greet", &json!({ "who": "again" })),
        Some(json!({ "text": "custom, again (db: pg://replace)" })),
        "the replacement mapping still serves after the old library unloaded"
    );
    let error = old
        .replace_in(&ctx, &replacement)
        .expect_err("an unloaded source library is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");

    handle.dispose();
    replacement
        .unload()
        .expect("replacement unloads once its fiber is disposed");
    assert!(replacement.is_unloaded());
}

#[test]
fn replace_in_refuses_closed_leases_before_changing_anything() {
    let artifact = unique_artifact("closed");
    let old = Loader::load_file(&artifact).expect("load old library");
    let closed_replacement = Loader::load_file(&artifact).expect("load replacement library");
    closed_replacement
        .unload()
        .expect("unload the unused replacement");

    let ctx = Context::new();
    ctx.provide("database", Arc::new(json!({ "uri": "pg://closed" })))
        .expect("provide database");
    let handle = old
        .install(&ctx, json!({ "greeting": "keep" }))
        .expect("install component");
    assert!(handle.is_active());

    let error = old
        .replace_in(&ctx, &closed_replacement)
        .expect_err("a closed replacement is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");
    assert!(
        handle.is_active(),
        "a refused replacement leaves the fiber untouched"
    );
    assert_eq!(
        ctx.get::<Value>("greeter").expect("greeter service")["greeting"],
        json!("keep")
    );

    handle.dispose();
    old.unload().expect("unload the old library");
    let error = old
        .replace_in(&ctx, &closed_replacement)
        .expect_err("an unloaded source is refused");
    assert!(error.to_string().contains("unloaded"), "{error}");
}
