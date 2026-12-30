mod common;

use std::path::PathBuf;

use serde_json::json;
use yacordis::prelude::*;
use yacordis_loader::{BuildOptions, Loader, lint_source};

fn ast_grep_available() -> bool {
    let check = |bin: &str| {
        std::process::Command::new(bin)
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    };
    if check("ast-grep") {
        return true;
    }
    #[cfg(windows)]
    if check("ast-grep.cmd") {
        return true;
    }
    false
}

fn scratch_dir(name: &str) -> PathBuf {
    common::scratch_dir("contract", name)
}

#[test]
fn lint_rejects_contract_violations_and_passes_clean_sources() {
    if !ast_grep_available() {
        eprintln!("ast-grep not installed; skipping lint regression test");
        return;
    }

    let violating = scratch_dir("violating");
    std::fs::write(
        violating.join("bad.rs"),
        "fn leaky() {\n    std::thread::spawn(|| 1);\n    static mut BAD: u32 = 0;\n}\n",
    )
    .expect("write violation");
    let findings = lint_source(&violating).expect_err("violations found");
    assert!(
        findings.contains("yacordis-no-raw-thread-spawn"),
        "{findings}"
    );
    assert!(
        findings.contains("yacordis-no-mutable-static"),
        "{findings}"
    );

    let clean = scratch_dir("clean");
    std::fs::write(
        clean.join("good.rs"),
        "fn fine(ctx: &yacordis::Context) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {\n    ctx.run_blocking(\"w\", |_| Ok(serde_json::json!(null)), |_, _| {})?;\n    Ok(())\n}\n",
    )
    .expect("write clean");
    assert!(
        lint_source(&clean).is_ok(),
        "framework-mediated concurrency must pass the lint"
    );
}

#[test]
fn lint_gated_build_rejects_violating_sources() {
    if !ast_grep_available() {
        eprintln!("ast-grep not installed; skipping lint regression test");
        return;
    }

    let violating = scratch_dir("violating-build");
    std::fs::create_dir_all(violating.join("src")).expect("src dir");
    std::fs::write(
        violating.join("Cargo.toml"),
        "[package]\nname = \"bad-component\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\ncrate-type = [\"cdylib\"]\n",
    )
    .expect("write manifest");
    std::fs::write(
        violating.join("src/lib.rs"),
        "pub fn leaky() {\n    std::thread::spawn(|| 1);\n}\n",
    )
    .expect("write source");

    let options = BuildOptions {
        lint: true,
        ..Default::default()
    };
    let error = Loader::build(&violating, &options).expect_err("lint-gated build must reject");
    assert!(
        error.to_string().contains("yacordis-no-raw-thread-spawn"),
        "{error}"
    );
}

#[test]
fn dispose_audit_collects_stashed_context_handles() {
    let component = Loader::load_materialized_ephemeral(
        common::prebuilt_fixture("demo-component"),
        scratch_dir("audit"),
    )
    .expect("load ephemeral");
    let ctx = Context::new();
    common::provide_database(&ctx, "pg://x");

    let handle = component
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install");
    let fiber_id = handle.id().expect("fiber id");
    // The FFI component caches a context handle per fiber; the audit drains it, a later call re-mints.
    assert!(
        yacordis_loader::audit_fiber_handles(fiber_id) > 0,
        "a live fiber has at least one context handle stashed"
    );

    handle.dispose();
    assert_eq!(
        handle.id(),
        Some(fiber_id),
        "the id survives disposal and collection"
    );
    assert_eq!(
        yacordis_loader::audit_fiber_handles(fiber_id),
        0,
        "dispose must collect every context handle bound to the dead fiber"
    );
    component.unload().expect("unload");
}
