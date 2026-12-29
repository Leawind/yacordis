//! `Component::provides` crosses the C ABI manifest and feeds the host's
//! dependency-cycle diagnostics for cdylib components, both root
//! installs and child installs from component code.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::json;
use yacordis::prelude::*;
use yacordis_loader::Loader;

/// Build `fixture_name` and copy the artifact to a per-test path so the
/// test's own mapping can be unloaded without touching sibling mappings.
fn unique_artifact(test: &str, fixture_name: &str) -> PathBuf {
    common::unique_fixture_copy("provides", test, fixture_name)
}

#[test]
fn declared_provides_close_a_cycle_across_cdylib_components() {
    let demo = Loader::load_file(unique_artifact("roots-demo", "demo-component"))
        .expect("load demo component");
    let database = Loader::load_file(unique_artifact("roots-database", "database-component"))
        .expect("load database component");
    assert_eq!(demo.manifest.provides, ["greeter"]);
    assert_eq!(database.manifest.provides, ["database"]);
    assert_eq!(demo.manifest.required, ["database"]);
    assert_eq!(database.manifest.required, ["greeter"]);

    let ctx = Context::new();
    let database_handle = database
        .install(&ctx, json!({}))
        .expect("install database component");
    let demo_handle = demo
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install demo component");
    assert_eq!(database_handle.state(), FiberState::Pending);
    assert_eq!(demo_handle.state(), FiberState::Pending);
    assert_eq!(ctx.dependency_cycles().len(), 1);

    let mut group = ctx.dependency_cycles().pop().expect("one cycle group");
    group.sort();
    let mut expected = vec![
        format!(
            "database-provider#{}",
            database_handle.id().expect("fiber id")
        ),
        format!("demo-greeter#{}", demo_handle.id().expect("fiber id")),
    ];
    expected.sort();
    assert_eq!(group, expected);

    // Disposing either side breaks the loop; the cycle report clears.
    demo_handle.dispose();
    assert!(
        ctx.dependency_cycles().is_empty(),
        "breaking the loop clears the report: {:?}",
        ctx.dependency_cycles()
    );
    database_handle.dispose();

    demo.unload().expect("unload demo component");
    database.unload().expect("unload database component");
}

#[test]
fn child_component_provides_surface_cycles_through_the_abi() {
    let component =
        Loader::load_file(unique_artifact("child", "demo-component")).expect("load demo component");
    let ctx = Context::new();
    ctx.provide("database", Arc::new(json!({ "uri": "pg://host/test" })))
        .expect("provide database");
    let handle = component
        .install(&ctx, json!({ "greeting": "hi", "child_cycle": true }))
        .expect("install component");
    assert!(handle.is_active());
    assert!(ctx.has("greeter"));

    let cycles = ctx.dependency_cycles();
    assert_eq!(cycles.len(), 1, "{cycles:?}");
    let group = &cycles[0];
    assert_eq!(group.len(), 2, "{group:?}");
    assert!(
        group
            .iter()
            .all(|member| member.starts_with("demo-greeter/child-cycle#")),
        "{group:?}"
    );

    handle.dispose();
    assert!(ctx.dependency_cycles().is_empty());
    component
        .unload()
        .expect("unload after the child cascade disposed the pending child");
}
