mod common;

use std::sync::Arc;

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::Loader;

fn load_demo(test: &str) -> yacordis_loader::ComponentLibrary {
    let artifact = common::prebuilt_fixture("demo-component");
    let cache = common::scratch_dir("dynamic-loading", test);
    Loader::load_materialized_ephemeral(artifact, cache).expect("load ephemeral demo")
}

#[test]
fn full_binary_component_lifecycle() {
    let component = load_demo("lifecycle-bin");
    assert_eq!(component.manifest.name.as_deref(), Some("demo-greeter"));
    assert_eq!(component.manifest.required, vec!["database".to_owned()]);
    assert!(component.manifest.optional.is_empty());
    assert_eq!(component.manifest.provides, vec!["greeter".to_owned()]);

    let ctx = Context::new();

    common::provide_database(&ctx, "pg://host/test");

    // A native consumer that only activates once the binary component provides `greeter`.
    let consumer = ctx
        .inject(Inject::required(&["greeter"]), |ctx: &Context| {
            assert!(ctx.get::<Value>("greeter").is_some(), "FFI service visible");
            Ok(())
        })
        .expect("install consumer");
    assert_eq!(consumer.state(), FiberState::Pending);

    let log_path = common::scratch_dir("dynamic-loading", "lifecycle").join("demo-lifecycle.log");
    let _ = std::fs::remove_file(&log_path);
    let handle = component
        .install(
            &ctx,
            json!({ "greeting": "hola", "log": log_path.to_str().unwrap() }),
        )
        .expect("install component");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        consumer.state(),
        FiberState::Active,
        "consumer activated by FFI service"
    );

    let reply = ctx
        .bail("greet", &json!({ "who": "world" }))
        .expect("bail reply");
    assert_eq!(
        reply,
        json!({ "text": "hola, world (db: pg://host/test)" }),
        "component listener answer"
    );

    let greeter = ctx.get::<Value>("greeter").expect("greeter service");
    assert_eq!(greeter["greeting"], json!("hola"));

    handle
        .update(json!({ "greeting": "bonjour", "log": log_path.to_str().unwrap() }))
        .expect("update");
    assert_eq!(
        ctx.get::<Value>("greeter").expect("greeter")["greeting"],
        json!("bonjour")
    );
    assert!(handle.is_active());

    handle.dispose();
    assert_eq!(
        consumer.state(),
        FiberState::Pending,
        "consumer halted with provider"
    );
    assert!(!ctx.has("greeter"));
    let log = std::fs::read_to_string(&log_path).expect("component log file");
    assert_eq!(
        log.matches("setup\n").count(),
        2,
        "initial load + update restart: {log}"
    );
    assert_eq!(
        log.matches("disposed\n").count(),
        2,
        "update restart + dispose: {log}"
    );

    let handle2 = component
        .install(
            &ctx,
            json!({ "greeting": "hola", "log": log_path.to_str().unwrap() }),
        )
        .expect("reinstall");
    assert!(handle2.is_active());
    assert!(ctx.has("greeter"));
    handle2.dispose();
    assert!(!ctx.has("greeter"));
    component.unload().expect("unload");
}

#[test]
fn pending_until_host_provides_the_dependency() {
    let component = load_demo("pending");
    let ctx = Context::new();

    let handle = component
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Pending);
    assert!(!ctx.has("greeter"), "body did not run");

    common::provide_database(&ctx, "pg://late");
    assert_eq!(handle.state(), FiberState::Active);
    assert!(ctx.has("greeter"));
    handle.dispose();
    component.unload().expect("unload");
}

#[test]
fn binary_component_blocking_work() {
    let component = load_demo("blocking-work");
    let ctx = Context::new();
    common::provide_database(&ctx, "pg://host/test");

    let scratch = common::scratch_dir("dynamic-loading", "work-logs");

    let log_path = scratch.join("demo-work.log");
    let _ = std::fs::remove_file(&log_path);
    let handle = component
        .install(
            &ctx,
            json!({ "greeting": "hi", "log": log_path.to_str().unwrap(), "work_delay_ms": 120 }),
        )
        .expect("install");
    assert!(handle.is_active());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if log.contains("work-done") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "work did not complete in time"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    handle.dispose();

    let cancel_log = scratch.join("demo-work-cancel.log");
    let _ = std::fs::remove_file(&cancel_log);
    let handle2 = component
        .install(
            &ctx,
            json!({ "greeting": "hi", "log": cancel_log.to_str().unwrap(), "work_delay_ms": 10_000 }),
        )
        .expect("install long work");
    let start = std::time::Instant::now();
    handle2.dispose();
    assert!(
        start.elapsed() < std::time::Duration::from_secs(2),
        "dispose must join the cancelled unit promptly (elapsed {:?})",
        start.elapsed()
    );
    let log = std::fs::read_to_string(&cancel_log).expect("cancel log");
    assert!(log.contains("work-cancelled"), "{log}");
    assert!(!log.contains("work-done"), "{log}");
    component.unload().expect("unload");
}

#[test]
fn cdylib_host_errors_preserve_diagnostic_details() {
    let component = load_demo("host-errors");

    let ctx = Context::new();
    common::provide_database(&ctx, "pg://host/test");
    ctx.provide_schema(
        "greeter",
        Schema::object()
            .req("greeting", Schema::string().min(10))
            .build(),
    )
    .expect("register service schema");

    let handle = component
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Failed);
    let error = handle.error().expect("failure message");
    assert!(
        error.contains("greeter") && error.contains("at least 10 characters"),
        "expected schema diagnostic across ABI, got: {error}"
    );
    handle.dispose();

    let ctx2 = Context::new();
    common::provide_database(&ctx2, "pg://host/test");
    let owner = ctx2
        .provide(&["greeter"], |ctx| {
            ctx.set("greeter", Arc::new(json!({ "greeting": "taken" })))?;
            Ok(())
        })
        .expect("install conflicting service");

    let handle2 = component
        .install(&ctx2, json!({ "greeting": "hi" }))
        .expect("install conflicting");
    assert_eq!(handle2.state(), FiberState::Pending);
    assert_eq!(handle2.snapshot().conflicts, ["greeter"]);
    assert!(handle2.error().is_none());
    owner.dispose();
    assert!(handle2.is_active());
    assert_eq!(ctx2.get::<Value>("greeter").unwrap()["greeting"], "hi");
    handle2.dispose();
    component.unload().expect("unload");
}
