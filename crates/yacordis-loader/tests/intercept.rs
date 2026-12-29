//! Service intercepts cross the C ABI as fiber effects: visible to the
//! component's own reads with shallow object merge and reverted on
//! restart/dispose, leaving the unload audit clean.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::json;
use yacordis::prelude::*;
use yacordis_loader::Loader;

fn unique_artifact(test: &str) -> PathBuf {
    common::unique_fixture_copy("intercept", test, "demo-component")
}

fn read_cfg(ctx: &Context) -> serde_json::Value {
    ctx.bail("intercept/read", &json!(null))
        .expect("the component's intercept/read listener answers")
}

#[test]
fn intercept_is_an_effect_visible_to_the_component_and_reverted_on_restart() {
    let component = Loader::load_file(unique_artifact("effects")).expect("load demo component");
    let ctx = Context::new();
    common::provide_database(&ctx, "pg://host/test");
    ctx.provide(&["cfg"], |ctx| {
        ctx.set("cfg", Arc::new(json!({ "host": "localhost", "port": 80 })))?;
        Ok(())
    })
    .expect("install cfg provider");

    let handle = component
        .install(
            &ctx,
            json!({
                "greeting": "hi",
                "intercept": { "cfg": { "port": 8080 } },
            }),
        )
        .expect("install component");
    assert!(
        handle.is_active(),
        "state {:?}, error {:?}",
        handle.state(),
        handle.error()
    );
    assert_eq!(
        read_cfg(&ctx),
        json!({ "host": "localhost", "port": 8080 }),
        "the component sees its own layer shallow-merged over the base"
    );

    // Restart without the intercept config: the previous effect must be
    // reverted before the new body registers (or does not register) its own.
    handle
        .update(json!({ "greeting": "hi" }))
        .expect("restart without intercept");
    assert_eq!(
        read_cfg(&ctx),
        json!({ "host": "localhost", "port": 80 }),
        "the restarted fiber no longer carries the old intercept layer"
    );

    // Replace the layer; a non-object layer replaces the merged base
    // (and goes away on the next restart, where the object layer merges
    // into the base again).
    handle
        .update(json!({ "greeting": "hi", "intercept": { "cfg": "plain" } }))
        .expect("restart with a replacement layer");
    assert_eq!(read_cfg(&ctx), json!("plain"));

    handle
        .update(json!({ "greeting": "hi", "intercept": { "cfg": { "tls": true } } }))
        .expect("restart with an object layer");
    assert_eq!(
        read_cfg(&ctx),
        json!({ "host": "localhost", "port": 80, "tls": true })
    );

    // Disposing the fiber reverts its intercept effect; a fresh install
    // without an intercept reads the untouched base again.
    handle.dispose();
    let clean = component
        .install(&ctx, json!({ "greeting": "hi" }))
        .expect("install a clean component");
    assert_eq!(
        read_cfg(&ctx),
        json!({ "host": "localhost", "port": 80 }),
        "a new fiber does not inherit a disposed fiber's intercept"
    );
    clean.dispose();

    component
        .unload()
        .expect("unload after the intercept effects reverted");
    assert!(component.is_unloaded());
}
