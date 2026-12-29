//! One host script for native, cdylib and IPC service providers.

mod common;

use std::path::Path;
use std::sync::{Arc, Mutex};

use common::{TempPluginDir, block_on};
use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::{BuildOptions, Loader};
use yacordis_node::NodeLoader;

struct Greeter;

impl Component for Greeter {
    fn inject(&self) -> Inject {
        Inject::required(&["database"])
    }

    fn provides(&self) -> Vec<String> {
        vec!["greeter".into()]
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        ctx.set("greeter", Arc::new(config.clone()))?;
        Ok(())
    }
}

async fn scenario(install: impl Fn(&Context, Value) -> FiberHandle) -> Vec<Value> {
    let ctx = Context::new();
    let db = ctx
        .provide(&["database"], |c| {
            c.set("database", Arc::new(json!({})))?;
            Ok(())
        })
        .unwrap();
    let consumer = ctx
        .inject(Inject::required(&["greeter"]), |_| Ok(()))
        .unwrap();
    let consumer_id = consumer.id().unwrap();
    let trace = Arc::new(Mutex::new(Vec::new()));
    let status = trace.clone();
    ctx.on("internal/status", move |_, args: &Value| {
        if args[0]["id"] == consumer_id {
            status
                .lock()
                .unwrap()
                .push(json!([args[1], args[0]["state"]]));
        }
        None
    })
    .unwrap();
    let services = trace.clone();
    ctx.on("internal/service", move |_, args: &Value| {
        if args[0] == "greeter" {
            services.lock().unwrap().push(args.clone());
        }
        None
    })
    .unwrap();
    let owner = install(&ctx, json!({"greeting":"first"}));
    let waiter = install(&ctx, json!({"greeting":"second"}));
    ctx.quiesce_async().await;
    assert_eq!(owner.state(), FiberState::Active);
    assert_eq!(waiter.state(), FiberState::Pending);
    assert_eq!(waiter.snapshot().conflicts, ["greeter"]);
    assert_eq!(consumer.state(), FiberState::Active);
    owner
        .update_async(json!({"greeting":"updated"}))
        .await
        .unwrap();
    ctx.quiesce_async().await;
    assert_eq!(waiter.state(), FiberState::Pending);
    assert_eq!(ctx.get::<Value>("greeter").unwrap()["greeting"], "updated");
    assert!(owner.dispose_async().await);
    ctx.quiesce_async().await;
    assert_eq!(waiter.state(), FiberState::Active);
    assert_eq!(ctx.get::<Value>("greeter").unwrap()["greeting"], "second");
    assert!(waiter.dispose_async().await);
    ctx.quiesce_async().await;
    assert_eq!(consumer.state(), FiberState::Pending);
    assert!(!ctx.has("greeter"));
    let events = trace.lock().unwrap().clone();
    consumer.dispose();
    db.dispose();
    events
}

#[test]
fn competing_providers_publish_and_withdraw_in_the_same_order() {
    let native = block_on(scenario(|c, config| c.component(Greeter, config).unwrap()));
    assert_eq!(
        native.iter().filter(|entry| entry[0] == "greeter").count(),
        6
    );
    assert_eq!(
        native.iter().filter(|entry| entry[1] == "active").count(),
        3
    );
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let library = Loader::build_and_load(
        root.join("../yacordis-loader/tests/fixtures/demo-component"),
        &BuildOptions {
            offline: true,
            lint: false,
            target_dir: Some(root.join("../../target/loader-fixtures")),
        },
    )
    .unwrap();
    let ffi = block_on(scenario(|c, config| library.install(c, config).unwrap()));
    library.unload().unwrap();
    assert_eq!(ffi, native);

    let dir = TempPluginDir::new("provider-parity");
    let entry = dir.write(
        "greeter.mjs",
        r#"
export const inject = ['database']
export const provides = ['greeter']
export function apply(ctx, config) { ctx.set('greeter', config) }
"#,
    );
    let host = NodeLoader::load_file(&entry).unwrap();
    let ipc = block_on(scenario(|c, config| host.install(c, config).unwrap()));
    block_on(host.unload_async()).unwrap();
    assert_eq!(ipc, native);
}
