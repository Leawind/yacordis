use std::sync::Arc;

use serde_json::{Value, json};
use yacordis::prelude::*;

#[component(
    name = "database",
    inject(required = ["config"], optional = ["logger"]),
    provides = ["db"]
)]
fn database_component(ctx: &Context, _config: &Value) -> ComponentResult {
    ctx.set("db", Arc::new(json!({ "connected": true })))?;
    Ok(())
}

#[test]
fn component_macro_declarations_gate_and_provide() {
    let ctx = Context::new();

    let handle = ctx
        .component(DatabaseComponent, json!(null))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Pending);
    assert!(!ctx.has("db"));

    ctx.provide(&["config"], |c| {
        c.set("config", Arc::new(json!({ "uri": "pg://x" })))?;
        Ok(())
    })
    .expect("provide config");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        ctx.get::<Value>("db").map(|v| v.as_ref().clone()),
        Some(json!({ "connected": true }))
    );

    let summaries = ctx.installed_components();
    let summary = summaries
        .iter()
        .find(|s| s.name.as_deref() == Some("database"))
        .expect("component summary");
    assert!(!summary.fibers.is_empty());
}

#[test]
fn component_macro_defaults_name_and_generates_pascal_struct() {
    let ctx = Context::new();

    #[component(provides = ["echo"])]
    fn echo_tube(ctx: &Context, _config: &Value) -> ComponentResult {
        ctx.set("echo", Arc::new(json!("on")))?;
        Ok(())
    }

    let handle = ctx.component(EchoTube, json!(null)).expect("install");
    assert!(handle.is_active());
    let summaries = ctx.installed_components();
    assert!(
        summaries
            .iter()
            .any(|s| s.name.as_deref() == Some("echo_tube")),
        "default name is the function name: {:?}",
        summaries.iter().map(|s| s.name.clone()).collect::<Vec<_>>()
    );
}

#[test]
fn component_macro_provides_feed_cycle_diagnostics() {
    let ctx = Context::new();

    #[component(inject(required = ["a"]), provides = ["b"])]
    fn needs_a(ctx: &Context, _config: &Value) -> ComponentResult {
        let _ = ctx;
        Ok(())
    }
    #[component(inject(required = ["b"]), provides = ["a"])]
    fn needs_b(ctx: &Context, _config: &Value) -> ComponentResult {
        let _ = ctx;
        Ok(())
    }

    ctx.component(NeedsA, json!(null)).expect("install a");
    ctx.component(NeedsB, json!(null)).expect("install b");

    let cycles = ctx.dependency_cycles();
    assert_eq!(cycles.len(), 1, "one stuck group: {cycles:?}");
    assert_eq!(cycles[0].len(), 2, "both members reported");
}

/// Locks the macro → `Component::schema` wiring (see `yacordis::schema`).
#[test]
fn component_macro_schema_gates_install_and_update() {
    let ctx = Context::new();

    #[component(
        name = "validated",
        provides = ["db"],
        schema = Schema::object()
            .req("uri", Schema::string())
            .opt_default("port", Schema::integer().at_least(1.0).at_most(65535.0), json!(5432))
            .build()
    )]
    fn validated_component(ctx: &Context, config: &Value) -> ComponentResult {
        ctx.set("db", Arc::new(config.clone()))?;
        Ok(())
    }

    let handle = ctx
        .component(ValidatedComponent, json!({ "uri": 42 }))
        .expect("install still returns a handle");
    assert_eq!(handle.state(), FiberState::Failed);
    assert!(
        handle.error().unwrap().contains("expected a string"),
        "{}",
        handle.error().unwrap()
    );
    assert!(!ctx.has("db"), "zero side effects: the body never ran");
    handle.dispose();

    let handle = ctx
        .component(ValidatedComponent, json!({ "uri": "pg://x" }))
        .expect("install ok");
    assert!(handle.is_active());
    assert_eq!(
        ctx.get::<Value>("db").map(|v| v.as_ref().clone()),
        Some(json!({ "uri": "pg://x", "port": 5432 }))
    );

    handle
        .update(json!({ "uri": "pg://y", "port": 0 }))
        .expect_err("update rejected by the declared schema");
    assert_eq!(
        ctx.get::<Value>("db").map(|v| v.as_ref().clone()),
        Some(json!({ "uri": "pg://x", "port": 5432 }))
    );

    handle
        .update(json!({ "uri": "pg://z" }))
        .expect("valid update");
    assert_eq!(
        ctx.get::<Value>("db").map(|v| v.as_ref().clone()),
        Some(json!({ "uri": "pg://z", "port": 5432 }))
    );
}

#[test]
fn component_macro_sync_typed_shares_type_identity_with_component_typed() {
    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct Cfg {
        label: String,
    }

    #[component(name = "typed_sync", provides = ["typed_out"])]
    fn typed_sync(ctx: &Context, cfg: &Cfg) -> ComponentResult {
        ctx.set("typed_out", Arc::new(cfg.label.clone()))?;
        Ok(())
    }

    let ctx = Context::new();
    let h1 = ctx
        .component(TypedSync, json!({ "label": "one" }))
        .expect("install via component");
    let h2 = ctx
        .isolate("typed_out")
        .component_typed(TypedSync, json!({ "label": "two" }))
        .expect("install via component_typed");
    assert!(h1.is_active() && h2.is_active());

    let summaries = ctx.installed_components();
    let entry = summaries
        .iter()
        .find(|s| s.name.as_deref() == Some("typed_sync"))
        .expect("summary");
    assert_eq!(
        entry.fibers.len(),
        2,
        "component and component_typed must share TypeId identity"
    );
    h1.dispose();
    h2.dispose();
}

#[test]
fn component_macro_async_owned_arc_and_json_branches() {
    use std::future::Future;
    use std::task::{Context as TaskContext, Poll, Wake, Waker};

    struct ParkWaker(std::thread::Thread);
    impl Wake for ParkWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    fn block_on<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let waker = Waker::from(Arc::new(ParkWaker(std::thread::current())));
        let mut cx = TaskContext::from_waker(&waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(v) => return v,
                Poll::Pending => std::thread::park(),
            }
        }
    }

    #[derive(serde::Deserialize, Debug)]
    struct OwnedCfg {
        count: u32,
    }

    #[component(name = "async_owned", provides = ["ao"])]
    async fn async_owned(ctx: Context, cfg: OwnedCfg) -> ComponentResult {
        ctx.set("ao", Arc::new(cfg.count))?;
        Ok(())
    }

    #[component(name = "async_arc", provides = ["aa"])]
    async fn async_arc(ctx: Context, cfg: Arc<OwnedCfg>) -> ComponentResult {
        ctx.set("aa", Arc::new(cfg.count * 2))?;
        Ok(())
    }

    #[component(name = "async_json", required = ["ao"], provides = ["aj"])]
    async fn async_json(ctx: Context, cfg: Value) -> ComponentResult {
        let base = *ctx.get::<u32>("ao").unwrap();
        let extra = cfg["extra"].as_u64().unwrap_or(0) as u32;
        ctx.set("aj", Arc::new(base + extra))?;
        Ok(())
    }

    let ctx = Context::new();
    let h_json = block_on(ctx.component_async(AsyncJson, json!({ "extra": 5 }))).unwrap();
    assert_eq!(h_json.state(), FiberState::Pending);
    let h_owned = block_on(ctx.component_async(AsyncOwned, json!({ "count": 10 }))).unwrap();
    let h_arc = block_on(ctx.component_async(AsyncArc, json!({ "count": 7 }))).unwrap();
    assert_eq!(h_owned.state(), FiberState::Active);
    assert_eq!(h_arc.state(), FiberState::Active);
    assert_eq!(block_on(h_json.settled()).state, FiberState::Active);
    assert_eq!(*ctx.get::<u32>("ao").unwrap(), 10);
    assert_eq!(*ctx.get::<u32>("aa").unwrap(), 14);
    assert_eq!(*ctx.get::<u32>("aj").unwrap(), 15);
    h_json.dispose();
    h_owned.dispose();
    h_arc.dispose();
}

#[test]
fn component_macro_raw_ident_top_level_keys_and_generic_service() {
    #[component(required = [], optional = [], provides = ["kw"])]
    fn r#type(ctx: &Context, _config: &Value) -> ComponentResult {
        ctx.set("kw", Arc::new(true))?;
        Ok(())
    }

    #[service(name = "generic_box")]
    struct GenericBox<T>(T);

    let ctx = Context::new();
    let h = ctx.component(Type, json!(null)).expect("install r#type");
    assert!(h.is_active());
    assert_eq!(ctx.get::<bool>("kw").as_deref(), Some(&true));

    ctx.provide(&["generic_box"], |c| {
        c.set_service::<GenericBox<u32>>(Arc::new(GenericBox(99)))?;
        Ok(())
    })
    .expect("provide generic service");
    assert_eq!(ctx.service::<GenericBox<u32>>().unwrap().0, 99);
    h.dispose();
}
