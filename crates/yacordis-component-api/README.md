# yacordis-component-api

Stable C-ABI (v11) boundary for writing prebuilt `cdylib` components loaded by [`yacordis-loader`](https://crates.io/crates/yacordis-loader).

Rebuild older binaries for ABI v11. Declare every service name in `provides()` and publish its value with `ctx.set`. An undeclared write fails.

## Setup

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
yacordis-component-api = "0.3"
serde_json = "1"
```

## Usage

```rust
use yacordis_component_api::prelude::*;

struct Greeter;

impl Component for Greeter {
    fn name(&self) -> Option<&str> {
        Some("greeter")
    }
    fn inject(&self) -> Inject {
        Inject::required(&["database"])
    }
    fn provides(&self) -> Vec<String> {
        vec!["greeter".to_owned()]
    }
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let greeting = config["greeting"].as_str().unwrap_or("hello").to_owned();
        ctx.set("greeter", json!({ "greeting": greeting }))
            .map_err(ComponentError::new)?;
        ctx.on("greet", move |_, args| {
            Some(serde_json::json!({ "text": format!("{greeting}, {}!", args["who"]) }))
        })
        .map_err(ComponentError::new)?;
        Ok(())
    }
}

register_component!(Greeter);
```

For a child provider, use `ctx.provide(&["name"], body)` or `ctx.inject_provide(inject, &["name"], body)` and call `set` on the child's context. The host reserves all names together before running the body.

For asynchronous components, implement `AsyncComponent` and export via `register_async_component!`.

## Event contexts

In guest `on`, `once` and `on_async` listeners, `ctx` retains the registering component's services and effects. Use `ctx.caller()` to read services from the context that dispatched this particular event.

```rust
ctx.on("request", |ctx, _| {
    let caller = ctx.caller()?;
    Some(json!({ "local": ctx.get("config"), "remote": caller.get("config") }))
}).map_err(ComponentError::new)?;
```

The caller view supports only `get` and `has`. It stays valid across awaits in the listener. After return or cancellation, saved copies read `None` or `false`. A nested listener gets a fresh caller on each dispatch. Work completion callbacks receive the registering context without a caller.
