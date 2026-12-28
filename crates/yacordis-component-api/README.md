# yacordis-component-api

Stable C-ABI (v9) boundary for writing prebuilt `cdylib` components loaded by [`yacordis-loader`](https://crates.io/crates/yacordis-loader).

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
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let greeting = config["greeting"].as_str().unwrap_or("hello").to_owned();
        ctx.on("greet", move |_, args| {
            Some(serde_json::json!({ "text": format!("{greeting}, {}!", args["who"]) }))
        })
        .map_err(ComponentError::new)?;
        Ok(())
    }
}

register_component!(Greeter);
```

For asynchronous components, implement `AsyncComponent` and export via `register_async_component!`.
