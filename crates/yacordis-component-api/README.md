# yacordis-component-api

Build a Rust `cdylib` for [yacordis-loader](https://crates.io/crates/yacordis-loader). The host and component must use the same ABI version. Rebuild older components for ABI v11.

## Export a component

Add these entries to `Cargo.toml`.

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
yacordis-component-api = "0.4"
```

In `src/lib.rs`, declare the services the component owns and publish their values in `apply`.

```rust
use yacordis_component_api::prelude::*;

struct Greeter;

impl Component for Greeter {
    fn provides(&self) -> Vec<String> {
        vec!["greeter".into()]
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let greeting = config["greeting"].as_str().unwrap_or("hello");
        ctx.set("greeter", json!({ "greeting": greeting }))
            .map_err(ComponentError::new)
    }
}

register_component!(Greeter);
```

Run `cargo build --release`. For an asynchronous component, implement `AsyncComponent` and export it with `register_async_component!`.

Use `inject()` for dependencies. To give a service an independent lifetime, create a child with `ctx.provide` or `ctx.inject_provide` and publish through the child's context.

## Event contexts

Listeners receive the registering component's context. During `on`, `once` or `on_async`, use `ctx.caller()` to read the dispatcher's services with `get` or `has`. This view survives `await` and expires on return or cancellation. Effects registered inside the listener belong to the receiving component.
