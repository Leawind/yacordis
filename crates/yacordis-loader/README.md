# yacordis-loader

Dynamic `cdylib` component loader for [`yacordis`](https://crates.io/crates/yacordis) with hot replacement and verified unloading (ABI v11).

Rebuild older binaries against the matching component API. The loader checks the exported ABI version before reading a manifest. Root and child manifests must include `inject.required`, `inject.optional` and `provides` arrays. The host accepts `set` only for names reserved by the calling fiber.

Guest event listeners keep their registration context. During each `on`, `once` or `on_async` invocation, `ctx.caller()` exposes the dispatcher's service view through `get` and `has`. The host revokes that view on return or cancellation. Effects and callbacks registered inside the listener belong to the receiving component and are tracked by its library's unload gate.

## Install

```bash
cargo add yacordis-loader
```

Enable the optional `download` feature to load prebuilt component binaries from URLs.

## Usage

```rust
use std::sync::Arc;
use serde_json::json;
use yacordis::Context;
use yacordis_loader::Loader;

let ctx = Context::new();
ctx.provide(&["database"], |c| {
    c.set("database", Arc::new(json!({ "uri": "pg://host/test" })))?;
    Ok(())
})?;
let component = Loader::load_file("./greeter.so")?;
let handle = component.install(&ctx, json!({ "greeting": "hello" }))?;

handle.update(json!({ "greeting": "hola" }))?;
handle.dispose();
component.unload()?;
```

Author `cdylib` components against [`yacordis-component-api`](https://crates.io/crates/yacordis-component-api).
