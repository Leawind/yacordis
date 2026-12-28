# yacordis-loader

Dynamic `cdylib` component loader for [`yacordis`](https://crates.io/crates/yacordis) with hot replacement and verified unloading (ABI v9).

## Install

```bash
cargo add yacordis-loader
```

Enable the optional `download` feature to load prebuilt component binaries from URLs.

## Usage

```rust
use serde_json::json;
use yacordis::Context;
use yacordis_loader::Loader;

let ctx = Context::new();
let component = Loader::load_file("./greeter.so")?;
let handle = component.install(&ctx, json!({ "greeting": "hello" }))?;

handle.update(json!({ "greeting": "hola" }))?;
handle.dispose();
component.unload()?;
```

Author `cdylib` components against [`yacordis-component-api`](https://crates.io/crates/yacordis-component-api).
