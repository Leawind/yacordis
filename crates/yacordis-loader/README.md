# yacordis-loader

Load trusted Rust `cdylib` components into a running [YACordis](https://crates.io/crates/yacordis) host. Build the library with [yacordis-component-api](https://crates.io/crates/yacordis-component-api) and a matching ABI.

Run `cargo add yacordis yacordis-loader`. Pass the path to the compiled [Greeter example](../yacordis-component-api/README.md#export-a-component) as the first argument.

```rust
use yacordis::{Context, serde_json::json};
use yacordis_loader::Loader;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = Context::new();
    let path = std::env::args_os().nth(1).expect("missing library path");
    let library = Loader::load_file(path)?;
    let fiber = library.install(&ctx, json!({ "greeting": "hello" }))?;
    assert!(ctx.has("greeter"));

    fiber.dispose();
    library.unload()?;
    Ok(())
}
```

Use `Loader::load_materialized` to load a copy while rebuilding the original file. The `download` feature enables loading from URLs.

## Replacement and unload

`replace_in_async` transfers ownership one fiber at a time in the selected runtime. A rejected declaration leaves the fiber with the source. An accepted replacement belongs to the target even if its body fails. Cancellation preserves committed changes. Check both libraries with `audit().live_fibers`, which includes pending and failed fibers across all contexts.

Dispose remaining fibers and release external adapters before calling `unload` or `unload_async`. Even with zero live fibers, a disposer, captured listener, call, future or waker can keep the source library mapped. On `UnloadError::InFlight`, let that work finish and retry. The target can continue serving its own fibers independently.
