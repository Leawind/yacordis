# yacordis-node

Out-of-process Node.js and TypeScript component loader for [`yacordis`](https://crates.io/crates/yacordis), built on [`yacordis-ipc`](https://crates.io/crates/yacordis-ipc).

## Install

```bash
cargo add yacordis-node
```

Requires Node.js 22+ on `PATH`. Guest plugins are authored against [`@yacordis/sdk`](https://www.npmjs.com/package/@yacordis/sdk), which `yacordis-node` injects automatically at runtime.

## Usage

```rust
use serde_json::json;
use yacordis::Context;
use yacordis_node::NodeLoader;

let ctx = Context::new();
let host = NodeLoader::load_file("./plugin.ts")?;
let handle = host.install(&ctx, json!({ "greeting": "hello" }))?;

handle.dispose();
host.unload()?;
```

## Service ownership

Declare each service in the Node component's `provides` list. Use `ctx.set(name, value)` for JSON and `ctx.setRpc(name, methods)` for RPC. The Rust host enforces the same ownership rules for root components, worker modules and children installed with `ctx.use`. See the [SDK examples](sdk/README.md) for isolated providers.
