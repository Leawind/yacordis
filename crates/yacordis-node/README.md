# yacordis-node

Run JavaScript and TypeScript components in Node.js 22+ from a [YACordis](https://crates.io/crates/yacordis) host. The runner supplies [@yacordis/sdk](https://www.npmjs.com/package/@yacordis/sdk) at runtime.

Run `cargo add yacordis yacordis-node` and save the [SDK example](sdk/README.md#publish-a-service) as `greeter.mts` in the working directory.

```rust
use yacordis::{ComponentResult, Context, serde_json::json};
use yacordis_node::NodeLoader;

fn main() -> ComponentResult {
    let ctx = Context::new();
    let host = NodeLoader::load_file("./greeter.mts")?;
    let fiber = host.install(&ctx, json!({ "greeting": "Hello" }))?;
    let greeter = ctx.bind_rpc("greeter").expect("greeter unavailable");
    let message = greeter.call_blocking("greet", json!(["Ada"]))?;
    assert_eq!(message, "Hello, Ada");

    fiber.dispose();
    host.unload()?;
    Ok(())
}
```

## Process lifetime

- `NodeLoader::load_file` starts a separate process for each component.
- `NodeWorker` shares a process across modules loaded with `load_file`. A crash retires all components still bound to that worker. Drop module handles before unloading.
- `NodeSupervisor` manages one worker and can restore registered components after a crash. Use separate workers or supervisors for independent recovery.

## Restart supervision

```rust
use yacordis::{ComponentResult, Context, serde_json::json};
use yacordis_node::{NodeOptions, NodeSupervisor, RestartPolicy};

fn main() -> ComponentResult {
    let ctx = Context::new();
    let policy = RestartPolicy {
        max_restarts: 3,
        ..Default::default()
    };
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy)?;
    let member = group.install(&ctx, "./greeter.mts", json!({}))?;
    ctx.quiesce();
    println!("{:?}", member.state());
    group.shutdown();
    Ok(())
}
```

Call `install` on a management thread because imports block. The supervisor registers a component only after confirming the original worker is still running. If `install` returns an error, that component cannot trigger a restart or be restored. A successful install can still be waiting for dependencies or finishing `apply`.

The default policy disables retries. Each attempt counts toward `max_restarts`, including failed launches. The retry delay doubles up to `max_delay`. Create a new supervisor after `SupervisorState::Exhausted`.

During recovery, new installs are rejected. The supervisor reimports registered modules with their original config, scope and isolation. Make initialization repeatable. Events and RPCs are never replayed. Module or activation errors in a live worker appear in `member.error()`.

Dispose the member or its parent to unregister. Dropping the member handle leaves the registration active. Dropping the supervisor or calling `shutdown()` stops recovery and disposes all registrations.

## Memory and diagnostics

`NodeOptions::with_max_old_space_size_mib` limits V8's old generation. Native allocations and Buffers can raise total memory above that limit. `with_memory_monitor` reports guest estimates in bytes. Keep the observer short and count `array_buffers` only once, as part of `external`.

For timeouts and crash reports from `disconnect_info()`, see [yacordis-ipc](https://crates.io/crates/yacordis-ipc). A system memory kill can leave no V8 diagnostic.
