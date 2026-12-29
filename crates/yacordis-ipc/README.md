# yacordis-ipc

Language-agnostic out-of-process component host and length-prefixed JSON + binary wire protocol for [`yacordis`](https://crates.io/crates/yacordis).

This crate powers [`yacordis-node`](https://crates.io/crates/yacordis-node) and serves as the extension layer for integrating other external language runtimes with the same lifecycle, effect scoping, blob interop, and unload-verification contract as native components.

## Protocol v2 service ownership

The manifest in `hello`, `load_module_reply` and each child `component` request declares a `provides` array of service names. The host reserves the entire list in the installation context's isolation group before calling `apply`. A conflicting component remains pending until the owner releases its reservation.

Use the `set` host call with `{ "name": "cache", "value": { "limit": 64 } }` to publish or replace a value. For RPC, include `rpc_callback_id` in the same request and the event name in `value.$rpc.event`. The host registers the endpoint after checking ownership and retires it with the value. The host rejects writes outside the current fiber's declarations, including writes through a different isolation group. Install a child with its own manifest to publish a service in a derived context.
