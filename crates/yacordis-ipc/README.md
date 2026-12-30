# yacordis-ipc

Language-agnostic out-of-process component host and length-prefixed JSON + binary wire protocol for [`yacordis`](https://crates.io/crates/yacordis).

This crate powers [`yacordis-node`](https://crates.io/crates/yacordis-node) and serves as the extension layer for integrating other external language runtimes with the same lifecycle, effect scoping, blob interop, and unload-verification contract as native components.

## Protocol v2 service ownership

The manifest in `hello`, `load_module_reply` and each child `component` request declares a `provides` array of service names. The host reserves the entire list in the installation context's isolation group before calling `apply`. A conflicting component remains pending until the owner releases its reservation.

Use the `set` host call with `{ "name": "cache", "value": { "limit": 64 } }` to publish or replace a value. For RPC, include `rpc_callback_id` in the same request and the event name in `value.$rpc.event`. The host registers the endpoint after checking ownership and retires it with the value. The host rejects writes outside the current fiber's declarations, including writes through a different isolation group. Install a child with its own manifest to publish a service in a derived context.

## RPC arguments

Use `call_rpc_positional` for a method with positional arguments. Send the service name, method and an `args` array in one request. For example, `{ "service": "demo", "method": "capture", "args": [[1, 2]] }` passes one array. The host selects the current publication once. An event-backed endpoint receives the argument list intact. A native endpoint receives a single JSON payload, with zero arguments mapped to `null`, one to its value and multiple to an array.

Use `call_rpc` for an already encoded JSON payload. This operation forwards the payload unchanged. A host that lacks `call_rpc_positional` rejects the new operation. Do not retry it as a raw call because that can change the argument count.

## Isolation groups

The `isolate` host call derives a context for one service. For example, `{ "name": "cache", "new_ctx_id": 2, "label_id": 0 }` selects group `0` for `cache` in this session. Omit `label_id` to create a fresh group on every call. Use a fresh, positive even `new_ctx_id` for each derived context.

An explicit `label_id` must be an unsigned 32-bit integer. The same service name and ID select the same group across modules and component restarts within one session. Each session has a disjoint range of host labels. Allocate IDs monotonically because a context can outlive its guest label. No registration or release message is needed.

## Callback contexts

For listeners, middleware and event-backed RPC, `invoke.ctx_id` identifies the registration context and `invoke.caller_ctx_id` identifies the dispatch context. Each dispatch gets its own caller ID. Keep that binding local to its invocation, including when awaiting nested calls.

The host releases caller IDs and derived contexts at the end of the invocation unless the guest registers callbacks through them. Those callbacks keep their registration context alive until disposal. The host refuses to unload while registrations on another fiber still need the worker, even after the registering component has stopped.
