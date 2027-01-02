# yacordis-ipc

Host [YACordis](https://crates.io/crates/yacordis) components in a subprocess with `IpcComponentHost::spawn`. For Node.js and TypeScript, use [yacordis-node](https://crates.io/crates/yacordis-node).

## Timeouts

| `IpcOptions` field | Applies to                        | Default |
| ------------------ | --------------------------------- | ------- |
| `startup_timeout`  | Connection and handshake together | 15 s    |
| `call_timeout`     | Invocations and module imports    | `None`  |
| `disposer_timeout` | Each guest disposer               | 5 s     |
| `shutdown_timeout` | Waiting for `bye` or disconnect   | 5 s     |

With `call_timeout: None`, invocations have no deadline and imports time out after 30 seconds. Zero allows no waiting. A duration beyond the platform's monotonic clock range, including `Duration::MAX`, sets no deadline. Replies, cancellation and disconnection still end pending calls.

## Protocol v2

Each frame starts with two big-endian `u32` lengths for the total payload and the UTF-8 JSON header. Optional binary data follows the header.

### Services and isolation

Declare `provides` in the manifest of `hello`, `load_module_reply` and child `component` requests. The host reserves all names together before `apply`. A conflict leaves the fiber pending.

Use `set` with `name` and `value`. For RPC, include `rpc_callback_id` and `value.$rpc.event` in the same request. Replacing the value retires the old endpoint. Only the owning fiber may publish in its isolation group.

To create a provider in a different group, derive a context with `isolate` and install a child there. Supply the service `name` and a fresh positive even `new_ctx_id`. Omit `label_id` for a private group. Reuse a `u32` label for the same service to share it across modules and restarts within one session. Allocate new labels monotonically because derived contexts can outlive guest labels.

### RPC arguments

- `call_rpc_positional` takes `service`, `method` and an `args` array. For example, `[[1, 2]]` passes one array. Event-backed endpoints receive the full argument list. Native endpoints receive `null` for zero arguments, the value for one and an array for several.
- `call_rpc` forwards a pre-encoded payload unchanged. Retrying a rejected positional call this way can change its argument count.

### Callback contexts

For listeners, middleware and event-backed RPC, `invoke.ctx_id` identifies the registration context and `invoke.caller_ctx_id` identifies the dispatcher. Keep caller IDs local to each invocation across awaits. Registrations through a caller or its derived contexts retain that context until disposal and can block worker unload.

`invoke_result` ends the frame. If a nested host call is still suspended, the host keeps the result and sends `cancel` for that frame. Reject any outstanding requests for its `frame_id`. Background calls use `frame_id: 0` and continue independently.

Once the host flushes a `blob_write_begin` or chunked `blob_read` reply, its stream can be used across frames in the same execution. Cancelling the opening frame leaves that stream open. Finish or abort it when done.

## Replacement and disconnects

Each accepted replacement transfers one fiber to the new session, even if the new body fails. Rejected or untouched fibers stay with the source. Cancelling a batch preserves completed transfers. `replace_in_async` accepts pending dependencies and reports disposal or supersession as errors.

A disconnect releases waiting calls and imports, revokes guest callbacks and requests disposal of fibers still owned by that session. Newer bindings, caller-owned JSON values and unrelated fibers survive.

Before `on_disconnect` runs, `disconnect_info()` records the launcher PID, available exit status, reason, up to 64 KiB of stderr and a best-effort OOM hint. Treat guest output as untrusted and potentially sensitive. Intentional shutdown produces no crash report.

Drop imported module handles and dispose caller registrations before `unload()` or `unload_async()`. If unload is refused, release the reported resources and retry.
