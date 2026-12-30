# Contributing to YACordis

Formatting: `dprint fmt` / `dprint check` (configured in `dprint.json`).

## Style

- Use cordis v4 terminology: component (never "plugin"), fiber, effect, inject, provide, epoch, isolate, bail, serial, parallel, waterfall, middleware, quiesce.
- Comments must not repeat what the code says; comment only genuinely obscure invariants, timing requirements, or v4 divergences, briefly.

## Testing

- Build `@yacordis/sdk` runtime artifacts before compiling `yacordis-node`: `cargo xtask build-sdk`
- Default fast regression & invariant gate (builds SDK then runs Rust tests): `cargo xtask test` (or `cargo test --workspace --locked` once built)
- Heavy soak and isolated rebuild tests are marked `#[ignore = "slow: ..."]` (still compiled by default, skipped during routine runs).
- Run one suite including slow tests: `cargo test -p <crate> --test <name> -- --include-ignored`
- Full gate (matches CI): `cargo xtask test --all` / `cargo xtask check`
- Loader integration tests share `target/loader-fixtures` via `crates/yacordis-loader/tests/common/mod.rs`; keep `yacordis-component-api` unit tests Miri-clean.
- TypeScript SDK checks (build, typecheck, lint, unit tests): `cargo xtask check-sdk` (or `npm --prefix crates/yacordis-node/sdk run check`)

## Concept Mapping (Paper ↔ cordis v4 ↔ yacordis)

| Paper concept                               | cordis v4 (TS)                                            | yacordis                                                                                                                                                                                                                           |
| ------------------------------------------- | --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| context (mediator of effects and coeffects) | `Context` (Proxy)                                         | `Context` handle (`Arc<Core>` + `Weak<Fiber>` + explicit `scope` + `caller`); service lookup walks the fiber parent chain, then falls back to the global store                                                                     |
| revertible effect                           | `ctx.effect()` + Disposable                               | `Context::effect` / `Context::effect_async` with sync and async disposers; explicit `Context.scope` attributes nested registrations across `.await` and threads and reverts in reverse order                                       |
| coeffect declaration                        | `inject`                                                  | `Inject` (`required` / `optional`); `FiberHandle::set_inject` / `set_inject_async` update declarations dynamically                                                                                                                 |
| reactive coeffect resolution                | staged/committed bindings driving `_reload`/`_unload`     | staged declarations and committed required bindings; the committed view survives teardown; `MaybeAsync` runs synchronous bodies inline and schedules asynchronous bodies on the host `WorkExecutor`                                |
| component instance                          | `Fiber` (eight states)                                    | 8-state `FiberState` (`Pending / Validating / Loading / Active / Updating / Unloading / Failed / Disposed`) with `FiberHandle::settled()` / `wait_for_async()` and sync `settle()` / `wait_for()`                                  |
| config validation and update                | `Config` schema + `Config.merge` + per-fiber update hooks | sync or async validation (`Validating`) per install/update/replacement; `Schema::merge` / `merge_config`; global `internal/update` precedes validation; accepted updates run sync or async fiber `update` middleware               |
| service & caller attribution                | `Service` base class + `ctx.caller`                       | `Service` trait, `ServiceComponent`, `ServiceRef` (carrying `caller`), and dynamic `RpcService` (`set_rpc` / `call_rpc`) alongside `#[service(name = "...")]`                                                                      |
| event sources                               | host-scoped `EventEmitter` and component/service sources  | isolated `EventEmitter` namespaces; `Event` (JSON-bridgeable), `NativeEvent` (zero-serde), and `Cascade`; `emit`/`bail` (sync) and `on_async`/`on_dual`/`serial`/`parallel`/`middleware_async`/`waterfall_async` (async)           |
| execution cancellation                      | `fiber.signal` and task draining                          | per-execution `FiberHandle::signal`; structured cancellation drops in-flight `Validating`/`Loading` futures and rolls back partial effects; pluggable `WorkExecutor` drains `run_blocking` / `spawn` before rollback               |
| component install / remove                  | `ctx.use()` / `dispose()`                                 | `ctx.component()` / `component_dyn()` / `component_typed()` / `component_async()` returning an idempotent `FiberHandle` (`dispose` / `dispose_async`); `ComponentIdentity::Instance` or `ComponentIdentity::Type` (`#[component]`) |
| dynamic loader                              | `@cordisjs/loader`                                        | `yacordis-loader` (in-process cdylib + C ABI v11 with async poll/waker bridge) and `yacordis-ipc` / `yacordis-node` (out-of-process full-duplex async IPC)                                                                         |

## Lifecycle and service ownership

Cordis [#503](https://github.com/cordiverse/cordis/pull/503) separates reservation from publication. The following rules apply to native components, dynamic libraries and IPC components alike.

- An installation reserves every name in `Component::provides()` together, keyed by name and isolation label. The same component cannot both inject and declare a name. Contention leaves the contender `Pending` with `FiberSnapshot::conflicts`. Missing or ineligible required service names appear in `FiberSnapshot::missing`.
- A reservation lasts through validation, restart and failure. Its owner publishes a value with `set`, `set_service` or `set_rpc` on each execution. Replacement retires obsolete reservations after cleanup. Disposal releases them and retries affected waiters in installation order.
- `ctx.provide(&["db"], callback)` installs a child fiber and returns its handle. Use `inject_provide` for a callback that also needs dependencies. A write through an undeclared name, another fiber or a different isolation group is rejected. A nested effect cannot withdraw a value from its enclosing fiber. Give independently disposable services their own provider.
- While the project is pre-release, migrate callers and fixtures with the implementation. Remove superseded APIs and protocol handlers instead of maintaining compatibility shims. Bump a wire or ABI version when an incompatible change requires peers to reject each other.
- Name-only injection requires an active provider. Each execution starts with empty slots. Until the first assignment, `get` returns `None` and `has` returns false. Native `Inject::req_service::<S>()` also requires a value of the expected type. A service component can further gate readiness with `Service::check` and request re-evaluation with `Context::notify_service`. Type IDs stay local to Rust.
- `ctx.isolate("db")` creates a private group. To share only that service across branches, create one `IsolateLabel::new()` and use `ctx.isolate_with("db", label)` on each branch. The host can install native, dynamic library and IPC components through those contexts. Within one Node worker use `ctx.isolate("db", symbol)`. Each IPC session maps its own label IDs through an independent `IsolateNamespace`.
- A loading provider and its descendants in the same group may read its assigned values. Required injection still waits for activation. Rejoining a label shares the current service, while an explicit isolation boundary cuts off the ancestor's committed dependency for that name.
- An execution commits a specific dependency view. A provider withdraws its publication before cleanup and keeps resources alive until dependent cleanup releases the old view. Changing a readiness check or an isolation label must only touch subscribers of the affected service key.
- An accepted update invalidates a suspended load. Only a result matching the current execution and config revision may activate. Dropping a waiter after teardown starts leaves the runtime responsible for draining work and rolling back effects. Await `settled()` for one fiber or `quiesce_async()` for all transitions in a runtime.
- The loader and IPC host wait for fibers on the affected lease. They retain their final entry and reference checks. IPC execution resources stay valid through guest cleanup and are released before the next execution.

Keep the observable cases in `tests/provision.rs`, `tests/async_lifecycle.rs`, the loader's `tests/provides.rs` and the Node integration tests in sync when following upstream. Run the `core_bench` benchmark for notification fan-out, isolated subscribers, publication batches, replacement and dependency chains.

## Event contexts

The registering fiber owns the subscription and receives listener errors. The context dispatching each event determines the caller's service view. Forwarding an event through the listener's own context changes the dispatcher for that hop.

- Rust listeners receive the dispatch context as their first argument. Its `caller()` is an optional earlier attribution attached with `with_caller`. An emitter preserves the bound view without keeping the runtime alive. Work completion also preserves the view and can collect effects into a scope while it remains open.
- A cdylib listener receives its registration context. During the call, `ctx.caller()` exposes the dispatcher's `get` and `has` operations. Return, cancellation or dropping the listener future revokes this read-only view. Registrations and work stay with the listening component.
- A Node listener closes over its registration context. Its caller argument and `ctx.caller` refer to the current dispatcher. A callback registered through that argument belongs to the dispatcher's fiber and retains its context until disposal. If such registrations outlive the guest component, unload returns `UnloadError::CallerRegistrationsAlive`.

The cross-runtime tests in `crates/yacordis-node/tests/provider_parity.rs` exercise both forwarding choices with a separate database service in each isolation group.

## Service and RPC bindings

Use `ctx.bind_service(name)` to capture one assigned publication. A host can clone this `ServiceBinding` under its registry lock, release the lock, then use `binding.get::<Value>()` to read a JSON definition and `binding.bail(event, &args)` to call its owner. Reads include the caller's intercepts. A new assignment invalidates the old binding, even if the provider republishes the same object.

Cordis couples `service` to dependency re-evaluation. An ordinary same-type assignment leaves readiness alone. To track bindings in the Rust host, subscribe to `ctx.service_events().on("publication", ...)`. Provider activation, withdrawal and each assignment by a ready provider invalidate the name for observers in its isolation group. This event carries only `[name]` for every service type. A manual `notify_service` rechecks dependencies without invalidating bindings.

Both events preserve the notifying fiber's identity, intercepts and effect scope. Their dispatch context reads ready registry entries, keeping loading and cleanup values private. The `service` payload carries the raw JSON value. Refresh caches by reading the current binding because another listener can replace the value during dispatch. Bind through the host's own context if the host will be the caller.

For an event-only component, `ctx.bail_on(&fiber, event, &args)` selects the ready execution and explicitly filters listeners by the isolation label for the event name. A service binding uses the service name as its filter key, following Cordis's service filter, and checks the publication before each invocation. An unrelated service named after the event cannot change the bound service's visibility.

Both targeted forms pass the original caller to direct synchronous or dual listeners on the global event source. Registry hooks and RPC subscriptions belong to separate resources. Within the selected fiber, regular listener order and one-shot behavior apply. A handled update leaves an execution ready. A callback already entered can finish. A stale or unanswered request returns `None` without broadcasting.

Use `binding.rpc()` for a real RPC endpoint on that same publication. On an ordinary host thread `client.call_blocking(method, args)` drives the same future as `client.call(method, args).await`. Use the async method on an executor thread.

Use `ctx.call_rpc` for a fresh lookup on each call. For work that belongs to a particular publication, capture `ctx.bind_rpc(name)` once in the Rust host and keep that `RpcBinding` with the work. Both forms and Node's `ctx.service(name)` select the endpoint published by `set_rpc` or `set_rpc_event` (including Node `setRpc`). Raw JSON metadata alone cannot identify a handler. Event dispatch through `serial` still visits ordinary listeners in order.

Every new assignment creates a different publication, even when the provider, event name and metadata stay the same. `binding.call(method, args).await` checks identity on first poll. Handle `error.source().is::<StaleRpcBinding>()` separately from a method error. Rebind explicitly only when the work can target a new provider. An in-flight call keeps its original handler, and an idle binding holds no guest or runtime resources alive.

## Intentional Divergences from cordis v4

These are deliberate design choices; do not change them back to TS behavior:

- Runtime-agnostic native `Future` core (no forced Tokio dependency): `yacordis` has zero async-runtime dependencies. Synchronous components execute inline without boxing a future (`MaybeAsync::Ready`); asynchronous components (`async fn` in `#[component]`, `AsyncComponent`, `Component::apply_async`) and async validation/disposal/events execute on a host-injectable `WorkExecutor` (defaulting to a minimal stdlib executor, or backed by Tokio / smol / single-threaded host runtimes).
- Body errors and panics roll back collected effects and leave the fiber `Failed`. A cancelled load rolls back before the next execution or disposal. Body failures recover via valid `update`, `replace_component`, or `restart`; validation rejections are cached and not retried by `restart`.
- Explicit service access: `ctx.get("name")`, strongly-typed `ctx.service::<S>()` via `ServiceSpec` / `ServiceRef` (with `caller` attribution), or dynamic `ctx.call_rpc` via `RpcService`, with typed config caching via `TypedComponent` / `TypedAsyncComponent` / `#[component]`.
- Service visibility & intercepts: `isolate` keys services by `(name, label)` without cross-group notifications; `intercept` / `intercept_service` is a pure view layer (no epoch or notify impact; JSON merges deeply along the fiber chain via `Schema::merge` / `merge_config`, typed services merge via `InterceptableService::merge_intercept`); `ctx.provide_schema` gates JSON services declaratively.
- Component identity defaults to `ComponentIdentity::Instance` (the `Arc` data pointer, so distinct instances with different configs/closures stay independent), while `#[component]` unit structs use `ComponentIdentity::Type(TypeId::of::<Self>())` for Cordis-style deduplication.
- Error provenance: `#[track_caller]` captures component installation call stacks (`ComponentFrame`) on `ComponentError` and surfaces formatted stacks through `Context::on_component_error` (with optional leveled sinks in `yacordis-logger`).
- Root fiber is active immediately; lifecycle interleaving across threads is eventually consistent so callbacks stay lock-free and re-entrant. Callers needing a settled view await `FiberHandle::settled()` / `Context::quiesce_async()` / `yacordis::quiesce_async()`, or use the bounded sync counterparts `settle()` / `quiesce()`.

## Component & Boundary Invariants

- Single scheduling domain (I1): component code runs only inside framework-initiated calls or registered work units (`run_blocking` / `spawn`). Raw background threads or private Tokio runtimes violate drain-before-rollback and make unloading unsafe.
- Resource ownership (I2): resources acquired by a component stay scoped to its body or are registered through `Context` so disposal reclaims them cleanly.
- No cross-install state (I3): components hold no mutable state surviving across installs; reload creates a fresh instance.
- Mechanical I1–I3 verification: `yacordis-loader` combines bundled `ast-grep` rules, semantic `cargo clippy -D clippy::disallowed_methods` (`lint_clippy` / `check_source`, catching aliased imports), unload-time rogue OS thread detection (`UnloadError::RogueThreads`), and runtime resource auditing (`LibraryAudit`).
- Verified unload: `ComponentLibrary::unload(_async)` and `IpcComponentHost::unload(_async)` unmap or shut down only after proving quiescence, zero in-flight entries or live async futures, zero rogue OS threads originating in the cdylib image, and no live fibers or external adapters; refusals name the violation and degrade to keep-mapped.
- Materialized loading (`load_materialized` / `load_materialized_ephemeral`) maps a copy rather than the producer's artifact path so rebuilds never hit Windows image locks or Unix in-place truncation.
- Cross-boundary data: C ABI (`yacordis-component-api`, `ABI_VERSION = 11`) passes synchronous read-only inputs as borrowed `RawSlice` views, outputs as host-allocated `RawBuffer`s, async futures/wakers via Miri-clean `RawFuture` / `RawWakerFfi` / `AsyncCallback`, and bulk binary payloads by `$blob` reference (`UnsafeCell` aliasing rests on single-writer-until-serialization, read-only thereafter). Out-of-process hosts (`yacordis-ipc`, `yacordis-node`) multiplex async invocations non-blockingly over `AsyncFrameChannel` while preserving explicit `Context.scope` effect attribution and atomic rollback.
