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
| reactive coeffect resolution                | staged/committed bindings driving `_reload`/`_unload`     | staged declarations and committed required bindings; the committed view survives teardown; `MaybeAsync` sync fast path runs zero-alloc inline, async bodies schedule on the host `WorkExecutor` via a per-core lifecycle mailbox   |
| component instance                          | `Fiber` (eight states)                                    | 8-state `FiberState` (`Pending / Validating / Loading / Active / Updating / Unloading / Failed / Disposed`) with `FiberHandle::settled()` / `wait_for_async()` and sync `settle()` / `wait_for()`                                  |
| config validation and update                | `Config` schema + `Config.merge` + per-fiber update hooks | sync or async validation (`Validating`) per install/update/replacement; `Schema::merge` / `merge_config`; global `internal/update` precedes validation; accepted updates run sync or async fiber `update` middleware               |
| service & caller attribution                | `Service` base class + `ctx.caller`                       | `Service` trait, `ServiceComponent`, `ServiceRef` (carrying `caller`), and dynamic `RpcService` (`provide_rpc` / `call_rpc`) alongside `#[service(name = "...")]`                                                                  |
| event sources                               | host-scoped `EventEmitter` and component/service sources  | isolated `EventEmitter` namespaces; `Event` (JSON-bridgeable), `NativeEvent` (zero-serde), and `Cascade`; `emit`/`bail` (sync) and `on_async`/`on_dual`/`serial`/`parallel`/`middleware_async`/`waterfall_async` (async)           |
| execution cancellation                      | `fiber.signal` and task draining                          | per-execution `FiberHandle::signal`; structured cancellation drops in-flight `Validating`/`Loading` futures and rolls back partial effects; pluggable `WorkExecutor` drains `run_blocking` / `spawn` before rollback               |
| component install / remove                  | `ctx.use()` / `dispose()`                                 | `ctx.component()` / `component_dyn()` / `component_typed()` / `component_async()` returning an idempotent `FiberHandle` (`dispose` / `dispose_async`); `ComponentIdentity::Instance` or `ComponentIdentity::Type` (`#[component]`) |
| dynamic loader                              | `@cordisjs/loader`                                        | `yacordis-loader` (in-process cdylib + C ABI v9 with async poll/waker bridge) and `yacordis-ipc` / `yacordis-node` (out-of-process full-duplex async IPC)                                                                          |

## Intentional Divergences from cordis v4

These are deliberate design choices; do not change them back to TS behavior:

- Runtime-agnostic native `Future` core (no forced Tokio dependency): `yacordis` has zero async-runtime dependencies. Synchronous components execute inline with zero heap allocation (`MaybeAsync::Ready`); asynchronous components (`async fn` in `#[component]`, `AsyncComponent`, `Component::apply_async`) and async validation/disposal/events execute on a host-injectable `WorkExecutor` (defaulting to a minimal stdlib executor, or backed by Tokio / smol / single-threaded host runtimes).
- Failed means rollback: a body error, panic, or mid-load cancellation immediately rolls back all collected effects in reverse order and leaves the fiber `Failed` (or `Disposed` on cancel). Body failures recover via valid `update`, `replace_component`, or `restart`; validation rejections are cached and not retried by `restart`.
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
- Cross-boundary data: C ABI (`yacordis-component-api`, `ABI_VERSION = 9`) passes synchronous read-only inputs as borrowed `RawSlice` views, outputs as host-allocated `RawBuffer`s, async futures/wakers via Miri-clean `RawFuture` / `RawWakerFfi` / `AsyncCallback`, and bulk binary payloads by `$blob` reference (`UnsafeCell` aliasing rests on single-writer-until-serialization, read-only thereafter). Out-of-process hosts (`yacordis-ipc`, `yacordis-node`) multiplex async invocations non-blockingly over `AsyncFrameChannel` while preserving explicit `Context.scope` effect attribution and atomic rollback.
