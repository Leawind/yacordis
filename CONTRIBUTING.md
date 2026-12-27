# Contributing to YACordis

Formatting: `dprint fmt` / `dprint check` (configured in `dprint.json`).

## Style

- Use cordis v4 terminology: component (never "plugin"), fiber, effect, inject, provide, epoch, isolate, bail, waterfall, middleware, quiesce.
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

| Paper concept                               | cordis v4 (TS)                                           | yacordis                                                                                                                                                                                                           |
| ------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| context (mediator of effects and coeffects) | `Context` (Proxy)                                        | `Context` handle (`Arc<Core>` + `Weak<Fiber>`); service lookup walks the fiber parent chain, then falls back to the global store                                                                                   |
| revertible effect                           | `ctx.effect()` + Disposable                              | `Context::effect(label, setup)`; nested registrations are collected into the effect batch and reverted in reverse order                                                                                            |
| coeffect declaration                        | `inject`                                                 | `Inject` (`required` / `optional`); `FiberHandle::set_inject` updates declarations dynamically                                                                                                                     |
| reactive coeffect resolution                | staged/committed bindings driving `_reload`/`_unload`    | staged declarations and committed required bindings; the committed view survives teardown; changes synchronously drive Reload/Unload                                                                               |
| component instance                          | `Fiber` (eight states)                                   | `FiberState` (`Pending / Active / Failed / Disposed`) plus in-flight `FiberSnapshot::transition` (`Loading / Updating / Unloading`)                                                                                |
| config validation and update                | `Config` schema + per-fiber update hooks                 | synchronous validation per install/update/replacement; raw source config retained and resolved defaults cached; global `internal/update` precedes validation; accepted updates run the fiber's `update` middleware |
| event sources                               | host-scoped `EventEmitter` and component/service sources | isolated `EventEmitter` namespaces; `Event` (JSON-bridgeable), `NativeEvent` (zero-serde), and `Cascade` (typed middleware with stack-borrowed `Next::call`); `bind` re-homes ownership to a subscriber context    |
| execution cancellation                      | `fiber.signal` and task draining                         | per-execution `FiberHandle::signal`; pluggable `WorkExecutor` and generic `WorkOutcome<T>` drain before effects revert                                                                                             |
| component install / remove                  | `ctx.use()` / `dispose()`                                | `ctx.component()` / `component_dyn()` / `component_typed()` returning an idempotent `FiberHandle`                                                                                                                  |
| dynamic loader                              | `@cordisjs/loader`                                       | `yacordis-loader` (in-process cdylib + C ABI) and `yacordis-ipc` / `yacordis-node` (out-of-process IPC)                                                                                                            |

## Intentional Divergences from cordis v4

These are deliberate design choices; do not change them back to TS behavior:

- Synchronous core: lifecycle calls, config validation, and updates are synchronous. Concurrency is host plumbing (`run_blocking` / `spawn_future`, drain-before-rollback), `serial` folds into `bail`, and `settle(Duration)` / `quiesce()` are bounded blocking waits rather than promises.
- Failed means rollback: a body error or panic immediately rolls back all collected effects in reverse order and leaves the fiber `Failed` (recoverable via valid `update`, `replace_component`, or `restart` for body failures; validation rejections are cached and not retried by `restart`).
- Explicit service access: always `ctx.get("name")` or strongly-typed `ctx.service::<S>()` via `ServiceSpec`, with typed config caching via `TypedComponent` / `#[component]`.
- Service visibility: `isolate` keys services by `(name, label)` without cross-group notifications; `intercept` / `intercept_service` is a pure view layer (no epoch or notify impact; JSON merges shallowly along the fiber chain, typed services merge via `InterceptableService::merge_intercept`); `ctx.provide_schema` gates JSON services declaratively (`Config.merge` awaits later milestones).
- Component identity is the `Arc` data pointer; re-wrapping an `Arc` registers a new component.
- Formatted error reports surface through `Context::on_component_error` (with optional leveled sinks in `yacordis-logger`) instead of structured error-stack concatenation.
- `Service` base-class pattern is expressed idiomatically via `ctx.provide` inside component bodies and `#[component]`; the root fiber is active immediately.
- Lifecycle interleaving across threads is eventually consistent so callbacks stay lock-free and re-entrant; callers needing a settled view use `FiberHandle::snapshot` / `settle`, `Context::quiesce`, or `yacordis::quiesce`.

## Component & Boundary Invariants

- Single scheduling domain (I1): component code runs only inside framework-initiated calls or registered work units (`run_blocking` / `spawn_future`). Raw background threads violate drain-before-rollback and make unloading unsafe.
- Resource ownership (I2): resources acquired by a component stay scoped to its body or are registered through `Context` so disposal reclaims them cleanly.
- No cross-install state (I3): components hold no mutable state surviving across installs; reload creates a fresh instance.
- Verified unload: `ComponentLibrary::unload` and `IpcComponentHost::unload` unmap or shut down only after proving quiescence, zero in-flight entries, and no live fibers or external adapters; refusals name the violation and degrade to keep-mapped.
- Materialized loading (`load_materialized` / `load_materialized_ephemeral`) maps a copy rather than the producer's artifact path so rebuilds never hit Windows image locks or Unix in-place truncation.
- Cross-boundary data: C ABI (`yacordis-component-api`, `ABI_VERSION = 8`) passes synchronous read-only inputs as borrowed `RawSlice` views, outputs as host-allocated `RawBuffer`s, and bulk binary payloads by `$blob` reference (`UnsafeCell` aliasing rests on single-writer-until-serialization, read-only thereafter). Out-of-process hosts (`yacordis-ipc`, `yacordis-node`) tunnel host calls within active invocations back onto the calling Rust thread to preserve `thread_local!` effect scoping and atomic rollback.
