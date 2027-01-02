# Changelog

## [Unreleased]

## [0.5.2](https://github.com/Leawind/yacordis/compare/yacordis-v0.5.1...yacordis-v0.5.2) - 2027-01-02

### Added

- *(core)* list installed fibers in installation order

### Fixed

- *(core)* queue validated updates while the current execution loads
- *(core)* publish nested service changes in FIFO order
- *(core)* preserve committed dependencies through reentrant transitions
- *(core)* drain shared downstream fibers during nested withdrawals
- *(core)* guard async validation and apply through teardown
- *(core)* settle background work after task and callback panics
- *(core)* retire consumed once listeners from their effect batches
- *(core)* contain listener and effect panics during poll and drop
- *(core)* release cancelled waiters and stop waiting on dropped fibers
- *(core)* bind setup and child installation to the owning execution
- *(core)* bind each fiber to its current component generation

### Other

- streamline the project and integration guides
- *(core)* model lifecycle transitions and guest replacement races

## [0.5.1](https://github.com/Leawind/yacordis/compare/yacordis-v0.5.0...yacordis-v0.5.1) - 2026-12-31

### Added

- *(core)* separate publication invalidation from dependency notifications
- *(core)* bind service reads and targeted calls to their owner
- *(core)* bind RPC calls to one service publication

### Fixed

- *(core)* harden async lifecycle, effects, events, schema, and add parity tests
- *(timer,logger,macros)* resolve deadlocks, leaks, macro edge cases, and expand tests
- *(rpc)* encode positional arguments against the selected publication
- *(core)* respect service filters and ownership during targeted dispatch
- *(core)* preserve the notifying context for service registry events
- *(rpc)* resolve service calls through the published endpoint

### Other

- *(core)* initialize the service event bus on demand
- *(core)* measure observed and unobserved publication rewrites
- *(core)* verify independent pending dependency and service conflicts

## [0.5.0](https://github.com/Leawind/yacordis/compare/yacordis-v0.4.1...yacordis-v0.5.0) - 2026-12-29

### Added

- *(core)* [**breaking**] share service labels and align execution visibility with Cordis
- *(core)* unify fiber transitions and reserve declared service names

### Fixed

- *(core)* preserve dispatch views across emitters and work completion

### Other

- [**breaking**] require fiber-owned service declarations across all runtimes

## [0.4.1](https://github.com/Leawind/yacordis/compare/yacordis-v0.4.0...yacordis-v0.4.1) - 2026-12-28

### Added

- *(core,node)* unify cross-language RPC and add ComponentError conversions

### Fixed

- *(core,ci)* preserve pending reload epoch during direct unload and bump GH Actions to v7

### Other

- *(soak)* add RSS, idle-CPU, and multi-cycle stability soak tests

## [0.4.0](https://github.com/Leawind/yacordis/compare/yacordis-v0.3.0...yacordis-v0.4.0) - 2026-12-27

### Added

- *(core)* [**breaking**] add runtime-agnostic async core, 8-state fibers, Service/RPC, and async events

### Fixed

- *(core,node)* release component on dispose and isolate live_objects tests
- *(ci)* gate windows-only UnloadError import and serialize residue tests
- *(ci)* silence non-windows dead_code in verify.rs and deflake parallel tests
- *(core)* harden work executor, failed rollback, and lifecycle edge cases

### Other

- add internal invariant tests, share loader fixture builds, and tier slow tests
- *(core)* [**breaking**] wait-free runtime engine, typed services/events/config, and pluggable work executor
- *(bench)* add criterion benchmark suite for core, loader, and ipc
- *(core)* [**breaking**] avoid redundant serde in typed event dispatch
- *(core)* scope quiesce per runtime with condvars and stack intercept/schema entries

## [0.3.0] - 2026-12-26

### Added

- Fiber snapshots and waiting: `FiberHandle::snapshot` reports state, missing required services, failure reason and in-flight `FiberTransition`; `settle(timeout)` waits for lifecycle work and returns the current snapshot on timeout, with `is_settled()` distinguishing a settled view. `is_live`, `is_ready`, `is_disposed` and fiber ids that remain stable after disposal replace liveness guesses from id presence.
- Per-execution cancellation signals (`FiberHandle::signal`): each load gets a fresh token, cancelled when unloading or failed rollback begins, and registered framework work is drained before effects revert.
- Host-scoped `EventEmitter` sources (`Context::events`, `component_events`, `service_events`, `fiber_events`) with independent namespaces and `EventEmitter::bind` to move listener ownership to a subscriber's fiber; legacy `internal/*` names route to the matching host source.
- Dynamic dependency declarations through `FiberHandle::set_inject`: an active execution keeps running when every newly required dependency still resolves to the same committed binding it was already using (removed declarations and optional additions do not reload), committed bindings remain readable during cleanup, and optional dependencies are read dynamically.
- Component errors that cannot be returned to the caller are observable through `Context::on_component_error`.

### Changed

- Config schema validation runs synchronously at install, update and component replacement, even while required dependencies are pending; raw config is retained and resolved defaults are cached for execution. Rejected updates leave previous config, state and effects untouched and emit no lifecycle status change or restart; component replacement revalidates the raw config against the new schema, and restart reuses cached validation. Accepted updates run the fiber's `update` middleware, which can keep the running execution instead of restarting; `internal/update` remains a pre-validation transform.
- The leveled logging service ships as the separate `yacordis-logger` package and subscribes to component errors; core no longer includes logging.

### Fixed

- Lifecycle operations on one fiber are serialized across threads, disposal waits for an in-flight body or effect teardown, and pending, failed or unloading contexts reject new registrations.
- Panicking effect disposers are reported through the component error event after the remaining disposers have run.
- A panicking log sink is isolated so the remaining sinks still receive the record.
- A config rejection reported through component-error listeners no longer overwrites a disposal requested from the callback; reentrant or superseded updates, replacements and restarts cannot overwrite a newer config or swap out a component during unload.

## [0.2.1] - 2026-11-21

### Changed

- Lifecycle tracing records only in debug builds, or when `YACORDIS_LIFECYCLE_TRACE` is set: its per-fiber ring otherwise retains a bucket for every fiber a long-lived release process ever installed.

### Fixed

- A fiber being disposed reports `Disposed` from the same critical section that marks it disposed, not after its teardown completes (cordis nulls the uid first, for the same reason): a direct `dispose()` — which no quiesce waits for, since it is not op-accounted — could be observed as `Active` with its dependencies already withdrawn.
- A dropped runtime is collectable: a fiber no longer stores its `Context`, which made `Core → Fiber → Context → Core` an `Arc` cycle and leaked one runtime per `Context::new()`.
- A disposed fiber retires its cascade entry on the parent, and effect batches drop spent entries: reinstalling a component no longer accumulates one entry per cycle.

## [0.2.0] - 2026-11-20

### Added

- The leveled logging service ships with the core (previously the separate yacordis-logger crate): leveled output with pluggable sinks, component-name scopes, and level or sink changes scoped to the calling fiber that revert when it unloads.

### Changed

- `quiesce` and `Context::quiesce` share one bounded wait (30 s): a lifecycle op stuck in user code surfaces as a report — the runtime variant dumps every fiber's state — instead of hanging the caller indefinitely.

### Fixed

- Logger sinks are called outside the sink-registry lock, so a sink that re-enters the service (changing the level, adding another sink) cannot deadlock the emission that called it.
