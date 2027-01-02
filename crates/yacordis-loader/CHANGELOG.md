# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.2](https://github.com/Leawind/yacordis/compare/yacordis-loader-v0.5.1...yacordis-loader-v0.5.2) - 2027-01-02

### Fixed

- *(loader)* remove cancelled ABI sleeps from the deadline queue
- *(component-api)* roll back async output when future teardown panics
- *(loader)* keep library leases through partial hot replacement

### Other

- streamline the project and integration guides

## [0.5.1](https://github.com/Leawind/yacordis/compare/yacordis-loader-v0.5.0...yacordis-loader-v0.5.1) - 2026-12-31

### Fixed

- *(loader)* eliminate lease deadlock, waker UAF, async scope/blob leaks, and harden tests

### Other

- *(loader)* use the platform library extension in prune fixtures
- *(loader)* simplify cross-platform ast-grep detection
- *(loader)* isolate blob lifecycle assertions from concurrent callback frames

## [0.5.0](https://github.com/Leawind/yacordis/compare/yacordis-loader-v0.4.1...yacordis-loader-v0.5.0) - 2026-12-29

### Added

- *(loader)* [**breaking**] expose the event dispatcher to guest listeners
- *(core)* [**breaking**] share service labels and align execution visibility with Cordis
- *(core)* unify fiber transitions and reserve declared service names

### Fixed

- *(ipc,node)* [**breaking**] retain caller contexts for the lifetime of guest registrations
- *(loader,ipc,node)* isolate unload waits and reclaim execution resources

### Other

- *(loader)* align fixture Cargo.lock with yacordis-component-api 0.3.1
- [**breaking**] require fiber-owned service declarations across all runtimes

## [0.4.1](https://github.com/Leawind/yacordis/compare/yacordis-loader-v0.4.0...yacordis-loader-v0.4.1) - 2026-12-28

### Other

- add crate READMEs and streamline @yacordis/sdk README

## [0.4.0](https://github.com/Leawind/yacordis/compare/yacordis-loader-v0.3.0...yacordis-loader-v0.4.0) - 2026-12-27

### Added

- *(abi,loader)* [**breaking**] add C ABI v9 async poll/waker bridge and hardened I1-I3 verification
- *(ipc,node)* add out-of-process IPC host, Node.js loader, and @yacordis/sdk
- *(component-api,loader)* [**breaking**] route buffers through host allocator and propagate errors (ABI v7)
- *(component-api,loader)* [**breaking**] align cdylib ABI parity

### Fixed

- *(loader)* align async-component fixture Cargo.lock with workspace versions
- *(ci)* gate windows-only UnloadError import and serialize residue tests
- *(ci)* silence non-windows dead_code in verify.rs and deflake parallel tests
- *(loader)* sweep dead lifecycle handles and align registry semver/caching

### Other

- add internal invariant tests, share loader fixture builds, and tier slow tests
- *(loader,ipc)* [**breaking**] use borrowed ABI v8 slices and buffered IPC framing
- *(core)* [**breaking**] wait-free runtime engine, typed services/events/config, and pluggable work executor
- *(bench)* add criterion benchmark suite for core, loader, and ipc
- check all features, add miri job, and broaden contract lint rules
