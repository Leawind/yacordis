# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2](https://github.com/Leawind/yacordis/compare/yacordis-node-v0.2.1...yacordis-node-v0.2.2) - 2027-01-02

### Added

- *(node)* recover committed plugins after a worker crash
- *(node)* expose worker memory limits and exit diagnostics

### Fixed

- *(sdk)* serialize blob reads, writes and finalization
- *(ipc)* let frame completion interrupt suspended nested calls
- *(ipc)* handle timeouts beyond the platform clock range
- *(ipc)* interrupt nested host calls and reclaim abandoned replies
- *(ipc)* retire only current guest bindings on disconnect

### Other

- streamline the project and integration guides

## [0.2.1](https://github.com/Leawind/yacordis/compare/yacordis-node-v0.2.0...yacordis-node-v0.2.1) - 2026-12-31

### Added

- *(core)* bind service reads and targeted calls to their owner
- *(core)* bind RPC calls to one service publication

### Fixed

- *(ipc,node)* fix async blob leaks, handshake/disconnect races, Windows read timeout, SDK bugs, and add tests
- *(rpc)* encode positional arguments against the selected publication
- *(rpc)* resolve service calls through the published endpoint

### Other

- *(sdk)* prepare @yacordis/sdk 0.5.0

## [0.2.0](https://github.com/Leawind/yacordis/compare/yacordis-node-v0.1.1...yacordis-node-v0.2.0) - 2026-12-29

### Added

- *(ipc,node)* share service groups by symbol within a worker

### Fixed

- *(ipc,node)* release background host_call gate before sending reply
- *(ipc,node)* [**breaking**] retain caller contexts for the lifetime of guest registrations
- *(loader,ipc,node)* isolate unload waits and reclaim execution resources

### Other

- [**breaking**] require fiber-owned service declarations across all runtimes
- compare service ownership across native, cdylib and Node components

## [0.1.1](https://github.com/Leawind/yacordis/compare/yacordis-node-v0.1.0...yacordis-node-v0.1.1) - 2026-12-28

### Added

- *(ipc,node)* add crash recovery, timeouts, env isolation, streaming blobs, and shared NodeWorker
- *(ipc,node)* negotiate max_frame_bytes in welcome and chunk large $blob transfers
- *(core,node)* unify cross-language RPC and add ComponentError conversions

### Fixed

- *(ipc,node)* honor snapshotted ctx_override in sync host calls and serialize blob tests

### Other

- *(ci,sdk)* add configurable platforms input to workflows and bump @yacordis/sdk to 0.3.0
- *(soak)* add RSS, idle-CPU, and multi-cycle stability soak tests
- add crate READMEs and streamline @yacordis/sdk README

## [0.1.0](https://github.com/Leawind/yacordis/releases/tag/yacordis-node-v0.1.0) - 2026-12-27

### Added

- *(sdk)* improve TypeScript inference, module augmentation, JSDoc, and clean public types
- *(ipc,node)* [**breaking**] add non-blocking async IPC execution and SDK serial/parallel/RPC APIs
- *(ipc,node)* add middleware/waterfall, set_inject, provide_schema, Service.init, caller tracking, and RPC sugar
- *(ipc,node)* add out-of-process IPC host, Node.js loader, and @yacordis/sdk

### Fixed

- *(core,node)* release component on dispose and isolate live_objects tests
- *(ci)* silence non-windows dead_code in verify.rs and deflake parallel tests

### Other

- *(sdk)* bump @yacordis/sdk to 0.2.0
- *(sdk)* add npm publish metadata and fix bin path in package.json
- *(node)* [**breaking**] migrate @yacordis/sdk to TypeScript inside yacordis-node and build via cargo xtask
