# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0](https://github.com/Leawind/yacordis/compare/yacordis-ipc-v0.1.0...yacordis-ipc-v0.2.0) - 2026-12-28

### Added

- *(ipc,node)* add crash recovery, timeouts, env isolation, streaming blobs, and shared NodeWorker
- *(ipc,node)* negotiate max_frame_bytes in welcome and chunk large $blob transfers

### Fixed

- *(ipc,node)* honor snapshotted ctx_override in sync host calls and serialize blob tests

### Other

- add crate READMEs and streamline @yacordis/sdk README

## [0.1.0](https://github.com/Leawind/yacordis/releases/tag/yacordis-ipc-v0.1.0) - 2026-12-27

### Added

- *(ipc,node)* [**breaking**] add non-blocking async IPC execution and SDK serial/parallel/RPC APIs
- *(ipc,node)* add middleware/waterfall, set_inject, provide_schema, Service.init, caller tracking, and RPC sugar
- *(ipc,node)* add out-of-process IPC host, Node.js loader, and @yacordis/sdk

### Fixed

- *(ipc)* snapshot context when queuing background host calls

### Other

- add internal invariant tests, share loader fixture builds, and tier slow tests
- *(loader,ipc)* [**breaking**] use borrowed ABI v8 slices and buffered IPC framing
- *(core)* [**breaking**] wait-free runtime engine, typed services/events/config, and pluggable work executor
- *(bench)* add criterion benchmark suite for core, loader, and ipc
