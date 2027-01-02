# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.2](https://github.com/Leawind/yacordis/compare/yacordis-component-api-v0.4.1...yacordis-component-api-v0.4.2) - 2027-01-02

### Fixed

- *(component-api)* roll back async output when future teardown panics

### Other

- streamline the project and integration guides

## [0.4.1](https://github.com/Leawind/yacordis/compare/yacordis-component-api-v0.4.0...yacordis-component-api-v0.4.1) - 2026-12-31

### Fixed

- *(component-api)* prevent Disposable leak, make Disposable Send, harden FFI boundaries, and expand unit tests

## [0.4.0](https://github.com/Leawind/yacordis/compare/yacordis-component-api-v0.3.1...yacordis-component-api-v0.4.0) - 2026-12-29

### Added

- *(loader)* [**breaking**] expose the event dispatcher to guest listeners
- *(core)* unify fiber transitions and reserve declared service names

### Other

- [**breaking**] require fiber-owned service declarations across all runtimes

## [0.3.1](https://github.com/Leawind/yacordis/compare/yacordis-component-api-v0.3.0...yacordis-component-api-v0.3.1) - 2026-12-28

### Other

- add crate READMEs and streamline @yacordis/sdk README

## [0.3.0](https://github.com/Leawind/yacordis/compare/yacordis-component-api-v0.2.0...yacordis-component-api-v0.3.0) - 2026-12-27

### Added

- *(abi,loader)* [**breaking**] add C ABI v9 async poll/waker bridge and hardened I1-I3 verification
- *(component-api,loader)* [**breaking**] route buffers through host allocator and propagate errors (ABI v7)
- *(component-api,loader)* [**breaking**] align cdylib ABI parity

### Fixed

- *(component-api)* avoid aliasing mutable callback state across concurrent calls

### Other

- add internal invariant tests, share loader fixture builds, and tier slow tests
- *(loader,ipc)* [**breaking**] use borrowed ABI v8 slices and buffered IPC framing
