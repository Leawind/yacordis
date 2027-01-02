# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.2](https://github.com/Leawind/yacordis/compare/yacordis-logger-v0.4.1...yacordis-logger-v0.4.2) - 2027-01-02

### Fixed

- *(logger)* isolate failures in sink writes and destruction

### Other

- streamline the project and integration guides

## [0.4.1](https://github.com/Leawind/yacordis/compare/yacordis-logger-v0.4.0...yacordis-logger-v0.4.1) - 2026-12-31

### Fixed

- *(timer,logger,macros)* resolve deadlocks, leaks, macro edge cases, and expand tests

## [0.4.0](https://github.com/Leawind/yacordis/compare/yacordis-logger-v0.3.1...yacordis-logger-v0.4.0) - 2026-12-29

### Added

- *(core)* unify fiber transitions and reserve declared service names

### Other

- [**breaking**] require fiber-owned service declarations across all runtimes

## [0.3.1](https://github.com/Leawind/yacordis/compare/yacordis-logger-v0.3.0...yacordis-logger-v0.3.1) - 2026-12-28

### Other

- add crate READMEs and streamline @yacordis/sdk README

## [0.3.0](https://github.com/Leawind/yacordis/compare/yacordis-logger-v0.2.0...yacordis-logger-v0.3.0) - 2026-12-27

### Fixed

- *(logger)* drop removed sinks outside lock and stack scoped levels

### Other

- *(logger)* inherit workspace repository metadata
- *(core)* [**breaking**] wait-free runtime engine, typed services/events/config, and pluggable work executor
