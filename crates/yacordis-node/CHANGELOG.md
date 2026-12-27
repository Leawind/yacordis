# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
