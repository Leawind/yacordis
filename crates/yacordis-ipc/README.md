# yacordis-ipc

Language-agnostic out-of-process component host and length-prefixed JSON + binary wire protocol for [`yacordis`](https://crates.io/crates/yacordis).

This crate powers [`yacordis-node`](https://crates.io/crates/yacordis-node) and serves as the extension layer for integrating other external language runtimes with the same lifecycle, effect scoping, blob interop, and unload-verification contract as native components.
