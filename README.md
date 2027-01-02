# YACordis

YACordis is a Rust implementation of [Cordis](https://github.com/cordiverse/cordis). Install, isolate, replace and unload components at runtime. When a required service disappears, its dependents undo their effects and wait for the service to return.

Run `cargo add yacordis` and follow the [Rust examples](https://docs.rs/yacordis/).

## Packages

- Build a Rust `cdylib` with [yacordis-component-api](crates/yacordis-component-api/README.md) and load it with [yacordis-loader](crates/yacordis-loader/README.md).
- Write JavaScript or TypeScript components with [@yacordis/sdk](crates/yacordis-node/sdk/README.md) and run them with [yacordis-node](crates/yacordis-node/README.md).
- Connect other runtimes with [yacordis-ipc](crates/yacordis-ipc/README.md).
- Add [logging](crates/yacordis-logger/README.md) or [timers](crates/yacordis-timer/README.md).

[Contributing](CONTRIBUTING.md) · [A Programming Paradigm for Spatiotemporal Composability](https://arxiv.org/abs/2608.25512) · [Paper repository](https://github.com/cordiverse/paper)
