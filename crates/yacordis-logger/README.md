# yacordis-logger

Leveled logging service with pluggable sinks and fiber-scoped overrides for [`yacordis`](https://crates.io/crates/yacordis).

## Install

```bash
cargo add yacordis-logger
```

## Usage

```rust
use serde_json::json;
use yacordis::Context;
use yacordis_logger::{LoggerComponent, LoggerContextExt};

let ctx = Context::new();
ctx.component(LoggerComponent, json!(null))?;
ctx.log_info("started");
```
