# yacordis-timer

Scope-released timer service (`set_timeout`, `set_interval`, `sleep`, `sleep_async`) for [`yacordis`](https://crates.io/crates/yacordis).

## Install

```bash
cargo add yacordis-timer
```

## Usage

```rust
use std::time::Duration;
use serde_json::json;
use yacordis::Context;
use yacordis_timer::{TimerComponent, TimerContextExt};

let ctx = Context::new();
ctx.component(TimerComponent, json!(null))?;

// Cancelled automatically when the owning fiber disposes.
ctx.set_timeout(Duration::from_millis(100), || println!("fired"))?;
```
