# yacordis-logger

Add leveled logging, custom sinks and per-fiber overrides with `cargo add yacordis yacordis-logger`.

```rust
use yacordis::{Context, CordisError, serde_json::Value};
use yacordis_logger::{LoggerComponent, LoggerContextExt};

fn main() -> Result<(), CordisError> {
    let ctx = Context::new();
    ctx.component(LoggerComponent, Value::Null)?;
    ctx.log_info("started");
    Ok(())
}
```
