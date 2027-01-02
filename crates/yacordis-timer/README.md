# yacordis-timer

Add fiber-scoped timers with `cargo add yacordis yacordis-timer`. Disposing a fiber cancels its timeouts, intervals and pending sleeps.

```rust
use std::time::Duration;
use yacordis::{Context, serde_json::Value};
use yacordis_timer::{TimerComponent, TimerContextExt};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = Context::new();
    ctx.component(TimerComponent, Value::Null)?;
    ctx.set_timeout(Duration::from_millis(10), || println!("fired"))?;
    ctx.sleep(Duration::from_millis(20))?;
    Ok(())
}
```
