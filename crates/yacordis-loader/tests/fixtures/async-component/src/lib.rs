use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use serde_json::{Value, json};
use yacordis_component_api::{
    AsyncComponent, ComponentError, ComponentResult, Context, Disposable, register_async_component,
};

struct AsyncDemo;

struct PanicOnDrop<T>(Context, Option<T>);

impl<T: Unpin> Future for PanicOnDrop<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<T> {
        Poll::Ready(self.1.take().unwrap())
    }
}

impl<T> Drop for PanicOnDrop<T> {
    fn drop(&mut self) {
        self.0.emit("async-demo/rollback", &json!("drop"));
        panic!("guest future drop");
    }
}

fn record(ctx: Context, step: &'static str) -> Disposable {
    Disposable::new(move || ctx.emit("async-demo/rollback", &json!(step)))
}

impl AsyncComponent for AsyncDemo {
    fn name(&self) -> Option<&str> {
        Some("async-demo")
    }

    fn provides(&self) -> Vec<String> {
        vec!["async_ready".to_owned()]
    }

    fn apply(
        &self,
        ctx: Context,
        config: Value,
    ) -> Pin<Box<dyn Future<Output = ComponentResult> + Send>> {
        if let Some(mode) = config.get("drop_panic").and_then(Value::as_str) {
            ctx.set("async_ready", json!("staged")).unwrap();
            ctx.effect("registered", move |_| Ok(vec![record(ctx, "registered")]))
                .unwrap();
            if mode == "effect" {
                return Box::pin(async move {
                    ctx.effect_async("fragile", |inner| {
                        inner
                            .effect("nested", move |_| Ok(vec![record(inner, "nested")]))
                            .unwrap();
                        let cleanup = vec![record(inner, "first"), record(inner, "second")];
                        PanicOnDrop(inner, Some(Ok(cleanup)))
                    })
                    .await
                    .map_err(ComponentError::new)?;
                    Ok(())
                });
            }
            let result = if mode == "error" {
                Err(ComponentError::new("original apply error"))
            } else {
                Ok(())
            };
            return Box::pin(PanicOnDrop(ctx, Some(result)));
        }

        Box::pin(async move {
            // Optional rogue-thread test mode for verifying host I1 runtime detection.
            if let Some(signal_path) = config.get("rogue_signal_path").and_then(Value::as_str) {
                let signal_path = signal_path.to_owned();
                let ready_path = config
                    .get("rogue_ready_path")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                std::thread::spawn(move || {
                    if let Some(ready) = ready_path {
                        let _ = std::fs::write(ready, b"ready");
                    }
                    while !std::path::Path::new(&signal_path).exists() {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                });
                return Ok(());
            }

            let delay_ms = config.get("delay_ms").and_then(Value::as_u64).unwrap_or(5);
            if !ctx.sleep(delay_ms).await {
                return Err(ComponentError::new("sleep cancelled"));
            }

            // Exercise async effect with a disposer.
            let _eff = ctx
                .effect_async("async-demo:effect", move |inner_ctx| async move {
                    inner_ctx.emit("async-demo/effect-setup", &json!({ "ok": true }));
                    Ok(vec![Disposable::new(move || {
                        inner_ctx.emit("async-demo/effect-disposed", &json!({ "disposed": true }));
                    })])
                })
                .await
                .map_err(ComponentError::new)?;

            // Exercise async listener.
            ctx.on_async("async-demo/ping", move |c, args| async move {
                let _ = c.sleep(1).await;
                let msg = args.get("msg").and_then(Value::as_str).unwrap_or("empty");
                Some(json!({ "pong": msg }))
            })
            .map_err(ComponentError::new)?;

            // Exercise RPC call if requested in config.
            if let Some(rpc_target) = config.get("rpc_service").and_then(Value::as_str) {
                let reply = ctx
                    .call_rpc_async(rpc_target, "double", &json!(21))
                    .await
                    .map_err(ComponentError::new)?;
                ctx.emit("async-demo/rpc-reply", &reply);
            }

            // Exercise host serial_async + parallel_async.
            if config
                .get("fire_events")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                let serial_res = ctx
                    .serial_async("async-demo/host-hook", &json!({ "v": 1 }))
                    .await;
                ctx.emit(
                    "async-demo/serial-result",
                    &serial_res.unwrap_or(Value::Null),
                );
                ctx.parallel_async("async-demo/host-parallel", &json!({ "v": 2 }))
                    .await;
            }

            // Exercise background spawned future.
            if config
                .get("spawn_bg")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                let bg_ctx = ctx;
                ctx.spawn("async-demo:bg", async move {
                    let _ = bg_ctx.sleep(2).await;
                    bg_ctx.emit("async-demo/bg-done", &json!(true));
                })
                .map_err(ComponentError::new)?;
            }

            let status = config
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("active");
            ctx.set("async_ready", json!({ "status": status }))
                .map_err(ComponentError::new)?;
            Ok(())
        })
    }
}

register_async_component!(AsyncDemo);
