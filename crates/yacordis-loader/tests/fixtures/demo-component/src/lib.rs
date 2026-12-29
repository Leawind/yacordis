//! A demo cordis component: declared dependency, provided service, event
//! listener, and a disposer that appends to a log file — everything the
//! integration test drives through the C ABI.

use std::io::Write;

use yacordis_component_api::prelude::*;

struct DemoComponent;

impl Component for DemoComponent {
    fn name(&self) -> Option<&str> {
        Some("demo-greeter")
    }

    fn inject(&self) -> Inject {
        Inject::required(&["database"])
    }

    fn provides(&self) -> Vec<String> {
        vec!["greeter".to_owned()]
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let greeting = config["greeting"].as_str().unwrap_or("hello").to_owned();
        let log_path = config["log"].as_str().unwrap_or("").to_owned();

        if config["fail"].as_bool().unwrap_or(false) {
            return Err(ComponentError::new("demo component asked to fail"));
        }

        // A JSON service, visible to the host and to other components.
        ctx.set("greeter", json!({ "greeting": greeting }))
            .map_err(ComponentError::new)?;
        if config["undeclared"].as_bool().unwrap_or(false) {
            ctx.set("undeclared", json!(true))
                .map_err(ComponentError::new)?;
        }

        // Optional service intercept layers: registered as effects of this
        // fiber, so update/restart/dispose reverts them.
        if let Some(intercept) = config["intercept"].as_object() {
            for (name, value) in intercept {
                ctx.intercept(name, value.clone())
                    .map_err(ComponentError::new)?;
            }
        }
        ctx.on("intercept/read", |ctx, _| ctx.get("cfg"))
            .map_err(ComponentError::new)?;

        match config["event_probe"].as_str() {
            Some("receiver") => register_event_probe(ctx).map_err(ComponentError::new)?,
            Some("sender") => {
                ctx.on("probe/send", |ctx, args| ctx.bail("probe/once", args))
                    .map_err(ComponentError::new)?;
            }
            _ => {}
        }

        // A listener that reads its config and a host-provided service.
        ctx.on("greet", move |ctx, args| {
            if !ctx.has("database") {
                return None;
            }
            let db = ctx.get("database")?;
            let who = args["who"].as_str().unwrap_or("?");
            let uri = db["uri"].as_str().unwrap_or("?");
            Some(json!({ "text": format!("{greeting}, {who} (db: {uri})") }))
        })
        .map_err(ComponentError::new)?;

        // An effect whose disposer writes to a file: hard proof that
        // component-side cleanup runs when the host reverts the fiber.
        let log_for_effect = log_path.clone();
        ctx.effect("demo/log", move |_| {
            append(&log_for_effect, "setup\n");
            Ok(vec![Disposable::new(move || {
                append(&log_for_effect, "disposed\n");
            })])
        })
        .map_err(ComponentError::new)?;

        // Optional blocking-work demo: polls the cancellation token, and
        // the completion callback appends to the log from the worker
        // thread (a framework-initiated call).
        let work_delay = config["work_delay_ms"].as_u64().unwrap_or(0);
        if work_delay > 0 {
            let log_for_work = log_path.clone();
            let log_for_started = log_for_work.clone();
            ctx.run_blocking(
                "demo/work",
                move |token| {
                    // Marks that component code is in flight on the worker
                    // thread: the unload tests poll for this line to know
                    // the work trampoline has been entered.
                    append(&log_for_started, "started\n");
                    let mut waited = 0u64;
                    while waited < work_delay {
                        if token.is_cancelled() {
                            return Ok(json!({ "waited": waited, "cancelled": true }));
                        }
                        std::thread::sleep(std::time::Duration::from_millis(10));
                        waited += 10;
                    }
                    Ok(json!({ "waited": waited, "cancelled": false }))
                },
                move |_, outcome| {
                    let tag = match outcome {
                        WorkOutcome::Done(_) => "work-done",
                        WorkOutcome::Cancelled => "work-cancelled",
                        WorkOutcome::Failed(_) => "work-failed",
                        WorkOutcome::Panicked(_) => "work-panicked",
                    };
                    append(&log_for_work, &format!("{tag}\n"));
                },
            )
            .map_err(ComponentError::new)?;
        }

        // Child component install: exercises the component-code install
        // path (a nested adapter on the same lease, tracked for unload).
        if config["child"].as_bool().unwrap_or(false) {
            ctx.provide(&["greeter/child"], |ctx| {
                ctx.set("greeter/child", json!({ "from": "child" }))
                    .map_err(ComponentError::new)
            })
            .map_err(ComponentError::new)?;
        }

        // Two child declarations close a loop through the ABI manifest.
        if config["child_cycle"].as_bool().unwrap_or(false) {
            struct ChildCycle(&'static str, &'static str);

            impl Component for ChildCycle {
                fn name(&self) -> Option<&str> {
                    Some("demo-greeter/child-cycle")
                }

                fn inject(&self) -> Inject {
                    Inject::required(&[self.0])
                }

                fn provides(&self) -> Vec<String> {
                    vec![self.1.to_owned()]
                }

                fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
                    Ok(())
                }
            }

            ctx.component(ChildCycle("child-a", "child-b"), &json!(null))
                .map_err(ComponentError::new)?;
            ctx.component(ChildCycle("child-b", "child-a"), &json!(null))
                .map_err(ComponentError::new)?;
        }

        Ok(())
    }
}

fn event_views(ctx: &Context) -> Option<Value> {
    let caller = ctx.caller()?;
    if !caller.has("database") {
        return None;
    }
    Some(json!({
        "owner": ctx.get("database")?["uri"],
        "caller": caller.get("database")?["uri"]
    }))
}

fn register_event_probe(ctx: &Context) -> Result<(), String> {
    ctx.on("probe/views", |ctx, _| event_views(ctx))?;
    ctx.once("probe/once", |ctx, _| {
        let previous = ctx.caller()?;
        // Register while the sender's library is also on the call stack.
        ctx.on("probe/later", move |ctx, _| {
            Some(json!({
                "current": event_views(ctx)?,
                "expired": !previous.has("database") && previous.get("database").is_none(),
            }))
        })
        .ok()?;
        ctx.on_async("probe/async", |ctx, args| async move {
            let caller = ctx.caller()?;
            if args["wait"] == true {
                ctx.once("probe/expired", move |_, _| {
                    Some(json!(
                        !caller.has("database") && caller.get("database").is_none()
                    ))
                })
                .ok()?;
                std::future::pending::<()>().await;
            }
            let _ = ctx.sleep(1).await;
            event_views(&ctx)
        })
        .ok()?;
        ctx.run_blocking(
            "probe/work",
            |_| Ok(Value::Null),
            |done, _| {
                done.emit(
                    "probe/done",
                    &json!({
                        "owner": done.get("database"),
                        "has_caller": done.caller().is_some()
                    }),
                );
            },
        )
        .ok()?;
        let nested = ctx.bail("probe/views", &Value::Null)?;
        Some(json!({ "nested": nested, "outer": event_views(ctx)? }))
    })?;
    Ok(())
}

fn append(path: &str, text: &str) {
    if path.is_empty() {
        return;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("demo component: open log file");
    file.write_all(text.as_bytes())
        .expect("demo component: write log");
}

register_component!(DemoComponent);
