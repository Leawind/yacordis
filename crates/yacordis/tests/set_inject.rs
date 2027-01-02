//! Dynamic dependency declarations and the staged/committed service views
//! (upstream `fiber.setInject()` and #466/#467 semantics).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

type Log = Arc<Mutex<Vec<String>>>;

fn push(log: &Log, message: impl Into<String>) {
    log.lock().unwrap().push(message.into());
}

fn value_provider(name: &'static str, value: Value) -> Arc<dyn Component> {
    Arc::new(provider(
        &[name],
        move |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.set(name, Arc::new(value.clone()))?;
            Ok(())
        },
    ))
}

fn value_of(ctx: &Context, name: &str) -> Option<Value> {
    ctx.get::<Value>(name).map(|value| value.as_ref().clone())
}

#[test]
fn removing_a_missing_requirement_activates_a_pending_fiber() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .inject(Inject::required(&["missing"]), {
            let runs = runs.clone();
            move |_: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 0);

    fiber
        .set_inject(Inject::none())
        .expect("remove requirement");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // A no-op declaration change must keep the execution.
    fiber.set_inject(Inject::none()).expect("no-op");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn switching_missing_requirements_keeps_the_fiber_pending() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .inject(Inject::required(&["missing-a"]), {
            let runs = runs.clone();
            move |_: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Pending);

    fiber
        .set_inject(Inject::required(&["missing-b"]))
        .expect("switch missing");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 0);

    // The removed name no longer gates or activates this fiber.
    ctx.provide(&["missing-a"], |c| {
        c.set("missing-a", Arc::new(json!(1)))?;
        Ok(())
    })
    .expect("provide old requirement");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 0);

    ctx.provide(&["missing-b"], |c| {
        c.set("missing-b", Arc::new(json!(2)))?;
        Ok(())
    })
    .expect("provide new requirement");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn reordering_declarations_keeps_the_execution() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let b = ctx
        .component_dyn(value_provider("b", json!(2)), json!(null))
        .expect("b");
    let runs = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .inject(Inject::required(&["a", "b"]), {
            let runs = runs.clone();
            move |ctx: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                assert_eq!(value_of(ctx, "a"), Some(json!(1)));
                assert_eq!(value_of(ctx, "b"), Some(json!(2)));
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    fiber
        .set_inject(Inject::required(&["b", "a"]))
        .expect("reorder");
    fiber
        .set_inject(Inject::required(&["b", "a", "b"]).opt("a"))
        .expect("duplicate declarations");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // Same binding set, only order changed: neither provider's withdrawal
    // changes that fact until the binding actually disappears from the group.
    a.dispose();
    assert_eq!(fiber.state(), FiberState::Pending);
    b.dispose();
}

#[test]
fn removing_a_binding_keeps_the_execution_and_releases_the_service() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let b = ctx
        .component_dyn(value_provider("b", json!(2)), json!(null))
        .expect("b");
    let runs = Arc::new(AtomicUsize::new(0));
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let fiber = ctx
        .inject(Inject::required(&["a", "b"]), {
            let runs = runs.clone();
            let slot = slot.clone();
            move |ctx: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                *slot.lock().unwrap() = Some(ctx.clone());
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let fiber_ctx = slot.lock().unwrap().clone().expect("fiber context");

    fiber
        .set_inject(Inject::required(&["b"]))
        .expect("remove a");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&fiber_ctx, "b"), Some(json!(2)));
    // Explicit get of an undeclared service still uses the global query.
    assert_eq!(value_of(&fiber_ctx, "a"), Some(json!(1)));

    a.dispose();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&fiber_ctx, "a"), None);

    b.dispose();
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn adding_an_available_requirement_unloads_then_reloads() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let b = ctx
        .component_dyn(value_provider("b", json!(2)), json!(null))
        .expect("b");
    let log: Log = Arc::default();
    let fiber = ctx
        .inject(Inject::required(&["a"]), {
            let log = log.clone();
            move |ctx: &Context| {
                push(
                    &log,
                    format!(
                        "setup:a={:?},b={:?}",
                        value_of(ctx, "a"),
                        value_of(ctx, "b")
                    ),
                );
                let effect_ctx = ctx.clone();
                let log = log.clone();
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(&log, format!("cleanup:a={:?}", value_of(&ctx, "a")));
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *log.lock().unwrap(),
        ["setup:a=Some(Number(1)),b=Some(Number(2))"]
    );

    fiber
        .set_inject(Inject::required(&["a", "b"]))
        .expect("add b");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *log.lock().unwrap(),
        [
            "setup:a=Some(Number(1)),b=Some(Number(2))",
            "cleanup:a=Some(Number(1))",
            "setup:a=Some(Number(1)),b=Some(Number(2))",
        ]
    );
    let _ = (a, b);
}

#[test]
fn adding_a_missing_requirement_unloads_and_reads_the_old_binding() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let log: Log = Arc::default();
    let fiber = ctx
        .inject(Inject::required(&["a"]), {
            let log = log.clone();
            move |ctx: &Context| {
                push(&log, format!("setup:a={:?}", value_of(ctx, "a")));
                let effect_ctx = ctx.clone();
                let log = log.clone();
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(&log, format!("cleanup:a={:?}", value_of(&ctx, "a")));
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);

    fiber
        .set_inject(Inject::required(&["a", "b"]))
        .expect("add missing b");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(
        *log.lock().unwrap(),
        ["setup:a=Some(Number(1))", "cleanup:a=Some(Number(1))"]
    );

    let b = ctx
        .component_dyn(value_provider("b", json!(2)), json!(null))
        .expect("b");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(log.lock().unwrap().len(), 3);
    assert_eq!(log.lock().unwrap()[2], "setup:a=Some(Number(1))");
    let _ = (a, b);
}

#[test]
fn adding_a_requirement_provided_by_a_child_stays_pending() {
    let ctx = Context::new();
    let loads = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .inject(Inject::none(), {
            let loads = loads.clone();
            move |ctx: &Context| {
                if loads.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.provide(&["b"], |child| {
                        child.set("b", Arc::new(json!(2)))?;
                        Ok(())
                    })?;
                }
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&ctx, "b"), Some(json!(2)));

    // `b` was available only from the fiber's own child; the old execution
    // must unload (which disposes the child) before re-checking `b`.
    fiber
        .set_inject(Inject::required(&["b"]))
        .expect("require child service");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&ctx, "b"), None);

    ctx.provide(&["b"], |c| {
        c.set("b", Arc::new(json!(3)))?;
        Ok(())
    })
    .expect("provide external b");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 2);
    assert_eq!(value_of(&ctx, "b"), Some(json!(3)));
}

#[test]
fn optional_dependencies_never_block_or_reload() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let opt = ctx
        .component_dyn(value_provider("opt", json!(9)), json!(null))
        .expect("opt");
    let runs = Arc::new(AtomicUsize::new(0));
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let fiber = ctx
        .inject(Inject::required(&["a"]).opt("opt"), {
            let runs = runs.clone();
            let slot = slot.clone();
            move |ctx: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                *slot.lock().unwrap() = Some(ctx.clone());
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let fiber_ctx = slot.lock().unwrap().clone().expect("fiber context");
    assert_eq!(value_of(&fiber_ctx, "opt"), Some(json!(9)));

    // An optional service disappearing does not deactivate or reload.
    opt.dispose();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&fiber_ctx, "opt"), None);

    let opt2 = ctx
        .component_dyn(value_provider("opt", json!(10)), json!(null))
        .expect("opt2");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(value_of(&fiber_ctx, "opt"), Some(json!(10)));

    // Adding an available optional declaration is also non-reloading.
    fiber
        .set_inject(Inject::required(&["a"]).opt("opt").opt("extra"))
        .expect("add optional");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let _ = (a, opt2);
}

#[test]
fn required_withdrawal_retains_the_old_binding_for_cleanup() {
    let ctx = Context::new();
    let provider = ctx
        .component_dyn(value_provider("a", json!(1)), json!(null))
        .expect("a");
    let log: Log = Arc::default();
    let consumer = ctx
        .inject(Inject::required(&["a"]), {
            let log = log.clone();
            move |ctx: &Context| {
                let effect_ctx = ctx.clone();
                let log = log.clone();
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(&log, format!("cleanup:a={:?}", value_of(&ctx, "a")));
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(consumer.state(), FiberState::Active);

    provider.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
    // The store entry is gone for undeclared/global lookups, but the old
    // declared dependency is still visible to the unloading execution.
    assert_eq!(value_of(&ctx, "a"), None);
    assert_eq!(
        *log.lock().unwrap(),
        ["cleanup:a=Some(Number(1))"],
        "cleanup must read the committed old binding"
    );
}

#[test]
fn provider_restart_keeps_the_old_service_through_consumer_cleanup() {
    let ctx = Context::new();
    let log: Log = Arc::default();
    let provider = ctx
        .component(
            {
                let log = log.clone();
                provider(
                    &["a"],
                    move |ctx: &Context, config: &Value| -> ComponentResult {
                        let value = config["v"].as_i64().unwrap_or(0);
                        ctx.set("a", Arc::new(json!(value)))?;
                        let log = log.clone();
                        ctx.effect("provider-close", move |_| {
                            let log = log.clone();
                            Ok(Some(Box::new(move || {
                                push(&log, "provider:close");
                            }) as Disposer))
                        })?;
                        Ok(())
                    },
                )
            },
            json!({ "v": 1 }),
        )
        .expect("provider");
    let consumer = ctx
        .inject(Inject::required(&["a"]), {
            let log = log.clone();
            move |ctx: &Context| {
                let effect_ctx = ctx.clone();
                let log = log.clone();
                push(&log, format!("setup:a={:?}", value_of(ctx, "a")));
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(&log, format!("cleanup:a={:?}", value_of(&ctx, "a")));
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("consumer");
    assert_eq!(consumer.state(), FiberState::Active);
    assert_eq!(*log.lock().unwrap(), ["setup:a=Some(Number(1))"]);

    provider
        .update(json!({ "v": 2 }))
        .expect("keep-alive restart");
    assert_eq!(provider.state(), FiberState::Active);
    assert_eq!(consumer.state(), FiberState::Active);
    assert_eq!(
        *log.lock().unwrap(),
        [
            "setup:a=Some(Number(1))",
            "cleanup:a=Some(Number(1))",
            "provider:close",
            "setup:a=Some(Number(2))",
        ]
    );
}

#[test]
fn set_inject_preserves_config_validation_cache_and_failure_reason() {
    struct CountingSchema {
        schema_calls: Arc<AtomicUsize>,
        body_calls: Arc<AtomicUsize>,
    }

    impl Component for CountingSchema {
        fn schema(&self) -> Option<Schema> {
            self.schema_calls.fetch_add(1, Ordering::SeqCst);
            Some(Schema::object().req("count", Schema::integer()).build())
        }

        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            self.body_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let ctx = Context::new();
    let schema_calls = Arc::new(AtomicUsize::new(0));
    let body_calls = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .component(
            CountingSchema {
                schema_calls: schema_calls.clone(),
                body_calls: body_calls.clone(),
            },
            json!({ "count": "bad" }),
        )
        .expect("install with invalid config");
    assert_eq!(fiber.state(), FiberState::Failed);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert!(fiber.error().unwrap().contains("config rejected"));
    assert!(
        fiber
            .snapshot()
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("config rejected"))
    );

    fiber
        .set_inject(Inject::required(&["missing"]))
        .expect("set inject on failed fiber");
    assert_eq!(fiber.state(), FiberState::Failed);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert!(
        fiber
            .snapshot()
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("config rejected"))
    );

    fiber
        .update(json!({ "count": 2 }))
        .expect("valid update clears the cached rejection");
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(fiber.snapshot().missing, ["missing"]);

    fiber
        .set_inject(Inject::none())
        .expect("remove the missing requirement");
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fiber.state(), FiberState::Active);
}

#[test]
fn failed_fiber_stays_failed_and_disposed_fiber_rejects_set_inject() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let failed = ctx
        .component(
            {
                let runs = runs.clone();
                move |_: &Context, _: &Value| -> ComponentResult {
                    if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(ComponentError::new("boom"))
                    } else {
                        Ok(())
                    }
                }
            },
            json!(null),
        )
        .expect("install failing");
    assert_eq!(failed.state(), FiberState::Failed);
    assert!(failed.error().is_some());

    failed
        .set_inject(Inject::required(&["missing"]))
        .expect("set inject on failed fiber");
    assert_eq!(failed.state(), FiberState::Failed);
    assert!(failed.error().is_some());
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // The new declaration is kept for the next recovery attempt, which still
    // waits for the new requirement.
    failed.update(json!(null)).expect("clear failure");
    assert_eq!(failed.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    ctx.provide(&["missing"], |c| {
        c.set("missing", Arc::new(json!(true)))?;
        Ok(())
    })
    .expect("provide missing");
    assert_eq!(failed.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    let live = ctx
        .component(|_: &Context, _: &Value| Ok(()), json!(null))
        .expect("install live");
    assert!(live.dispose());
    assert!(matches!(
        live.set_inject(Inject::none()),
        Err(CordisError::InactiveContext { .. })
    ));
    assert_eq!(live.state(), FiberState::Disposed);
}

#[test]
fn set_inject_during_load_keeps_only_compatible_executions() {
    let ctx = Context::new();
    let b = ctx
        .component_dyn(value_provider("b", json!(2)), json!(null))
        .expect("b");
    let loads = Arc::new(AtomicUsize::new(0));
    let log: Log = Arc::default();
    let fiber = ctx
        .inject(Inject::none(), {
            let loads = loads.clone();
            let log = log.clone();
            move |ctx: &Context| {
                let run = loads.fetch_add(1, Ordering::SeqCst);
                if run == 0 {
                    ctx.fiber()
                        .set_inject(Inject::required(&["b"]))
                        .map_err(|error| ComponentError::new(error.to_string()))?;
                } else {
                    push(&log, format!("load:2:b={:?}", value_of(ctx, "b")));
                }
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 2);
    assert_eq!(*log.lock().unwrap(), ["load:2:b=Some(Number(2))"]);

    // Added then removed before the load finishes: the execution is kept.
    let ctx2 = Context::new();
    let loads2 = Arc::new(AtomicUsize::new(0));
    let fiber2 = ctx2
        .inject(Inject::none(), {
            let loads2 = loads2.clone();
            move |ctx: &Context| {
                if loads2.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.fiber()
                        .set_inject(Inject::required(&["b"]))
                        .map_err(|error| ComponentError::new(error.to_string()))?;
                    ctx.fiber()
                        .set_inject(Inject::none())
                        .map_err(|error| ComponentError::new(error.to_string()))?;
                }
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber2.state(), FiberState::Active);
    assert_eq!(loads2.load(Ordering::SeqCst), 1);
    let _ = (b, fiber);
}

#[test]
fn set_inject_during_unload_applies_to_the_next_load() {
    let ctx = Context::new();
    let loads = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .component(
            {
                let loads = loads.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    loads.fetch_add(1, Ordering::SeqCst);
                    let handle = ctx.fiber();
                    ctx.effect("change-deps", move |_| {
                        Ok(Some(Box::new(move || {
                            let _ = handle.set_inject(Inject::required(&["b"]));
                        }) as Disposer))
                    })?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 1);

    fiber.restart().expect("restart");
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(loads.load(Ordering::SeqCst), 1);

    ctx.provide(&["b"], |c| {
        c.set("b", Arc::new(json!(2)))?;
        Ok(())
    })
    .expect("provide b");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 2);
}

#[test]
fn provider_cleanup_can_read_its_own_provision() {
    let ctx = Context::new();
    let log: Log = Arc::default();
    let handle = ctx
        .provide(&["self-svc"], {
            let log = log.clone();
            move |ctx| {
                ctx.set("self-svc", Arc::new(json!(7)))?;
                let effect_ctx = ctx.clone();
                let log = log.clone();
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(&log, format!("self={:?}", value_of(&ctx, "self-svc")));
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("install");
    assert!(handle.is_active());
    handle.dispose();
    assert_eq!(*log.lock().unwrap(), ["self=Some(Number(7))"]);
}

#[test]
fn restoring_one_of_two_requirements_does_not_lose_the_other() {
    let ctx = Context::new();
    let a = ctx
        .component_dyn(value_provider("a", json!(10)), json!(null))
        .expect("a");
    let b = ctx
        .component_dyn(value_provider("b", json!(20)), json!(null))
        .expect("b");
    let log: Log = Arc::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let fiber = ctx
        .inject(Inject::required(&["a", "b"]), {
            let log = log.clone();
            let runs = runs.clone();
            move |ctx: &Context| {
                runs.fetch_add(1, Ordering::SeqCst);
                push(
                    &log,
                    format!(
                        "setup:a={:?},b={:?}",
                        value_of(ctx, "a"),
                        value_of(ctx, "b")
                    ),
                );
                let effect_ctx = ctx.clone();
                let log = log.clone();
                ctx.effect("cleanup", move |_| {
                    let log = log.clone();
                    let ctx = effect_ctx.clone();
                    Ok(Some(Box::new(move || {
                        push(
                            &log,
                            format!(
                                "cleanup:a={:?},b={:?}",
                                value_of(&ctx, "a"),
                                value_of(&ctx, "b")
                            ),
                        );
                    }) as Disposer))
                })?;
                Ok(())
            }
        })
        .expect("install");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    a.dispose();
    assert_eq!(fiber.state(), FiberState::Pending);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        *log.lock().unwrap(),
        [
            "setup:a=Some(Number(10)),b=Some(Number(20))",
            "cleanup:a=Some(Number(10)),b=Some(Number(20))",
        ]
    );

    // Only `a` comes back; the still-present `b` must remain staged and
    // satisfy the reload together with the restored `a`.
    let a2 = ctx
        .component_dyn(value_provider("a", json!(30)), json!(null))
        .expect("a2");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        log.lock().unwrap().last().map(String::as_str),
        Some("setup:a=Some(Number(30)),b=Some(Number(20))")
    );
    let _ = (b, a2);
}

#[test]
fn child_sees_parent_committed_deps_and_loading_provisions() {
    let ctx = Context::new();
    ctx.provide(&["svc"], |c| {
        c.set("svc", Arc::new(json!(5)))?;
        Ok(())
    })
    .expect("root svc");
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let parent_slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let parent = ctx
        .inject_provide(Inject::required(&["svc"]), &["late"], {
            let seen = seen.clone();
            let parent_slot = parent_slot.clone();
            move |ctx: &Context| {
                *parent_slot.lock().unwrap() = Some(ctx.clone());
                // Required by the parent, committed before its body ran:
                // inherited by a child during the parent body.
                ctx.component(
                    {
                        let seen = seen.clone();
                        move |child: &Context, _: &Value| -> ComponentResult {
                            seen.lock()
                                .unwrap()
                                .push(format!("committed:{:?}", value_of(child, "svc")));
                            Ok(())
                        }
                    },
                    json!(null),
                )?;
                // Children can also read a value the parent has just set
                // before the parent finishes loading.
                ctx.set("late", Arc::new(json!(7)))?;
                ctx.component(
                    {
                        let seen = seen.clone();
                        move |child: &Context, _: &Value| -> ComponentResult {
                            seen.lock()
                                .unwrap()
                                .push(format!("loading:{:?}", value_of(child, "late")));
                            Ok(())
                        }
                    },
                    json!(null),
                )?;
                Ok(())
            }
        })
        .expect("parent");
    assert_eq!(parent.state(), FiberState::Active);
    let parent_ctx = parent_slot.lock().unwrap().clone().expect("parent ctx");
    parent_ctx
        .component(
            {
                let seen = seen.clone();
                move |child: &Context, _: &Value| -> ComponentResult {
                    seen.lock()
                        .unwrap()
                        .push(format!("ready:{:?}", value_of(child, "late")));
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("ready child");
    assert_eq!(
        *seen.lock().unwrap(),
        [
            "committed:Some(Number(5))",
            "loading:Some(Number(7))",
            "ready:Some(Number(7))",
        ]
    );
}

#[test]
fn loading_service_is_visible_to_descendants_but_does_not_admit_injectors() {
    let label = IsolateLabel::new();
    let group = Context::new().isolate_with("svc", label);
    let (tx, rx) = std::sync::mpsc::channel();
    let provider = group
        .provide(&["svc"], move |owner| {
            owner.set("svc", Arc::new(7u32))?;
            assert_eq!(owner.fiber().state(), FiberState::Loading);
            let read = |ctx: &Context| ctx.get::<u32>("svc").map(|v| *v);
            assert_eq!(read(owner), Some(7));
            assert_eq!(read(&owner.isolate_with("svc", label)), Some(7));
            assert_eq!(read(&owner.isolate("svc")), None);
            let parent = owner.inject(Inject::none(), move |child| {
                assert_eq!(read(child), Some(7));
                let same =
                    child
                        .isolate_with("svc", label)
                        .inject(Inject::none(), move |grandchild| {
                            assert_eq!(read(grandchild), Some(7));
                            Ok(())
                        })?;
                let other = child
                    .isolate("svc")
                    .inject(Inject::none(), move |grandchild| {
                        assert_eq!(read(grandchild), None);
                        Ok(())
                    })?;
                assert!(same.is_active() && other.is_active());
                Ok(())
            })?;
            assert!(parent.is_active(), "{:?}", parent.error());
            let peer = owner.root().isolate_with("svc", label);
            assert_eq!(read(&peer), None);
            let sibling = peer.inject(Inject::none(), move |ctx| {
                assert_eq!(read(ctx), None);
                Ok(())
            })?;
            assert!(sibling.is_active(), "{:?}", sibling.error());

            let required = owner.inject(Inject::required(&["svc"]), move |ctx| {
                assert_eq!(read(ctx), Some(7));
                Ok(())
            })?;
            assert_eq!(required.state(), FiberState::Pending);
            tx.send(required).unwrap();
            Ok(())
        })
        .unwrap();
    assert!(provider.is_active(), "{:?}", provider.error());
    assert!(rx.try_recv().unwrap().is_active());
    assert_eq!(*group.get::<u32>("svc").unwrap(), 7);
}

#[test]
fn rejoining_the_same_label_cuts_off_inherited_bindings_during_cleanup() {
    let label = IsolateLabel::new();
    let group = Context::new().isolate_with("svc", label);
    let provider = group
        .component_dyn(value_provider("svc", json!(9)), Value::Null)
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let consumer = group
        .inject(Inject::required(&["svc"]), move |c| {
            let tx = tx.clone();
            let child = c.inject(Inject::none(), move |child| {
                let inherited = child.isolate("unrelated");
                let rejoined = child.isolate_with("svc", label);
                // Both can read the ready provider directly from the store.
                assert_eq!(value_of(&inherited, "svc"), Some(json!(9)));
                assert_eq!(value_of(&rejoined, "svc"), Some(json!(9)));
                let tx = tx.clone();
                child.effect("observe inherited bindings", move |_| {
                    Ok(Some(Box::new(move || {
                        tx.send((value_of(&inherited, "svc"), value_of(&rejoined, "svc")))
                            .unwrap();
                    }) as Disposer))
                })?;
                Ok(())
            })?;
            assert!(child.is_active(), "{:?}", child.error());
            Ok(())
        })
        .unwrap();
    assert!(consumer.is_active(), "{:?}", consumer.error());
    assert!(provider.dispose());
    assert_eq!(consumer.state(), FiberState::Pending);
    assert_eq!(rx.try_recv().unwrap(), (Some(json!(9)), None));
}

#[test]
fn expired_owner_context_cannot_read_the_next_providers_value() {
    let group = Context::new().isolate("svc");
    let (tx, rx) = std::sync::mpsc::channel();
    let first = group
        .provide(&["svc"], move |owner| {
            owner.set("svc", Arc::new(json!(1)))?;
            tx.send(owner.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let expired = rx.try_recv().unwrap();
    let next = group
        .component_dyn(value_provider("svc", json!(2)), Value::Null)
        .unwrap();
    assert_eq!(next.state(), FiberState::Pending);
    assert!(first.dispose());
    assert!(!expired.fiber_alive());
    assert_eq!(value_of(&group, "svc"), Some(json!(2)));
    assert_eq!(value_of(&expired, "svc"), None);
    assert!(!expired.has("svc"));

    // Repeat with a committed view in the runtime.
    let consumer = group
        .inject(Inject::required(&["svc"]), |_| Ok(()))
        .unwrap();
    assert!(consumer.is_active());
    assert_eq!(value_of(&expired, "svc"), None);
    assert!(!expired.has("svc"));
}

#[test]
fn set_inject_resolves_within_the_fibers_isolation_group() {
    let ctx = Context::new();
    ctx.provide(&["svc"], |c| {
        c.set("svc", Arc::new(json!("shared")))?;
        Ok(())
    })
    .expect("shared provider");
    let iso = ctx.isolate("svc");
    let loads: Log = Arc::default();
    let consumer = iso
        .inject(Inject::none(), {
            let loads = loads.clone();
            move |ctx: &Context| {
                push(&loads, format!("setup:{:?}", value_of(ctx, "svc")));
                Ok(())
            }
        })
        .expect("consumer");
    assert_eq!(consumer.state(), FiberState::Active);

    consumer
        .set_inject(Inject::required(&["svc"]))
        .expect("require svc");
    // The shared service lives outside this fiber's isolation group.
    assert_eq!(consumer.state(), FiberState::Pending);

    let local = iso
        .component_dyn(value_provider("svc", json!("local")), json!(null))
        .expect("local provider");
    assert_eq!(consumer.state(), FiberState::Active);
    assert_eq!(
        loads.lock().unwrap().last().map(String::as_str),
        Some("setup:Some(String(\"local\"))")
    );
    let _ = local;
}

#[test]
fn same_provider_restart_reloads_a_pending_post_load_recheck() {
    let ctx = Context::new();
    let provides = Arc::new(AtomicUsize::new(0));
    let provider = ctx
        .provide(&["a"], {
            let provides = provides.clone();
            move |ctx| {
                let n = provides.fetch_add(1, Ordering::SeqCst) + 1;
                ctx.set("a", Arc::new(json!(n)))?;
                Ok(())
            }
        })
        .expect("provider");
    let loads = Arc::new(AtomicUsize::new(0));
    let restarted = Arc::new(AtomicUsize::new(0));
    let log: Log = Arc::default();
    let consumer = ctx
        .inject(Inject::required(&["a"]), {
            let provider = provider.clone();
            let loads = loads.clone();
            let restarted = restarted.clone();
            let log = log.clone();
            move |ctx: &Context| {
                loads.fetch_add(1, Ordering::SeqCst);
                push(&log, format!("load:{:?}", value_of(ctx, "a")));
                // The provider reloads under the same fiber id while the
                // consumer body is still running: the post-load recheck must
                // still schedule a fresh load for the new implementation.
                if restarted.fetch_add(1, Ordering::SeqCst) == 0 {
                    provider
                        .restart()
                        .map_err(|error| ComponentError::new(error.to_string()))?;
                }
                Ok(())
            }
        })
        .expect("consumer");
    assert_eq!(consumer.state(), FiberState::Active);
    assert_eq!(loads.load(Ordering::SeqCst), 2);
    assert_eq!(
        *log.lock().unwrap(),
        ["load:Some(Number(1))", "load:Some(Number(2))"]
    );
}

#[test]
fn dependency_views_do_not_keep_service_values_alive() {
    let value = Arc::new(json!({ "tracked": true }));
    let weak = Arc::downgrade(&value);
    let ctx = Context::new();
    let provider_value = value.clone();
    let provider = ctx
        .component_dyn(
            Arc::new(provider(
                &["tracked"],
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    ctx.set("tracked", provider_value.clone())?;
                    Ok(())
                },
            )) as Arc<dyn Component>,
            json!(null),
        )
        .expect("provider");
    let consumer = ctx
        .inject(Inject::required(&["tracked"]), |_: &Context| Ok(()))
        .expect("consumer");
    assert!(provider.is_active() && consumer.is_active());
    drop(value);
    assert!(
        weak.upgrade().is_some(),
        "service is still held by the live fiber views"
    );
    ctx.dispose_all();
    assert!(
        weak.upgrade().is_none(),
        "staged/committed/provision views must not keep service values alive"
    );
}
