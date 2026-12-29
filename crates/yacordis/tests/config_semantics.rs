//! Synchronous config validation/update semantics adapted from upstream
//! #474/#476/#479/#482: validation timing, cached resolved configs,
//! failure recovery, replacement revalidation and stale-update guards.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;

fn logging_schema() -> Schema {
    Schema::object()
        .req("uri", Schema::string().min(4))
        .opt_default("port", Schema::integer().at_least(1.0), json!(8080))
        .build()
}

struct Validated {
    name: &'static str,
    schema: Schema,
    inject: Inject,
    schema_calls: Arc<AtomicUsize>,
    body_calls: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<Value>>>,
    disposed: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
}

fn tracked(name: &'static str, schema: Schema) -> Validated {
    Validated {
        name,
        schema,
        inject: Inject::none(),
        schema_calls: Arc::new(AtomicUsize::new(0)),
        body_calls: Arc::new(AtomicUsize::new(0)),
        seen: Arc::new(Mutex::new(Vec::new())),
        disposed: Arc::new(AtomicUsize::new(0)),
        fail: Arc::new(AtomicBool::new(false)),
    }
}

impl Component for Validated {
    fn name(&self) -> Option<&str> {
        Some(self.name)
    }

    fn inject(&self) -> Inject {
        self.inject.clone()
    }

    fn schema(&self) -> Option<Schema> {
        self.schema_calls.fetch_add(1, Ordering::SeqCst);
        Some(self.schema.clone())
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self.body_calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push(config.clone());
        if self.fail.load(Ordering::SeqCst) {
            return Err(ComponentError::new("body failed"));
        }
        let disposed = self.disposed.clone();
        ctx.effect("validated-body", move |_| {
            Ok(Some(Box::new(move || {
                disposed.fetch_add(1, Ordering::SeqCst);
            }) as Disposer))
        })?;
        Ok(())
    }
}

fn record_statuses(ctx: &Context) -> Arc<Mutex<Vec<String>>> {
    let log: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = log.clone();
    ctx.on("internal/status", move |_, args| {
        let arr = args.as_array().expect("status args");
        let summary = &arr[0];
        sink.lock().unwrap().push(format!(
            "{}->{}",
            arr[1].as_str().unwrap_or("?"),
            summary["state"].as_str().unwrap_or("?")
        ));
        None
    })
    .expect("register status listener");
    log
}

#[test]
fn validation_runs_at_install_even_when_dependencies_are_missing() {
    let ctx = Context::new();
    let mut comp = tracked("strict", logging_schema());
    let schema_calls = comp.schema_calls.clone();
    let body_calls = comp.body_calls.clone();
    comp.inject = Inject::required(&["dep"]);

    let handle = ctx
        .component(comp, json!({ "uri": "" }))
        .expect("install returns a handle");
    assert_eq!(handle.state(), FiberState::Failed);
    assert!(
        handle.error().unwrap().contains("at least 4 characters"),
        "{:?}",
        handle.error()
    );
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);

    ctx.provide(&["dep"], |c| {
        c.set("dep", Arc::new(json!(true)))?;
        Ok(())
    })
    .expect("provide dep");
    assert_eq!(handle.state(), FiberState::Failed);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn pending_updates_validate_without_side_effects_and_cache_the_result() {
    let ctx = Context::new();
    let statuses = record_statuses(&ctx);
    let mut comp = tracked("pending", logging_schema());
    let schema_calls = comp.schema_calls.clone();
    let body_calls = comp.body_calls.clone();
    let seen = comp.seen.clone();
    comp.inject = Inject::required(&["dep"]);
    let handle = ctx
        .component(comp, json!({ "uri": "pg://one" }))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Pending);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert!(statuses.lock().unwrap().is_empty());

    assert!(handle.update(json!({ "uri": "" })).is_err());
    assert_eq!(handle.state(), FiberState::Pending);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://one" })));
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert!(statuses.lock().unwrap().is_empty());

    handle
        .update(json!({ "uri": "pg://two" }))
        .expect("valid update");
    assert_eq!(handle.state(), FiberState::Pending);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://two" })));
    assert_eq!(schema_calls.load(Ordering::SeqCst), 3);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    assert!(statuses.lock().unwrap().is_empty());

    ctx.provide(&["dep"], |c| {
        c.set("dep", Arc::new(json!(true)))?;
        Ok(())
    })
    .expect("provide dep");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 3);
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [json!({ "uri": "pg://two", "port": 8080 })]
    );

    handle.restart().expect("restart");
    assert_eq!(schema_calls.load(Ordering::SeqCst), 3);
    assert_eq!(body_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [
            json!({ "uri": "pg://two", "port": 8080 }),
            json!({ "uri": "pg://two", "port": 8080 })
        ]
    );
}

#[test]
fn rejected_update_keeps_active_config_state_and_effects() {
    let ctx = Context::new();
    let comp = tracked("active", logging_schema());
    let schema_calls = comp.schema_calls.clone();
    let body_calls = comp.body_calls.clone();
    let disposed = comp.disposed.clone();
    let handle = ctx
        .component(comp, json!({ "uri": "pg://host" }))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Active);
    let statuses = record_statuses(&ctx);

    let err = handle
        .update(json!({ "uri": "", "typo": true }))
        .expect_err("invalid update");
    assert!(err.to_string().contains("at least 4 characters"), "{err}");
    assert!(err.to_string().contains("typo"), "{err}");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://host" })));
    assert!(handle.error().is_none());
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);
    assert_eq!(disposed.load(Ordering::SeqCst), 0);
    assert!(statuses.lock().unwrap().is_empty());

    handle
        .update(json!({ "uri": "pg://next" }))
        .expect("valid update");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://next" })));
    assert_eq!(schema_calls.load(Ordering::SeqCst), 3);
    assert_eq!(body_calls.load(Ordering::SeqCst), 2);
    assert_eq!(disposed.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_fiber_recovers_with_valid_updates_and_keeps_validation_failure_across_restart() {
    let ctx = Context::new();
    let comp = tracked("recover", logging_schema());
    let schema_calls = comp.schema_calls.clone();
    let body_calls = comp.body_calls.clone();
    let seen = comp.seen.clone();
    let fail = comp.fail.clone();
    fail.store(true, Ordering::SeqCst);
    let handle = ctx
        .component(comp, json!({ "uri": "pg://host" }))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Failed);
    assert!(handle.error().unwrap().contains("body failed"));
    assert_eq!(schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);

    assert!(handle.update(json!({ "uri": "" })).is_err());
    assert_eq!(handle.state(), FiberState::Failed);
    assert!(handle.error().unwrap().contains("body failed"));
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://host" })));
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);

    assert!(handle.restart().is_err());
    assert_eq!(handle.state(), FiberState::Failed);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 2);

    fail.store(false, Ordering::SeqCst);
    handle.restart().expect("restart recovers body failure");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(schema_calls.load(Ordering::SeqCst), 2);
    assert_eq!(body_calls.load(Ordering::SeqCst), 3);
    assert!(handle.error().is_none());
    assert_eq!(
        seen.lock().unwrap().last(),
        Some(&json!({ "uri": "pg://host", "port": 8080 }))
    );

    // A validation failure is cached and cannot be retried by restart.
    let invalid = tracked("invalid", logging_schema());
    let invalid_calls = invalid.schema_calls.clone();
    let invalid_bodies = invalid.body_calls.clone();
    let rejected = ctx
        .component(invalid, json!({ "uri": "x" }))
        .expect("install invalid");
    assert_eq!(rejected.state(), FiberState::Failed);
    let reason = rejected.error().expect("validation error accessible");
    assert!(reason.contains("config rejected:"), "{reason}");
    assert!(rejected.restart().is_err());
    assert_eq!(rejected.state(), FiberState::Failed);
    assert_eq!(rejected.error().as_deref(), Some(reason.as_str()));
    assert_eq!(invalid_calls.load(Ordering::SeqCst), 1);
    assert_eq!(invalid_bodies.load(Ordering::SeqCst), 0);

    rejected
        .update(json!({ "uri": "pg://ok" }))
        .expect("valid update recovers validation failure");
    assert_eq!(rejected.state(), FiberState::Active);
    assert_eq!(invalid_calls.load(Ordering::SeqCst), 2);
    assert_eq!(invalid_bodies.load(Ordering::SeqCst), 1);
}

#[test]
fn replacement_revalidates_raw_config_without_old_schema_defaults() {
    let ctx = Context::new();
    let old_schema = Schema::object()
        .req("uri", Schema::string().min(4))
        .opt_default("port", Schema::integer(), json!(8080))
        .opt_default("legacy", Schema::bool_(), json!(true))
        .build();
    let old = tracked("old", old_schema);
    let old_calls = old.schema_calls.clone();
    let old_disposed = old.disposed.clone();
    let old: Arc<dyn Component> = Arc::new(old);
    let handle = ctx
        .component_dyn(old.clone(), json!({ "uri": "pg://host" }))
        .expect("install old");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://host" })));

    let new = tracked("new", logging_schema());
    let new_calls = new.schema_calls.clone();
    let new_seen = new.seen.clone();
    let new_disposed = new.disposed.clone();
    let new: Arc<dyn Component> = Arc::new(new);
    ctx.replace_component(old, new.clone()).expect("replace");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://host" })));
    assert_eq!(old_calls.load(Ordering::SeqCst), 1);
    assert_eq!(new_calls.load(Ordering::SeqCst), 1);
    assert_eq!(old_disposed.load(Ordering::SeqCst), 1);
    assert_eq!(
        new_seen.lock().unwrap().as_slice(),
        [json!({ "uri": "pg://host", "port": 8080 })]
    );

    let invalid_schema = Schema::object()
        .req("uri", Schema::string().min(4))
        .req("mode", Schema::enum_of([json!("ok")]))
        .opt_default("port", Schema::integer(), json!(7000))
        .build();
    let invalid = tracked("invalid", invalid_schema);
    let invalid_calls = invalid.schema_calls.clone();
    let invalid_bodies = invalid.body_calls.clone();
    let invalid_seen = invalid.seen.clone();
    let invalid: Arc<dyn Component> = Arc::new(invalid);
    let err = ctx
        .replace_component(new, invalid.clone())
        .expect_err("replacement schema rejects retained raw config");
    assert!(err.to_string().contains("mode"), "{err}");
    assert_eq!(handle.state(), FiberState::Failed);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://host" })));
    assert!(handle.error().unwrap().contains("config rejected:"));
    assert_eq!(invalid_calls.load(Ordering::SeqCst), 1);
    assert_eq!(invalid_bodies.load(Ordering::SeqCst), 0);
    assert_eq!(new_disposed.load(Ordering::SeqCst), 1);

    handle
        .update(json!({ "uri": "pg://recovered", "mode": "ok" }))
        .expect("replacement failure recovers through update");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(
        handle.config(),
        Some(json!({ "uri": "pg://recovered", "mode": "ok" }))
    );
    assert_eq!(invalid_calls.load(Ordering::SeqCst), 2);
    assert_eq!(invalid_bodies.load(Ordering::SeqCst), 1);
    assert_eq!(
        invalid_seen.lock().unwrap().as_slice(),
        [json!({ "uri": "pg://recovered", "mode": "ok", "port": 7000 })]
    );
}

#[test]
fn error_callback_disposal_during_config_rejection_is_not_overwritten() {
    let ctx = Context::new();
    let statuses = record_statuses(&ctx);
    let capture = Arc::new(Mutex::new(None::<FiberHandle>));
    let sink = capture.clone();
    ctx.on_component_error(move |_, fiber, _| {
        *sink.lock().unwrap() = Some(fiber.clone());
        fiber.dispose();
    })
    .expect("register disposing error listener");

    let strict = tracked("strict-dispose", logging_schema());
    let bodies = strict.body_calls.clone();
    let handle = ctx
        .component(strict, json!({ "uri": "" }))
        .expect("install invalid");
    assert_eq!(handle.state(), FiberState::Disposed);
    assert!(handle.error().is_none());
    assert_eq!(bodies.load(Ordering::SeqCst), 0);
    assert!(
        !statuses
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.ends_with("->failed")),
        "{:?}",
        statuses.lock().unwrap()
    );
    assert!(capture.lock().unwrap().is_some());
}

#[test]
fn error_callback_disposal_during_replacement_rejection_is_not_overwritten() {
    let ctx = Context::new();
    let old = tracked("old-active", Schema::any());
    let old_disposed = old.disposed.clone();
    let old: Arc<dyn Component> = Arc::new(old);
    let handle = ctx
        .component_dyn(old.clone(), json!({ "n": 1 }))
        .expect("install old");
    assert_eq!(handle.state(), FiberState::Active);

    let statuses = record_statuses(&ctx);
    ctx.on_component_error(move |_, fiber, _| {
        fiber.dispose();
    })
    .expect("register disposing error listener");

    let new = tracked("new-invalid", logging_schema());
    let new: Arc<dyn Component> = Arc::new(new);
    assert!(ctx.replace_component(old, new).is_err());
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(old_disposed.load(Ordering::SeqCst), 1);
    assert!(
        !statuses
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.ends_with("->failed")),
        "{:?}",
        statuses.lock().unwrap()
    );
}

#[test]
fn update_does_not_commit_after_reentrant_dispose() {
    let ctx = Context::new();
    let comp = tracked("dispose-update", Schema::any());
    let body_calls = comp.body_calls.clone();
    let disposed = comp.disposed.clone();
    let handle = ctx.component(comp, json!({ "n": 0 })).expect("install");
    let once = Arc::new(AtomicBool::new(false));
    let target = handle.clone();
    let observed = Arc::new(Mutex::new(None::<Value>));
    let observed_in_mw = observed.clone();
    let _mw = ctx
        .middleware("internal/update", move |_, config, next| {
            if !once.swap(true, Ordering::SeqCst) {
                target.dispose();
                *observed_in_mw.lock().unwrap() = target.config();
            }
            next.call(config)
        })
        .expect("install middleware");
    assert!(handle.update(json!({ "n": 1 })).is_err());
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(*observed.lock().unwrap(), Some(json!({ "n": 0 })));
    assert_eq!(body_calls.load(Ordering::SeqCst), 1);
    assert_eq!(disposed.load(Ordering::SeqCst), 1);
}

#[test]
fn reentrant_update_during_middleware_supersedes_outer_update() {
    let ctx = Context::new();
    let comp = tracked("reentrant-update", logging_schema());
    let seen = comp.seen.clone();
    let handle = ctx
        .component(comp, json!({ "uri": "pg://zero" }))
        .expect("install");
    let once = Arc::new(AtomicBool::new(false));
    let target = handle.clone();
    ctx.middleware("internal/update", move |_, config, next| {
        if !once.swap(true, Ordering::SeqCst) {
            target.update(json!({ "uri": "pg://two" }))?;
        }
        next.call(config)
    })
    .expect("register middleware");

    let err = handle
        .update(json!({ "uri": "pg://one" }))
        .expect_err("outer update must be superseded");
    assert!(err.to_string().contains("superseded"), "{err}");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://two" })));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [
            json!({ "uri": "pg://zero", "port": 8080 }),
            json!({ "uri": "pg://two", "port": 8080 })
        ]
    );
}

#[test]
fn reentrant_replace_during_middleware_supersedes_outer_update() {
    let ctx = Context::new();
    let old = tracked("old", Schema::any());
    let old_seen = old.seen.clone();
    let old: Arc<dyn Component> = Arc::new(old);
    let handle = ctx
        .component_dyn(old.clone(), json!({ "n": 0 }))
        .expect("install old");
    let new = tracked("new", Schema::any());
    let new_seen = new.seen.clone();
    let new: Arc<dyn Component> = Arc::new(new);
    let once = Arc::new(AtomicBool::new(false));
    let old_for_mw = old.clone();
    let new_for_mw = new.clone();
    ctx.middleware("internal/update", move |ctx, config, next| {
        if !once.swap(true, Ordering::SeqCst) {
            ctx.replace_component(old_for_mw.clone(), new_for_mw.clone())?;
        }
        next.call(config)
    })
    .expect("register middleware");

    let err = handle
        .update(json!({ "n": 1 }))
        .expect_err("outer update must be superseded");
    assert!(err.to_string().contains("superseded"), "{err}");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 0 })));
    assert_eq!(old_seen.lock().unwrap().as_slice(), [json!({ "n": 0 })]);
    assert_eq!(new_seen.lock().unwrap().as_slice(), [json!({ "n": 0 })]);
}

struct ReentrantSchema {
    schema: Schema,
    armed: Arc<AtomicBool>,
    handle: Arc<Mutex<Option<FiberHandle>>>,
    seen: Arc<Mutex<Vec<Value>>>,
}

impl Component for ReentrantSchema {
    fn schema(&self) -> Option<Schema> {
        if self.armed.swap(false, Ordering::SeqCst) {
            let handle = self.handle.lock().unwrap().take();
            if let Some(handle) = handle {
                handle
                    .update(json!({ "n": 2 }))
                    .expect("nested update during schema resolution");
            }
        }
        Some(self.schema.clone())
    }

    fn apply(&self, _ctx: &Context, config: &Value) -> ComponentResult {
        self.seen.lock().unwrap().push(config.clone());
        Ok(())
    }
}

#[test]
fn reentrant_update_during_schema_resolution_supersedes_outer_update() {
    let ctx = Context::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let armed = Arc::new(AtomicBool::new(false));
    let handle_slot = Arc::new(Mutex::new(None));
    let comp = ReentrantSchema {
        schema: Schema::object().req("n", Schema::integer()).build(),
        armed: armed.clone(),
        handle: handle_slot.clone(),
        seen: seen.clone(),
    };
    let handle = ctx.component(comp, json!({ "n": 0 })).expect("install");
    *handle_slot.lock().unwrap() = Some(handle.clone());
    armed.store(true, Ordering::SeqCst);

    let err = handle
        .update(json!({ "n": 1 }))
        .expect_err("outer update validation is stale");
    assert!(err.to_string().contains("superseded"), "{err}");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 2 })));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [json!({ "n": 0 }), json!({ "n": 2 })]
    );
}

#[test]
fn internal_update_transform_precedes_validation_and_survives_restart() {
    let ctx = Context::new();
    let comp = tracked("transform", logging_schema());
    let seen = comp.seen.clone();
    let handle = ctx
        .component(comp, json!({ "uri": "pg://zero" }))
        .expect("install");
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    ctx.middleware("internal/update", move |_, config: Value, next| {
        count.fetch_add(1, Ordering::SeqCst);
        if let Some(alias) = config.get("alias").and_then(Value::as_str) {
            return next.call(json!({ "uri": alias }));
        }
        next.call(config)
    })
    .expect("register middleware");

    handle
        .update(json!({ "alias": "pg://long" }))
        .expect("transformed update is valid");
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://long" })));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    handle.restart().expect("restart");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen.lock().unwrap().last(),
        Some(&json!({ "uri": "pg://long", "port": 8080 }))
    );

    assert!(handle.update(json!({ "uri": "x" })).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "uri": "pg://long" })));
}

#[test]
fn unloading_rejects_reentrant_update_and_restart() {
    let ctx = Context::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let handle_slot = Arc::new(Mutex::new(None::<FiberHandle>));
    let rejections = Arc::new(AtomicUsize::new(0));
    let handle = {
        let seen = seen.clone();
        let handle_slot = handle_slot.clone();
        let rejections = rejections.clone();
        ctx.component(
            move |ctx: &Context, config: &Value| -> ComponentResult {
                seen.lock().unwrap().push(config.clone());
                let handle_slot = handle_slot.clone();
                let rejections = rejections.clone();
                ctx.effect("reentrant-mutations", move |_| {
                    let handle_slot = handle_slot.clone();
                    let rejections = rejections.clone();
                    Ok(Some(Box::new(move || {
                        if let Some(handle) = handle_slot.lock().unwrap().clone() {
                            let mut rejected = 0;
                            if handle.update(json!({ "n": 999 })).is_err() {
                                rejected += 1;
                            }
                            if handle.restart().is_err() {
                                rejected += 1;
                            }
                            rejections.fetch_add(rejected, Ordering::SeqCst);
                        }
                    }) as Disposer))
                })?;
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install")
    };
    *handle_slot.lock().unwrap() = Some(handle.clone());

    handle
        .update(json!({ "n": 1 }))
        .expect("outer update must win");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 1 })));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [json!({ "n": 0 }), json!({ "n": 1 })]
    );
    assert_eq!(rejections.load(Ordering::SeqCst), 2);
}

struct ReentrantReplace {
    name: &'static str,
    seen: Arc<Mutex<Vec<Value>>>,
    handle: Arc<Mutex<Option<FiberHandle>>>,
    old: Arc<Mutex<Option<Arc<dyn Component>>>>,
    other: Arc<Mutex<Option<Arc<dyn Component>>>>,
    rejections: Arc<AtomicUsize>,
}

impl Component for ReentrantReplace {
    fn name(&self) -> Option<&str> {
        Some(self.name)
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self.seen.lock().unwrap().push(config.clone());
        let handle = self.handle.clone();
        let old = self.old.clone();
        let other = self.other.clone();
        let rejections = self.rejections.clone();
        let disposer_ctx = ctx.clone();
        ctx.effect("reentrant-replace", move |_| {
            let handle = handle.clone();
            let old = old.clone();
            let other = other.clone();
            let rejections = rejections.clone();
            let disposer_ctx = disposer_ctx.clone();
            Ok(Some(Box::new(move || {
                let old = old.lock().unwrap().clone();
                let other = other.lock().unwrap().clone();
                let handle = handle.lock().unwrap().clone();
                if let (Some(old), Some(other), Some(handle)) = (old, other, handle) {
                    let mut rejected = 0;
                    if handle.update(json!({ "n": 777 })).is_err() {
                        rejected += 1;
                    }
                    if disposer_ctx.replace_component(old, other).is_err() {
                        rejected += 1;
                    }
                    rejections.fetch_add(rejected, Ordering::SeqCst);
                }
            }) as Disposer))
        })?;
        Ok(())
    }
}

#[test]
fn unloading_rejects_reentrant_replace_without_corrupting_registry() {
    let ctx = Context::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let handle_slot = Arc::new(Mutex::new(None::<FiberHandle>));
    let old_slot = Arc::new(Mutex::new(None::<Arc<dyn Component>>));
    let other_slot = Arc::new(Mutex::new(None::<Arc<dyn Component>>));
    let rejections = Arc::new(AtomicUsize::new(0));

    let old: Arc<dyn Component> = Arc::new(ReentrantReplace {
        name: "old-component",
        seen: seen.clone(),
        handle: handle_slot.clone(),
        old: old_slot.clone(),
        other: other_slot.clone(),
        rejections: rejections.clone(),
    });
    *old_slot.lock().unwrap() = Some(old.clone());
    let other: Arc<dyn Component> = Arc::new(tracked("other-component", Schema::any()));
    *other_slot.lock().unwrap() = Some(other);

    let handle = ctx
        .component_dyn(old, json!({ "n": 0 }))
        .expect("install old");
    *handle_slot.lock().unwrap() = Some(handle.clone());

    handle
        .update(json!({ "n": 1 }))
        .expect("outer update must win");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 1 })));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [json!({ "n": 0 }), json!({ "n": 1 })]
    );
    assert_eq!(rejections.load(Ordering::SeqCst), 2);

    let summaries = ctx.installed_components();
    let old_summary = summaries
        .iter()
        .find(|summary| summary.name.as_deref() == Some("old-component"))
        .expect("old component must stay registered after rejected replace");
    assert_eq!(old_summary.fibers.len(), 1);
    assert_eq!(old_summary.fibers[0].id, handle.id().unwrap());
    assert!(
        summaries
            .iter()
            .all(|summary| summary.name.as_deref() != Some("other-component")),
        "rejected replace must not register the replacement runtime"
    );
}

#[test]
fn work_completion_callback_cannot_overwrite_update_during_drain() {
    let ctx = Context::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let handle_slot = Arc::new(Mutex::new(None::<FiberHandle>));
    let signal_slot = Arc::new(Mutex::new(None::<CancellationToken>));
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (callback_tx, callback_rx) = mpsc::channel::<bool>();

    let handle = {
        let seen = seen.clone();
        let handle_slot = handle_slot.clone();
        let signal_slot = signal_slot.clone();
        let release_rx = release_rx.clone();
        ctx.component(
            move |ctx: &Context, config: &Value| -> ComponentResult {
                seen.lock().unwrap().push(config.clone());
                *signal_slot.lock().unwrap() = Some(ctx.fiber().signal());
                let started_tx = started_tx.clone();
                let release_rx = release_rx.clone();
                let handle_slot = handle_slot.clone();
                let callback_tx = callback_tx.clone();
                ctx.run_blocking(
                    "blocked",
                    move |_| {
                        started_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .expect("release work");
                        Ok(json!(null))
                    },
                    move |_ctx, _outcome| {
                        let handle = handle_slot.lock().unwrap().clone().expect("handle");
                        let rejected = handle.update(json!({ "n": 999 })).is_err();
                        let _ = callback_tx.send(rejected);
                    },
                )?;
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install")
    };
    *handle_slot.lock().unwrap() = Some(handle.clone());
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("work started");
    let signal = signal_slot.lock().unwrap().clone().expect("signal");

    let update_handle = handle.clone();
    let updater = thread::spawn(move || update_handle.update(json!({ "n": 1 })));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !signal.is_cancelled() {
        assert!(Instant::now() < deadline, "update must start unloading");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).expect("release work");

    assert!(
        callback_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("callback ran"),
        "completion callback update must be rejected while unloading"
    );
    updater
        .join()
        .expect("join updater")
        .expect("outer update must win");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 1 })));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [json!({ "n": 0 }), json!({ "n": 1 })]
    );
}
