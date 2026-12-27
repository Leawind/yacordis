//! Component registry error reporting (counterpart of Cordis
//! `ComponentRegistry.Events.error`).

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

#[test]
fn component_errors_reach_listeners_and_listener_panics_are_isolated() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_listener = captured.clone();
    ctx.on_component_error(move |_, _, _| panic!("listener boom"))
        .expect("register panicking listener");
    let listener = ctx
        .on_component_error(move |_, fiber, error| {
            captured_for_listener
                .lock()
                .unwrap()
                .push((fiber.name().expect("live fiber"), error.to_owned()));
        })
        .expect("register capturing listener");

    let failed = ctx
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult {
                Err(ComponentError::new("body boom"))
            },
            json!(null),
        )
        .expect("install failing component");
    assert_eq!(failed.state(), FiberState::Failed);

    let events = captured.lock().unwrap().clone();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, "anonymous");
    assert!(
        events[0].1.contains("component failed: body boom"),
        "{events:?}"
    );

    listener.dispose();
    let _second = ctx
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult {
                Err(ComponentError::new("second boom"))
            },
            json!(null),
        )
        .expect("install second failing component");
    assert_eq!(
        captured.lock().unwrap().len(),
        1,
        "disposed listener stays removed"
    );
}

#[test]
fn listener_error_subscriptions_end_with_their_fiber() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let owner_capture = captured.clone();
    let owner = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let capture = owner_capture.clone();
                ctx.on_component_error(move |_, _, error| {
                    capture.lock().unwrap().push(error.to_owned());
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install error listener owner");
    assert!(owner.is_active());

    let _failing = ctx
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("first")) },
            json!(null),
        )
        .expect("install first failing component");
    assert_eq!(captured.lock().unwrap().len(), 1);

    owner.dispose();
    let _failing = ctx
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("second")) },
            json!(null),
        )
        .expect("install second failing component");
    assert_eq!(
        captured.lock().unwrap().len(),
        1,
        "unloading the owning fiber removes its error subscription"
    );
}

#[test]
fn listener_panics_are_reported_as_component_errors() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_errors = captured.clone();
    ctx.on_component_error(move |_, _, error| {
        captured_for_errors.lock().unwrap().push(error.to_owned());
    })
    .expect("register error listener");
    ctx.on("explode", |_, _| -> Option<Value> {
        panic!("listener boom")
    })
    .expect("register panicking event listener");

    ctx.emit("explode", &json!(null));

    let events = captured.lock().unwrap().clone();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        events[0].contains("listener panicked: listener boom"),
        "{events:?}"
    );
}

#[test]
fn middleware_panics_are_reported_as_component_errors() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_errors = captured.clone();
    ctx.on_component_error(move |_, _, error| {
        captured_for_errors.lock().unwrap().push(error.to_owned());
    })
    .expect("register error listener");
    ctx.middleware("explode", |_, _, _| -> Result<Value, CordisError> {
        panic!("middleware boom")
    })
    .expect("register panicking middleware");

    let error = ctx
        .waterfall("explode", json!(null), |value| value)
        .expect_err("middleware panic surfaces as an error");
    assert!(
        error
            .to_string()
            .contains("middleware panicked: middleware boom"),
        "{error}"
    );
    let events = captured.lock().unwrap().clone();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        events[0].contains("middleware panicked: middleware boom; chain aborted (event: explode)"),
        "{events:?}"
    );
}

#[test]
fn panicking_work_completion_is_reported_as_component_error() {
    let ctx = Context::new();
    let (error_tx, error_rx) = mpsc::channel();
    ctx.on_component_error(move |_, fiber, error| {
        let _ = error_tx.send((
            fiber.name().unwrap_or_else(|| "dropped".to_owned()),
            error.to_owned(),
        ));
    })
    .expect("register error listener");

    let worker = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.run_blocking(
                    "failing completion",
                    |_| Ok(json!(null)),
                    |_, _| panic!("completion boom"),
                )?;
                Ok(())
            },
            json!(null),
        )
        .expect("install worker");
    let (fiber_name, message) = error_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("completion panic reported");
    assert_eq!(fiber_name, "anonymous");
    assert!(
        message.contains("work completion for `failing completion` panicked: completion boom"),
        "{message}"
    );
    worker.dispose();
}

struct StrictSchemaComponent(Schema);

impl Component for StrictSchemaComponent {
    fn name(&self) -> Option<&str> {
        Some("strict-schema")
    }

    fn schema(&self) -> Option<Schema> {
        Some(self.0.clone())
    }

    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        panic!("body must not run for a rejected config")
    }
}

#[test]
fn schema_rejected_install_is_reported_as_component_error() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_errors = captured.clone();
    ctx.on_component_error(move |_, fiber, error| {
        captured_for_errors
            .lock()
            .unwrap()
            .push((fiber.name().expect("live fiber"), error.to_owned()));
    })
    .expect("register error listener");

    let schema = Schema::object().req("uri", Schema::string().min(4)).build();
    let failed = ctx
        .component(StrictSchemaComponent(schema), json!({ "uri": "" }))
        .expect("install with invalid config");
    assert_eq!(failed.state(), FiberState::Failed);

    let events = captured.lock().unwrap().clone();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, "strict-schema");
    assert!(
        events[0].1.contains("config rejected:") && events[0].1.contains("at least 4 characters"),
        "{events:?}"
    );
}

#[test]
fn panicking_disposers_are_reported_as_component_errors() {
    let ctx = Context::new();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_for_errors = captured.clone();
    ctx.on_component_error(move |_, fiber, error| {
        captured_for_errors
            .lock()
            .unwrap()
            .push((fiber.name().expect("live fiber"), error.to_owned()));
    })
    .expect("register error listener");

    let handle = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.effect("two fragile disposers", |_| {
                    let disposers: Vec<Disposer> = vec![
                        Box::new(|| panic!("first disposer boom")),
                        Box::new(|| panic!("second disposer boom")),
                    ];
                    Ok(disposers)
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install disposer owner");
    handle.dispose();

    let events = captured.lock().unwrap().clone();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].0, "anonymous");
    assert!(
        events[0].1.contains(
            "disposers of effect `two fragile disposers` failed: 2 disposers panicked: \
             second disposer boom; first disposer boom"
        ),
        "{events:?}"
    );
}

#[test]
fn dropping_error_listener_may_reenter_registry_without_deadlocking() {
    struct ReenterOnDrop {
        ctx: Context,
    }

    impl Drop for ReenterOnDrop {
        fn drop(&mut self) {
            let _ = self.ctx.installed_components();
        }
    }

    let ctx = Context::new();
    let guard = ReenterOnDrop { ctx: ctx.clone() };
    let handle = ctx
        .on_component_error(move |_, _, _| {
            let _ = &guard;
        })
        .expect("register error listener");

    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        handle.dispose();
        let _ = done_tx.send(());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "dropping a removed error listener must not deadlock on registry lock"
    );
}
