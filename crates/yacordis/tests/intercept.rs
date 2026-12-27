//! Service intercepts: config-layered overrides along the fiber
//! chain, upstream PR #90/#206 semantics.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

#[component(name = "base", provides = ["cfg"])]
fn base_component(ctx: &Context, _config: &Value) -> ComponentResult {
    ctx.provide(
        "cfg",
        Arc::new(json!({ "host": "localhost", "port": 80, "tls": false })),
    )?;
    Ok(())
}

fn view(ctx: &Context) -> Value {
    ctx.get::<Value>("cfg")
        .map(|v| v.as_ref().clone())
        .expect("cfg visible")
}

#[test]
fn intercept_layer_is_visible_to_self_and_descendants() {
    let ctx = Context::new();
    let base = ctx
        .component(BaseComponent, json!(null))
        .expect("install base");
    assert_eq!(
        view(&ctx),
        json!({ "host": "localhost", "port": 80, "tls": false })
    );

    // Siblings are not ancestors — the layer must be invisible to the root view.
    let interceptor = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.intercept("cfg", json!({ "port": 8080, "tls": true }))?;
                assert_eq!(
                    view(ctx),
                    json!({ "host": "localhost", "port": 8080, "tls": true }),
                    "own layer visible from own context"
                );
                let child = ctx
                    .component(
                        |ctx: &Context, _: &Value| -> ComponentResult {
                            assert_eq!(view(ctx)["tls"], json!(true), "descendant sees the layer");
                            Ok(())
                        },
                        json!(null),
                    )
                    .expect("child");
                assert!(child.is_active());
                Ok(())
            },
            json!(null),
        )
        .expect("install interceptor");
    assert_eq!(
        view(&ctx),
        json!({ "host": "localhost", "port": 80, "tls": false }),
        "root view unaffected by a sibling's layer"
    );

    interceptor.dispose();
    let after = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                assert_eq!(
                    view(ctx),
                    json!({ "host": "localhost", "port": 80, "tls": false })
                );
                Ok(())
            },
            json!(null),
        )
        .expect("post-dispose observer");
    assert!(after.is_active());
    let _ = base;
}

#[test]
fn nearest_ancestor_layer_wins_and_layers_compose() {
    let ctx = Context::new();
    ctx.component(BaseComponent, json!(null))
        .expect("install base");

    let parent = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.intercept("cfg", json!({ "port": 8080 }))?;
                let child = ctx
                    .component(
                        |ctx: &Context, _: &Value| -> ComponentResult {
                            ctx.intercept("cfg", json!({ "tls": true }))?;
                            assert_eq!(
                                view(ctx),
                                json!({ "host": "localhost", "port": 8080, "tls": true }),
                                "child sees parent layer + own layer"
                            );
                            let grandchild = ctx
                                .component(
                                    |ctx: &Context, _: &Value| -> ComponentResult {
                                        ctx.intercept("cfg", json!({ "port": 9090 }))?;
                                        assert_eq!(view(ctx)["port"], json!(9090), "nearest wins");
                                        Ok(())
                                    },
                                    json!(null),
                                )
                                .expect("grandchild");
                            assert!(grandchild.is_active());
                            Ok(())
                        },
                        json!(null),
                    )
                    .expect("child");
                assert!(child.is_active());
                Ok(())
            },
            json!(null),
        )
        .expect("parent");
    parent.dispose();
    assert_eq!(
        view(&ctx),
        json!({ "host": "localhost", "port": 80, "tls": false })
    );
}

#[test]
fn non_object_layer_replaces_entirely() {
    let ctx = Context::new();
    ctx.component(BaseComponent, json!(null))
        .expect("install base");
    ctx.component(
        |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.intercept("cfg", json!("plain string"))?;
            assert_eq!(view(ctx), json!("plain string"));
            Ok(())
        },
        json!(null),
    )
    .expect("install interceptor");
    assert_eq!(
        view(&ctx),
        json!({ "host": "localhost", "port": 80, "tls": false })
    );
}

#[test]
fn typed_services_ignore_intercepts() {
    let ctx = Context::new();
    let provider = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.provide("counter", Arc::new(31u32))?;
                Ok(())
            },
            json!(null),
        )
        .expect("install");
    ctx.component(
        |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.intercept("counter", json!(99))?;
            Ok(())
        },
        json!(null),
    )
    .expect("install interceptor");
    assert_eq!(
        ctx.get::<u32>("counter").map(|v| *v),
        Some(31),
        "typed services are returned untouched"
    );
    let _ = provider;
}

#[test]
fn intercepts_do_not_disturb_lifecycle() {
    let ctx = Context::new();
    let handle = ctx
        .component(BaseComponent, json!(null))
        .expect("install base");
    ctx.component(
        |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.intercept("cfg", json!({ "port": 8080 }))?;
            Ok(())
        },
        json!(null),
    )
    .expect("install interceptor");
    assert!(handle.is_active(), "intercepts never reload the provider");
    assert!(
        ctx.dependency_cycles().is_empty(),
        "intercepts are view-layer only"
    );
}

#[test]
fn intercepted_declared_reads_survive_into_cleanup() {
    let ctx = Context::new();
    ctx.provide("cfg", Arc::new(json!({ "port": 80 })))
        .expect("root cfg");
    let log: Arc<Mutex<Vec<String>>> = Arc::default();
    let parent = ctx
        .component(
            {
                let log = log.clone();
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    ctx.intercept("cfg", json!({ "port": 8080 }))?;
                    ctx.inject(Inject::required(&["cfg"]), {
                        let log = log.clone();
                        move |child: &Context| {
                            let read = |ctx: &Context| {
                                ctx.get::<Value>("cfg")
                                    .map(|value| value["port"].as_i64().unwrap_or(-1))
                            };
                            log.lock().unwrap().push(format!("setup:{:?}", read(child)));
                            let cleanup_ctx = child.clone();
                            let log = log.clone();
                            child.effect("cleanup", move |_| {
                                let log = log.clone();
                                let ctx = cleanup_ctx.clone();
                                Ok(Some(Box::new(move || {
                                    let port = ctx
                                        .get::<Value>("cfg")
                                        .map(|value| value["port"].as_i64().unwrap_or(-1));
                                    log.lock().unwrap().push(format!("cleanup:{port:?}"));
                                }) as Disposer))
                            })?;
                            Ok(())
                        }
                    })?;
                    Ok(())
                }
            },
            json!(null),
        )
        .expect("parent");
    assert_eq!(
        *log.lock().unwrap(),
        ["setup:Some(8080)"],
        "intercept applies to committed reads"
    );

    parent.dispose();
    assert_eq!(
        *log.lock().unwrap(),
        ["setup:Some(8080)", "cleanup:Some(8080)"]
    );
}

#[test]
fn same_fiber_intercepts_stack_and_restore_on_independent_dispose() {
    let ctx = Context::new();
    ctx.component(BaseComponent, json!(null))
        .expect("install base");

    let e1 = ctx
        .effect("first", |ctx| {
            ctx.intercept("cfg", json!({ "port": 8080 }))?;
            Ok(())
        })
        .expect("first intercept");
    let e2 = ctx
        .effect("second", |ctx| {
            ctx.intercept("cfg", json!({ "port": 9090 }))?;
            Ok(())
        })
        .expect("second intercept");
    assert_eq!(view(&ctx)["port"], json!(9090));

    e1.dispose();
    assert_eq!(
        view(&ctx)["port"],
        json!(9090),
        "disposing an earlier intercept must not remove a newer one"
    );

    let e3 = ctx
        .effect("third", |ctx| {
            ctx.intercept("cfg", json!({ "port": 7070 }))?;
            Ok(())
        })
        .expect("third intercept");
    assert_eq!(view(&ctx)["port"], json!(7070));

    e3.dispose();
    assert_eq!(
        view(&ctx)["port"],
        json!(9090),
        "disposing the newest intercept restores the previous one"
    );

    e2.dispose();
    assert_eq!(view(&ctx)["port"], json!(80));
}
