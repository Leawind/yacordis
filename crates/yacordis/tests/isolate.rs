use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

fn db_provider(uri: &'static str) -> Arc<dyn Component> {
    Arc::new(provider(
        &["database"],
        move |ctx: &Context, _config: &Value| -> ComponentResult {
            ctx.set("database", Arc::new(json!({ "uri": uri })))?;
            Ok(())
        },
    ))
}

#[test]
fn shared_labels_connect_only_the_selected_name_across_branches() {
    let root = Context::new();
    let label = IsolateLabel::new();
    let left = root.isolate("cache").isolate_with("database", label);
    let right = root.isolate("cache").isolate_with("database", label);
    let other = root.isolate("database");
    let consumer = right
        .inject(Inject::required(&["database"]), |_| Ok(()))
        .unwrap();
    let global = root
        .component_dyn(db_provider("global"), Value::Null)
        .unwrap();
    assert_eq!(consumer.state(), FiberState::Pending);
    let first = left
        .provide(&["database", "cache"], |ctx| {
            ctx.set("database", Arc::new(json!({"uri": "left"})))?;
            ctx.set("cache", Arc::new(1u32))?;
            Ok(())
        })
        .unwrap();
    assert!(consumer.is_active());
    assert_eq!(right.get::<Value>("database").unwrap()["uri"], "left");
    assert!(!right.has("cache"));
    assert!(!other.has("database"));
    assert!(
        !Context::new()
            .isolate_with("database", label)
            .has("database")
    );
    let second = right
        .component_dyn(db_provider("right"), Value::Null)
        .unwrap();
    assert_eq!(second.snapshot().conflicts, ["database"]);
    first.dispose();
    assert!(second.is_active());
    assert!(consumer.is_active());
    assert_eq!(left.get::<Value>("database").unwrap()["uri"], "right");
    second.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
    assert!(!left.has("database"));
    assert_eq!(root.get::<Value>("database").unwrap()["uri"], "global");
    global.dispose();
    consumer.dispose();
}

#[test]
fn bridge_label_spaces_do_not_alias_native_or_sibling_labels() {
    let before = IsolateLabel::new();
    let first = yacordis::IsolateNamespace::new();
    let second = yacordis::IsolateNamespace::new();
    let after = IsolateLabel::default();
    assert_eq!(first.label(42), first.label(42));
    let labels = [
        before,
        first.label(0),
        first.label(u32::MAX),
        second.label(0),
        second.label(u32::MAX),
        after,
    ];
    assert_eq!(
        labels
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        labels.len()
    );
}

#[test]
fn service_notification_reads_the_announced_group_and_only_ready_values() {
    let root = Context::new();
    let global = root
        .component_dyn(db_provider("global"), Value::Null)
        .unwrap();
    let label = IsolateLabel::new();
    let local = root.isolate_with("database", label);
    let seen = Arc::new(Mutex::new(Vec::new()));
    root.isolate("other")
        .isolate_with("database", label)
        .service_events()
        .on("service", {
            let seen = seen.clone();
            move |ctx, args| {
                let current = ctx.get::<Value>("database").map(|v| (*v).clone());
                seen.lock().unwrap().push((args[1].clone(), current));
                None
            }
        })
        .unwrap();
    let provider = local
        .provide(&["database"], |ctx| {
            ctx.set("database", Arc::new(json!("loading")))?;
            ctx.notify_service("database");
            ctx.set("database", Arc::new(json!("ready")))?;
            Ok(())
        })
        .unwrap();
    assert!(provider.is_active());
    provider.dispose();
    global.dispose();
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (Value::Null, None),
            (json!("ready"), Some(json!("ready"))),
            (Value::Null, None),
        ]
    );
}

#[test]
fn registry_dispatch_uses_the_emitters_identity_intercepts_and_effect_lifetime() {
    let root = Context::new();
    let (send, seen) = std::sync::mpsc::channel();
    for event in ["service", "publication"] {
        let send = send.clone();
        root.service_events()
            .on(event, move |ctx, args| {
                let value = ctx.bind_service("database").and_then(|b| b.get::<Value>());
                let attached = ctx.on(event, |_, _| Some(json!(true))).is_ok();
                send.send((
                    event,
                    ctx.fiber().id(),
                    ctx.caller().map(Context::is_root),
                    args.clone(),
                    value,
                    attached,
                ))
                .unwrap();
                None
            })
            .unwrap();
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = root
        .provide(&["database"], move |ctx| {
            ctx.intercept("database", json!({"view": "publisher"}))?;
            ctx.set("database", Arc::new(json!({"n": 1})))?;
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let writer = rx.try_recv().unwrap().with_caller(root.clone());
    writer.notify_service("database");
    writer.set("database", Arc::new(json!({"n": 2}))).unwrap();
    for (event, caller, n) in [
        ("service", None, 1),
        ("publication", None, 1),
        ("service", Some(true), 1),
        ("publication", Some(true), 2),
    ] {
        let (kind, id, source, args, value, attached) = seen.try_recv().unwrap();
        assert_eq!((kind, id, source), (event, owner.id(), caller));
        assert!(attached);
        if event == "service" {
            assert_eq!(args, json!(["database", {"n": n}]));
        }
        assert_eq!(*value.unwrap(), json!({"n": n, "view": "publisher"}));
        assert_eq!(root.bail(event, &Value::Null), Some(json!(true)));
    }
    owner.dispose();
    for name in ["service", "publication"] {
        let (kind, id, _, _, value, attached) = seen.try_recv().unwrap();
        assert_eq!((kind, id), (name, owner.id()));
        assert!(value.is_none() && !attached);
        assert_eq!(root.bail(name, &Value::Null), None);
    }
}

#[test]
fn isolated_subtrees_get_their_own_service_instances() {
    let ctx = Context::new();

    let global_db = ctx
        .component_dyn(db_provider("global"), json!(null))
        .expect("global");
    assert!(global_db.is_active());
    assert_eq!(
        ctx.get::<Value>("database").expect("global db")["uri"],
        json!("global")
    );

    let isolated = ctx.isolate("database");
    let local_db = isolated
        .component_dyn(db_provider("local"), json!(null))
        .expect("local");
    assert!(local_db.is_active());

    assert_eq!(
        ctx.get::<Value>("database").expect("global")["uri"],
        json!("global")
    );
    assert_eq!(
        isolated.get::<Value>("database").expect("local")["uri"],
        json!("local")
    );

    let consumer = isolated
        .inject(Inject::required(&["database"]), |ctx: &Context| {
            assert_eq!(
                ctx.get::<Value>("database").expect("db")["uri"],
                json!("local")
            );
            Ok(())
        })
        .expect("install consumer");
    assert!(consumer.is_active());

    local_db.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
    assert_eq!(
        ctx.get::<Value>("database").expect("global")["uri"],
        json!("global")
    );
}

#[test]
fn notify_never_crosses_isolation_groups() {
    let ctx = Context::new();

    let subtree_a = ctx.isolate("database");
    let subtree_b = ctx.isolate("database");
    let consumer_a = subtree_a
        .inject(Inject::required(&["database"]), |_: &Context| Ok(()))
        .expect("consumer a");
    let consumer_b = subtree_b
        .inject(Inject::required(&["database"]), |_: &Context| Ok(()))
        .expect("consumer b");
    assert_eq!(consumer_a.state(), FiberState::Pending);
    assert_eq!(consumer_b.state(), FiberState::Pending);

    let db_a = subtree_a
        .component_dyn(db_provider("a"), json!(null))
        .expect("db a");
    assert!(consumer_a.is_active());
    assert_eq!(
        consumer_b.state(),
        FiberState::Pending,
        "B must not see A's service"
    );

    db_a.dispose();
    assert_eq!(consumer_a.state(), FiberState::Pending);

    let db_b = subtree_b
        .component_dyn(db_provider("b"), json!(null))
        .expect("db b");
    assert!(consumer_b.is_active());
    assert_eq!(consumer_a.state(), FiberState::Pending);
    db_b.dispose();
}

#[test]
fn conflicts_apply_within_one_isolation_group() {
    let ctx = Context::new();

    let first = ctx
        .component_dyn(db_provider("one"), json!(null))
        .expect("first");
    assert!(first.is_active());

    // The owner holds the claim until disposal.
    let second = ctx
        .component_dyn(db_provider("two"), json!(null))
        .expect("handle");
    assert_eq!(second.state(), FiberState::Pending);
    assert_eq!(second.snapshot().conflicts, ["database"]);

    // A derived isolate is a different group: it works there.
    let isolated = ctx.isolate("database");
    let third = isolated
        .component_dyn(db_provider("three"), json!(null))
        .expect("third");
    assert!(third.is_active());
    assert_eq!(
        isolated.get::<Value>("database").expect("isolated")["uri"],
        json!("three")
    );
    first.dispose();
    assert!(second.is_active());
    assert_eq!(ctx.get::<Value>("database").unwrap()["uri"], json!("two"));
    assert_eq!(
        isolated.get::<Value>("database").unwrap()["uri"],
        json!("three")
    );
}

#[test]
fn isolation_composes_with_the_ffi_channel() {
    // Handle-level stand-in for the loader (no dylib): the context handed
    // to components is the isolated one.
    let ctx = Context::new();
    let isolated = ctx.isolate("database");

    let component_ctx = isolated.clone();
    let consumer = isolated
        .inject(Inject::required(&["database"]), move |_: &Context| {
            let _ = &component_ctx;
            Ok(())
        })
        .expect("consumer");

    let handle = isolated
        .component_dyn(db_provider("isolated"), json!(null))
        .expect("install");
    assert!(consumer.is_active());
    assert!(isolated.get_raw("database").is_some());
    assert!(ctx.get_raw("database").is_none(), "root sees nothing");
    handle.dispose();
}

#[test]
fn derived_views_keep_json_and_typed_intercepts_with_their_service_key() {
    struct Options;
    impl ServiceSpec for Options {
        const NAME: &'static str = "options";
        type Value = u16;
    }
    impl InterceptableService for Options {
        type Intercept = u16;
        fn merge_intercept(layers: &[&u16]) -> u16 {
            **layers.last().unwrap()
        }
    }

    let root = Context::new();
    let a = root.isolate("database").isolate("options");
    let b = root.isolate("database").isolate("options");
    for scope in [&root, &a, &b] {
        scope
            .provide(&["database"], |c| {
                c.set("database", Arc::new(json!({"port": 80})))?;
                Ok(())
            })
            .unwrap();
    }
    let layer = a
        .effect("override a", |scope| {
            scope.intercept("database", json!({"port": 81}))?;
            scope.intercept_service::<Options>(1)?;
            Ok(())
        })
        .unwrap();
    b.intercept("database", json!({"port": 82})).unwrap();
    b.intercept_service::<Options>(2).unwrap();
    let port = |ctx: &Context| {
        ctx.get::<Value>("database").unwrap()["port"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(port(&root), 80);
    assert_eq!(root.resolve_intercept::<Options>(), None);
    assert_eq!(port(&a), 81);
    assert_eq!(a.resolve_intercept::<Options>(), Some(1));
    let child = a
        .isolate("other")
        .component(
            move |ctx: &Context, _: &Value| {
                assert_eq!(port(ctx), 81);
                assert_eq!(ctx.resolve_intercept::<Options>(), Some(1));
                assert_eq!(ctx.isolate("options").resolve_intercept::<Options>(), None);
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    assert!(child.is_active(), "{:?}", child.error());
    layer.dispose();
    assert_eq!(port(&a), 80);
    assert_eq!(a.resolve_intercept::<Options>(), None);
    assert_eq!(port(&b), 82);
    assert_eq!(b.resolve_intercept::<Options>(), Some(2));
}

#[test]
fn service_events_stay_in_their_isolation_group() {
    let ctx = Context::new();

    let seen_from_shared: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen_for_listener = seen_from_shared.clone();
    ctx.on("internal/service", move |_, args| {
        seen_for_listener
            .lock()
            .unwrap()
            .push(args[0].as_str().unwrap_or("?").to_owned());
        None
    })
    .expect("shared observer");

    // An observer inside an isolated group.
    let isolated = ctx.isolate("database");
    let seen_from_group: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen_for_observer = seen_from_group.clone();
    isolated
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let seen = seen_for_observer.clone();
                ctx.on("internal/service", move |_, args| {
                    seen.lock()
                        .unwrap()
                        .push(args[0].as_str().unwrap_or("?").to_owned());
                    None
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("group observer");

    // A provide inside the isolated group: the shared observer must not
    // see it, the group's own observer must.
    let local_db = isolated
        .component_dyn(db_provider("local"), json!(null))
        .expect("local db");
    assert!(local_db.is_active());
    assert!(
        !seen_from_shared
            .lock()
            .unwrap()
            .contains(&"database".to_owned()),
        "isolated service events do not cross the group boundary"
    );
    assert!(
        seen_from_group
            .lock()
            .unwrap()
            .contains(&"database".to_owned()),
        "the group's own observer sees the event"
    );

    // A shared-group service reaches both observers (the group's map only
    // isolates the name it was derived for).
    seen_from_shared.lock().unwrap().clear();
    seen_from_group.lock().unwrap().clear();
    ctx.component_dyn(
        Arc::new(provider(
            &["other"],
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set("other", Arc::new(json!({})))?;
                Ok(())
            },
        )),
        json!(null),
    )
    .expect("shared provider");
    assert!(
        seen_from_shared
            .lock()
            .unwrap()
            .contains(&"other".to_owned()),
        "shared observers see shared-group events"
    );
    assert!(
        seen_from_group
            .lock()
            .unwrap()
            .contains(&"other".to_owned()),
        "a group observer with no isolation for that name sees shared events"
    );
}

#[test]
fn derived_isolate_contexts_on_one_fiber_keep_service_events_scoped() {
    let root = Context::new();
    let group_a = root.isolate("database");
    let group_b = root.isolate("database");

    let a_on: Arc<Mutex<Vec<String>>> = Arc::default();
    let a_legacy: Arc<Mutex<Vec<String>>> = Arc::default();
    let b_on: Arc<Mutex<Vec<String>>> = Arc::default();
    let b_once: Arc<Mutex<Vec<String>>> = Arc::default();

    let sink = a_on.clone();
    group_a
        .service_events()
        .on("service", move |_, args| {
            sink.lock()
                .unwrap()
                .push(args[0].as_str().unwrap_or("?").to_owned());
            None
        })
        .expect("group a service_events listener");
    let sink = a_legacy.clone();
    group_a
        .on("internal/service", move |_, args| {
            sink.lock()
                .unwrap()
                .push(args[0].as_str().unwrap_or("?").to_owned());
            None
        })
        .expect("group a legacy listener");
    let sink = b_on.clone();
    group_b
        .service_events()
        .on("service", move |_, args| {
            sink.lock()
                .unwrap()
                .push(args[0].as_str().unwrap_or("?").to_owned());
            None
        })
        .expect("group b service_events listener");
    let sink = b_once.clone();
    group_b
        .once("internal/service", move |_, args| {
            sink.lock()
                .unwrap()
                .push(args[0].as_str().unwrap_or("?").to_owned());
            None
        })
        .expect("group b legacy once listener");

    // Both derived contexts share the root fiber; only their registration
    // context's isolate map may decide which service events they observe.
    let local_a = group_a
        .component_dyn(db_provider("a"), json!(null))
        .expect("group a provider");
    assert!(local_a.is_active());
    assert!(a_on.lock().unwrap().contains(&"database".to_owned()));
    assert!(a_legacy.lock().unwrap().contains(&"database".to_owned()));
    assert!(
        b_on.lock().unwrap().is_empty(),
        "group b listener must not observe group a events"
    );
    assert!(
        b_once.lock().unwrap().is_empty(),
        "group a events must not consume group b's one-shot listener"
    );

    a_on.lock().unwrap().clear();
    a_legacy.lock().unwrap().clear();
    let local_b = group_b
        .component_dyn(db_provider("b"), json!(null))
        .expect("group b provider");
    assert!(local_b.is_active());
    assert!(
        b_on.lock().unwrap().contains(&"database".to_owned()),
        "group b listener sees its own group's event"
    );
    assert_eq!(
        b_once.lock().unwrap().as_slice(),
        ["database"],
        "group b's one-shot listener fires for its own group"
    );
    assert!(
        a_on.lock().unwrap().is_empty() && a_legacy.lock().unwrap().is_empty(),
        "group a listeners must not observe group b events"
    );
}
