//! Service observers and targeted calls must follow the selected publication.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn revoking_an_rpc_rechecks_the_exact_publication_after_reentrant_writes() {
    let root = Context::new();
    let (send, recv) = mpsc::channel();
    let owner = root
        .provide(&["tool"], move |ctx| {
            send.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let writer = recv.recv_timeout(TIMEOUT).unwrap();
    let endpoint = |ctx: &Context| {
        let mut revoke = None;
        ctx.set_revocable_rpc_event(
            "tool",
            json!({"$rpc": {"event": "run"}}),
            |_, _| Some(json!(1)),
            |_, _| async { Some(json!(1)) },
            |disposer| revoke = Some(disposer),
        )
        .unwrap();
        revoke.unwrap()
    };

    let nested = writer.clone();
    root.service_events()
        .once("publication", move |_, _| {
            // Reuse the very same metadata allocation, not just the same bytes.
            nested
                .set("tool", nested.get::<Value>("tool").unwrap())
                .unwrap();
            None
        })
        .unwrap();
    let revoke = endpoint(&writer);
    assert!(root.bind_rpc("tool").is_none());
    revoke();
    assert!(root.has("tool"));

    let first = endpoint(&writer);
    let current = endpoint(&writer);
    let binding = root.bind_rpc("tool").unwrap();
    // Death before the new write commits must retain the old publication.
    assert!(
        writer
            .set_revocable_rpc_event(
                "tool",
                json!({"$rpc": {"event": "run"}}),
                |_, _| None,
                |_, _| async { None },
                |disposer| disposer(),
            )
            .is_err()
    );
    assert!(binding.is_current());
    let (events, seen) = mpsc::channel();
    root.service_events()
        .on("publication", move |ctx, _| {
            events.send(ctx.has("tool")).unwrap();
            None
        })
        .unwrap();
    first();
    assert!(binding.is_current());
    assert!(seen.try_recv().is_err());
    current();
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [false]);
    assert!(!binding.is_current());
    assert!(owner.is_active());
    writer.set("tool", Arc::new(json!("available"))).unwrap();
    assert!(seen.try_recv().unwrap());

    // A notification during withdrawal may publish a replacement itself.
    let revoke = endpoint(&writer);
    let restore = writer.clone();
    root.service_events()
        .once("publication", move |_, _| {
            restore.set("tool", Arc::new(json!("restored"))).unwrap();
            None
        })
        .unwrap();
    revoke();
    assert_eq!(*root.get::<Value>("tool").unwrap(), "restored");
    owner.dispose();
}

#[test]
fn active_rewrites_invalidate_only_local_bindings_without_notifying_injectors() {
    let root = Context::new();
    let group = root.isolate("tool");
    let (publish, publisher) = mpsc::channel();
    let owner = group
        .provide(&["tool"], move |ctx| {
            ctx.set("tool", Arc::new(json!({"event": "run"})))?;
            publish.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let writer = publisher.try_recv().unwrap();
    let consumer = group
        .inject(Inject::required(&["tool"]), |_| Ok(()))
        .unwrap();
    let signal = consumer.signal();
    let (send, observed) = mpsc::channel();
    group
        .service_events()
        .on("publication", move |ctx, args| {
            let current = ctx.bind_service(args[0].as_str().unwrap());
            send.send((args.clone(), current)).unwrap();
            None
        })
        .unwrap();
    let (other, global) = mpsc::channel();
    root.service_events()
        .on("publication", move |_, _| {
            other.send(()).unwrap();
            None
        })
        .unwrap();
    let (notify, notifications) = mpsc::channel();
    let (ready, transitions) = mpsc::channel();
    group
        .on("internal/service", move |_, args| {
            ready.send(args.clone()).unwrap();
            None
        })
        .unwrap();
    group
        .service_events()
        .on("service", move |_, args| {
            notify.send(args.clone()).unwrap();
            None
        })
        .unwrap();

    for next in [
        json!({"event": "run"}),
        json!({"event": "new"}),
        json!(null),
    ] {
        let before = group.bind_service("tool").unwrap();
        writer.set("tool", Arc::new(next.clone())).unwrap();
        assert!(!before.is_current());
        let (args, bound) = observed.try_recv().unwrap();
        assert_eq!(args, json!(["tool"]));
        assert_eq!(bound.unwrap().get::<Value>().as_deref(), Some(&next));
        assert!(observed.try_recv().is_err());
        assert!(notifications.try_recv().is_err());
        assert!(global.try_recv().is_err());
        assert!(consumer.is_active() && !signal.is_cancelled());
    }
    group.notify_service("tool");
    assert_eq!(notifications.try_recv().unwrap(), json!(["tool", null]));
    assert!(transitions.try_recv().is_err());
    assert!(observed.try_recv().is_err());
    consumer.dispose();
    owner.dispose();
    assert_eq!(
        transitions.try_iter().collect::<Vec<_>>(),
        [json!(["tool", null])]
    );
    assert!(observed.try_recv().unwrap().1.is_none());
    assert!(global.try_recv().is_err());
}

#[test]
fn publication_observers_follow_native_values_and_their_own_lifetime() {
    let root = Context::new();
    let (send, observed) = mpsc::channel();
    let watcher = root
        .inject(Inject::none(), move |ctx| {
            let send = send.clone();
            ctx.service_events().on("publication", move |ctx, args| {
                let name = args[0].as_str().unwrap();
                send.send(ctx.get::<u32>(name).as_deref().copied()).unwrap();
                None
            })?;
            Ok(())
        })
        .unwrap();
    let (publish, publisher) = mpsc::channel();
    let owner = root
        .provide(&["count"], move |ctx| {
            ctx.set("count", Arc::new(1u32))?;
            ctx.set("count", Arc::new(2u32))?;
            publish.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    // Loading assignments are private until activation.
    assert_eq!(observed.try_iter().collect::<Vec<_>>(), [Some(2)]);
    let writer = publisher.try_recv().unwrap();
    writer.set("count", Arc::new(3u32)).unwrap();
    assert_eq!(observed.try_recv().unwrap(), Some(3));
    owner.restart().unwrap();
    assert_eq!(observed.try_iter().collect::<Vec<_>>(), [None, Some(2)]);
    watcher.dispose();
    owner.dispose();
    assert!(matches!(
        observed.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn reentrant_service_write_cannot_restore_obsolete_metadata_for_later_observers() {
    let root = Context::new();
    let (publish, publisher) = mpsc::channel();
    let owner = root
        .provide(&["tool"], move |ctx| {
            ctx.set("tool", Arc::new(json!("initial")))?;
            publish.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let writer = publisher.try_recv().unwrap();
    let nested = writer.clone();
    root.service_events()
        .once("publication", move |_, _| {
            nested.set("tool", Arc::new(json!(null))).unwrap();
            None
        })
        .unwrap();
    let (send, observed) = mpsc::channel();
    root.service_events()
        .on("publication", move |ctx, args| {
            let value = ctx.get::<Value>(args[0].as_str().unwrap());
            send.send(value.as_deref().cloned()).unwrap();
            None
        })
        .unwrap();

    writer.set("tool", Arc::new(json!("intermediate"))).unwrap();
    assert_eq!(
        observed.try_iter().collect::<Vec<_>>(),
        [Some(Value::Null), Some(Value::Null)]
    );
    assert_eq!(*root.get::<Value>("tool").unwrap(), Value::Null);
    owner.dispose();
}

#[test]
fn definition_and_dispatch_follow_the_same_publication_and_caller() {
    fn check_traits<T: Clone + Send + Sync>() {}
    check_traits::<ServiceBinding>();
    check_traits::<RpcBinding>();
    let root = Context::new();
    let label = IsolateLabel::new();
    let branch = root.isolate_with("tool", label);
    let peer = root.isolate_with("tool", label).isolate("tenant");
    let tenant = peer
        .provide(&["tenant"], |ctx| {
            ctx.set("tenant", Arc::new(17u32))?;
            Ok(())
        })
        .unwrap();
    let install = |ctx: &Context, tag: &'static str| {
        ctx.provide(&["tool"], move |owner| {
            owner.set(
                "tool",
                Arc::new(json!({"name": tag, "$rpc": {"event": "run"}})),
            )?;
            owner
                .isolate("tool")
                .once("run", |_, _| Some(json!("wrong service group")))?;
            owner.on("run", move |caller, args| {
                Some(json!([tag, *caller.get::<u32>("tenant")?, args]))
            })?;
            Ok(())
        })
        .unwrap()
    };
    let global = install(&root, "global");
    let first = install(&branch, "first");
    let waiting = install(&branch, "waiting");
    assert_eq!(waiting.snapshot().conflicts, ["tool"]);
    root.once("other", |_, _| Some(json!("unrelated"))).unwrap();
    peer.intercept("tool", json!({"visible": true})).unwrap();
    let binding = peer.bind_service("tool").unwrap();
    assert_eq!(binding.get::<Value>(), peer.get::<Value>("tool"));
    assert_eq!(binding.get::<Value>().unwrap()["visible"], true);
    assert!(binding.get::<u32>().is_none());
    assert!(binding.rpc().is_none());
    assert_eq!(
        binding.bail("run", &json!(1)),
        Some(json!(["first", 17, 1]))
    );
    assert_eq!(binding.bail("other", &Value::Null), None);
    assert_eq!(root.bail("other", &Value::Null), Some(json!("unrelated")));
    first.dispose();
    assert!(waiting.is_active());
    assert!(!binding.is_current());
    assert!(binding.get::<Value>().is_none());
    assert_eq!(binding.bail("run", &Value::Null), None);
    let next = peer.bind_service("tool").unwrap();
    assert_eq!(
        next.bail("run", &Value::Null),
        Some(json!(["waiting", 17, null]))
    );
    waiting.dispose();
    tenant.dispose();
    global.dispose();
}

#[test]
fn republishing_inside_a_listener_stops_the_old_request() {
    let root = Context::new();
    let owner = root
        .provide(&["tool"], |ctx| {
            let value = Arc::new(1u32);
            ctx.set("tool", value.clone())?;
            let publisher = ctx.clone();
            ctx.once("request", move |caller, _| {
                publisher.set("tool", value.clone()).unwrap();
                let new = caller.bind_service("tool").unwrap();
                assert_eq!(new.bail("nested", &Value::Null), Some(json!("nested")));
                None
            })?;
            ctx.on("nested", |_, _| Some(json!("nested")))?;
            ctx.on("request", |_, _| Some(json!("next")))?;
            Ok(())
        })
        .unwrap();
    let original = root.bind_service("tool").unwrap();
    assert_eq!(*original.get::<u32>().unwrap(), 1);
    assert_eq!(original.bail("request", &Value::Null), None);
    assert!(!original.is_current());
    let next = root.bind_service("tool").unwrap();
    assert_eq!(next.bail("request", &Value::Null), Some(json!("next")));
    owner.dispose();
}

#[test]
fn restart_can_complete_while_the_old_callback_is_still_running() {
    let root = Context::new();
    let (entered, started) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Arc::new(Mutex::new(wait));
    let owner = root
        .provide(&["tool"], move |ctx| {
            ctx.set("tool", Arc::new(json!("definition")))?;
            let entered = entered.clone();
            let wait = wait.clone();
            ctx.on("run", move |_, _| {
                entered.send(()).unwrap();
                let released = wait.lock().unwrap().recv_timeout(TIMEOUT).is_ok();
                Some(json!(released))
            })?;
            ctx.on("version", |_, _| Some(json!("current")))?;
            Ok(())
        })
        .unwrap();
    let binding = root.bind_service("tool").unwrap();
    let in_flight = binding.clone();
    let worker = std::thread::spawn(move || in_flight.bail("run", &Value::Null));
    started.recv_timeout(TIMEOUT).unwrap();
    owner.restart().unwrap();
    assert!(owner.is_active());
    assert_eq!(binding.bail("version", &Value::Null), None);
    assert_eq!(
        root.bail_on(&owner, "version", &Value::Null),
        Some(json!("current"))
    );
    release.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), Some(json!(true)));
    owner.dispose();
}

#[test]
fn fiber_target_checks_runtime_activity_and_event_label_before_claiming_once() {
    let root = Context::new();
    let label = IsolateLabel::new();
    let peer = root.isolate_with("http", label);
    let target = root
        .isolate_with("http", label)
        .inject(Inject::none(), |ctx| {
            ctx.once("http", |caller, _| Some(json!(caller.fiber().id())))?;
            assert!(ctx.bail_on(&ctx.fiber(), "http", &Value::Null).is_none());
            ctx.on("http", |_, _| Some(json!("second")))?;
            Ok(())
        })
        .unwrap();
    let foreign = Context::new().isolate_with("http", label);
    assert_eq!(foreign.bail_on(&target, "http", &Value::Null), None);
    assert_eq!(root.bail_on(&target, "http", &Value::Null), None);
    let (tx, rx) = mpsc::channel();
    let caller = peer
        .inject(Inject::none(), move |ctx| {
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let ctx = rx.try_recv().unwrap();
    assert_eq!(
        ctx.bail_on(&target, "http", &Value::Null),
        Some(json!(caller.id()))
    );
    assert_eq!(
        ctx.bail_on(&target, "http", &Value::Null),
        Some(json!("second"))
    );
    caller.dispose();
    assert_eq!(ctx.bail_on(&target, "http", &Value::Null), None);
    target.dispose();
    assert_eq!(peer.bail_on(&target, "http", &Value::Null), None);
}

#[test]
fn targeted_events_leave_registry_hooks_and_rpc_subscriptions_alone() {
    let root = Context::new();
    let owner = root
        .provide(&["api", "definition"], |ctx| {
            ctx.set_rpc_event(
                "api",
                json!({"$rpc":{"event":"request"}}),
                |_, _| Some(json!("rpc")),
                |_, _| async { Some(json!({"ok":true, "value":"rpc"})) },
            )?;
            ctx.set("definition", Arc::new(json!({})))?;
            ctx.on("request", |_, _| Some(json!("listener")))?;
            ctx.service_events()
                .on("service", |_, _| Some(json!("registry")))?;
            Ok(())
        })
        .unwrap();
    let definition = root.bind_service("definition").unwrap();
    assert_eq!(
        definition.bail("request", &Value::Null),
        Some(json!("listener"))
    );
    assert_eq!(
        root.bail_on(&owner, "request", &Value::Null),
        Some(json!("listener"))
    );
    assert_eq!(root.bail_on(&owner, "internal/service", &Value::Null), None);
    assert_eq!(definition.bail("internal/service", &Value::Null), None);
    assert_eq!(
        root.bind_rpc("api")
            .unwrap()
            .call_blocking("get", Value::Null)
            .unwrap(),
        "rpc"
    );
    owner.dispose();
}

#[test]
fn a_ready_execution_can_answer_during_a_handled_update() {
    let root = Context::new();
    let (send, seen) = mpsc::channel();
    let owner = root
        .provide(&["api"], move |ctx| {
            ctx.set("api", Arc::new(42u32))?;
            ctx.on("query", |_, _| Some(json!("ready")))?;
            let send = send.clone();
            ctx.fiber_events().middleware("update", move |ctx, _, _| {
                let caller = ctx.root();
                let bound = caller.isolate("query").bind_service("api").unwrap();
                send.send((
                    caller.bail_on(&ctx.fiber(), "query", &Value::Null),
                    bound.bail("query", &Value::Null),
                ))
                .unwrap();
                Ok(Value::Null)
            })?;
            Ok(())
        })
        .unwrap();
    owner.update(json!({"updated": true})).unwrap();
    assert_eq!(
        seen.try_recv().unwrap(),
        (Some(json!("ready")), Some(json!("ready")))
    );
    owner.dispose();
}

#[test]
fn blocking_rpc_refuses_the_executor_and_never_rebinds() {
    let root = Context::new();
    let owner = root
        .provide(&["rpc"], |ctx| {
            ctx.set_rpc(
                "rpc",
                Arc::new(|_, _, args| Box::pin(async move { Ok(args) })),
            )?;
            Ok(())
        })
        .unwrap();
    let service = root.bind_service("rpc").unwrap();
    let rpc = service.rpc().unwrap();
    assert_eq!(rpc.call_blocking("echo", json!(42)).unwrap(), 42);
    let (tx, rx) = mpsc::channel();
    let client = rpc.clone();
    root.spawn("rpc", async move {
        tx.send(client.call_blocking("echo", Value::Null)).unwrap();
    })
    .unwrap();
    let error = rx.recv_timeout(TIMEOUT).unwrap().unwrap_err();
    assert!(error.to_string().contains("executor"));
    owner.restart().unwrap();
    assert!(service.rpc().is_none());
    let stale = rpc.call_blocking("echo", Value::Null).unwrap_err();
    assert!(stale.source().is::<StaleRpcBinding>());
    owner.dispose();
}
