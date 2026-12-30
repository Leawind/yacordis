//! Targeted dispatch must not fall through to another component or execution.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

const TIMEOUT: Duration = Duration::from_secs(5);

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
