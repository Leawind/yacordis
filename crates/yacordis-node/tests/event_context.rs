//! Real worker coverage of event context identity and caller-owned resources.

use std::sync::{Arc, mpsc};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::{Context, FiberHandle};
use yacordis_node::{NodeLoader, NodeOptions, UnloadError};

mod common;
use common::{TempPluginDir, block_on};

fn branch(root: &Context, tag: &'static str) -> (Context, FiberHandle) {
    let (tx, rx) = mpsc::channel();
    let handle = root
        .isolate("tenant")
        .provide(&["tenant"], move |ctx| {
            ctx.set("tenant", Arc::new(json!(tag)))?;
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    (rx.recv_timeout(Duration::from_secs(3)).unwrap(), handle)
}

#[test]
fn dead_process_releases_caller_callbacks_even_after_plugin_disposal() {
    let dir = TempPluginDir::new("caller-retire");
    let entry = dir.write(
        "callbacks.mjs",
        r#"
export function apply(ctx) {
  ctx.on('attach', async (_, caller) => {
    const view=caller.isolate('other')
    await view.on('later', () => 42)
    await view.once('unused', () => 42)
    await view.middleware('inc', (n, next) => next(n+1))
    await view.effect(() => () => {})
    await view.effect(() => {})
    await view.setRpc('tenant', {ping(){return 42}})
    return true
  })
}
"#,
    );
    let (tx, closed) = mpsc::channel();
    let options = NodeOptions::default().with_on_disconnect(Arc::new(move |_| {
        let _ = tx.send(());
    }));
    let root = Context::new();
    let (source, owner) = branch(&root, "owner");
    let (peer, other) = branch(&root, "other");
    let host = NodeLoader::load_with_options(entry, &options).unwrap();
    let plugin = host.install(&root, Value::Null).unwrap();
    assert_eq!(
        block_on(source.serial("attach", &Value::Null)),
        Some(json!(true))
    );
    block_on(plugin.dispose_async());
    assert!(matches!(
        host.unload(),
        Err(UnloadError::CallerRegistrationsAlive { .. })
    ));
    assert_eq!(source.bail("later", &Value::Null), Some(json!(42)));
    assert_eq!(source.waterfall("inc", json!(1), |x| x).unwrap(), 2);
    let rpc = source.bind_rpc("tenant").unwrap();
    assert_eq!(block_on(rpc.call("ping", Value::Null)).unwrap(), 42);
    assert!(
        host.load_module(dir.write("close.mjs", "process.exit(91)"))
            .is_err()
    );
    closed.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(owner.is_active());
    assert!(!rpc.is_current());
    assert!(!source.has("tenant"));
    assert_eq!(*peer.get::<Value>("tenant").unwrap(), "other");
    assert_eq!(source.bail("later", &Value::Null), None);
    assert_eq!(source.bail("unused", &Value::Null), None);
    assert_eq!(source.waterfall("inc", json!(1), |x| x).unwrap(), 1);
    assert_eq!(host.resource_counts(), (0, 0));
    host.unload().unwrap();
    source.set("tenant", Arc::new(json!("back"))).unwrap();
    assert_eq!(*source.get::<Value>("tenant").unwrap(), "back");
    owner.dispose();
    other.dispose();
}

#[test]
fn host_drop_revokes_caller_resources_even_if_log_delivery_panics() {
    let dir = TempPluginDir::new("caller-drop");
    let entry = dir.write(
        "drop.mjs",
        r#"
export function apply(ctx) {
  ctx.on('attach', async (_, caller) => {
    await caller.log('error', 'broken sink')
    await caller.setRpc('tenant', { ping() { return 1 } })
    await caller.on('shared', () => 2)
    return true
  })
}
"#,
    );
    let (tx, rx) = mpsc::channel();
    let mut options = NodeOptions::default();
    options.ipc.log_sink = Some(Arc::new(move |_, _, message| {
        if message == "broken sink" {
            let _ = tx.send(());
            panic!("simulated sink failure");
        }
    }));
    let root = Context::new();
    let (source, owner) = branch(&root, "owner");
    let host = NodeLoader::load_with_options(entry, &options).unwrap();
    let plugin = host.install(&root, Value::Null).unwrap();
    assert_eq!(source.bail("attach", &Value::Null), Some(json!(true)));
    rx.recv_timeout(Duration::from_secs(3)).unwrap();
    source.on("shared", |_, _| Some(json!(3))).unwrap();
    block_on(plugin.dispose_async());
    assert_eq!(source.bail("shared", &Value::Null), Some(json!(2)));
    assert!(source.bind_rpc("tenant").is_some());
    drop(host);
    assert_eq!(source.bail("shared", &Value::Null), Some(json!(3)));
    assert!(!source.has("tenant"));
    assert!(owner.is_active());
    owner.dispose();
}

#[test]
fn disconnect_while_caller_rpc_is_being_published_retires_late_registration() {
    let dir = TempPluginDir::new("caller-publish");
    let entry = dir.write(
        "race.mjs",
        r#"
export function apply(ctx) {
  ctx.on('attach',async (_, caller) => {
    await caller.setRpc('tenant', { ping() { return 42 } })
    return true
  })
}
"#,
    );
    let (tx, closed) = mpsc::channel();
    let opts = NodeOptions::default().with_on_disconnect(Arc::new(move |_| {
        let _ = tx.send(());
    }));
    let root = Context::new();
    let (source, owner) = branch(&root, "owner");
    let host = NodeLoader::load_with_options(entry, &opts).unwrap();
    let plugin = host.install(&root, Value::Null).unwrap();
    let (entered, seen) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let (withdraw, withdrawn) = mpsc::channel();
    let gate = std::sync::Mutex::new(gate);
    source
        .service_events()
        .once("publication", move |_, _| {
            let _ = entered.send(());
            let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(5));
            None
        })
        .unwrap();
    source
        .service_events()
        .on("publication", move |ctx, _| {
            if !ctx.has("tenant") {
                let _ = withdraw.send(());
            }
            None
        })
        .unwrap();
    std::thread::scope(|scope| {
        let op = scope.spawn(|| source.bail("attach", &Value::Null));
        seen.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(source.bind_rpc("tenant").is_some());
        assert!(
            host.load_module(dir.write("close.mjs", "process.exit(92)"))
                .is_err()
        );
        assert!(!host.is_alive());
        // Withdrawal must not wait for the original publication observer.
        withdrawn.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(source.bind_rpc("tenant").is_none());
        release.send(()).unwrap();
        assert_eq!(op.join().unwrap(), None);
    });
    closed.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(plugin.is_disposed());
    assert!(owner.is_active());
    assert!(!source.has("tenant"));
    assert_eq!(host.resource_counts(), (0, 0));
    host.unload().unwrap();
    owner.dispose();
}

#[test]
fn dead_session_with_a_pending_call_cannot_revoke_a_successor_with_identical_metadata() {
    let dir = TempPluginDir::new("caller-successor");
    let entry = dir.write(
        "rpc.mjs",
        r#"
export function apply(ctx, version) {
  ctx.on(version, async (_, caller) => {
    await caller.setRpc('tenant', {
      version() { return version },
      async hang() {
        await ctx.emit('entered')
        return new Promise(() => {})
      }
    }, { event: 'rpc/shared' })
    return true
  })
}
"#,
    );
    let root = Context::new();
    let (source, owner) = branch(&root, "owner");
    let (enter, entered) = mpsc::channel();
    root.on("entered", move |_, _| {
        let _ = enter.send(());
        None
    })
    .unwrap();
    let (notify, closed) = mpsc::channel();
    let opts = NodeOptions::default()
        .with_call_timeout(Duration::from_secs(10))
        .with_on_disconnect(Arc::new(move |_| {
            let _ = notify.send(());
        }));
    let old = NodeLoader::load_with_options(&entry, &opts).unwrap();
    let new = NodeLoader::load_with_options(entry, &NodeOptions::default()).unwrap();
    let first = old.install(&root, json!("old")).unwrap();
    let second = new.install(&root, json!("new")).unwrap();
    assert_eq!(source.bail("old", &Value::Null), Some(json!(true)));
    let rpc = source.bind_rpc("tenant").unwrap();
    let metadata = source.get::<Value>("tenant").unwrap();
    let successor = std::thread::scope(|scope| {
        let blocked = scope.spawn(|| rpc.call_blocking("hang", Value::Null));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(source.bail("new", &Value::Null), Some(json!(true)));
        assert_eq!(source.get::<Value>("tenant").unwrap(), metadata);
        let successor = source.bind_rpc("tenant").unwrap();
        assert!(!rpc.is_current());
        assert!(
            old.load_module(dir.write("close.mjs", "process.exit(93)"))
                .is_err()
        );
        assert!(blocked.join().unwrap().is_err());
        successor
    });
    closed.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(first.is_disposed());
    assert_eq!(old.resource_counts(), (0, 0));
    old.unload().unwrap();
    assert!(second.is_active());
    assert_eq!(
        successor.call_blocking("version", Value::Null).unwrap(),
        "new"
    );
    drop(new);
    assert!(owner.is_active());
    assert!(!source.has("tenant"));
    owner.dispose();
}

#[test]
fn registration_and_dispatch_views_survive_nested_and_concurrent_frames() {
    let dir = TempPluginDir::new("event-views");
    let entry = dir.write("views.mjs", r#"
export const provides = ['inspect']
export function apply(ctx) {
  const view = async caller => [await ctx.get('tenant'), await caller.get('tenant'), ctx.caller === caller]
  ctx.on('view', (_, caller) => view(caller))
  ctx.once('once', (_, caller) => view(caller))
  ctx.setRpc('inspect', { view() { return view(this.caller) } })
  ctx.on('nested', async (_, caller) => [
    await ctx.serial('view'), await caller.bail('view'), await view(caller),
  ])
  let previous
  ctx.middleware('flow', async (v, next, caller) => {
    if (previous) {
      try { await previous('stale'); return 'crossed frames' } catch {}
    }
    previous = next
    return [await next(v), await view(caller)]
  })
  let count = 0, release
  const gate = new Promise(resolve => { release = resolve })
  ctx.on('concurrent', async (_, caller) => {
    if (++count === 2) release()
    await gate
    return view(caller)
  })
  let timer
  ctx.on('schedule', () => {
    timer = new Promise(resolve => setImmediate(() => resolve(ctx.caller === undefined)))
  })
  ctx.on('timer', () => timer)
}
"#);
    let root = Context::new();
    let (owner, a) = branch(&root, "owner");
    let (left, b) = branch(&root, "left");
    let (right, c) = branch(&root, "right");
    let options = NodeOptions::default().with_call_timeout(Duration::from_secs(5));
    let host = NodeLoader::load_with_options(entry, &options).unwrap();
    let plugin = host.install(&owner, Value::Null).unwrap();
    let left_view = json!(["owner", "left", true]);
    let right_view = json!(["owner", "right", true]);
    assert_eq!(left.bail("once", &Value::Null), Some(left_view.clone()));
    assert_eq!(right.bail("once", &Value::Null), None);
    assert_eq!(
        left.waterfall("flow", json!(1), |v| v).unwrap(),
        json!([1, left_view])
    );
    block_on(async {
        assert_eq!(
            right
                .waterfall_async("flow", json!(2), |v| v)
                .await
                .unwrap(),
            json!([2, right_view])
        );
        assert_eq!(
            left.serial("nested", &Value::Null).await.unwrap(),
            json!([["owner", "owner", true], left_view, left_view])
        );
        assert_eq!(
            right
                .call_rpc("inspect", "view", Value::Null)
                .await
                .unwrap(),
            right_view
        );
        left.parallel("schedule", &Value::Null).await;
        assert_eq!(right.serial("timer", &Value::Null).await, Some(json!(true)));
    });
    std::thread::scope(|scope| {
        let first = scope.spawn(|| left.bail("concurrent", &Value::Null));
        let second = block_on(right.serial("concurrent", &Value::Null));
        assert_eq!(first.join().unwrap(), Some(left_view));
        assert_eq!(second, Some(right_view));
    });
    plugin.dispose();
    assert_eq!(host.resource_counts(), (0, 0));
    host.unload().unwrap();
    for handle in [a, b, c] {
        handle.dispose();
    }
}

#[test]
fn callbacks_registered_on_a_derived_caller_keep_their_view_until_disposal() {
    let dir = TempPluginDir::new("caller-lease");
    let entry = dir.write(
        "leases.mjs",
        r#"
export function apply(ctx) {
  let off, disposed
  ctx.on('attach', async (kind, caller) => {
    const derived = caller.isolate('hidden')
    const read = async (_, nextCaller) => [
      await caller.get('tenant'), await derived.get('tenant'), await derived.has('hidden'),
      await nextCaller.get('tenant'), derived.caller === nextCaller,
    ]
    if (kind === 'on') off = await derived.on('later', read)
    if (kind === 'once') await derived.once('later', read)
    if (kind === 'child') {
      const child = await derived.use({ apply(inner) { inner.on('later', read) } })
      off = () => child.dispose()
    }
    if (kind === 'effect') {
      off = await derived.effect(() => async () => { disposed = await derived.get('tenant') })
    }
    if (kind === 'middleware') {
      off = await derived.middleware('later', (args, next, current) => read(args, current))
    }
    if (kind === 'failed') await derived.setRpc('undeclared', { f() {} })
    return true
  })
  ctx.on('off', async () => [await off(), disposed ?? null])
}
"#,
    );
    let root = Context::new();
    let (source, owner) = branch(&root, "source");
    let (other, dispatcher) = branch(&root, "other");
    let hidden = root
        .provide(&["hidden"], |ctx| {
            ctx.set("hidden", Arc::new(json!(true)))?;
            Ok(())
        })
        .unwrap();
    let host = NodeLoader::load_file(entry).unwrap();
    let plugin = host.install(&root, Value::Null).unwrap();
    let baseline = host.resource_counts();
    let expected = json!(["source", "source", false, "other", true]);
    block_on(async {
        for _ in 0..3 {
            assert_eq!(source.bail("attach", &json!("once")), Some(json!(true)));
            assert_eq!(
                other.serial("later", &Value::Null).await,
                Some(expected.clone())
            );
            assert_eq!(
                host.resource_counts(),
                baseline,
                "one-shot callback released"
            );
        }
        for kind in ["on", "child", "middleware"] {
            assert_eq!(
                source.serial("attach", &json!(kind)).await,
                Some(json!(true))
            );
            let result = if kind != "middleware" {
                other.bail("later", &Value::Null).unwrap()
            } else {
                other
                    .waterfall_async("later", Value::Null, |v| v)
                    .await
                    .unwrap()
            };
            assert_eq!(result, expected);
            assert_eq!(
                root.serial("off", &Value::Null).await,
                Some(json!([true, null]))
            );
            assert_eq!(host.resource_counts(), baseline, "early disposal of {kind}");
        }
        assert_eq!(source.serial("attach", &json!("failed")).await, None);
        assert_eq!(host.resource_counts(), baseline, "rejected registration");
        assert_eq!(
            source.serial("attach", &json!("effect")).await,
            Some(json!(true))
        );
        assert_eq!(
            root.serial("off", &Value::Null).await,
            Some(json!([true, "source"]))
        );
        assert_eq!(host.resource_counts(), baseline, "disposer completed");
        assert_eq!(
            source.serial("attach", &json!("on")).await,
            Some(json!(true))
        );
        plugin.dispose_async().await;
        assert!(matches!(
            host.unload_async().await,
            Err(UnloadError::CallerRegistrationsAlive { count: 1 })
        ));
        assert_eq!(other.serial("later", &Value::Null).await, Some(expected));
        owner.dispose_async().await;
        assert_eq!(other.serial("later", &Value::Null).await, None);
        assert_eq!(host.resource_counts(), (0, 0));
        host.unload_async().await.unwrap();
    });
    dispatcher.dispose();
    hidden.dispose();
}

#[test]
fn caller_rpc_replacement_and_rejected_registrations_release_callbacks() {
    let dir = TempPluginDir::new("caller-rpc");
    let entry = dir.write("caller-rpc.mjs", r#"
export function apply(ctx) {
  let stale, callback
  ctx.on('expose', async (_, caller) => {
    const local = caller.isolate('other')
    stale = local
    await local.setRpc('shared', {
      async view() {
        return [await this.ctx.get('tenant'), await this.caller.get('tenant'), this.ctx.caller === this.caller]
      },
    })
    return true
  })
  ctx.on('expired', async () => {
    const listener = () => 'unreachable'
    callback = new WeakRef(listener)
    await stale.on('never', listener)
  })
  ctx.on('collected', async () => {
    await new Promise(resolve => setImmediate(resolve))
    global.gc()
    return callback.deref() === undefined
  })
}
"#);
    let root = Context::new();
    let (local, a) = branch(&root, "local");
    let (other, b) = branch(&root, "other");
    let (tx, rx) = mpsc::channel();
    let provider = local
        .provide(&["shared"], move |ctx| {
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let source = rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let options = NodeOptions::default().with_node_arg("--expose-gc");
    let host = NodeLoader::load_with_options(entry, &options).unwrap();
    let plugin = host.install(&root, Value::Null).unwrap();
    let baseline = host.resource_counts();
    assert_eq!(source.bail("expose", &Value::Null), Some(json!(true)));
    assert_eq!(
        block_on(other.call_rpc("shared", "view", Value::Null)).unwrap(),
        json!(["local", "other", true])
    );
    source.set("shared", Arc::new(json!(42))).unwrap();
    assert_eq!(host.resource_counts(), baseline, "RPC publication replaced");
    assert_eq!(root.bail("expired", &Value::Null), None);
    assert_eq!(root.bail("collected", &Value::Null), Some(json!(true)));
    assert_eq!(root.bail("never", &Value::Null), None);
    plugin.dispose();
    host.unload().unwrap();
    for handle in [provider, a, b] {
        handle.dispose();
    }
}
