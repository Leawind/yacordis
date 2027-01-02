use std::future::Future;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Waker};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::{ComponentError, Context, FiberState, Schema};
use yacordis_loader::blobs::{self, HostBlob};
use yacordis_node::{IpcError, IpcOptions, NodeLoader, NodeOptions, NodeWorker, UnloadError};

// `yacordis_loader::live_blobs()` is a process-global counter; serialize tests
// that mint or assert zero live blobs so parallel test threads do not race.
static BLOB_TEST_LOCK: Mutex<()> = Mutex::new(());

mod common;
use common::{TempPluginDir, block_on};

#[test]
fn detect_node_reports_version() {
    let info = NodeLoader::detect_node(None).expect("node must be installed");
    assert!(
        info.version.starts_with('v'),
        "unexpected node version: {}",
        info.version
    );
}

#[test]
fn all_four_export_shapes_and_standard_schema_config() {
    let dir = TempPluginDir::new("shapes");

    // 1. Named module exports
    let f_module = dir.write(
        "module_shape.mjs",
        r#"
export const name = 'shape-module'
export const provides = ['shape/module']
export function apply(ctx, config) {
  ctx.set('shape/module', { greeting: config.greeting })
}
"#,
    );

    // 2. defineComponent object (importing '@yacordis/sdk' without node_modules)
    let f_object = dir.write(
        "object_shape.mjs",
        r#"
import { defineComponent } from '@yacordis/sdk'

export default defineComponent({
  name: 'shape-object',
  provides: ['shape/object'],
  Config: {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate(value) {
        const count = value && typeof value.count === 'number' ? value.count : 3
        if (count < 0) return { issues: [{ path: ['count'], message: 'must be >= 0' }] }
        return { value: { count } }
      },
    },
  },
  apply(ctx, config) {
    ctx.set('shape/object', { count: config.count })
  },
})
"#,
    );

    // 3. Default function component
    let f_fn = dir.write(
        "fn_shape.mjs",
        r#"
export default function shapeFn(ctx, config) {
  ctx.set('shape/fn', { ok: true, tag: config.tag })
}
Object.defineProperty(shapeFn, 'name', { value: 'shape-fn' })
shapeFn.provides = ['shape/fn']
"#,
    );

    // 4. Default class component
    let f_cls = dir.write(
        "cls_shape.mjs",
        r#"
export default class ShapeClass {
  static name = 'shape-class'
  static provides = ['shape/class']
  constructor(ctx, config) {
    ctx.set('shape/class', { label: config.label })
  }
}
"#,
    );

    let ctx = Context::new();
    let h_module = NodeLoader::load_file(&f_module).expect("load module");
    let h_object = NodeLoader::load_file(&f_object).expect("load object");
    let h_fn = NodeLoader::load_file(&f_fn).expect("load fn");
    let h_cls = NodeLoader::load_file(&f_cls).expect("load class");

    let fm = h_module.install(&ctx, json!({ "greeting": "hi" })).unwrap();
    let fo = h_object.install(&ctx, json!({})).unwrap();
    let ff = h_fn.install(&ctx, json!({ "tag": "alpha" })).unwrap();
    let fc = h_cls.install(&ctx, json!({ "label": "cls" })).unwrap();

    assert_eq!(fm.state(), FiberState::Active);
    assert_eq!(fo.state(), FiberState::Active);
    assert_eq!(ff.state(), FiberState::Active);
    assert_eq!(fc.state(), FiberState::Active);

    assert_eq!(
        *ctx.get::<Value>("shape/module").unwrap(),
        json!({ "greeting": "hi" })
    );
    assert_eq!(
        *ctx.get::<Value>("shape/object").unwrap(),
        json!({ "count": 3 })
    );
    assert_eq!(
        *ctx.get::<Value>("shape/fn").unwrap(),
        json!({ "ok": true, "tag": "alpha" })
    );
    assert_eq!(
        *ctx.get::<Value>("shape/class").unwrap(),
        json!({ "label": "cls" })
    );

    // Standard Schema rejection leaves fiber Failed with zero side effects.
    let f_bad = h_object
        .install(&ctx.isolate("shape/object"), json!({ "count": -1 }))
        .unwrap();
    assert_eq!(f_bad.state(), FiberState::Failed);
    assert!(
        f_bad.error().unwrap_or_default().contains("must be >= 0"),
        "expected schema error, got {:?}",
        f_bad.error()
    );

    f_bad.dispose();
    fm.dispose();
    fo.dispose();
    ff.dispose();
    fc.dispose();
    h_module.unload().unwrap();
    h_object.unload().unwrap();
    h_fn.unload().unwrap();
    h_cls.unload().unwrap();
}

#[test]
fn native_typescript_component_loads_and_runs() {
    let dir = TempPluginDir::new("ts");
    let entry = dir.write(
        "plugin.ts",
        r#"
import { defineComponent, type Context } from '@yacordis/sdk'

interface Config {
  answer: number
}

export default defineComponent({
  name: 'ts-plugin',
  provides: ['ts/answer'],
  apply(ctx: Context, config: Config) {
    ctx.set('ts/answer', { value: config.answer })
  },
})
"#,
    );

    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).expect("load native .ts plugin");
    let fiber = host.install(&ctx, json!({ "answer": 42 })).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("ts/answer").unwrap(),
        json!({ "value": 42 })
    );
    fiber.dispose();
    host.unload().unwrap();
}

#[test]
fn reactive_inject_and_dependency_cycle_diagnostics() {
    let dir = TempPluginDir::new("inject");
    let consumer_path = dir.write(
        "consumer.mjs",
        r#"
export const name = 'consumer'
export const inject = ['database']
export const provides = ['app']
export function apply(ctx) {
  ctx.set('app', { ready: true })
}
"#,
    );
    let cyc_a = dir.write(
        "cyc_a.mjs",
        r#"
export const name = 'cyc-a'
export const inject = ['svc-b']
export const provides = ['svc-a']
export function apply() {}
"#,
    );
    let cyc_b = dir.write(
        "cyc_b.mjs",
        r#"
export const name = 'cyc-b'
export const inject = ['svc-a']
export const provides = ['svc-b']
export function apply() {}
"#,
    );

    let ctx = Context::new();
    let consumer = NodeLoader::load_file(&consumer_path).unwrap();
    let f_consumer = consumer.install(&ctx, json!({})).unwrap();
    assert_eq!(f_consumer.state(), FiberState::Pending);
    assert!(!ctx.has("app"));

    let db = ctx
        .provide(&["database"], |c| {
            c.set("database", Arc::new(json!({ "url": "mem://" })))?;
            Ok(())
        })
        .unwrap();
    ctx.quiesce();
    assert_eq!(f_consumer.state(), FiberState::Active);
    assert_eq!(*ctx.get::<Value>("app").unwrap(), json!({ "ready": true }));

    db.dispose();
    assert_eq!(f_consumer.state(), FiberState::Pending);
    assert!(!ctx.has("app"));

    // Verify provides participates in cycle diagnostics.
    let ha = NodeLoader::load_file(&cyc_a).unwrap();
    let hb = NodeLoader::load_file(&cyc_b).unwrap();
    let fa = ha.install(&ctx, json!({})).unwrap();
    let fb = hb.install(&ctx, json!({})).unwrap();
    let cycles = ctx.dependency_cycles();
    assert!(
        !cycles.is_empty(),
        "expected cycle diagnostic between cyc-a and cyc-b"
    );

    fa.dispose();
    fb.dispose();
    f_consumer.dispose();
    ha.unload().unwrap();
    hb.unload().unwrap();
    consumer.unload().unwrap();
}

#[test]
fn optimistic_rollback_on_throw_and_host_schema_rejection() {
    let dir = TempPluginDir::new("rollback");
    let throwing = dir.write(
        "throw.mjs",
        r#"
export const name = 'throwing'
export const provides = ['partial/svc']
export function apply(ctx) {
  ctx.set('partial/svc', { leaked: true })
  ctx.on('ping', () => 'pong')
  throw new Error('boom during apply')
}
"#,
    );
    let schema_fail = dir.write(
        "schema_fail.mjs",
        r#"
export const name = 'schema-fail'
export const provides = ['first/ok', 'gated/svc']
export function apply(ctx) {
  ctx.set('first/ok', { ok: true })
  // Deliberately unawaited optimistic write rejected by host provide_schema.
  ctx.set('gated/svc', { count: 'not-a-number' })
}
"#,
    );

    let ctx = Context::new();
    ctx.provide_schema(
        "gated/svc",
        Schema::object().req("count", Schema::integer()).build(),
    )
    .unwrap();

    let h_throw = NodeLoader::load_file(&throwing).unwrap();
    let f_throw = h_throw.install(&ctx, json!({})).unwrap();
    assert_eq!(f_throw.state(), FiberState::Failed);
    assert!(
        f_throw
            .error()
            .unwrap_or_default()
            .contains("boom during apply")
    );
    assert!(!ctx.has("partial/svc"));
    assert!(ctx.bail("ping", &json!(null)).is_none());

    let h_schema = NodeLoader::load_file(&schema_fail).unwrap();
    let f_schema = h_schema.install(&ctx, json!({})).unwrap();
    assert_eq!(f_schema.state(), FiberState::Failed);
    assert!(
        !ctx.has("first/ok"),
        "earlier optimistic write must roll back when a later one fails"
    );
    assert!(!ctx.has("gated/svc"));

    f_throw.dispose();
    f_schema.dispose();
    h_throw.unload().unwrap();
    h_schema.unload().unwrap();
}

#[test]
fn nested_effects_reverse_order_and_apply_return_disposer() {
    let dir = TempPluginDir::new("effects");
    let entry = dir.write(
        "effects.mjs",
        r#"
export const name = 'nested-effects'
export function apply(ctx) {
  ctx.effect('outer', () => {
    ctx.emit('trace', 'outer:setup')
    ctx.effect('inner', () => {
      ctx.emit('trace', 'inner:setup')
      return () => {
        ctx.emit('trace', 'inner:dispose')
      }
    })
    return () => {
      ctx.emit('trace', 'outer:dispose')
    }
  })
  ctx.effect('second', () => {
    ctx.emit('trace', 'second:setup')
    return () => {
      ctx.emit('trace', 'second:dispose')
    }
  })
  return () => {
    ctx.emit('trace', 'apply:dispose')
  }
}
"#,
    );

    let ctx = Context::new();
    let trace = Arc::new(Mutex::new(Vec::<String>::new()));
    let trace_clone = Arc::clone(&trace);
    ctx.on("trace", move |_, args| {
        if let Some(s) = args.as_str() {
            trace_clone.lock().unwrap().push(s.to_owned());
        }
        None
    })
    .unwrap();

    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);

    fiber.dispose();
    assert_eq!(
        *trace.lock().unwrap(),
        vec![
            "outer:setup",
            "inner:setup",
            "second:setup",
            "apply:dispose",
            "second:dispose",
            "outer:dispose",
            "inner:dispose",
        ]
    );
    host.unload().unwrap();
}

#[test]
fn async_bail_reentrant_emit_and_concurrent_threads() {
    let dir = TempPluginDir::new("concurrency");
    let entry = dir.write(
        "worker.mjs",
        r#"
export const name = 'concurrent-worker'
export function apply(ctx) {
  ctx.on('compute', async (args) => {
    await new Promise((r) => setTimeout(r, args.delay_ms))
    ctx.emit('progress', { id: args.id })
    const mult = await ctx.bail('factor', { id: args.id })
    return { id: args.id, result: args.value * (mult ?? 1) }
  })
}
"#,
    );

    let ctx = Context::new();
    let seen_progress = Arc::new(Mutex::new(Vec::<i64>::new()));
    let sp = Arc::clone(&seen_progress);
    ctx.on("progress", move |_, args| {
        sp.lock().unwrap().push(args["id"].as_i64().unwrap());
        None
    })
    .unwrap();
    ctx.on("factor", |_, _args| Some(json!(10))).unwrap();

    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);

    let mut joins = Vec::new();
    for i in 1..=6i64 {
        let c = ctx.clone();
        joins.push(std::thread::spawn(move || {
            let delay = (7 - i) * 10;
            c.bail(
                "compute",
                &json!({ "id": i, "value": i, "delay_ms": delay }),
            )
            .expect("bail reply")
        }));
    }

    for (idx, join) in joins.into_iter().enumerate() {
        let i = (idx + 1) as i64;
        let reply = join.join().expect("thread join");
        assert_eq!(reply["id"], json!(i));
        assert_eq!(reply["result"], json!(i * 10));
    }
    assert_eq!(seen_progress.lock().unwrap().len(), 6);

    fiber.dispose();
    host.unload().unwrap();
}

#[test]
fn isolate_intercept_inject_and_child_components() {
    let dir = TempPluginDir::new("scoping");
    let entry = dir.write(
        "scoping.mjs",
        r#"
export const name = 'scoping'
export const provides = ['cfg']
export function apply(ctx) {
  ctx.set('cfg', { host: 'localhost', port: 80 })
  ctx.intercept('cfg', { port: 8080 })

  const iso = ctx.isolate('secret')
  iso.use({
    provides: ['secret'],
    apply(inner) { inner.set('secret', { token: 'isolated-only' }) },
  })
  iso.on('isolated/read', async () => await iso.get('secret'))

  ctx.use({
    inject: ['late-dep'],
    provides: ['late-result'],
    async apply(inner) {
      const dep = await inner.get('late-dep')
      inner.set('late-result', { from: dep.name })
    },
  })

  ctx.use({
    name: 'child',
    inject: ['cfg'],
    provides: ['child-seen'],
    async apply(childCtx) {
      const cfg = await childCtx.get('cfg')
      const secretHere = await childCtx.get('secret')
      childCtx.set('child-seen', { port: cfg.port, hasSecret: secretHere !== undefined })
    },
  })

  return async () => {}
}
"#,
    );

    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);

    assert_eq!(
        *ctx.get::<Value>("child-seen").unwrap(),
        json!({ "port": 8080, "hasSecret": false })
    );
    assert!(!ctx.has("secret"));
    assert_eq!(
        ctx.bail("isolated/read", &Value::Null),
        Some(json!({"token": "isolated-only"}))
    );
    assert!(!ctx.has("late-result"));

    let late = ctx
        .provide(&["late-dep"], |c| {
            c.set("late-dep", Arc::new(json!({ "name": "late" })))?;
            Ok(())
        })
        .unwrap();
    ctx.quiesce();
    assert_eq!(
        *ctx.get::<Value>("late-result").unwrap(),
        json!({ "from": "late" })
    );

    late.dispose();
    assert!(!ctx.has("late-result"));
    fiber.dispose();
    assert!(!ctx.has("child-seen"));
    host.unload().unwrap();
}

#[test]
fn symbol_isolation_spans_branches_and_reloads_but_never_guest_sessions() {
    let dir = TempPluginDir::new("shared-isolation");
    let entry = dir.write(
        "scope.mjs",
        r#"
const local = Symbol('db')
export async function apply(ctx, role) {
  const db = ctx.isolate('db', local)
  const cache = ctx.isolate('cache', Symbol.for('cache'))
  if (role === 'provider') {
    await db.isolate('cache', Symbol.for('cache')).use({
      provides: ['db', 'cache'],
      apply(child) {
        child.set('db', 'private')
        child.set('cache', 'worker')
      },
    })
    await ctx.isolate('cache').use({
      provides: ['cache'],
      apply(child) { child.set('cache', 'fresh') },
    })
    return
  }
  const result = {
    db: await db.get('db') ?? null,
    cache: await cache.get('cache') ?? null,
    other: await ctx.isolate('db', Symbol('db')).has('db'),
    fresh: await ctx.isolate('cache').has('cache'),
    inherited: await db.has('cache'),
  }
  ctx.on('read/' + role, () => result)
}
"#,
    );
    let root = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    let module = host.load_module(&entry).unwrap();
    let other = NodeLoader::load_file(&entry).unwrap();
    block_on(async {
        let provider = host.install_async(&root, json!("provider")).await.unwrap();
        assert!(provider.is_active(), "{:?}", provider.error());
        assert!(!root.has("db") && !root.has("cache"));
        let reader = host.install_async(&root, json!("reader")).await.unwrap();
        let expected = json!({
            "db": "private", "cache": "worker", "other": false, "fresh": false, "inherited": false,
        });
        assert_eq!(
            root.serial("read/reader", &Value::Null).await,
            Some(expected.clone())
        );
        reader.update_async(json!("updated")).await.unwrap();
        assert_eq!(
            root.serial("read/updated", &Value::Null).await,
            Some(expected.clone())
        );
        // Another module in this worker only shares the registered symbol.
        let sibling = module.install_async(&root, json!("module")).await.unwrap();
        let mut expected = expected;
        expected["db"] = Value::Null;
        assert_eq!(
            root.serial("read/module", &Value::Null).await,
            Some(expected.clone())
        );
        // Both workers mint the same numeric IDs, including for Symbol.for.
        let outsider = other.install_async(&root, json!("outside")).await.unwrap();
        expected["cache"] = Value::Null;
        assert_eq!(
            root.serial("read/outside", &Value::Null).await,
            Some(expected)
        );
        outsider.dispose_async().await;
        sibling.dispose_async().await;
        reader.dispose_async().await;
        provider.dispose_async().await;
        assert_eq!(host.resource_counts(), (0, 0));
        drop(module);
        host.unload_async().await.unwrap();
        other.unload_async().await.unwrap();
    });
}

#[test]
fn same_rpc_event_dispatches_only_to_the_selected_symbol_group() {
    let dir = TempPluginDir::new("shared-isolation-rpc");
    let entry = dir.write(
        "identity.mjs",
        r#"
export const provides = ['answers']
export async function apply(ctx) {
  const groups = [Symbol('identity'), Symbol('identity')]
  for (const [index, group] of groups.entries()) {
    await ctx.isolate('identity', group).use({
      provides: ['identity'],
      apply(child) {
        child.setRpc('identity', { who() { return index } }, { event: 'identity/who' })
      },
    })
  }
  const answers = []
  for (const group of groups) {
    answers.push(await ctx.isolate('identity', group).service('identity').who())
  }
  ctx.set('answers', answers)
}
"#,
    );
    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    block_on(async {
        let handle = host.install_async(&ctx, Value::Null).await.unwrap();
        assert!(handle.is_active(), "{:?}", handle.error());
        assert_eq!(*ctx.get::<Value>("answers").unwrap(), json!([0, 1]));
        assert!(
            ctx.serial("identity/who", &json!({"method": "who"}))
                .await
                .is_none()
        );
        handle.dispose_async().await;
        host.unload_async().await.unwrap();
    });
}

#[test]
fn cross_language_blob_interop_and_zero_leak() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempPluginDir::new("blob");
    let entry = dir.write(
        "blob.mjs",
        r#"
export const name = 'blob-plugin'
export function apply(ctx) {
  ctx.on('invert', async (args) => {
    const input = await ctx.readBlob(args.data)
    if (!input) return { ok: false }
    const out = new Uint8Array(input.length)
    for (let i = 0; i < input.length; i++) {
      out[i] = input[i] ^ 0xff
    }
    const ref = await ctx.writeBlob(out)
    return { ok: true, out: ref }
  })
}
"#,
    );

    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();

    let payload = vec![0x00, 0x0f, 0x55, 0xaa, 0xf0, 0xff];
    let expected: Vec<u8> = payload.iter().map(|b| b ^ 0xff).collect();
    let host_blob = HostBlob::new(&ctx, payload).expect("publish host blob");

    let reply = ctx
        .bail("invert", &json!({ "data": host_blob.reference() }))
        .expect("invert reply");
    assert_eq!(reply["ok"], json!(true));
    let returned = blobs::take(&reply["out"]).expect("adopt returned blob");
    assert_eq!(returned.as_slice(), expected.as_slice());

    drop(returned);
    drop(host_blob);
    fiber.dispose();
    host.unload().unwrap();
    assert_eq!(yacordis_loader::live_blobs(), 0);
}

#[test]
fn background_timer_signal_abort_unload_refusal_and_clean_exit() {
    let dir = TempPluginDir::new("lifecycle");
    let entry = dir.write(
        "ticker.mjs",
        r#"
export const name = 'ticker'
export function apply(ctx) {
  let aborted = false
  const pending = new Set()
  const track = (promise) => {
    const settled = promise.catch(() => {})
    pending.add(settled)
    void settled.then(() => pending.delete(settled))
  }
  const timer = setInterval(() => {
    console.log('tick from console.log')
    track(ctx.emit('tick', { aborted }))
  }, 20)
  ctx.fiber.signal.addEventListener('abort', () => {
    aborted = true
    clearInterval(timer)
    track(ctx.emit('aborted', { aborted: true }))
  })
  ctx.effect(() => async () => {
    clearInterval(timer)
    while (pending.size > 0) {
      await Promise.all([...pending])
    }
  })
}
"#,
    );

    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logs_clone = Arc::clone(&logs);
    let mut opts = NodeOptions::default();
    opts.ipc.log_sink = Some(Arc::new(move |_level, _target, msg| {
        logs_clone.lock().unwrap().push(msg.to_owned());
    }));

    let ctx = Context::new();
    let ticks = Arc::new(Mutex::new(0usize));
    let ticks_clone = Arc::clone(&ticks);
    ctx.on("tick", move |_, _| {
        *ticks_clone.lock().unwrap() += 1;
        None
    })
    .unwrap();
    let aborted = Arc::new(Mutex::new(false));
    let aborted_clone = Arc::clone(&aborted);
    ctx.on("aborted", move |_, _| {
        *aborted_clone.lock().unwrap() = true;
        None
    })
    .unwrap();

    let host = NodeLoader::load_with_options(&entry, &opts).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();

    // Wait for at least one unsolicited background tick.
    let deadline = Instant::now() + Duration::from_secs(3);
    while *ticks.lock().unwrap() == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        *ticks.lock().unwrap() >= 1,
        "expected at least one background tick"
    );

    // console.log must not break IPC and should arrive in log_sink.
    let log_deadline = Instant::now() + Duration::from_secs(2);
    while !logs
        .lock()
        .unwrap()
        .iter()
        .any(|line| line.contains("tick from console.log"))
        && Instant::now() < log_deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("tick from console.log")),
        "expected console.log output in log_sink"
    );

    // Unloading while fiber is live must be refused.
    match host.unload() {
        Err(UnloadError::FibersAlive { fibers }) => {
            assert!(!fibers.is_empty());
        }
        other => panic!("expected UnloadError::FibersAlive, got {other:?}"),
    }
    assert!(!host.is_unloaded());

    fiber.dispose();
    assert!(
        *aborted.lock().unwrap(),
        "fiber.signal should abort on dispose"
    );

    host.unload().expect("clean unload after dispose");
    assert!(host.is_unloaded());
    // Idempotent second unload.
    host.unload().expect("second unload is idempotent");
}

#[test]
fn replace_in_swaps_node_components_in_place() {
    let dir = TempPluginDir::new("replace");
    let v1_path = dir.write(
        "v1.mjs",
        r#"
export const name = 'svc-v1'
export const provides = ['greeting']
export function apply(ctx, config) {
  ctx.set('greeting', { version: 1, who: config.who })
}
"#,
    );
    let v2_path = dir.write(
        "v2.mjs",
        r#"
export const name = 'svc-v2'
export const provides = ['greeting']
export function apply(ctx, config) {
  ctx.set('greeting', { version: 2, who: config.who })
}
"#,
    );

    let ctx = Context::new();
    let v1 = NodeLoader::load_file(&v1_path).unwrap();
    let v2 = NodeLoader::load_file(&v2_path).unwrap();

    let fiber = v1.install(&ctx, json!({ "who": "world" })).unwrap();
    let original_id = fiber.id();
    assert_eq!(
        *ctx.get::<Value>("greeting").unwrap(),
        json!({ "version": 1, "who": "world" })
    );

    let replaced = v1.replace_in(&ctx, &v2).expect("replace_in");
    assert_eq!(replaced.len(), 1);
    assert_eq!(replaced[0].id(), original_id);
    assert_eq!(
        *ctx.get::<Value>("greeting").unwrap(),
        json!({ "version": 2, "who": "world" })
    );

    // v1 no longer owns the fiber, so v1 can unload cleanly while v2 stays live.
    v1.unload().expect("v1 unloads after replace_in");
    assert!(matches!(v2.unload(), Err(UnloadError::FibersAlive { .. })));

    fiber.dispose();
    v2.unload().expect("v2 unloads after dispose");
}

#[test]
fn wold_style_tool_plugin_end_to_end() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempPluginDir::new("wold_style");
    let plugin_path = dir.write(
        "echo_tool.mjs",
        r#"
import { defineComponent } from '@yacordis/sdk'

export default defineComponent({
  name: 'wold.example.echo',
  provides: ['wold.tools/echo_image'],
  apply(ctx) {
    ctx.set('wold.tools/echo_image', {
      name: 'echo_image',
      description: 'Echoes text and returns a small binary blob',
      input_schema: {
        type: 'object',
        properties: { text: { type: 'string' } },
        required: ['text'],
      },
    })
    ctx.on('wold/tools/invoke', async (call) => {
      if (call.tool !== 'echo_image') return
      const paths = await ctx.bail('wold/paths', { plugin_id: 'wold.example.echo' })
      const bytes = new TextEncoder().encode(`echo:${call.arguments.text}`)
      const blob = await ctx.writeBlob(bytes)
      return {
        content: { data_dir: paths?.data_dir ?? null, blob },
        is_error: false,
      }
    })
  },
})
"#,
    );

    let ctx = Context::new();
    ctx.on("wold/paths", |_, args| {
        if args["plugin_id"] == "wold.example.echo" {
            Some(json!({ "data_dir": "profiles/default/echo" }))
        } else {
            None
        }
    })
    .unwrap();

    let host = NodeLoader::load_file(&plugin_path).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert!(ctx.has("wold.tools/echo_image"));

    let res = ctx
        .bail(
            "wold/tools/invoke",
            &json!({
                "tool": "echo_image",
                "call_id": "call-1",
                "arguments": { "text": "hello" }
            }),
        )
        .expect("tool invoke result");
    assert_eq!(res["is_error"], json!(false));
    assert_eq!(res["content"]["data_dir"], json!("profiles/default/echo"));
    let blob = blobs::take(&res["content"]["blob"]).expect("adopt tool blob");
    assert_eq!(blob.as_slice(), b"echo:hello");

    drop(blob);
    fiber.dispose();
    host.unload().unwrap();
}

#[test]
fn zero_startup_timeout_stops_the_worker_before_handshake() {
    let mut options = NodeOptions::default();
    options.ipc.startup_timeout = Duration::ZERO;
    assert!(matches!(
        NodeWorker::spawn_with_options(&options),
        Err(IpcError::StartupTimeout { .. })
    ));
}

#[test]
fn oversized_ipc_timeouts_allow_sync_and_async_worker_lifecycles() {
    let dir = TempPluginDir::new("oversized-timeouts");
    let cleanup = dir.write("cleanup", "");
    let entry = dir.write(
        "timeouts.mjs",
        r#"
import { appendFileSync } from 'node:fs'
export function apply(ctx, config) {
  ctx.on('ping', value => value)
  ctx.middleware('increment', async (value, next) => next(value + 1))
  return () => appendFileSync(new URL('./cleanup', import.meta.url), config.tag)
}
"#,
    );

    // Also bound the synchronous operations if a regression loses a wake.
    let (done, finished) = std::sync::mpsc::channel();
    let test = std::thread::spawn(move || {
        let mut options = NodeOptions::default()
            .with_call_timeout(Duration::MAX)
            .with_disposer_timeout(Duration::MAX);
        options.ipc.startup_timeout = Duration::MAX;
        options.ipc.shutdown_timeout = Duration::MAX;
        let worker = NodeWorker::spawn_with_options(&options).unwrap();
        let module = worker.load_file(entry).unwrap();
        let ctx = Context::new();
        let sync = module.install(&ctx, json!({"tag": "s"})).unwrap();
        assert_eq!(sync.state(), FiberState::Active);
        assert_eq!(ctx.bail("ping", &json!(1)), Some(json!(1)));
        assert_eq!(
            ctx.waterfall("increment", json!(1), |v| v).unwrap(),
            json!(2)
        );
        sync.dispose();
        ctx.quiesce();
        assert_eq!(sync.state(), FiberState::Disposed);
        assert_eq!(std::fs::read_to_string(&cleanup).unwrap(), "s");

        block_on(async {
            let fiber = module
                .install_async(&ctx, json!({"tag": "a"}))
                .await
                .unwrap();
            assert_eq!(fiber.state(), FiberState::Active);
            assert_eq!(ctx.serial("ping", &json!(2)).await, Some(json!(2)));
            assert_eq!(
                ctx.waterfall_async("increment", json!(2), |v| v)
                    .await
                    .unwrap(),
                json!(3)
            );
            fiber.dispose_async().await;
            assert_eq!(std::fs::read_to_string(cleanup).unwrap(), "sa");
            drop(module);
            worker.unload_async().await.unwrap();
        });
        assert!(worker.is_unloaded());
        assert!(worker.disconnect_info().is_none());
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(10))
        .expect("IPC lifecycle stalled");
    test.join().unwrap();
}

#[test]
fn subprocess_crash_before_handshake_fails_fast() {
    let dir = TempPluginDir::new("crash");
    let entry = dir.write(
        "crash.mjs",
        r#"
console.error('fatal boot failure')
process.exit(42)
"#,
    );

    let start = Instant::now();
    let opts = NodeOptions {
        ipc: IpcOptions {
            startup_timeout: Duration::from_secs(10),
            ..IpcOptions::default()
        },
        ..NodeOptions::default()
    };
    let err = match NodeLoader::load_with_options(&entry, &opts) {
        Ok(_) => panic!("expected startup error"),
        Err(err) => err,
    };
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "crash detection took too long: {:?}",
        start.elapsed()
    );
    match err {
        IpcError::ProcessExited { status, stderr } => {
            assert_eq!(status, Some(42));
            assert!(
                stderr.contains("fatal boot failure"),
                "stderr was: {stderr}"
            );
        }
        other => panic!("expected ProcessExited, got {other:?}"),
    }
}

#[test]
fn middleware_waterfall_and_fiber_update_in_place() {
    let dir = TempPluginDir::new("middleware");
    let mw_path = dir.write(
        "mw.mjs",
        r#"
export const name = 'mw-demo'
export const provides = ['mw/stats']
export function apply(ctx, config) {
  let runs = 0
  ctx.set('mw/stats', { runs, value: config.value, restarts: 0 })

  // Global middleware + prepend ordering.
  ctx.middleware('transform', async (val, next) => {
    const out = await next(`${val}->append`)
    return `${out}->append_after`
  })
  ctx.middleware(
    'transform',
    async (val, next) => {
      const out = await next(`${val}->prepend`)
      return `${out}->prepend_after`
    },
    { prepend: true },
  )

  // Calling next() twice must fail cleanly.
  ctx.middleware('double-next', async (val, next) => {
    await next(val)
    return await next(val)
  })

  // Calling waterfall from Node traverses the full host chain.
  ctx.on('run-waterfall', async (args) => {
    return await ctx.waterfall('transform', args.init)
  })

  // Short-circuit accepted updates when `inPlace: true`; otherwise delegate to next().
  ctx.fiber.onUpdate(async (nextConfig, next) => {
    if (nextConfig && nextConfig.inPlace) {
      runs += 1
      ctx.set('mw/stats', { runs, value: nextConfig.value, restarts: 0 })
      return nextConfig
    }
    return await next(nextConfig)
  })

  ctx.emit('mw/applied', { value: config.value })
}
"#,
    );

    let ctx = Context::new();
    let apply_count = Arc::new(Mutex::new(0usize));
    let ac = Arc::clone(&apply_count);
    ctx.on("mw/applied", move |_, _| {
        *ac.lock().unwrap() += 1;
        None
    })
    .unwrap();

    let host = NodeLoader::load_file(&mw_path).unwrap();
    let fiber = host.install(&ctx, json!({ "value": 1 })).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(*apply_count.lock().unwrap(), 1);

    // Verify prepend ordering and full round-trip through host waterfall.
    let res = ctx
        .bail("run-waterfall", &json!({ "init": "start" }))
        .unwrap();
    assert_eq!(
        res,
        json!("start->prepend->append->append_after->prepend_after")
    );

    // Verify host waterfall calls into Node middleware too.
    let host_res = ctx
        .waterfall("transform", json!("host"), |v| {
            json!(format!("{}->tail", v.as_str().unwrap()))
        })
        .expect("host waterfall");
    assert_eq!(
        host_res,
        json!("host->prepend->append->tail->append_after->prepend_after")
    );

    // Calling next() twice must return an error.
    let double_err = ctx
        .waterfall("double-next", json!("x"), |v| v)
        .expect_err("double next must error");
    assert!(
        double_err.to_string().contains("only be called once"),
        "unexpected error: {double_err}"
    );

    // In-place update short-circuits without re-running apply().
    fiber
        .update(json!({ "inPlace": true, "value": 42 }))
        .unwrap();
    assert_eq!(*apply_count.lock().unwrap(), 1, "must not restart");
    assert_eq!(
        *ctx.get::<Value>("mw/stats").unwrap(),
        json!({ "runs": 1, "value": 42, "restarts": 0 })
    );

    // Delegating update calls next() and restarts the fiber.
    fiber
        .update(json!({ "inPlace": false, "value": 99 }))
        .unwrap();
    ctx.quiesce();
    assert_eq!(*apply_count.lock().unwrap(), 2, "delegated update restarts");
    assert_eq!(
        *ctx.get::<Value>("mw/stats").unwrap(),
        json!({ "runs": 0, "value": 99, "restarts": 0 })
    );

    fiber.dispose();
    host.unload().unwrap();
}

#[test]
fn dynamic_set_inject_on_self_and_child_fiber() {
    let dir = TempPluginDir::new("set_inject");
    let entry = dir.write(
        "dyn_inject.mjs",
        r#"
export const name = 'dyn-inject'
export const provides = ['dyn/root-active']
export function apply(ctx) {
  ctx.set('dyn/root-active', { ok: true })

  const child = ctx.use({
    name: 'dyn-child',
    provides: ['dyn/child-seen'],
    async apply(childCtx) {
      const hasDep = await childCtx.has('extra-dep')
      childCtx.set('dyn/child-seen', { hasDep })
    },
  })

  ctx.on('require-on-child', async () => {
    await child.setInject(['extra-dep'])
    return { state: await child.state() }
  })

  ctx.on('require-on-self', async () => {
    await ctx.fiber.setInject(['self-dep'])
    return { ok: true }
  })
}
"#,
    );

    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("dyn/child-seen").unwrap(),
        json!({ "hasDep": false })
    );

    // Tightening child's inject moves child to Pending until extra-dep appears.
    let res = ctx.bail("require-on-child", &json!(null)).unwrap();
    assert_eq!(res["state"], json!("pending"));
    assert!(!ctx.has("dyn/child-seen"));

    let extra = ctx
        .provide(&["extra-dep"], |c| {
            c.set("extra-dep", Arc::new(json!(true)))?;
            Ok(())
        })
        .unwrap();
    ctx.quiesce();
    assert_eq!(
        *ctx.get::<Value>("dyn/child-seen").unwrap(),
        json!({ "hasDep": true })
    );

    // Tightening self inject moves root fiber to Pending until self-dep appears.
    let _ = ctx.bail("require-on-self", &json!(null)).unwrap();
    assert_eq!(fiber.state(), FiberState::Pending);
    assert!(!ctx.has("dyn/root-active"));

    let self_dep = ctx
        .provide(&["self-dep"], |c| {
            c.set("self-dep", Arc::new(json!(true)))?;
            Ok(())
        })
        .unwrap();
    ctx.quiesce();
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("dyn/root-active").unwrap(),
        json!({ "ok": true })
    );

    self_dep.dispose();
    extra.dispose();
    fiber.dispose();
    host.unload().unwrap();
}

#[test]
fn provide_schema_gates_json_services_and_reverts_on_dispose() {
    let dir = TempPluginDir::new("provide_schema");
    let entry = dir.write(
        "schema_gate.mjs",
        r#"
export const name = 'schema-gate'
export function apply(ctx) {
  ctx.provideSchema('settings', {
    type: 'object',
    required: ['port'],
    properties: {
      port: { type: 'integer', minimum: 1, maximum: 65535 },
      host: { type: 'string' },
    },
  })
}
"#,
    );

    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    let fiber = host.install(&ctx, json!({})).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);

    let (send, recv) = std::sync::mpsc::channel();
    let owner = ctx
        .provide(&["settings"], move |c| {
            send.send(c.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let provider = recv.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        provider
            .set("settings", Arc::new(json!({ "port": 0 })))
            .is_err()
    );
    provider
        .set(
            "settings",
            Arc::new(json!({ "port": 8080, "host": "localhost" })),
        )
        .expect("valid settings");

    fiber.dispose();
    provider
        .set("settings", Arc::new(json!({ "port": "anything" })))
        .expect("schema removed after dispose");
    owner.dispose();

    host.unload().unwrap();
}

#[test]
fn class_component_async_service_init_and_rollback() {
    let dir = TempPluginDir::new("service_init");
    let ok_path = dir.write(
        "init_ok.mjs",
        r#"
import { Service } from '@yacordis/sdk'

export default class InitOk {
  static name = 'init-ok'
  static provides = ['init/value']
  constructor(ctx, config) {
    this.ctx = ctx
    this.config = config
  }
  async [Service.init]() {
    await new Promise((r) => setTimeout(r, 10))
    const seed = await this.ctx.get('seed')
    this.ctx.set('init/value', { value: (seed?.n ?? 0) + this.config.add })
    return () => {
      this.ctx.emit('init/cleaned', true)
    }
  }
}
"#,
    );
    let fail_path = dir.write(
        "init_fail.mjs",
        r#"
import { Service } from '@yacordis/sdk'

export default class InitFail {
  static name = 'init-fail'
  static provides = ['init/leaked']
  constructor(ctx) {
    this.ctx = ctx
  }
  async [Service.init]() {
    this.ctx.set('init/leaked', { bad: true })
    await new Promise((r) => setTimeout(r, 5))
    throw new Error('async init failed')
  }
}
"#,
    );

    let ctx = Context::new();
    let seed = ctx
        .provide(&["seed"], |c| {
            c.set("seed", Arc::new(json!({ "n": 40 })))?;
            Ok(())
        })
        .unwrap();
    let cleaned = Arc::new(Mutex::new(false));
    let cleaned_clone = Arc::clone(&cleaned);
    ctx.on("init/cleaned", move |_, _| {
        *cleaned_clone.lock().unwrap() = true;
        None
    })
    .unwrap();

    let h_ok = NodeLoader::load_file(&ok_path).unwrap();
    let f_ok = h_ok.install(&ctx, json!({ "add": 2 })).unwrap();
    assert_eq!(f_ok.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("init/value").unwrap(),
        json!({ "value": 42 })
    );
    f_ok.dispose();
    assert!(
        *cleaned.lock().unwrap(),
        "init disposer should run on dispose"
    );
    h_ok.unload().unwrap();

    let h_fail = NodeLoader::load_file(&fail_path).unwrap();
    let f_fail = h_fail.install(&ctx, json!({})).unwrap();
    assert_eq!(f_fail.state(), FiberState::Failed);
    assert!(
        f_fail
            .error()
            .unwrap_or_default()
            .contains("async init failed")
    );
    assert!(!ctx.has("init/leaked"), "failed async init must roll back");
    f_fail.dispose();
    h_fail.unload().unwrap();
    seed.dispose();
}

#[test]
fn rpc_service_sugar_and_cross_process_caller_tracking() {
    let dir = TempPluginDir::new("rpc_caller");
    let provider_path = dir.write(
        "provider.mjs",
        r#"
export const name = 'rpc-provider'
export const provides = ['calc']
export function apply(ctx) {
  ctx.setRpc(
    'calc',
    {
      async add(a, b) {
        return a + b
      },
      async fail(msg) {
        throw new Error(`rpc-boom:${msg}`)
      },
      collect(...args) { return args },
      async track(tag) {
        // Attach a resource directly to the remote caller's fiber!
        if (!this.caller) {
          throw new Error('missing caller context')
        }
        this.caller.set(`tracked/${tag}`, { owner: tag })
        return { attached: true }
      },
    },
    { event: 'shared-calc', metadata: { version: 1 } },
  )
}
"#,
    );
    let consumer_path = dir.write(
        "consumer.mjs",
        r#"
export const name = 'rpc-consumer'
export const provides = ['consumer/result', 'tracked/alice']
export const inject = ['calc']
export async function apply(ctx) {
  const calc = ctx.service('calc')
  const sum = await calc.add(19, 23)
  let errMsg = null
  try {
    await calc.fail('bad-input')
  } catch (err) {
    errMsg = err.message
  }
  const tracked = await calc.track('alice')
  const shapes = [await calc.collect(), await calc.collect(null), await calc.collect([1, 2])]
  ctx.set('consumer/result', { sum, errMsg, tracked, shapes })
}
"#,
    );

    let ctx = Context::new();
    ctx.on("shared-calc", |_, _| {
        Some(json!({"ok": true, "value": "unrelated"}))
    })
    .unwrap();
    let provider = NodeLoader::load_file(&provider_path).unwrap();
    let consumer = NodeLoader::load_file(&consumer_path).unwrap();

    let f_provider = provider.install(&ctx, json!({})).unwrap();
    let f_consumer = consumer.install(&ctx, json!({})).unwrap();
    assert_eq!(f_provider.state(), FiberState::Active);
    assert_eq!(f_consumer.state(), FiberState::Active);

    assert_eq!(
        *ctx.get::<Value>("consumer/result").unwrap(),
        json!({
            "sum": 42,
            "errMsg": "rpc-boom:bad-input",
            "shapes": [[], [null], [[1, 2]]],
            "tracked": { "attached": true },
        })
    );
    // The resource attached via provider's `this.caller` lives on the consumer fiber.
    assert_eq!(
        *ctx.get::<Value>("tracked/alice").unwrap(),
        json!({ "owner": "alice" })
    );

    // Verify isolation keeps separate RPC instances apart.
    let iso = ctx.isolate("calc");
    assert!(!iso.has("calc"));

    // Disposing the consumer automatically withdraws the effect the provider attached to `this.caller`!
    f_consumer.dispose();
    assert!(
        !ctx.has("tracked/alice"),
        "caller-owned effect must revert when consumer fiber disposes"
    );
    assert!(ctx.has("calc"), "provider remains active");

    f_provider.dispose();
    consumer.unload().unwrap();
    provider.unload().unwrap();
}

fn install_math(ctx: &Context) -> yacordis::FiberHandle {
    ctx.provide(&["host-math"], |c| {
        c.set_rpc(
            "host-math",
            Arc::new(|_caller, method, args: Value| {
                Box::pin(async move {
                    if method == "triple" {
                        Ok(json!(args.as_i64().unwrap_or(0) * 3))
                    } else {
                        Err(ComponentError::new("unknown method"))
                    }
                })
            }),
        )?;
        Ok(())
    })
    .unwrap()
}

#[test]
fn async_install_serial_parallel_and_host_rpc() {
    let dir = TempPluginDir::new("async_serial_rpc");
    let entry = dir.write(
        "async_plugin.mjs",
        r#"
export const name = 'async-serial-plugin'
export const provides = ['async/summary']
export async function apply(ctx) {
  const rpcReply = await ctx.callRpc('host-math', 'triple', 14)
  const serialReply = await ctx.serial('host/echo', { n: rpcReply })
  await ctx.parallel('host/broadcast', { from: 'node', val: serialReply })

  ctx.on('node/compute', async (args) => {
    await new Promise((r) => setTimeout(r, 10))
    return { doubled: args.n * 2 }
  })
  ctx.on('node/notify', async (args) => {
    await new Promise((r) => setTimeout(r, 5))
    ctx.emit('node/notified', { tag: args.tag })
  })

  ctx.set('async/summary', { rpcReply, serialReply })
}
"#,
    );

    let ctx = Context::new();
    let math = install_math(&ctx);

    ctx.on_async("host/echo", |_, args| async move {
        Some(json!({ "echoed": args["n"] }))
    })
    .unwrap();

    let broadcast_seen = Arc::new(Mutex::new(None::<Value>));
    let bs = Arc::clone(&broadcast_seen);
    ctx.on_async("host/broadcast", move |_, args| {
        let bs = Arc::clone(&bs);
        async move {
            *bs.lock().unwrap() = Some(args);
            None
        }
    })
    .unwrap();

    let notified = Arc::new(AtomicBool::new(false));
    let notified_c = Arc::clone(&notified);
    ctx.on("node/notified", move |_, args| {
        if args["tag"] == json!("ok") {
            notified_c.store(true, Ordering::SeqCst);
        }
        None
    })
    .unwrap();

    let host = NodeLoader::load_file(&entry).expect("load async node plugin");
    block_on(async {
        let fiber = host
            .install_async(&ctx, json!({}))
            .await
            .expect("install_async");
        assert_eq!(fiber.state(), FiberState::Active);
        assert_eq!(
            *ctx.get::<Value>("async/summary").unwrap(),
            json!({ "rpcReply": 42, "serialReply": { "echoed": 42 } })
        );
        assert_eq!(
            *broadcast_seen.lock().unwrap(),
            Some(json!({ "from": "node", "val": { "echoed": 42 } }))
        );

        let reply = ctx.serial("node/compute", &json!({ "n": 21 })).await;
        assert_eq!(reply, Some(json!({ "doubled": 42 })));

        ctx.parallel("node/notify", &json!({ "tag": "ok" })).await;
        assert!(notified.load(Ordering::SeqCst));

        assert!(fiber.dispose_async().await);
        host.unload_async().await.expect("unload_async");
        math.dispose();
    });
}

#[test]
fn async_node_apply_cancels_cleanly_on_dispose_async() {
    let dir = TempPluginDir::new("async_cancel");
    let entry = dir.write(
        "slow_apply.mjs",
        r#"
export const name = 'slow-apply'
export const provides = ['slow/partial']
export async function apply(ctx) {
  ctx.set('slow/partial', { leaked: true })
  ctx.fiber.signal.addEventListener('abort', () => {
    console.log('slow-apply-aborted')
  })
  ctx.emit('slow/started', { started: true })
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, 10000)
    ctx.fiber.signal.addEventListener('abort', () => {
      clearTimeout(timer)
      resolve()
    })
  })
}
"#,
    );

    let ctx = Context::new();
    let started = Arc::new(AtomicBool::new(false));
    let started_c = Arc::clone(&started);
    ctx.on("slow/started", move |_, _| {
        started_c.store(true, Ordering::SeqCst);
        None
    })
    .unwrap();

    let aborted = Arc::new(AtomicBool::new(false));
    let aborted_c = Arc::clone(&aborted);
    let mut opts = NodeOptions::default();
    opts.ipc.log_sink = Some(Arc::new(move |_level, _target, msg| {
        if msg.contains("slow-apply-aborted") {
            aborted_c.store(true, Ordering::SeqCst);
        }
    }));

    let host = NodeLoader::load_with_options(&entry, &opts).expect("load slow plugin");
    block_on(async {
        // Install without blocking on settle so we observe Loading state.
        let fiber = ctx
            .component_dyn(host.component(), json!({}))
            .expect("component_dyn");

        let deadline = Instant::now() + Duration::from_secs(3);
        while !started.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            started.load(Ordering::SeqCst),
            "guest apply should have started"
        );
        assert_eq!(fiber.state(), FiberState::Loading);

        assert!(fiber.dispose_async().await);
        assert_eq!(fiber.state(), FiberState::Disposed);
        assert!(
            !ctx.has("slow/partial"),
            "partial write must roll back on cancel"
        );

        let abort_deadline = Instant::now() + Duration::from_secs(2);
        while !aborted.load(Ordering::SeqCst) && Instant::now() < abort_deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            aborted.load(Ordering::SeqCst),
            "fiber.signal must abort on cancel"
        );

        host.unload_async()
            .await
            .expect("unload_async after cancel");
    });
}

#[test]
fn unified_cross_language_rpc_between_rust_and_node() {
    let dir = TempPluginDir::new("unified_rpc");
    let provider_path = dir.write(
        "node_rpc.mjs",
        r#"
export const name = 'node-rpc-provider'
export const provides = ['calc']
export function apply(ctx) {
  ctx.setRpc('calc', {
    async add(a, b) {
      return a + b
    },
    async greet(who) {
      return `hello, ${who}`
    },
    async track(tag) {
      this.caller.set(`node-tracked/${tag}`, { owner: tag })
      return { tracked: tag }
    },
    async fail(msg) {
      throw new Error(`node-boom:${msg}`)
    },
  })
}
"#,
    );
    let consumer_path = dir.write(
        "node_calls_rust.mjs",
        r#"
export const name = 'node-calls-rust'
export const provides = ['node/tripled']
export const inject = ['host-math']
export async function apply(ctx) {
  const math = ctx.service('host-math')
  const tripled = await math.triple(14)
  ctx.set('node/tripled', { value: tripled })
}
"#,
    );

    let ctx = Context::new();
    let math = install_math(&ctx);

    let provider = NodeLoader::load_file(&provider_path).expect("load node rpc provider");
    let consumer = NodeLoader::load_file(&consumer_path).expect("load node consumer");

    block_on(async {
        let f_provider = provider
            .install_async(&ctx, json!({}))
            .await
            .expect("install provider");
        let f_consumer = consumer
            .install_async(&ctx, json!({}))
            .await
            .expect("install consumer");
        assert_eq!(f_provider.state(), FiberState::Active);
        assert_eq!(f_consumer.state(), FiberState::Active);

        // Node ctx.service('host-math').triple(14) -> Rust set_rpc("host-math")
        assert_eq!(
            *ctx.get::<Value>("node/tripled").unwrap(),
            json!({ "value": 42 })
        );

        // Rust ctx.call_rpc -> Node setRpc (multi-arg, single-arg, error, caller tracking)
        let sum = ctx
            .call_rpc("calc", "add", json!([19, 23]))
            .await
            .expect("rust -> node multi-arg rpc");
        assert_eq!(sum, json!(42));

        let greeting = ctx
            .call_rpc("calc", "greet", json!("rust"))
            .await
            .expect("rust -> node single-arg rpc");
        assert_eq!(greeting, json!("hello, rust"));

        let err = ctx
            .call_rpc("calc", "fail", json!("bad"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("node-boom:bad"));

        let (send, recv) = std::sync::mpsc::channel();
        let owner = ctx
            .provide(&["node-tracked/rust-caller"], move |c| {
                send.send(c.clone()).unwrap();
                Ok(())
            })
            .unwrap();
        let caller = recv.recv_timeout(Duration::from_secs(2)).unwrap();
        let tracked = caller
            .call_rpc("calc", "track", json!("rust-caller"))
            .await
            .expect("rust -> node caller tracking");
        assert_eq!(tracked, json!({ "tracked": "rust-caller" }));
        assert!(ctx.has("node-tracked/rust-caller"));
        owner.dispose_async().await;
        assert!(!ctx.has("node-tracked/rust-caller"));

        f_consumer.dispose_async().await;
        f_provider.dispose_async().await;
        consumer.unload_async().await.expect("unload consumer");
        provider.unload_async().await.expect("unload provider");
        math.dispose();
    });
}

#[test]
fn chunked_blob_exceeding_max_frame_bytes_and_welcome_limit() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempPluginDir::new("chunked_blob");
    let entry = dir.write(
        "chunked_blob.mjs",
        r#"
export const name = 'chunked-blob-plugin'
export function apply(ctx) {
  ctx.on('transform', async (args) => {
    const input = await ctx.readBlob(args.blob)
    if (!input) return { ok: false }
    // Emit a control event mid-operation to verify control frames interleave cleanly.
    ctx.emit('transform/progress', { len: input.byteLength })
    const out = new Uint8Array(input.byteLength)
    for (let i = 0; i < input.byteLength; i++) {
      out[i] = (input[i] ^ 0x5a) & 0xff
    }
    const ref = await ctx.writeBlob(out)
    return { ok: true, blob: ref, len: out.byteLength }
  })
}
"#,
    );

    // Deliberately set a tiny 256 KiB single-frame ceiling (synced to Node via
    // `welcome`) and transfer a 2 MiB blob (8x larger than `max_frame_bytes`).
    let mut opts = NodeOptions::default();
    opts.ipc.max_frame_bytes = 256 * 1024;

    let ctx = Context::new();
    let progress = Arc::new(Mutex::new(0usize));
    let progress_c = Arc::clone(&progress);
    ctx.on("transform/progress", move |_, args| {
        *progress_c.lock().unwrap() = args["len"].as_u64().unwrap_or(0) as usize;
        None
    })
    .expect("on progress");

    let host = NodeLoader::load_with_options(&entry, &opts).expect("load chunked blob plugin");
    block_on(async {
        let fiber = host.install_async(&ctx, json!({})).await.expect("install");

        const SIZE: usize = 2 * 1024 * 1024;
        let payload: Vec<u8> = (0..SIZE).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
        let expected: Vec<u8> = payload.iter().map(|&b| b ^ 0x5a).collect();

        let host_blob = HostBlob::new(&ctx, payload).expect("publish 2 MiB host blob");
        let reply = ctx
            .serial("transform", &json!({ "blob": host_blob.reference() }))
            .await
            .expect("transform reply");
        assert_eq!(reply["ok"], json!(true));
        assert_eq!(reply["len"], json!(SIZE));
        assert_eq!(*progress.lock().unwrap(), SIZE);

        let returned = blobs::take(&reply["blob"]).expect("adopt 2 MiB returned blob");
        assert_eq!(returned.len(), SIZE);
        assert_eq!(returned.as_slice(), expected.as_slice());

        drop(returned);
        drop(host_blob);
        fiber.dispose_async().await;
        host.unload_async().await.expect("unload chunked blob host");
        assert_eq!(yacordis_loader::live_blobs(), 0);
    });
}

#[test]
fn subprocess_crash_disposes_live_fibers_and_fires_on_disconnect() {
    let dir = TempPluginDir::new("crash_recovery");
    let entry = dir.write(
        "crasher.mjs",
        r#"
export const name = 'crasher-plugin'
export const provides = ['crash/svc']
export function apply(ctx) {
  ctx.set('crash/svc', { alive: true })
  ctx.on('crash/now', () => {
    setTimeout(() => process.exit(1), 15)
    return { exiting: true }
  })
}
"#,
    );

    let disconnected = Arc::new(AtomicBool::new(false));
    let disconnected_c = Arc::clone(&disconnected);
    let opts = NodeOptions::default().with_on_disconnect(Arc::new(move |_reason| {
        disconnected_c.store(true, Ordering::SeqCst);
    }));

    let ctx = Context::new();
    let host = NodeLoader::load_with_options(&entry, &opts).expect("load crasher");
    block_on(async {
        let fiber = host.install_async(&ctx, json!({})).await.expect("install");
        assert!(host.is_alive());
        assert!(ctx.has("crash/svc"));

        let reply = ctx.serial("crash/now", &json!({})).await;
        assert_eq!(reply, Some(json!({ "exiting": true })));

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if disconnected.load(Ordering::SeqCst)
                && !host.is_alive()
                && !ctx.has("crash/svc")
                && fiber.state() == FiberState::Disposed
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        assert!(
            disconnected.load(Ordering::SeqCst),
            "on_disconnect callback must fire on unexpected crash"
        );
        assert!(!host.is_alive(), "host must report not alive after crash");
        assert!(
            !ctx.has("crash/svc"),
            "crashed subprocess services must be auto-disposed"
        );
        assert_eq!(fiber.state(), FiberState::Disposed);

        host.unload_async()
            .await
            .expect("unload_async after crash must succeed");
    });
}

#[test]
fn undeclared_foreign_and_wrong_scope_writes_fail_and_roll_back() {
    let dir = TempPluginDir::new("ownership-errors");
    let entry = dir.write(
        "writes.mjs",
        r#"
export const provides = ['mine']
export function apply(ctx, mode) {
  ctx.set('mine', 'must roll back')
  if (mode === 'json') ctx.set('missing', 1)
  if (mode === 'rpc') ctx.setRpc('missing', { ping() { return 1 } })
  if (mode === 'foreign') ctx.set('another', 'stolen')
  if (mode === 'scope') ctx.isolate('mine').set('mine', 2)
}
"#,
    );
    let ctx = Context::new();
    let owner = ctx
        .provide(&["another"], |c| {
            c.set("another", Arc::new(json!("unchanged")))?;
            Ok(())
        })
        .unwrap();
    let host = NodeLoader::load_file(&entry).unwrap();
    for (mode, expected) in [
        ("json", "without a declaration"),
        ("rpc", "without a declaration"),
        ("foreign", "another fiber"),
        ("scope", "without a declaration"),
    ] {
        let handle = host.install(&ctx, json!(mode)).unwrap();
        assert_eq!(handle.state(), FiberState::Failed, "{mode}");
        let error = handle.error().unwrap();
        assert!(error.contains(expected), "{mode}: {error}");
        assert!(!ctx.has("mine"));
        assert!(!ctx.has("missing"));
        assert_eq!(*ctx.get::<Value>("another").unwrap(), json!("unchanged"));
        handle.dispose();
        assert_eq!(host.resource_counts(), (0, 0));
    }
    owner.dispose();
    host.unload().unwrap();
}

#[test]
fn synchronous_host_targets_node_event_and_rpc_without_broadcast() {
    let dir = TempPluginDir::new("blocking-rpc");
    let entry = dir.write(
        "bound.mjs",
        r#"
export const provides = ['counter', 'definition']
export function apply(ctx) {
  const options = { event: 'shared' }
  ctx.set('definition', { event: 'http' })
  ctx.on('http', async (value, caller) => [value, await caller.get('tenant')])
  ctx.setRpc('counter', {
    async swap(value) {
      const who = await this.caller.get('tenant')
      await ctx.setRpc('counter', { read() { return 'new' } }, options)
      return [who, value]
    },
  }, options)
}
"#,
    );
    let root = Context::new();
    root.on("shared", |_, _| {
        Some(json!({"ok":true, "value":"unrelated"}))
    })
    .unwrap();
    root.on("http", |_, _| Some(json!("unrelated"))).unwrap();
    let caller = root.isolate("tenant");
    let tenant = caller
        .provide(&["tenant"], |ctx| {
            ctx.set("tenant", Arc::new(json!("local")))?;
            Ok(())
        })
        .unwrap();
    let host = NodeLoader::load_file(entry).unwrap();
    let owner = host.install(&root, Value::Null).unwrap();
    let service = caller.bind_service("definition").unwrap();
    let name = service.get::<Value>().unwrap();
    let event = name["event"].as_str().unwrap();
    assert_eq!(
        caller.bail_on(&owner, event, &json!(1)),
        Some(json!([1, "local"]))
    );
    assert_eq!(service.bail(event, &json!(2)), Some(json!([2, "local"])));
    let original = caller.bind_service("counter").unwrap();
    let client = original.rpc().unwrap();
    assert_eq!(
        client.call_blocking("swap", json!(3)).unwrap(),
        json!(["local", 3])
    );
    assert!(original.rpc().is_none());
    assert!(
        client
            .call_blocking("read", Value::Null)
            .unwrap_err()
            .source()
            .is::<yacordis::StaleRpcBinding>()
    );
    let current = caller.bind_rpc("counter").unwrap();
    assert_eq!(current.call_blocking("read", Value::Null).unwrap(), "new");
    owner.dispose();
    assert_eq!(host.resource_counts(), (0, 0));
    host.unload().unwrap();
    assert!(!current.is_current() && !service.is_current());
    tenant.dispose();
}

#[test]
fn bound_rpc_does_not_switch_node_generations_when_the_event_is_reused() {
    let dir = TempPluginDir::new("bound-rpc");
    let entry = dir.write(
        "rpc.mjs",
        r#"
export const provides = ['counter']
export function apply(ctx) {
  let calls = 0
  const options = { event: 'counter/request' }
  ctx.setRpc('counter', {
    async swap() {
      await ctx.setRpc('counter', {
        next() { return ++calls },
        fail() { throw new Error('method failed') },
      }, options)
      return 'old'
    },
  }, options)
}
"#,
    );
    let root = Context::new();
    let host = NodeLoader::load_file(entry).unwrap();
    block_on(async {
        let owner = host.install_async(&root, Value::Null).await.unwrap();
        let old = root.bind_rpc("counter").unwrap();
        assert_eq!(old.call("swap", Value::Null).await.unwrap(), "old");
        let stale = old.call("next", Value::Null).await.unwrap_err();
        assert!(stale.source().is::<yacordis::StaleRpcBinding>());
        let current = root.bind_rpc("counter").unwrap();
        assert_eq!(current.call("next", Value::Null).await.unwrap(), 1);
        let error = current.call("fail", Value::Null).await.unwrap_err();
        assert_eq!(error.to_string(), "method failed");
        owner.dispose_async().await;
        assert!(!current.is_current());
        assert_eq!(host.resource_counts(), (0, 0));
        host.unload_async().await.unwrap();
    });
}

#[test]
fn rpc_publications_follow_the_value_across_rewrites_and_nested_effects() {
    let dir = TempPluginDir::new("rpc-rewrite");
    let entry = dir.write(
        "rewrite.mjs",
        r#"
export const provides = ['identity', 'plain']
export async function apply(ctx) {
  await ctx.setRpc('identity', { who() { return 'old' } }, { event: 'who' })
  const nested = ctx.effect(async () => {
    await ctx.setRpc('identity', { who() { return 'new' } }, { event: 'who' })
  })
  await nested
  await nested()
  await ctx.setRpc('plain', { who() { return 'retired' } }, { event: 'retired' })
  await ctx.set('plain', 42)
}
"#,
    );
    let ctx = Context::new();
    let host = NodeLoader::load_file(&entry).unwrap();
    block_on(async {
        let handle = host.install_async(&ctx, Value::Null).await.unwrap();
        assert!(handle.is_active(), "{:?}", handle.error());
        assert_eq!(
            ctx.call_rpc("identity", "who", Value::Null).await.unwrap(),
            "new"
        );
        assert_eq!(*ctx.get::<Value>("plain").unwrap(), 42);
        assert!(
            ctx.serial("retired", &json!({"method": "who"}))
                .await
                .is_none()
        );
        handle.dispose_async().await;
        assert!(ctx.serial("who", &json!({"method": "who"})).await.is_none());
        assert_eq!(host.resource_counts(), (0, 0));
        host.unload_async().await.unwrap();
    });
}

#[test]
fn service_proxy_preserves_arguments_across_native_and_node_replacement() {
    let dir = TempPluginDir::new("rpc-arguments");
    let client = NodeLoader::load_file(dir.write(
        "client.mjs",
        r#"
export const provides = ['probe']
export function apply(ctx) {
  const service = ctx.service('capture')
  return ctx.setRpc('probe', {
    async run() {
      const out = []
      for (const args of [[[1, 2]], [null], [[]], [], [42], [{ a: 1 }], [1, 2]]) {
        out.push(await service.capture(...args))
      }
      return out
    },
    raw() { return ctx.callRpc('capture', 'capture', [1, 2]) },
  })
}
"#,
    ))
    .unwrap();
    let server = NodeLoader::load_file(dir.write(
        "server.mjs",
        r#"
export const provides = ['capture']
export function apply(ctx) {
  return ctx.setRpc('capture', { capture(...args) { return args } })
}
"#,
    ))
    .unwrap();

    let root = Context::new();
    let caller = client.install(&root, json!({})).unwrap();
    let probe = root.bind_rpc("probe").unwrap();
    let check_node = || {
        let provider = server.install(&root, json!({})).unwrap();
        assert_eq!(
            probe.call_blocking("run", Value::Null).unwrap(),
            json!([[[1, 2]], [null], [[]], [], [42], [{"a": 1}], [1, 2]])
        );
        assert_eq!(
            probe.call_blocking("raw", Value::Null).unwrap(),
            json!([1, 2])
        );
        provider.dispose();
    };
    check_node();
    let native = root
        .provide(&["capture"], |ctx| {
            ctx.set_rpc(
                "capture",
                Arc::new(|_, _, value| Box::pin(async move { Ok(value) })),
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        probe.call_blocking("run", Value::Null).unwrap(),
        json!([[1, 2], null, [], null, 42, {"a": 1}, [1, 2]])
    );
    assert_eq!(
        probe.call_blocking("raw", Value::Null).unwrap(),
        json!([1, 2])
    );
    native.dispose();
    check_node();
    caller.dispose();
    client.unload().unwrap();
    server.unload().unwrap();
}

#[test]
fn same_name_rpc_providers_in_separate_node_processes_respect_isolation() {
    let dir = TempPluginDir::new("isolated-rpc");
    let entry = dir.write(
        "identity.mjs",
        r#"
export const provides = ['identity']
export function apply(ctx, tag) {
  ctx.setRpc('identity', { who() { return tag } })
}
"#,
    );
    let root = Context::new();
    let isolated = root.isolate("identity");
    let first = NodeLoader::load_file(&entry).unwrap();
    let second = NodeLoader::load_file(&entry).unwrap();
    block_on(async {
        let left = first.install_async(&root, json!("left")).await.unwrap();
        let right = second
            .install_async(&isolated, json!("right"))
            .await
            .unwrap();
        assert_eq!(
            root.call_rpc("identity", "who", Value::Null).await.unwrap(),
            "left"
        );
        assert_eq!(
            isolated
                .call_rpc("identity", "who", Value::Null)
                .await
                .unwrap(),
            "right"
        );
        right.dispose_async().await;
        assert!(!isolated.has("identity"));
        assert_eq!(
            root.call_rpc("identity", "who", Value::Null).await.unwrap(),
            "left"
        );
        left.dispose_async().await;
        first.unload_async().await.unwrap();
        second.unload_async().await.unwrap();
    });
}

#[test]
fn declared_names_are_owned_across_root_module_and_child_installs() {
    let dir = TempPluginDir::new("provides");
    let entry = dir.write(
        "provides.mjs",
        r#"
export const provides = ['reserved', 'owner']
export function apply(ctx, config) {
  ctx.set('owner', config)
  ctx.use({
    provides: ['reserved', 'child-ran'],
    apply(child) { child.set('child-ran', true) },
  })
}
"#,
    );
    let host = NodeLoader::load_file(&entry).unwrap();
    let module = host.load_module(&entry).unwrap();
    let ctx = Context::new();
    block_on(async {
        let first = host.install_async(&ctx, json!(1)).await.unwrap();
        assert_eq!(first.state(), FiberState::Active);
        assert!(
            !ctx.has("child-ran"),
            "the child must wait on its parent's reservation"
        );
        assert!(
            !ctx.has("reserved"),
            "ownership alone does not publish a value"
        );
        let second = module.install_async(&ctx, json!(2)).await.unwrap();
        assert_eq!(second.state(), FiberState::Pending);
        assert_eq!(second.snapshot().conflicts, ["reserved", "owner"]);
        first.update_async(json!(3)).await.unwrap();
        assert_eq!(second.state(), FiberState::Pending);
        assert_eq!(*ctx.get::<Value>("owner").unwrap(), json!(3));
        first.dispose_async().await;
        assert_eq!(second.settled().await.state, FiberState::Active);
        assert_eq!(*ctx.get::<Value>("owner").unwrap(), json!(2));
        assert!(!ctx.has("child-ran"));
        second.dispose_async().await;
        drop(module);
        host.unload_async().await.unwrap();
    });
}

#[test]
fn reload_releases_short_lived_labels_and_preserves_signals_through_disposal() {
    let dir = TempPluginDir::new("reload-signals");
    let entry = dir.write(
        "signals.mjs",
        r#"
const signals = []
const labels = []
let aborted = 0
export function apply(ctx) {
  const label = Symbol('local')
  labels.push(new WeakRef(label))
  const isolated = ctx.isolate('local', label)
  signals.push(new WeakRef(isolated.fiber.signal))
  isolated.on('signal_stats', async () => {
    await new Promise(resolve => setImmediate(resolve))
    global.gc()
    return {
      aborted,
      retained: signals.filter(ref => ref.deref()).length,
      labels: labels.filter(ref => ref.deref()).length,
    }
  })
  return () => {
    if (isolated.fiber.signal.aborted && ctx.fiber.signal === isolated.fiber.signal) aborted++
  }
}
"#,
    );
    let options = NodeOptions::default().with_node_arg("--expose-gc");
    let host = NodeLoader::load_with_options(&entry, &options).unwrap();
    let ctx = Context::new();
    block_on(async {
        let handle = host.install_async(&ctx, json!(0)).await.unwrap();
        assert_eq!(host.resource_counts(), (2, 1));
        for round in 1..=16 {
            handle.update_async(json!(round)).await.unwrap();
            assert_eq!(host.resource_counts(), (2, 1), "reload {round}");
        }
        let stats = ctx.serial("signal_stats", &Value::Null).await.unwrap();
        assert_eq!(stats["aborted"], 16);
        assert_eq!(stats["retained"], 1, "only the current apply is reachable");
        assert!(
            stats["labels"].as_u64().unwrap() <= 1,
            "old labels retained: {stats}"
        );
        handle.dispose_async().await;
        assert_eq!(host.resource_counts(), (0, 0), "before worker shutdown");
        host.unload_async().await.unwrap();
    });
}

#[test]
fn async_shutdown_yields_while_reaping_blocked_io_threads() {
    let dir = TempPluginDir::new("async-shutdown");
    let entry = dir.write(
        "output.mjs",
        "console.log('pause'); export function apply() {}",
    );
    let (entered, wait_entered) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel();
    let wait_release = Mutex::new(wait_release);
    let opts = NodeOptions::default().with_ipc(IpcOptions {
        log_sink: Some(Arc::new(move |_, _, message| {
            if message == "pause" {
                entered.send(()).unwrap();
                let _ = wait_release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3));
            }
        })),
        ..Default::default()
    });
    let host = NodeLoader::load_with_options(&entry, &opts).unwrap();
    wait_entered.recv_timeout(Duration::from_secs(2)).unwrap();
    let mut unload = std::pin::pin!(host.unload_async());
    let first = unload
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()));
    release.send(()).unwrap();
    assert!(
        first.is_pending(),
        "shutdown must yield while the sink is busy"
    );
    block_on(unload).unwrap();
    assert!(host.is_unloaded());
}

#[test]
fn isolated_env_hides_host_secrets_from_subprocess() {
    assert!(
        std::env::var_os("CARGO_PKG_NAME").is_some(),
        "CARGO_PKG_NAME should be set in cargo test environment"
    );

    let dir = TempPluginDir::new("env_isolation");
    let entry = dir.write(
        "env_probe.mjs",
        r#"
export const name = 'env-probe'
export const provides = ['env/snapshot']
export function apply(ctx) {
  ctx.set('env/snapshot', {
    cargoPkg: process.env.CARGO_PKG_NAME ?? null,
    allowed: process.env.YACORDIS_ALLOWED_KEY ?? null,
  })
}
"#,
    );

    let opts = NodeOptions::default()
        .with_isolated_env()
        .with_env("YACORDIS_ALLOWED_KEY", "secret-ok");

    let ctx = Context::new();
    let host = NodeLoader::load_with_options(&entry, &opts).expect("load env probe");
    let fiber = host.install(&ctx, json!({})).expect("install env probe");
    assert_eq!(fiber.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("env/snapshot").unwrap(),
        json!({
            "cargoPkg": null,
            "allowed": "secret-ok",
        })
    );
    fiber.dispose();
    host.unload().expect("unload env probe");
}

#[test]
fn concurrent_blob_writes_preserve_all_bytes_even_with_an_immediate_finish() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempPluginDir::new("concurrent_blob_writes");
    let entry = dir.write(
        "write.mjs",
        r#"
export function apply(ctx) {
  ctx.on('upload', async ({ first, second, immediate }) => {
    const writer = await ctx.openBlobWriter()
    const pending = Promise.allSettled([
      writer.write(new Uint8Array(first).fill(11)),
      writer.write(new Uint8Array(second).fill(22)),
    ])
    if (!immediate) await pending
    const blob = await writer.finish()
    const ok = (await pending).every(write => write.status === 'fulfilled')
    return { blob, ok, written: writer.bytesWritten }
  })
  ctx.on('abort-upload', async () => {
    const writer = await ctx.openBlobWriter()
    await writer.write(Uint8Array.of(1))
    const pending = Promise.allSettled([
      writer.write(new Uint8Array(200 * 1024)),
      writer.write(Uint8Array.of(2)),
      writer.finish(),
    ])
    await writer.abort()
    const stopped = (await pending).every(op => op.status === 'rejected')
    return { stopped, written: writer.bytesWritten }
  })
}
"#,
    );
    let mut opts = NodeOptions::default();
    opts.ipc.max_frame_bytes = 128 * 1024;
    let ctx = Context::new();
    let host = NodeLoader::load_with_options(&entry, &opts).unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    let first = 131_101;
    let second = 70_003;
    let mut expected = vec![11u8; first];
    expected.resize(first + second, 22);
    for immediate in [false, true] {
        let args = json!({ "first": first, "second": second, "immediate": immediate });
        let reply = block_on(ctx.serial("upload", &args)).expect("upload reply");
        let blob = blobs::take(&reply["blob"]).expect("returned upload");
        assert_eq!(reply["ok"], json!(true));
        assert_eq!(reply["written"], json!(expected.len()));
        assert_eq!(blob.len(), expected.len());
        assert!(
            blob.as_slice() == expected.as_slice(),
            "interleaved upload with immediate={immediate}"
        );
    }
    assert_eq!(
        block_on(ctx.serial("abort-upload", &Value::Null)),
        Some(json!({ "stopped": true, "written": 1 }))
    );
    fiber.dispose();
    host.unload().unwrap();
    assert_eq!(yacordis_loader::live_blobs(), 0);
}

#[test]
fn streaming_blob_reader_and_writer_with_early_close_zero_leak() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = TempPluginDir::new("streaming_blob");
    let entry = dir.write(
        "streaming_blob.mjs",
        r#"
export const name = 'streaming-blob-plugin'
export function apply(ctx) {
  ctx.on('stream/transform', async (args) => {
    const reader = await ctx.openBlobReader(args.blob)
    if (!reader) return { ok: false }
    const writer = await ctx.openBlobWriter()
    let chunks = 0
    const transform = async chunk => {
      chunks++
      const out = new Uint8Array(chunk.byteLength)
      for (let i = 0; i < chunk.byteLength; i++) {
        out[i] = (chunk[i] ^ 0xa5) & 0xff
      }
      await writer.write(out)
    }
    await transform(await reader.read())
    const pair = await Promise.all([reader.read(2), reader.read(2)])
    for (const chunk of pair) await transform(chunk)
    for await (const chunk of reader) await transform(chunk)
    const ref = await writer.finish()
    return {
      ok: true,
      blob: ref,
      chunks,
      bytesWritten: writer.bytesWritten,
      bytesRead: reader.bytesRead,
      totalLength: reader.totalLength,
    }
  })

  ctx.on('stream/abort', async (args) => {
    const reader = await ctx.openBlobReader(args.blob)
    const first = await reader.read()
    const pending = Promise.all([reader.read(2), reader.read(2)])
    await reader.close()
    const stopped = (await pending).every(chunk => chunk === undefined)

    const writer = await ctx.openBlobWriter()
    await writer.write(new Uint8Array(200 * 1024))
    await writer.abort()
    return { ok: stopped, firstLen: first.byteLength, bytesRead: reader.bytesRead }
  })
}
"#,
    );

    let mut opts = NodeOptions::default();
    opts.ipc.max_frame_bytes = 128 * 1024;

    let ctx = Context::new();
    let host = NodeLoader::load_with_options(&entry, &opts).expect("load streaming blob plugin");
    block_on(async {
        let fiber = host.install_async(&ctx, json!({})).await.expect("install");

        const SIZE: usize = 1024 * 1024;
        let payload: Vec<u8> = (0..SIZE).map(|i| ((i * 17 + 3) & 0xff) as u8).collect();
        let expected: Vec<u8> = payload.iter().map(|&b| b ^ 0xa5).collect();

        let host_blob = HostBlob::new(&ctx, payload).expect("publish 1 MiB blob");
        let reply = ctx
            .serial(
                "stream/transform",
                &json!({ "blob": host_blob.reference() }),
            )
            .await
            .expect("stream/transform reply");
        assert_eq!(reply["ok"], json!(true));
        assert!(reply["chunks"].as_u64().unwrap_or(0) > 1);
        assert_eq!(reply["bytesWritten"], json!(SIZE));
        assert_eq!(reply["bytesRead"], json!(SIZE));
        assert_eq!(reply["totalLength"], json!(SIZE));

        let returned = blobs::take(&reply["blob"]).expect("adopt streamed blob");
        assert_eq!(returned.as_slice(), expected.as_slice());

        let abort_reply = ctx
            .serial("stream/abort", &json!({ "blob": host_blob.reference() }))
            .await
            .expect("stream/abort reply");
        assert_eq!(abort_reply["ok"], json!(true));
        assert!(abort_reply["firstLen"].as_u64().unwrap_or(0) > 0);
        assert_eq!(abort_reply["bytesRead"], abort_reply["firstLen"]);

        drop(returned);
        drop(host_blob);
        assert_eq!(
            yacordis_loader::live_blobs(),
            0,
            "read still pinned before disposal"
        );
        fiber.dispose_async().await;
        host.unload_async().await.expect("unload streaming host");
        assert_eq!(yacordis_loader::live_blobs(), 0);
    });
}

#[test]
fn node_min_version_check_rejects_too_old_requirement() {
    let info = NodeLoader::detect_node(None).expect("detect node");
    assert!(
        info.major >= Some(22),
        "expected Node >= 22 in test environment, got {}",
        info.version
    );

    let dir = TempPluginDir::new("min_node_ver");
    let entry = dir.write("noop.mjs", "export function apply() {}\n");
    let opts = NodeOptions::default().with_min_node_major(Some(999));
    let err = match NodeLoader::load_with_options(&entry, &opts) {
        Ok(_) => panic!("expected RuntimeNotFound"),
        Err(err) => err,
    };
    assert!(
        matches!(err, IpcError::RuntimeNotFound { .. }),
        "expected RuntimeNotFound, got {err:?}"
    );
    assert!(
        err.to_string().contains("999"),
        "error should mention required major version: {err}"
    );
}

#[test]
fn shared_node_worker_hosts_multiple_modules_and_hot_reloads() {
    let dir = TempPluginDir::new("shared_worker");
    let mod_a_path = dir.write(
        "mod_a.mjs",
        r#"
export const name = 'worker-mod-a'
export const provides = ['worker-math']
export function apply(ctx) {
  ctx.setRpc('worker-math', {
    add(a, b) {
      return a + b
    },
    pid() {
      return process.pid
    },
  })
}
"#,
    );
    let mod_b_path = dir.write(
        "mod_b.mjs",
        r#"
export const name = 'worker-mod-b'
export const provides = ['worker/report']
export const inject = ['worker-math']
export async function apply(ctx) {
  const math = ctx.service('worker-math')
  const sum = await math.add(20, 22)
  const pidA = await math.pid()
  ctx.set('worker/report', { sum, pidA, pidB: process.pid, version: 1 })
}
"#,
    );

    let ctx = Context::new();
    let worker = NodeWorker::spawn().expect("spawn shared NodeWorker");
    assert!(worker.is_alive());

    block_on(async {
        let mod_a = worker.load_file(&mod_a_path).expect("load mod_a");
        let mod_b_v1 = worker.load_file(&mod_b_path).expect("load mod_b v1");

        let f_a = mod_a
            .install_async(&ctx, json!({}))
            .await
            .expect("install mod_a");
        let f_b = mod_b_v1
            .install_async(&ctx, json!({}))
            .await
            .expect("install mod_b v1");

        let report_v1 = ctx.get::<Value>("worker/report").unwrap();
        assert_eq!(report_v1["sum"], json!(42));
        assert_eq!(report_v1["version"], json!(1));
        assert_eq!(
            report_v1["pidA"], report_v1["pidB"],
            "both modules must run inside the same Node.js worker process"
        );
        let worker_pid = report_v1["pidA"].clone();
        drop(report_v1);

        // Hot-reload mod_b in place inside the same worker process.
        std::fs::write(
            &mod_b_path,
            r#"
export const name = 'worker-mod-b'
export const provides = ['worker/report']
export const inject = ['worker-math']
export async function apply(ctx) {
  const math = ctx.service('worker-math')
  const sum = await math.add(100, 23)
  const pidA = await math.pid()
  ctx.set('worker/report', { sum, pidA, pidB: process.pid, version: 2 })
}
"#,
        )
        .expect("overwrite mod_b");

        let mod_b_v2 = worker.load_file(&mod_b_path).expect("load mod_b v2");
        let replaced = mod_b_v1
            .replace_in_async(&ctx, &mod_b_v2)
            .await
            .expect("hot-reload mod_b");
        assert_eq!(replaced.len(), 1);

        let report_v2 = ctx.get::<Value>("worker/report").unwrap();
        assert_eq!(report_v2["sum"], json!(123));
        assert_eq!(report_v2["version"], json!(2));
        assert_eq!(report_v2["pidA"], worker_pid);
        assert_eq!(report_v2["pidB"], worker_pid);
        drop(report_v2);

        f_b.dispose_async().await;
        f_a.dispose_async().await;
        drop(mod_b_v2);
        drop(mod_b_v1);
        drop(mod_a);
        worker.unload_async().await.expect("unload shared worker");
        assert!(worker.is_unloaded());
    });
}

#[test]
fn async_listener_blob_and_background_write_blob_survive_frame_exit() {
    let _blob_guard = BLOB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // The guest timer may fire before install() returns.
    let base = yacordis_loader::live_blobs();
    let dir = TempPluginDir::new("async-blobs");
    let entry = dir.write(
        "blob_async.mjs",
        r#"
export const name = 'async-blob-demo'
export function apply(ctx) {
  ctx.on('blob/async-make', async (args) => {
    const keep = await ctx.writeBlob(new Uint8Array([1, 2, 3, 4]))
    // Unreturned blob should be reclaimed when the async invocation finishes.
    await ctx.writeBlob(new Uint8Array([9, 9, 9]))
    return { keep, tag: args.tag }
  })
  const timer = setTimeout(async () => {
    const bg = await ctx.writeBlob(new Uint8Array([5, 6, 7]))
    await ctx.emit('blob/bg-ready', { bg })
  }, 10)
  return () => clearTimeout(timer)
}
"#,
    );

    let ctx = Context::new();
    let (ready, bg_ref) = std::sync::mpsc::channel();
    ctx.on("blob/bg-ready", move |_, args| {
        ready.send(args["bg"].clone()).unwrap();
        None
    })
    .unwrap();

    let host = NodeLoader::load_file(&entry).expect("load blob_async");
    let fiber = host.install(&ctx, json!({})).expect("install blob_async");

    let reply = block_on(ctx.serial("blob/async-make", &json!({ "tag": "ok" }))).expect("reply");
    assert_eq!(reply["tag"], "ok");
    let adopted = blobs::take(&reply["keep"]).expect("returned async blob must survive");
    assert_eq!(adopted.as_slice(), &[1, 2, 3, 4]);

    let bg = bg_ref
        .recv_timeout(Duration::from_secs(3))
        .expect("bg blob event");
    let bg_bytes = blobs::take(&bg).expect("background writeBlob must survive");
    assert_eq!(bg_bytes.as_slice(), &[5, 6, 7]);
    assert_eq!(yacordis_loader::live_blobs(), base);

    fiber.dispose();
    host.unload().expect("unload blob_async");
}
