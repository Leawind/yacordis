//! Real child processes. Never exhaust the host or replay a failed request.
mod common;

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use common::{TempPluginDir, block_on};
use serde_json::{Value, json};
use yacordis::{Context, FiberState};
use yacordis_node::{
    NodeLoader, NodeOptions, NodeSupervisor, NodeWorker, RestartPolicy, SupervisorState,
};

const LIMIT: Duration = Duration::from_secs(8);
const SERVER: &str = r#"
import {appendFileSync} from 'node:fs'
export const provides=['svc']
export function apply(ctx,cfg) {
    ctx.set('svc',{pid:process.pid, cfg})
    if(cfg===false) return
    ctx.on('die',()=>{
        appendFileSync(new URL('./calls.txt',import.meta.url),'!')
        process.exit(23)
    })
}
"#;

// Pause a real ESM import until the test has performed its lifecycle action.
// Each flag is a separate file so neither side can observe a partial write.
const GATED_IMPORT: &str = r#"
import {existsSync, writeFileSync} from 'node:fs'
import {setTimeout} from 'node:timers/promises'
const flag = name => new URL('./' + name, import.meta.url)
writeFileSync(flag('entered'), '')
while(!existsSync(flag('resume'))) await setTimeout(5)
export const provides = ['gated']
export function apply(ctx) {
    writeFileSync(flag('applied'), '')
    ctx.set('gated', true)
}
"#;

fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "supervisor did not reach expected state"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn policy(max_restarts: u32) -> RestartPolicy {
    RestartPolicy {
        max_restarts,
        initial_delay: Duration::from_millis(20),
        max_delay: Duration::from_millis(30),
    }
}

#[test]
fn monitored_worker_keeps_the_user_log_sink_and_reports_actual_pid() {
    let (tx, rx) = mpsc::channel();
    let (logtx, logs) = mpsc::channel();
    let mut options = NodeOptions::default()
        .with_max_old_space_size_mib(NonZeroU32::new(64).unwrap())
        .with_memory_monitor(Duration::from_millis(100), move |sample| {
            let _ = tx.send(sample);
        });
    options.ipc.log_sink = Some(Arc::new(move |_, target, msg| {
        if target == "yacordis/node/memory" {
            let _ = logtx.send(msg.to_owned());
        }
    }));
    let dir = TempPluginDir::new("monitor");
    let path=dir.write("plugin.mjs",r#"
export const provides=['svc']
export function apply(ctx){
  ctx.set('svc',{pid:process.pid, heap:process.execArgv.includes('--max-old-space-size=64'), argv:process.argv.length})
  ctx.log('info','application log','yacordis/node/memory')
}
"#);
    let worker = NodeWorker::spawn_with_options(&options).unwrap();
    let plugin = worker.load_file(path).unwrap();
    let ctx = Context::new();
    let f = plugin.install(&ctx, Value::Null).unwrap();
    assert_eq!(logs.recv_timeout(LIMIT).unwrap(), "application log");
    let sample = rx.recv_timeout(LIMIT).unwrap();
    assert!(sample.rss > 0 && sample.heap_total >= sample.heap_used && sample.heap_used > 0);
    assert_eq!(
        *ctx.get::<Value>("svc").unwrap(),
        json!({"pid":sample.pid,"heap":true,"argv":3})
    );
    assert_eq!(rx.recv_timeout(LIMIT).unwrap().pid, sample.pid);
    f.dispose();
    drop(plugin);
    worker.unload().unwrap();
    assert!(worker.disconnect_info().is_none());
}

#[test]
fn recovery_shares_a_worker_preserves_isolation_and_never_replays_calls() {
    let dir = TempPluginDir::new("recover");
    let entry = dir.write("server.mjs", SERVER);
    let marker = dir.write("calls.txt", "");
    let client = dir.write(
        "client.mjs",
        r#"
export const provides=['client']
export const inject=['svc']
export async function apply(ctx) {
    const svc=await ctx.get('svc')
    ctx.set('client',{same:svc.pid===process.pid, cfg:svc.cfg})
}
"#,
    );
    let (tx, rx) = mpsc::channel();
    let group = NodeSupervisor::spawn(
        NodeOptions::default().with_on_disconnect(Arc::new(move |s| {
            let _ = tx.send(s.to_owned());
        })),
        policy(1),
    )
    .unwrap();
    let outside = NodeSupervisor::spawn(NodeOptions::default(), RestartPolicy::default()).unwrap();
    let ctx = Context::new();
    let isolated = ctx.isolate("svc");
    let arg = json!({"tag":"blue"});
    let a = group.install(&ctx, &entry, arg.clone()).unwrap();
    let b = group.install(&ctx, &client, Value::Null).unwrap();
    let peer = outside.install(&isolated, &entry, json!(false)).unwrap();
    ctx.quiesce();
    let before = ctx.get::<Value>("svc").unwrap()["pid"].clone();
    let stable = isolated.get::<Value>("svc").unwrap()["pid"].clone();
    assert_ne!(before, stable);
    assert_eq!(b.state(), FiberState::Active);
    assert_eq!(block_on(ctx.serial("die", &Value::Null)), None);
    rx.recv_timeout(LIMIT).unwrap();
    wait(|| group.restart_count() == 1 && group.state() == SupervisorState::Running);
    ctx.quiesce();
    let report = group.disconnect_info().unwrap();
    // The OS process launched through a Node version manager can be a shim.
    assert!(report.pid > 0);
    assert_eq!(report.status.and_then(|s| s.code()), Some(23));
    assert_eq!(group.restart_error(), None);
    assert_eq!(a.state(), FiberState::Active);
    assert_eq!(b.state(), FiberState::Active);
    assert_eq!(
        *ctx.get::<Value>("client").unwrap(),
        json!({"same":true,"cfg":arg})
    );
    assert_eq!(isolated.get::<Value>("svc").unwrap()["pid"], stable);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "!");
    assert_eq!(block_on(ctx.serial("die", &Value::Null)), None);
    rx.recv_timeout(LIMIT).unwrap();
    assert_eq!(group.state(), SupervisorState::Exhausted);
    assert_eq!(group.restart_count(), 1);
    assert!(group.install(&ctx, entry, Value::Null).is_err());
    assert!(!ctx.has("client") && !ctx.has("svc"));
    assert!(peer.dispose());
    assert!(a.dispose());
    assert!(block_on(b.dispose_async()));
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "!!");
}

#[test]
fn parent_teardown_during_backoff_unregisters_the_last_member() {
    let dir = TempPluginDir::new("cancel-restart");
    let mut p = policy(2);
    p.initial_delay = Duration::from_secs(30);
    p.max_delay = p.initial_delay;
    let group = NodeSupervisor::spawn(NodeOptions::default(), p).unwrap();
    let ctx = Context::new();
    let entry = dir.write("server.mjs", SERVER);
    let (tx, rx) = mpsc::channel();
    let parent = ctx
        .provide(&[], move |c| {
            tx.send(c.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let child = group
        .install(&rx.recv_timeout(LIMIT).unwrap(), entry, json!(1))
        .unwrap();
    ctx.quiesce();
    assert_eq!(child.state(), FiberState::Active);
    assert_eq!(ctx.bail("die", &Value::Null), None);
    wait(|| group.state() == SupervisorState::Backoff);
    block_on(parent.dispose_async());
    assert_eq!(group.state(), SupervisorState::Stopped);
    assert_eq!(group.restart_count(), 0);
    assert_eq!(child.state(), FiberState::Disposed);
    assert!(!ctx.has("svc"));
}

#[test]
fn restart_respects_competing_providers_and_explicit_removal() {
    let dir = TempPluginDir::new("supervised-pending");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    let entry = dir.write("server.mjs", SERVER);
    let child = group.install(&ctx, &entry, json!("retry")).unwrap();
    let retired = group
        .install(&ctx.isolate("svc"), &entry, json!("retire"))
        .unwrap();
    ctx.quiesce();
    assert!(retired.dispose());
    let backup = ctx
        .provide(&["svc"], |c| {
            c.set("svc", Arc::new(json!("backup")))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(backup.state(), FiberState::Pending);
    assert_eq!(ctx.bail("die", &Value::Null), None);
    wait(|| group.restart_count() == 1 && group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert_eq!(child.state(), FiberState::Pending);
    assert_eq!(retired.state(), FiberState::Disposed);
    assert_eq!(*ctx.get::<Value>("svc").unwrap(), json!("backup"));
    backup.dispose();
    ctx.quiesce();
    assert_eq!(child.state(), FiberState::Active);
    assert_eq!(ctx.get::<Value>("svc").unwrap()["cfg"], json!("retry"));
    group.shutdown();
    group.shutdown();
    assert!(!ctx.has("svc"));
    assert!(!child.dispose());
}

#[test]
fn disabled_by_default_and_bad_modules_do_not_start_recovery() {
    let dir = TempPluginDir::new("disabled");
    let group = NodeSupervisor::spawn(NodeOptions::default(), RestartPolicy::default()).unwrap();
    let ctx = Context::new();
    let broken = dir.write("broken.mjs", "throw new Error('import rejected')");
    assert!(group.install(&ctx, broken, json!({})).is_err());
    let bad = dir.write(
        "fail.mjs",
        "export function apply(){throw new Error('body rejected')}",
    );
    let failing = group.install(&ctx, bad, Value::Null).unwrap();
    ctx.quiesce();
    assert_eq!(failing.state(), FiberState::Failed);
    assert!(failing.error().unwrap().contains("body rejected"));
    assert_eq!(group.state(), SupervisorState::Running);
    let entry = dir.write("server.mjs", SERVER);
    let _plugin = group.install(&ctx, &entry, Value::Null).unwrap();
    ctx.quiesce();
    ctx.bail("die", &Value::Null);
    wait(|| group.state() == SupervisorState::Exhausted);
    assert_eq!(group.restart_count(), 0);
}

#[test]
fn removing_a_plugin_during_reimport_does_not_publish_it() {
    let dir = TempPluginDir::new("remove-during-import");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    let target = dir.write("target.mjs", "export function apply(){}");
    let remove = group.install(&ctx, &target, Value::Null).unwrap();
    let server = group
        .install(&ctx, dir.write("server.mjs", SERVER), Value::Null)
        .unwrap();
    ctx.quiesce();
    dir.write("target.mjs", GATED_IMPORT);
    ctx.bail("die", &Value::Null);
    wait(|| target.with_file_name("entered").exists());
    assert!(block_on(remove.dispose_async()));
    dir.write("resume", "");
    wait(|| group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert_eq!(remove.state(), FiberState::Disposed);
    assert_eq!(server.state(), FiberState::Active);
    assert!(!target.with_file_name("applied").exists());
}

#[test]
fn shutdown_while_initial_import_is_pending_rejects_the_install() {
    let dir = TempPluginDir::new("shutdown-install");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    let path = dir.write("target.mjs", GATED_IMPORT);
    std::thread::scope(|s| {
        let installing = s.spawn(|| group.install(&ctx, &path, Value::Null));
        wait(|| path.with_file_name("entered").exists());
        group.shutdown();
        dir.write("resume", "");
        assert!(installing.join().unwrap().is_err());
    });
    ctx.quiesce();
    assert!(!path.with_file_name("applied").exists());
    assert!(!ctx.has("gated"));
    assert_eq!(group.state(), SupervisorState::Stopped);
    assert_eq!(group.restart_count(), 0);
    assert!(group.disconnect_info().is_none());
}

// Act after the guest child binds to the worker and before component_dyn
// returns. Keep a log so even a transient reimport or apply is observable.
fn during_initial_install(
    dir: &TempPluginDir,
    group: &NodeSupervisor,
    ctx: &Context,
    action: impl FnOnce(),
) {
    let path = dir.write(
        "tentative.mjs",
        r#"
import {appendFileSync} from 'node:fs'
const log = new URL('./attempts.txt', import.meta.url)
appendFileSync(log, 'import\n')
export const name = 'tentative'
export const provides = ['tentative']
export function apply(ctx) {
    appendFileSync(log, 'apply\n')
    ctx.set('tentative', process.pid)
}
"#,
    );
    let (entered, ready) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let gate = Mutex::new(Some(gate));
    let hook = ctx
        .on("internal/fiber", move |_, args| {
            if args[0]["name"] == "tentative" && args[0]["state"] == "pending" {
                let first = gate.lock().unwrap().take();
                if let Some(gate) = first {
                    entered.send(()).unwrap();
                    let _ = gate.recv_timeout(LIMIT);
                }
            }
            None
        })
        .unwrap();
    std::thread::scope(|s| {
        let installing = s.spawn(|| group.install(ctx, &path, Value::Null));
        ready.recv_timeout(LIMIT).unwrap();
        action();
        resume.send(()).unwrap();
        assert!(installing.join().unwrap().is_err());
    });
    hook.dispose();
    ctx.quiesce();
    assert_eq!(
        std::fs::read_to_string(path.with_file_name("attempts.txt")).unwrap(),
        "import\n"
    );
    assert!(!ctx.has("tentative"));
}

#[test]
fn crash_during_initial_install_restores_only_committed_siblings() {
    let dir = TempPluginDir::new("crash-initial-install");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    let sibling = group
        .install(&ctx, dir.write("server.mjs", SERVER), json!("stable"))
        .unwrap();
    ctx.quiesce();
    let old_pid = ctx.get::<Value>("svc").unwrap()["pid"].clone();
    during_initial_install(&dir, &group, &ctx, || {
        ctx.bail("die", &Value::Null);
        wait(|| group.restart_count() == 1 && group.state() == SupervisorState::Running);
        ctx.quiesce();
        assert!(!ctx.has("tentative"));
        assert_eq!(sibling.state(), FiberState::Active);
        let service = ctx.get::<Value>("svc").unwrap();
        assert_ne!(service["pid"], old_pid);
        assert_eq!(service["cfg"], json!("stable"));
    });
    assert!(sibling.dispose());
    assert!(ctx.installed_components().is_empty());
}

#[test]
fn an_initial_install_alone_cannot_start_recovery() {
    let dir = TempPluginDir::new("crash-only-install");
    let (tx, disconnected) = mpsc::channel();
    let options = NodeOptions::default().with_on_disconnect(Arc::new(move |_| {
        let _ = tx.send(());
    }));
    let group = NodeSupervisor::spawn(options, policy(1)).unwrap();
    let ctx = Context::new();
    during_initial_install(&dir, &group, &ctx, || {
        let exit = dir.write("exit.mjs", "process.exit(23)");
        assert!(group.install(&ctx, exit, Value::Null).is_err());
        disconnected.recv_timeout(LIMIT).unwrap();
        assert_eq!(group.state(), SupervisorState::Stopped);
    });
    assert_eq!(group.restart_count(), 0);
    assert!(ctx.installed_components().is_empty());
}

#[test]
fn shutdown_disposes_an_initial_install_before_it_commits() {
    let dir = TempPluginDir::new("shutdown-bound-install");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    during_initial_install(&dir, &group, &ctx, || {
        group.shutdown();
        assert!(ctx.installed_components().is_empty());
    });
    assert_eq!(group.state(), SupervisorState::Stopped);
}

#[test]
fn initial_import_cannot_outlive_the_parent_activation_that_started_it() {
    let dir = TempPluginDir::new("restart-parent");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(1)).unwrap();
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel();
    let parent = ctx
        .provide(&[], move |scope| {
            tx.send(scope.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let original = rx.recv_timeout(LIMIT).unwrap();
    let path = dir.write("target.mjs", GATED_IMPORT);
    let next = std::thread::scope(|s| {
        let installing = s.spawn(|| group.install(&original, &path, Value::Null));
        wait(|| path.with_file_name("entered").exists());
        parent.restart().unwrap();
        let next = rx.recv_timeout(LIMIT).unwrap();
        assert_eq!(next.fiber().id(), original.fiber().id());
        dir.write("resume", "");
        assert!(installing.join().unwrap().is_err());
        next
    });
    ctx.quiesce();
    assert!(!path.with_file_name("applied").exists());
    assert!(!ctx.has("gated"));
    let plugin = group.install(&next, &path, Value::Null).unwrap();
    ctx.quiesce();
    assert_eq!(plugin.state(), FiberState::Active);
    assert_eq!(group.restart_count(), 0);

    // A context which was already disposed must not even run module code.
    assert!(parent.dispose());
    assert_eq!(plugin.state(), FiberState::Disposed);
    let entered = dir.write("entered", "untouched");
    assert!(group.install(&next, path, Value::Null).is_err());
    assert_eq!(std::fs::read_to_string(entered).unwrap(), "untouched");
}

#[test]
fn shutdown_mid_recovery_retires_restored_siblings_and_rejects_pending_import() {
    let dir = TempPluginDir::new("shutdown-recovery");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(2)).unwrap();
    let ctx = Context::new();
    let svc = group
        .install(&ctx, dir.write("server.mjs", SERVER), Value::Null)
        .unwrap();
    let path = dir.write("target.mjs", "export function apply(){}");
    let pending = group.install(&ctx, &path, Value::Null).unwrap();
    ctx.quiesce();
    dir.write(
        "target.mjs",
        &format!("{GATED_IMPORT}\nprocess.once('exit', () => writeFileSync(flag('exited'), ''))"),
    );
    ctx.bail("die", &Value::Null);
    wait(|| path.with_file_name("entered").exists());
    ctx.quiesce();
    assert_eq!(group.state(), SupervisorState::Restarting);
    assert!(ctx.has("svc"));
    assert!(group.install(&ctx, &path, Value::Null).is_err());
    group.shutdown();
    dir.write("resume", "");
    wait(|| path.with_file_name("exited").exists());
    ctx.quiesce();
    assert_eq!(group.state(), SupervisorState::Stopped);
    assert_eq!(group.restart_count(), 1);
    assert_eq!(pending.state(), FiberState::Disposed);
    assert_eq!(svc.state(), FiberState::Disposed);
    assert!(!path.with_file_name("applied").exists());
    assert!(!ctx.has("svc") && !ctx.has("gated"));
}

#[test]
fn crash_mid_recovery_retires_restored_siblings_before_the_next_attempt() {
    let dir = TempPluginDir::new("second-crash");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(2)).unwrap();
    let ctx = Context::new();
    let svc = group
        .install(&ctx, dir.write("server.mjs", SERVER), json!("stable"))
        .unwrap();
    let path = dir.write("target.mjs", "export function apply(){}");
    let target = group.install(&ctx, &path, Value::Null).unwrap();
    ctx.quiesce();
    dir.write(
        "target.mjs",
        &format!(
            "{GATED_IMPORT}\nif(!existsSync(flag('failed'))) {{ writeFileSync(flag('failed'),''); process.exit(51) }}"
        ),
    );
    ctx.bail("die", &Value::Null);
    wait(|| path.with_file_name("entered").exists());
    ctx.quiesce();
    assert_eq!(group.state(), SupervisorState::Restarting);
    let transient_pid = ctx.get::<Value>("svc").unwrap()["pid"].clone();
    dir.write("resume", "");
    wait(|| group.restart_count() == 2 && group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert_eq!(group.restart_error(), None);
    assert_eq!(svc.state(), FiberState::Active);
    assert_eq!(target.state(), FiberState::Active);
    assert_eq!(target.error(), None);
    let current = ctx.get::<Value>("svc").unwrap();
    assert_ne!(current["pid"], transient_pid);
    assert_eq!(current["cfg"], json!("stable"));
    assert_eq!(*ctx.get::<Value>("gated").unwrap(), json!(true));
    assert_eq!(
        std::fs::read_to_string(path.with_file_name("calls.txt")).unwrap(),
        "!"
    );
    ctx.bail("die", &Value::Null);
    wait(|| group.state() == SupervisorState::Exhausted);
    assert_eq!(group.restart_count(), 2);
    assert!(!ctx.has("svc") && !ctx.has("gated"));
}

#[test]
fn failed_worker_restarts_also_consume_the_budget() {
    let dir = TempPluginDir::new("failed-restarts");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(2)).unwrap();
    let ctx = Context::new();
    let entry = dir.write("server.mjs", SERVER);
    let plugin = group.install(&ctx, &entry, Value::Null).unwrap();
    ctx.quiesce();
    dir.write("server.mjs", "process.exit(51)");
    ctx.bail("die", &Value::Null);
    wait(|| group.state() == SupervisorState::Exhausted);
    assert_eq!(group.restart_count(), 2);
    assert!(group.restart_error().is_some());
    assert!(!ctx.has("svc"));
    assert!(plugin.dispose());
}

#[test]
fn parent_removed_during_reimport_clears_earlier_failure_and_keeps_sibling() {
    let dir = TempPluginDir::new("retire-failed");
    let group = NodeSupervisor::spawn(NodeOptions::default(), policy(2)).unwrap();
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel();
    let parent = ctx
        .provide(&[], move |scope| {
            tx.send(scope.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let path = dir.write("tenant.mjs", "export function apply(){}");
    let tenant = group
        .install(&rx.recv_timeout(LIMIT).unwrap(), &path, Value::Null)
        .unwrap();
    let sibling = group
        .install(&ctx, dir.write("server.mjs", SERVER), json!("survivor"))
        .unwrap();
    ctx.quiesce();

    dir.write("tenant.mjs", "throw Error('tenant refused')");
    ctx.bail("die", &Value::Null);
    wait(|| group.restart_count() == 1 && group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert_eq!(tenant.state(), FiberState::Failed);
    assert!(tenant.error().unwrap().contains("tenant refused"));
    assert_eq!(sibling.state(), FiberState::Active);
    assert_eq!(group.restart_error(), None);

    dir.write("tenant.mjs", GATED_IMPORT);
    ctx.bail("die", &Value::Null);
    wait(|| path.with_file_name("entered").exists());
    assert_eq!(group.state(), SupervisorState::Restarting);
    assert!(block_on(parent.dispose_async()));
    let removed_state = tenant.state();
    let removed_error = tenant.error();
    dir.write("resume", "");
    wait(|| group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert_eq!(removed_state, FiberState::Disposed);
    assert_eq!(removed_error, None);
    assert!(!path.with_file_name("applied").exists());
    assert!(!ctx.has("gated"));
    assert_eq!(sibling.state(), FiberState::Active);
    assert_eq!(ctx.get::<Value>("svc").unwrap()["cfg"], json!("survivor"));
    assert_eq!(group.restart_count(), 2);
}

#[test]
#[ignore = "slow: recover from a bounded fatal V8 allocation failure"]
fn supervised_worker_recovers_from_oom_without_replaying_the_request() {
    let dir = TempPluginDir::new("supervised-oom");
    let marker = dir.write("calls", "");
    let source = r#"
        import {appendFileSync} from 'node:fs'
        export const provides = ['svc']
        export function apply(ctx, config) {
            ctx.setRpc('svc', {
                get: () => config,
                fail() {
                    appendFileSync(new URL('./calls', import.meta.url), '!')
                    // ALLOCATE
                }
            })
        }
    "#
    .replace("// ALLOCATE", common::OOM);
    let entry = dir.write("plugin.mjs", &source);
    let mut options = NodeOptions::default()
        .with_cwd(entry.parent().unwrap())
        .with_call_timeout(LIMIT)
        .with_max_old_space_size_mib(NonZeroU32::new(32).unwrap());
    options.ipc.log_sink = Some(Arc::new(|_, _, _| {}));
    let group = NodeSupervisor::spawn(options, policy(1)).unwrap();
    let ctx = Context::new();
    let plugin = group.install(&ctx, entry, json!(42)).unwrap();
    ctx.quiesce();
    let old = ctx.bind_rpc("svc").unwrap();
    assert_eq!(block_on(old.call("get", Value::Null)).unwrap(), 42);
    assert!(common::block_on_timeout(old.call("fail", Value::Null), LIMIT * 2).is_err());
    wait(|| group.restart_count() == 1 && group.state() == SupervisorState::Running);
    ctx.quiesce();
    assert!(group.disconnect_info().unwrap().suspected_oom);
    assert!(block_on(old.call("get", Value::Null)).is_err());
    assert_eq!(
        block_on(ctx.call_rpc("svc", "get", Value::Null)).unwrap(),
        42
    );
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "!");
    assert!(plugin.dispose());
}

#[test]
#[ignore = "slow: 256 cross-process replacements and forced guest collection"]
fn hot_replacement_releases_guest_closures_and_external_buffers() {
    let dir = TempPluginDir::new("replace-memory");
    let entry = dir.write(
        "provider.mjs",
        r#"
        export const provides = ['live']
        export function apply(ctx) {
            const buffer = Buffer.alloc(512 * 1024, 7)
            ctx.setRpc('live', { size: () => buffer.length })
        }
    "#,
    );
    let probe = dir.write(
        "probe.mjs",
        r#"
        export function apply(ctx) {
            ctx.on('probe', () => {
                globalThis.gc()
                globalThis.gc()
                return process.memoryUsage()
            })
        }
    "#,
    );
    let options = NodeOptions::default()
        .with_node_arg("--expose-gc")
        .with_call_timeout(LIMIT);
    let hosts = [0, 1].map(|_| NodeLoader::load_with_options(&entry, &options).unwrap());
    let probes = [0, 1].map(|i| {
        let ctx = Context::new();
        let module = hosts[i].load_module(&probe).unwrap();
        let handle = module.install(&ctx, Value::Null).unwrap();
        assert!(handle.is_active());
        (ctx, handle)
    });
    let ctx = Context::new();
    let fiber = hosts[0].install(&ctx, Value::Null).unwrap();
    let mut baseline = [Value::Null, Value::Null];
    for round in 1..=256 {
        let from = (round - 1) % 2;
        let to = round % 2;
        let replaced = block_on(hosts[from].replace_in_async(&ctx, &hosts[to])).unwrap();
        assert_eq!(replaced[0].id(), fiber.id());
        if round != 16 && round % 64 != 0 {
            continue;
        }
        assert_eq!(
            block_on(ctx.call_rpc("live", "size", Value::Null)).unwrap(),
            512 * 1024
        );
        for (i, (scope, _)) in probes.iter().enumerate() {
            let usage = scope.bail("probe", &Value::Null).unwrap();
            println!("round={round} guest={i} bytes={usage}");
            if round == 16 {
                baseline[i] = usage;
                continue;
            }
            // Compare equal phases after warmup. Each guest would retain
            // 60 MiB by the final probe if every registration leaked. RSS
            // includes allocator arenas and is recorded for diagnosis only.
            for (key, mib) in [("arrayBuffers", 8), ("external", 12), ("heapUsed", 16)] {
                let growth = usage[key]
                    .as_u64()
                    .unwrap()
                    .saturating_sub(baseline[i][key].as_u64().unwrap());
                assert!(
                    growth < mib * 1024 * 1024,
                    "guest {i} retained {growth} bytes of {key}"
                );
            }
        }
    }
    block_on(fiber.dispose_async());
    for ((_, handle), host) in probes.into_iter().zip(hosts) {
        block_on(handle.dispose_async());
        assert_eq!(host.resource_counts(), (0, 0));
        host.unload().unwrap();
    }
}
