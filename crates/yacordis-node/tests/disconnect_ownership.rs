//! Session failure and ownership of out-of-process components.
//!
//! A module imported into a running subprocess can terminate it independently
//! of its root component. JS promises, IPC acknowledgements, and paused Rust
//! futures select the ordering at the install and replacement boundaries.
//! Only the two explicit, bounded V8 heap tests trigger actual OOM.
mod common;

use common::{OOM, TempPluginDir};
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::task::{Context as TaskContext, Waker};
use std::time::{Duration, Instant};
use yacordis::prelude::*;
use yacordis_node::{IpcComponentHost, NodeLoader, NodeOptions, NodeWorker};

const LIMIT: Duration = Duration::from_secs(8);

#[track_caller]
fn block_on<F: Future>(future: F) -> F::Output {
    common::block_on_timeout(future, LIMIT * 2)
}

const A: &str = r#"export const provides=['svc']
    export function apply(ctx) {ctx.set('svc','A')}"#;
const B: &str = r#"export const provides=['svc']
    export function apply(ctx) {ctx.set('svc','B')}"#;
const C: &str = r#"export const provides=['svc']
    export function apply(ctx) {ctx.set('svc','C')}"#;
const GATED: &str = r#"export const provides=['svc']
    export async function apply(ctx) {
      await new Promise(resolve => { globalThis.release=resolve; console.log('entered') })
      await ctx.set('svc','B')
    }"#;
const FAIL: &str = r#"export const provides=['svc']
    export function apply(){throw new Error('intentional apply failure')}"#;
const WAIT: &str = r#"export const provides=['svc']
    export const inject=['absent']
    export function apply(ctx){ctx.set('svc','late')}"#;
const RPC: &str = r#"export const provides=['svc']
    export function apply(ctx,tag){
      ctx.setRpc('svc', { ping(){return tag}, die(){process.exit(62)} })
    }"#;
const EXIT: &str = "process.exit(61)";

struct Peer {
    host: IpcComponentHost,
    dir: TempPluginDir,
    closed: mpsc::Receiver<String>,
    logs: mpsc::Receiver<String>,
}

impl Peer {
    fn new(source: &str) -> Self {
        Self::spawn(source, false)
    }
    fn spawn(source: &str, small_heap: bool) -> Self {
        let dir = TempPluginDir::new("session-owner");
        let entry = dir.write("root.mjs", source);
        let (tx, closed) = mpsc::channel();
        let (log_tx, logs) = mpsc::channel();
        let mut opts = NodeOptions::default()
            .with_cwd(entry.parent().unwrap())
            .with_call_timeout(LIMIT)
            .with_on_disconnect(Arc::new(move |why| {
                let _ = tx.send(why.to_owned());
            }));
        opts.ipc.log_sink = Some(Arc::new(move |_, _, s| {
            let _ = log_tx.send(s.to_owned());
        }));
        if small_heap {
            opts = opts.with_max_old_space_size_mib(std::num::NonZeroU32::new(32).unwrap());
        }
        let host = NodeLoader::load_with_options(entry, &opts).unwrap();
        Self {
            host,
            dir,
            closed,
            logs,
        }
    }
    fn wait_log(&self, needle: &str) {
        let deadline = Instant::now() + LIMIT;
        let mut prior = Vec::new();
        loop {
            let l = self
                .logs
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|e| panic!("no {needle:?} in {prior:?}: {e}"));
            if l.contains(needle) {
                return;
            }
            prior.push(l);
        }
    }
    fn ready(&self, c: &Context) -> FiberHandle {
        let f = self.host.install(c, Value::Null).unwrap();
        assert_eq!(f.state(), FiberState::Active, "{:?}", f.error());
        f
    }
    fn crash(&self) {
        self.crash_with(EXIT)
    }
    // Use a separate module so the victim need not register an event handler,
    // finish apply, or even reach its first activation.
    #[track_caller]
    fn crash_with(&self, js: &str) {
        assert!(
            self.host
                .load_module(self.dir.write("stop.mjs", js))
                .is_err()
        );
        self.wait_disconnect();
        if js == OOM {
            self.wait_log("heap out of memory");
            let report = self.host.disconnect_info().unwrap();
            assert!(report.suspected_oom, "{report:?}");
            assert!(report.stderr_tail.contains("heap out of memory"));
            assert!(!report.status.unwrap().success());
        }
    }
    fn wait_disconnect(&self) {
        let reason = self
            .closed
            .recv_timeout(LIMIT)
            .expect("missing disconnect notification");
        assert!(!self.host.is_alive());
        let report = self.host.disconnect_info().expect("report before callback");
        assert!(report.pid > 0);
        assert_eq!(report.reason, reason);
        assert!(report.stderr_tail.len() <= 64 * 1024);
    }
    fn release(&self) {
        drop(
            self.host
                .load_module(self.dir.write(
                    "release.mjs",
                    "globalThis.release(); export function apply(){}",
                ))
                .unwrap(),
        );
    }
    #[track_caller]
    fn closed_clean(&self) {
        assert_eq!(self.host.resource_counts(), (0, 0));
        self.host
            .unload()
            .expect("disconnect left a lease or adapter");
        self.host.unload().expect("idempotent unload");
        assert!(self.closed.try_recv().is_err(), "duplicate disconnect");
    }
}

// Poll exactly once, leaving the lifecycle executor free to complete the
// component body without resuming its original caller.
#[track_caller]
fn poll_pending<F: Future>(f: Pin<&mut F>) {
    assert!(
        f.poll(&mut TaskContext::from_waker(Waker::noop()))
            .is_pending()
    );
}
#[track_caller]
fn state(f: &FiberHandle) -> FiberState {
    let state = f.settle(LIMIT).state;
    assert!(state.is_settled(), "fiber did not settle: {state:?}");
    state
}
fn value(c: &Context) -> Option<Value> {
    c.get::<Value>("svc").map(|v| (*v).clone())
}
#[track_caller]
fn still(c: &Context, f: &FiberHandle, v: &str) {
    assert_eq!((state(f), value(c)), (FiberState::Active, Some(json!(v))));
}
#[track_caller]
fn retired(c: &Context, f: &FiberHandle) {
    assert_eq!((state(f), c.has("svc")), (FiberState::Disposed, false));
}
fn native(v: &'static str) -> Arc<dyn Component> {
    Arc::new(provider(
        &["svc"],
        move |c: &Context, _: &Value| -> ComponentResult {
            c.set("svc", Arc::new(json!(v)))?;
            Ok(())
        },
    ))
}

mod install {
    use super::*;

    #[test]
    fn regular_and_async_across_roots() {
        let p = Peer::new(A);
        let (a, b) = (Context::new(), Context::new());
        let first = p.ready(&a);
        let second = block_on(p.host.install_async(&b, Value::Null)).unwrap();
        still(&b, &second, "A");
        p.crash();
        retired(&a, &first);
        retired(&b, &second);
        p.closed_clean();
    }

    #[test]
    fn erased_sync() {
        let (p, c) = (Peer::new(A), Context::new());
        let f = c.component_dyn(p.host.component(), Value::Null).unwrap();
        still(&c, &f, "A");
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn erased_async() {
        let (p, c) = (Peer::new(A), Context::new());
        let f = block_on(c.component_dyn_async(p.host.component(), Value::Null)).unwrap();
        still(&c, &f, "A");
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn erased_and_wrapped_same_process() {
        let (p, c) = (Peer::new(A), Context::new());
        let d = c.isolate("svc");
        let x = p.ready(&c);
        let y = d.component_dyn(p.host.component(), Value::Null).unwrap();
        still(&d, &y, "A");
        p.crash();
        retired(&c, &x);
        retired(&d, &y);
        p.closed_clean();
    }

    #[test]
    fn erased_pending_never_applied() {
        let (p, c) = (Peer::new(WAIT), Context::new());
        let f = c.component_dyn(p.host.component(), Value::Null).unwrap();
        assert_eq!(state(&f), FiberState::Pending);
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn pending_has_no_guest_callbacks() {
        let (p, c) = (Peer::new(WAIT), Context::new());
        let f = p.host.install(&c, Value::Null).unwrap();
        assert_eq!(state(&f), FiberState::Pending);
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn failed_apply_remains_owned_until_disconnect() {
        let (p, c) = (Peer::new(FAIL), Context::new());
        let f = p.host.install(&c, Value::Null).unwrap();
        assert_eq!(state(&f), FiberState::Failed);
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn module_erased() {
        let (p, c) = (Peer::new(A), Context::new());
        let m = p.host.load_module(p.dir.write("module.mjs", B)).unwrap();
        let f = block_on(c.component_dyn_async(m.component(), Value::Null)).unwrap();
        still(&c, &f, "B");
        p.crash();
        drop(m);
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn module_wrapped() {
        let (p, c) = (Peer::new(A), Context::new());
        let m = p.host.load_module(p.dir.write("module.mjs", B)).unwrap();
        let f = m.install(&c, Value::Null).unwrap();
        still(&c, &f, "B");
        p.crash();
        drop(m);
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn nested_child_and_parent_retire() {
        let c = Context::new();
        let p = Peer::new(
            r#"export async function apply(ctx) {
          await ctx.use({provides:['svc'], apply(child){child.set('svc','child')}})
        }"#,
        );
        let f = p.ready(&c);
        still(&c, &f, "child");
        p.crash();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn crash_during_apply_rolls_back() {
        let c = Context::new();
        let p = Peer::new(
            r#"export const provides=['svc']
          export async function apply(ctx){
            await ctx.set('svc','partial'); process.exit(81)
          }"#,
        );
        let f = block_on(p.host.install_async(&c, Value::Null)).unwrap();
        p.wait_disconnect();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn lost_install_waiter_does_not_cancel_cleanup() {
        let (p, c) = (Peer::new(GATED), Context::new());
        let mut installing = Box::pin(p.host.install_async(&c, Value::Null));
        poll_pending(installing.as_mut());
        p.wait_log("entered");
        drop(installing);
        p.crash();
        block_on(c.quiesce_async());
        assert!(!c.has("svc"));
        p.closed_clean();
    }
}

mod replace {
    use super::*;

    fn started() -> (Context, Peer, Peer, FiberHandle) {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(GATED));
        let f = a.ready(&c);
        (c, a, b, f)
    }

    // Even an indefinitely delayed consumer must not control who owns a fiber.
    fn old_dies_during_apply(oom: bool) {
        let (c, a, b) = (Context::new(), Peer::spawn(A, oom), Peer::new(GATED));
        let f = a.ready(&c);
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        assert_eq!(f.state(), FiberState::Loading);
        a.crash_with(if oom { OOM } else { EXIT });
        b.release();
        let result = block_on(op);
        let observed = state(&f);
        assert!(b.host.is_alive());
        assert_eq!(observed, FiberState::Active, "replace result {result:?}");
        let moved = result.unwrap();
        assert_eq!(moved[0].id(), f.id());
        still(&c, &f, "B");
        a.closed_clean();
        b.crash();
        retired(&c, &f);
        b.closed_clean();
    }

    #[test]
    fn old_exits_during_new_apply() {
        old_dies_during_apply(false)
    }

    #[test]
    #[ignore = "slow: bounded fatal V8 heap exhaustion in old subprocess"]
    fn old_oom_during_new_apply() {
        old_dies_during_apply(true)
    }

    #[test]
    fn target_exits_during_apply() {
        let (c, a, b, f) = started();
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        b.crash();
        assert!(block_on(op).is_err(), "target died during apply");
        retired(&c, &f);
        a.host.unload().unwrap();
        b.closed_clean();
    }

    #[test]
    fn old_exits_before_future_repolled() {
        let (c, a, b, f) = started();
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        b.release();
        still(&c, &f, "B");
        a.crash();
        let handles = block_on(op).unwrap();
        assert_eq!(handles[0].id(), f.id());
        still(&c, &f, "B");
        a.closed_clean();
    }

    #[test]
    fn target_exits_before_future_repolled() {
        let (c, a, b, f) = started();
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        b.release();
        still(&c, &f, "B");
        b.crash();
        assert!(block_on(op).is_err(), "disposal superseded replacement");
        retired(&c, &f);
        b.closed_clean();
    }

    fn abandon(kill_old: bool) {
        let (c, a, b, f) = started();
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        drop(op);
        b.release();
        still(&c, &f, "B");
        if kill_old {
            a.crash();
            still(&c, &f, "B");
            a.closed_clean();
        } else {
            b.crash();
            retired(&c, &f);
            b.closed_clean();
        }
    }

    #[test]
    fn cancel_wait_then_old_exits() {
        abandon(true)
    }

    #[test]
    fn cancel_wait_then_new_exits() {
        abandon(false)
    }

    #[test]
    fn late_completion_cannot_reclaim_b_after_a_b_c() {
        let (c, a, b, f) = started();
        let last = Peer::new(C);
        let mut first = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(first.as_mut());
        b.wait_log("entered");
        b.release();
        still(&c, &f, "B");
        block_on(b.host.replace_in_async(&c, &last.host)).unwrap();
        still(&c, &f, "C");
        assert!(block_on(first).is_err(), "replacement was superseded");
        b.crash();
        still(&c, &f, "C");
        b.closed_clean();
        last.crash();
        retired(&c, &f);
    }

    #[test]
    fn late_completion_cannot_reclaim_b_after_a_b_a() {
        let (c, a, b, f) = started();
        let mut first = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(first.as_mut());
        b.wait_log("entered");
        b.release();
        still(&c, &f, "B");
        block_on(b.host.replace_in_async(&c, &a.host)).unwrap();
        still(&c, &f, "A");
        assert!(block_on(first).is_err(), "replacement was superseded");
        b.crash();
        still(&c, &f, "A");
        b.closed_clean();
        a.crash();
        retired(&c, &f);
    }

    #[test]
    fn serialized_a_b_a() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = a.ready(&c);
        let id = f.id();
        block_on(a.host.replace_in_async(&c, &b.host)).unwrap();
        still(&c, &f, "B");
        block_on(b.host.replace_in_async(&c, &a.host)).unwrap();
        still(&c, &f, "A");
        b.crash();
        still(&c, &f, "A");
        b.closed_clean();
        assert_eq!(id, f.id());
        a.crash();
        retired(&c, &f);
        a.closed_clean();
    }

    #[test]
    fn sync_replacement_reports_async_body_failure() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(FAIL));
        let fiber = a.ready(&c);
        let err = a
            .host
            .replace_in(&c, &b.host)
            .expect_err("new apply failed");
        assert!(
            err.to_string().contains("intentional apply failure"),
            "{err}"
        );
        assert_eq!(fiber.state(), FiberState::Failed);
        a.host.unload().unwrap();
        b.crash();
        retired(&c, &fiber);
    }

    #[test]
    fn sync_replacement_reports_target_disconnect_while_waiting() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(GATED));
        let fiber = a.ready(&c);
        std::thread::scope(|s| {
            let (old, new) = (&a.host, &b.host);
            let op = s.spawn(|| old.replace_in(&c, new));
            b.wait_log("entered");
            b.crash();
            assert!(op.join().unwrap().is_err());
        });
        retired(&c, &fiber);
        a.host.unload().unwrap();
        b.closed_clean();
    }

    #[test]
    fn sync_completed_then_old_exits() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = a.ready(&c);
        a.host.replace_in(&c, &b.host).unwrap();
        still(&c, &f, "B");
        a.crash();
        still(&c, &f, "B");
        a.closed_clean();
        b.crash();
        retired(&c, &f);
        b.closed_clean();
    }

    #[test]
    fn direct_context_swap_then_old_exits() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = a.ready(&c);
        block_on(c.replace_component_async(a.host.component(), b.host.component())).unwrap();
        still(&c, &f, "B");
        a.crash();
        still(&c, &f, "B");
    }

    #[test]
    fn direct_context_swap_then_target_exits() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = a.ready(&c);
        c.replace_component(a.host.component(), b.host.component())
            .unwrap();
        still(&c, &f, "B");
        b.crash();
        retired(&c, &f);
    }

    #[test]
    fn node_to_native_then_old_exits() {
        let (c, a) = (Context::new(), Peer::new(A));
        let f = a.ready(&c);
        block_on(c.replace_component_async(a.host.component(), native("rust"))).unwrap();
        still(&c, &f, "rust");
        a.crash();
        still(&c, &f, "rust");
    }

    #[test]
    fn native_to_node_then_new_exits() {
        let (c, b) = (Context::new(), Peer::new(B));
        let rust = native("rust");
        let f = c.component_dyn(rust.clone(), Value::Null).unwrap();
        block_on(c.replace_component_async(rust, b.host.component())).unwrap();
        still(&c, &f, "B");
        b.crash();
        retired(&c, &f);
    }

    #[test]
    fn only_the_selected_root_moves() {
        let (a, b) = (Peer::new(A), Peer::new(B));
        let (left, right) = (Context::new(), Context::new());
        let x = a.ready(&left);
        let y = a.ready(&right);
        block_on(a.host.replace_in_async(&left, &b.host)).unwrap();
        still(&left, &x, "B");
        still(&right, &y, "A");
        a.crash();
        retired(&right, &y);
        still(&left, &x, "B");
        a.closed_clean();
        b.crash();
        retired(&left, &x);
        b.closed_clean();
    }

    #[test]
    fn failure_then_recovery_does_not_retain_old_owner() {
        let (c, a, b, last) = (Context::new(), Peer::new(A), Peer::new(FAIL), Peer::new(C));
        let f = a.ready(&c);
        assert!(block_on(a.host.replace_in_async(&c, &b.host)).is_err());
        assert_eq!(state(&f), FiberState::Failed);
        block_on(b.host.replace_in_async(&c, &last.host)).unwrap();
        still(&c, &f, "C");
        a.crash();
        still(&c, &f, "C");
        b.crash();
        still(&c, &f, "C");
        last.crash();
        retired(&c, &f);
    }

    fn partial(kill_old: bool) {
        let (c, a) = (Context::new(), Peer::new(A));
        let d = c.isolate("svc");
        let b = Peer::new(
            r#"export const provides=['svc']
            export function apply(ctx,config){
              if(config.bad) throw Error('one failure');
              ctx.set('svc','B')
            }"#,
        );
        let good = a.host.install(&c, json!({"bad":false})).unwrap();
        let bad = a.host.install(&d, json!({"bad":true})).unwrap();
        still(&c, &good, "A");
        still(&d, &bad, "A");
        assert!(block_on(a.host.replace_in_async(&c, &b.host)).is_err());
        assert_eq!(state(&bad), FiberState::Failed);
        still(&c, &good, "B");
        if kill_old {
            a.crash();
            still(&c, &good, "B");
            assert_eq!(state(&bad), FiberState::Failed);
        } else {
            b.crash();
            retired(&c, &good);
            retired(&d, &bad);
        }
    }

    #[test]
    fn batch_partial_failure_then_old_exits() {
        partial(true)
    }

    #[test]
    fn batch_partial_failure_then_target_exits() {
        partial(false)
    }

    #[test]
    fn pending_target_is_owned_before_first_apply() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(WAIT));
        let f = a.ready(&c);
        block_on(a.host.replace_in_async(&c, &b.host)).unwrap();
        assert_eq!(state(&f), FiberState::Pending);
        a.crash();
        assert_eq!(state(&f), FiberState::Pending);
        b.crash();
        retired(&c, &f);
    }
}

mod runtime {
    use super::*;

    #[test]
    fn clean_shutdown_is_not_a_crash() {
        let (p, c) = (Peer::new(A), Context::new());
        let f = p.ready(&c);
        assert!(p.host.unload().is_err());
        block_on(f.dispose_async());
        p.closed_clean();
        assert!(p.host.disconnect_info().is_none());
    }

    #[test]
    fn disconnect_callback_can_await_unload_and_read_the_exit_report() {
        let dir = TempPluginDir::new("reentrant-disconnect");
        let entry = dir.write(
            "root.mjs",
            r#"
            import {existsSync, writeSync} from 'node:fs'
            export const provides = ['svc']
            export function apply(ctx) {
                ctx.set('svc', 'A')
                const signal = new URL('./exit', import.meta.url)
                setInterval(() => {
                    if (!existsSync(signal)) return
                    writeSync(2, 'last line before exit\n')
                    process.exit(39)
                }, 5)
            }
        "#,
        );
        let (tx, rx) = mpsc::channel();
        let slot = Arc::new(std::sync::OnceLock::<std::sync::Weak<IpcComponentHost>>::new());
        let weak = slot.clone();
        let options = NodeOptions::default().with_on_disconnect(Arc::new(move |why| {
            let host = weak.get().unwrap().upgrade().unwrap();
            let before = host.disconnect_info().unwrap();
            let result = block_on(host.unload_async());
            tx.send((why.to_owned(), before, result)).unwrap();
            panic!("deliberate disconnect callback panic after reentrant unload");
        }));
        let host = Arc::new(NodeLoader::load_with_options(entry, &options).unwrap());
        slot.set(Arc::downgrade(&host)).unwrap();
        let c = Context::new();
        let f = host.install(&c, Value::Null).unwrap();
        // Do not race the callback's verified unload against an in-flight
        // method or module import on the host.
        still(&c, &f, "A");
        dir.write("exit", "now");
        let (reason, before, result) = rx.recv_timeout(LIMIT).unwrap();
        result.unwrap();
        assert!(host.is_unloaded());
        retired(&c, &f);
        assert_eq!(before.reason, reason);
        assert_eq!(before.status.unwrap().code(), Some(39));
        assert!(before.stderr_tail.contains("last line before exit"));
        assert!(!before.suspected_oom);
        assert_eq!(host.disconnect_info().unwrap().status, before.status);
        host.unload().unwrap();
    }

    #[test]
    fn startup_drains_stdout_and_a_blocked_stderr_sink_cannot_stall_unload() {
        let dir = TempPluginDir::new("output-drain");
        let entry = dir.write(
            "root.mjs",
            r#"
            import {writeSync} from 'node:fs'
            const line = 'x'.repeat(8192)
            for (let i = 0; i < 128; ++i) writeSync(1, line)
            writeSync(1, '\nready\n')
            writeSync(2, 'hold\n')
            export function apply() {}
        "#,
        );
        let (tx, rx) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = std::sync::Mutex::new(wait);
        let mut options = NodeOptions::default();
        options.ipc.startup_timeout = LIMIT;
        options.ipc.log_sink = Some(Arc::new(move |_, target, line| {
            if target == "stderr" && line == "hold" {
                tx.send("hold").unwrap();
                let _ = wait.lock().unwrap().recv_timeout(LIMIT);
            } else if target == "stdout" && line == "ready" {
                tx.send("ready").unwrap();
            }
        }));
        let host = NodeLoader::load_with_options(entry, &options).unwrap();
        let mut events = [
            rx.recv_timeout(LIMIT).unwrap(),
            rx.recv_timeout(LIMIT).unwrap(),
        ];
        events.sort();
        assert_eq!(events, ["hold", "ready"]);
        common::block_on_timeout(host.unload_async(), LIMIT / 2).unwrap();
        release.send(()).unwrap();
    }

    #[test]
    fn verified_unload_does_not_wait_for_a_blocked_notification() {
        let dir = TempPluginDir::new("concurrent-unload");
        let (entered, notified) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = std::sync::Mutex::new(wait);
        let opts = NodeOptions::default().with_on_disconnect(Arc::new(move |_| {
            entered.send(()).unwrap();
            let _ = wait.lock().unwrap().recv_timeout(LIMIT);
        }));
        let host = NodeLoader::load_with_options(dir.write("root.mjs", A), &opts).unwrap();
        assert!(host.load_module(dir.write("exit.mjs", EXIT)).is_err());
        notified.recv_timeout(LIMIT).unwrap();
        common::block_on_timeout(host.unload_async(), LIMIT / 2).unwrap();
        release.send(()).unwrap();
        assert!(host.is_unloaded());
    }

    #[test]
    fn crash_during_disposer() {
        let (p, c) = (
            Peer::new(
                r#"export const provides=['svc']
            export function apply(ctx){ctx.set('svc','A');return ()=>process.exit(71)}"#,
            ),
            Context::new(),
        );
        let f = p.ready(&c);
        block_on(f.dispose_async());
        p.wait_disconnect();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn crash_during_update() {
        let (p, c) = (
            Peer::new(
                r#"export const provides=['svc']
            export function apply(ctx){ctx.set('svc','A');ctx.fiber.onUpdate(()=>process.exit(72))}"#,
            ),
            Context::new(),
        );
        let f = p.ready(&c);
        let _ = block_on(f.update_async(json!(2)));
        p.wait_disconnect();
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn dispose_prior_to_disconnect_is_idempotent() {
        let (p, c) = (Peer::new(A), Context::new());
        let f = p.ready(&c);
        block_on(f.dispose_async());
        p.crash();
        assert!(!f.dispose());
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn midway_through_blob_upload() {
        let base = yacordis_loader::live_blobs();
        let p = Peer::new(
            r#"export function apply(ctx) {
            ctx.on('upload',async ()=>{
                const w=await ctx.openBlobWriter()
                await w.write(new Uint8Array(65536))
                await ctx.writeBlob(new Uint8Array(128))
                console.log('minted')
                process.exit(73)
            })
        }"#,
        );
        let c = Context::new();
        let f = p.ready(&c);
        assert!(block_on(c.serial("upload", &Value::Null)).is_none());
        p.wait_log("minted");
        p.wait_disconnect();
        retired(&c, &f);
        p.closed_clean();
        assert_eq!(yacordis_loader::live_blobs(), base);
    }

    #[test]
    fn blocked_import_and_async_callbacks_are_released() {
        let p = Peer::new(
            r#"export function apply(ctx){
            ctx.on('wait',async tag=>{console.log('waiting'+tag); await new Promise(()=>{})})
        }"#,
        );
        let c = Context::new();
        let f = p.ready(&c);
        let path = p.dir.write(
            "blocked.mjs",
            "console.log('importing'); await new Promise(()=>{})",
        );
        let h = &p.host;
        std::thread::scope(|s| {
            let req = s.spawn(move || h.load_module(path).is_err());
            p.wait_log("importing");
            let j = s.spawn(|| block_on(c.serial("wait", &json!(1))));
            let k = s.spawn(|| c.bail("wait", &json!(2)));
            p.wait_log("waiting");
            p.wait_log("waiting");
            let t = Instant::now();
            p.crash();
            assert!(req.join().unwrap());
            assert_eq!(j.join().unwrap(), None);
            assert_eq!(k.join().unwrap(), None);
            assert!(
                t.elapsed() < LIMIT / 2,
                "waiting for call timeout instead of disconnect"
            );
        });
        retired(&c, &f);
        p.closed_clean();
    }

    #[test]
    fn provider_dies_then_standby_activates() {
        let (c, p, q) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = p.ready(&c);
        let backup = q.host.install(&c, Value::Null).unwrap();
        assert_eq!(state(&backup), FiberState::Pending);
        let dependant = c.inject(Inject::required(&["svc"]), |_| Ok(())).unwrap();
        p.crash();
        assert_eq!(state(&f), FiberState::Disposed);
        // A single fiber's Pending state is settled before the provider's
        // notification has necessarily reached its downstream consumers.
        block_on(c.quiesce_async());
        still(&c, &backup, "B");
        assert_eq!(state(&dependant), FiberState::Active);
        p.closed_clean();
        q.crash();
        retired(&c, &backup);
        block_on(c.quiesce_async());
        assert_eq!(state(&dependant), FiberState::Pending);
        q.closed_clean();
    }

    #[test]
    fn same_name_other_isolation_group_survives() {
        let (c, p, q) = (Context::new(), Peer::new(RPC), Peer::new(RPC));
        let other = c.isolate("svc");
        let f = p.host.install(&c, json!("left")).unwrap();
        let g = q.host.install(&other, json!("right")).unwrap();
        let left = c.bind_rpc("svc").unwrap();
        let right = other.bind_rpc("svc").unwrap();
        assert_eq!(block_on(left.call("ping", Value::Null)).unwrap(), "left");
        assert!(block_on(left.call("die", Value::Null)).is_err());
        p.wait_disconnect();
        retired(&c, &f);
        assert!(!left.is_current());
        assert!(right.is_current());
        assert_eq!(block_on(right.call("ping", Value::Null)).unwrap(), "right");
        assert!(g.is_active());
        drop(left);
        p.closed_clean();
    }

    #[test]
    fn dependency_chain_recovers_without_reinstalling_consumers() {
        let (c, p, q) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = p.ready(&c);
        let bridge = c
            .inject_provide(Inject::required(&["svc"]), &["out"], |ctx| {
                ctx.set("out", ctx.get::<Value>("svc").unwrap())?;
                Ok(())
            })
            .unwrap();
        let tail = c.inject(Inject::required(&["out"]), |_| Ok(())).unwrap();
        assert!(tail.is_active());
        p.crash();
        retired(&c, &f);
        block_on(c.quiesce_async());
        assert_eq!(state(&bridge), FiberState::Pending);
        assert_eq!(state(&tail), FiberState::Pending);
        assert!(!c.has("out"));
        let g = q.ready(&c);
        still(&c, &g, "B");
        assert_eq!(state(&tail), FiberState::Active);
        assert_eq!(*c.get::<Value>("out").unwrap(), json!("B"));
        p.closed_clean();
    }

    fn shared(oom: bool) {
        let dir = TempPluginDir::new("worker-crash");
        let (tx, rx) = mpsc::channel();
        let (logtx, logrx) = mpsc::channel();
        let left = dir.write("left.mjs", A);
        let mut opts = NodeOptions::default()
            .with_call_timeout(LIMIT)
            .with_cwd(left.parent().unwrap())
            .with_on_disconnect(Arc::new(move |_| {
                let _ = tx.send(());
            }));
        opts.ipc.log_sink = Some(Arc::new(move |_, _, line| {
            if line.contains("heap out of memory") {
                let _ = logtx.send(());
            }
        }));
        if oom {
            opts = opts.with_max_old_space_size_mib(std::num::NonZeroU32::new(32).unwrap());
        }
        let worker = NodeWorker::spawn_with_options(&opts).unwrap();
        let a = worker.load_file(left).unwrap();
        let b = worker.load_file(dir.write("right.mjs", B)).unwrap();
        let c = Context::new();
        let other = c.isolate("svc");
        let side = c.isolate("svc");
        let f = a.install(&c, Value::Null).unwrap();
        let g = block_on(b.install_async(&other, Value::Null)).unwrap();
        let q = Peer::new(C);
        let outside = q.ready(&side);
        let dep = c.inject(Inject::required(&["svc"]), |_| Ok(())).unwrap();
        still(&c, &f, "A");
        still(&other, &g, "B");
        assert!(dep.is_active());
        assert!(
            worker
                .load_file(dir.write("stop.mjs", if oom { OOM } else { EXIT }))
                .is_err()
        );
        rx.recv_timeout(LIMIT).unwrap();
        if oom {
            logrx
                .recv_timeout(LIMIT)
                .expect("missing V8 OOM diagnostic");
        }
        assert_eq!(worker.disconnect_info().unwrap().suspected_oom, oom);
        retired(&c, &f);
        retired(&other, &g);
        block_on(c.quiesce_async());
        still(&side, &outside, "C");
        assert_eq!(state(&dep), FiberState::Pending);
        assert!(!worker.is_alive());
        assert!(worker.load_file(dir.write("third.mjs", C)).is_err());
        drop(a);
        drop(b);
        worker.unload().unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn shared_worker_and_independent_peer() {
        shared(false)
    }

    #[test]
    #[ignore = "slow: bounded fatal V8 heap exhaustion in shared subprocess"]
    fn shared_worker_and_independent_peer_oom() {
        shared(true)
    }
}

mod boundaries {
    use super::*;
    use std::sync::Mutex;
    fn before_registration(source: &str) {
        let (p, c) = (Peer::new(source), Context::new());
        let (entered, rx) = mpsc::channel();
        let (tx, release) = mpsc::channel();
        let gate = Mutex::new(Some(release));
        c.on("internal/fiber", move |_, _| {
            let first = gate.lock().unwrap().take();
            if let Some(release) = first {
                let _ = entered.send(());
                let _ = release.recv_timeout(LIMIT);
            }
            None
        })
        .unwrap();
        let h = &p.host;
        let result = std::thread::scope(|s| {
            let op = s.spawn(|| h.install(&c, Value::Null));
            rx.recv_timeout(LIMIT).unwrap();
            assert!(h.load_module(p.dir.write("stop.mjs", EXIT)).is_err());
            // load_module is a waiter on IPC. It wakes after the reader
            // records the disconnect. Don't wait for the cleanup callback
            // here: disposal is allowed to wait for the install to finish.
            assert!(!h.is_alive());
            tx.send(()).unwrap();
            op.join().unwrap()
        });
        p.wait_disconnect();
        if let Ok(f) = result {
            retired(&c, &f);
        }
        p.closed_clean();
    }

    #[test]
    fn crash_while_registering_regular_install() {
        before_registration(A)
    }

    #[test]
    fn crash_while_registering_pending_install() {
        before_registration(WAIT)
    }

    #[test]
    fn same_fiber_failed_replacement_recovered_by_update() {
        let (c, a) = (Context::new(), Peer::new(A));
        let b = Peer::new(
            r#"export const provides=['svc']
            export function apply(ctx,cfg){if(!cfg.ok)throw Error('update me');ctx.set('svc','B')}"#,
        );
        let f = a.host.install(&c, json!({"ok":false})).unwrap();
        assert!(block_on(a.host.replace_in_async(&c, &b.host)).is_err());
        assert_eq!(state(&f), FiberState::Failed);
        block_on(f.update_async(json!({"ok":true}))).unwrap();
        still(&c, &f, "B");
        a.crash();
        still(&c, &f, "B");
    }

    #[test]
    fn old_dies_while_rust_replacement_validates() {
        struct Validator;
        impl AsyncComponent for Validator {
            fn validate_async(&self, _: Value) -> MaybeAsync<'static, Result<Value, String>> {
                MaybeAsync::Pending(Box::pin(std::future::pending()))
            }
            fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
                Box::pin(async { Ok(()) })
            }
        }
        let (c, a) = (Context::new(), Peer::new(A));
        let f = a.ready(&c);
        let rust = Arc::new(AsyncAdapter::new(Validator));
        c.replace_component(a.host.component(), rust).unwrap();
        assert_eq!(f.state(), FiberState::Validating);
        a.crash();
        let after = f.state();
        block_on(f.dispose_async());
        assert_eq!(after, FiberState::Validating);
    }

    #[test]
    fn successful_same_session_module_swap_and_death() {
        let (c, p) = (Context::new(), Peer::new(A));
        let a = p.host.load_module(p.dir.write("a.mjs", A)).unwrap();
        let b = p.host.load_module(p.dir.write("b.mjs", B)).unwrap();
        let f = a.install(&c, Value::Null).unwrap();
        block_on(a.replace_in_async(&c, &b)).unwrap();
        still(&c, &f, "B");
        p.crash();
        retired(&c, &f);
        drop(a);
        drop(b);
        p.closed_clean();
    }

    #[test]
    fn cross_session_module_swap_then_old_dies_in_apply() {
        let (c, x, y) = (Context::new(), Peer::new(A), Peer::new(B));
        let a = x.host.load_module(x.dir.write("a.mjs", A)).unwrap();
        let b = y.host.load_module(y.dir.write("b.mjs", GATED)).unwrap();
        let f = a.install(&c, Value::Null).unwrap();
        let mut op = Box::pin(a.replace_in_async(&c, &b));
        poll_pending(op.as_mut());
        y.wait_log("entered");
        x.crash();
        y.release();
        block_on(op).expect("new module owns the fiber");
        still(&c, &f, "B");
        drop(a);
        x.closed_clean();
        y.crash();
        retired(&c, &f);
        drop(b);
        y.closed_clean();
    }

    #[test]
    fn cancelled_batch_keeps_untouched_fiber_with_source() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(GATED));
        let d = c.isolate("svc");
        let x = a.ready(&c);
        let y = a.ready(&d);
        let mut op = Box::pin(a.host.replace_in_async(&c, &b.host));
        poll_pending(op.as_mut());
        b.wait_log("entered");
        let (moved, mc, stayed, sc) = if x.state() == FiberState::Loading {
            (&x, &c, &y, &d)
        } else {
            (&y, &d, &x, &c)
        };
        still(sc, stayed, "A");
        drop(op);
        b.release();
        still(mc, moved, "B");
        a.crash();
        retired(sc, stayed);
        still(mc, moved, "B");
    }

    #[test]
    fn reinstalled_old_component_uses_a_different_fiber() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let d = c.isolate("svc");
        let x = a.ready(&c);
        block_on(a.host.replace_in_async(&c, &b.host)).unwrap();
        let y = a.ready(&d);
        assert_ne!(x.id(), y.id());
        a.crash();
        still(&c, &x, "B");
        retired(&d, &y);
        b.crash();
        retired(&c, &x);
    }
}

// The initial disconnect snapshot is not a license to dispose a fiber once
// it belongs to another runtime. Pause the first disposal and try to rebind
// the other fiber, independently of the ledger's iteration order.
#[test]
fn stale_disconnect_snapshot_after_completed_sync_swap() {
    let (a, b) = (Peer::new(A), Peer::new(B));
    let roots = [Context::new(), Context::new()];
    let fibers = roots.each_ref().map(|root| a.ready(root));
    let (entered, rx) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Arc::new(std::sync::Mutex::new(Some(gate)));
    for (i, root) in roots.iter().enumerate() {
        let gate = gate.clone();
        let entered = entered.clone();
        root.on("internal/fiber", move |_, _| {
            let block = gate.lock().unwrap().take();
            if let Some(gate) = block {
                let _ = entered.send(i);
                let _ = gate.recv_timeout(LIMIT);
            }
            None
        })
        .unwrap();
    }
    assert!(a.host.load_module(a.dir.write("exit.mjs", EXIT)).is_err());
    let first = rx.recv_timeout(LIMIT).unwrap();
    let other = 1 - first;
    let swap = a.host.replace_in(&roots[other], &b.host);
    if swap.is_ok() {
        still(&roots[other], &fibers[other], "B");
    }
    release.send(()).unwrap();
    a.wait_disconnect();
    retired(&roots[first], &fibers[first]);
    if swap.is_ok() {
        still(&roots[other], &fibers[other], "B");
    } else {
        retired(&roots[other], &fibers[other]);
    }
    a.closed_clean();
}

mod caller {
    use super::*;
    const PLUGIN: &str = r#"export function apply(ctx){
        ctx.on('attach',async (kind,caller)=>{
            const view=caller.isolate('unrelated')
            if (kind==='rpc') await view.setRpc('svc',{ping(){return 42}})
            if (kind==='data') await view.set('svc','caller')
            if (kind==='on') await view.on('future',()=>7)
            if (kind==='child') await view.use({provides:['child'],apply(inner){inner.set('child',42)}})
            return true
        })
    }"#;
    fn branch(c: &Context) -> (Context, FiberHandle) {
        let (tx, rx) = mpsc::channel();
        let owner = c
            .provide(&["svc"], move |ctx| {
                tx.send(ctx.clone()).unwrap();
                Ok(())
            })
            .unwrap();
        (rx.recv_timeout(LIMIT).unwrap(), owner)
    }
    fn setup(kind: &str) -> (Peer, Context, Context, FiberHandle, FiberHandle) {
        let (p, c) = (Peer::new(PLUGIN), Context::new());
        let (source, owner) = branch(&c);
        let guest = p.ready(&c);
        assert_eq!(source.bail("attach", &json!(kind)), Some(json!(true)));
        (p, c, source, owner, guest)
    }

    #[test]
    fn caller_owned_data_is_independent_of_runtime() {
        let (p, c, _src, owner, guest) = setup("data");
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        still(&c, &owner, "caller");
        p.closed_clean();
        owner.dispose();
        assert!(!c.has("svc"));
    }

    #[test]
    fn displaced_rpc_must_not_erase_newer_value() {
        let (p, c, src, owner, guest) = setup("rpc");
        assert_eq!(
            block_on(c.call_rpc("svc", "ping", Value::Null)).unwrap(),
            42
        );
        src.set("svc", Arc::new(json!("newer"))).unwrap();
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        still(&c, &owner, "newer");
        p.closed_clean();
    }

    #[test]
    fn caller_child_execution_is_revoked_without_killing_owner() {
        let (p, c, _src, owner, guest) = setup("child");
        // The synchronous caller path can return before the child's async apply.
        block_on(c.quiesce_async());
        assert!(c.has("child"));
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        block_on(c.quiesce_async());
        assert!(!c.has("child"));
        assert!(owner.is_active());
        p.closed_clean();
    }

    #[test]
    fn owner_dies_first() {
        let (p, c, _src, owner, guest) = setup("on");
        assert_eq!(c.bail("future", &Value::Null), Some(json!(7)));
        block_on(owner.dispose_async());
        assert!(c.bail("future", &Value::Null).is_none());
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        p.closed_clean();
    }

    #[test]
    fn caller_rpc_stops_advertising_an_unreachable_endpoint() {
        let (p, c, _src, owner, guest) = setup("rpc");
        assert_eq!(
            block_on(c.call_rpc("svc", "ping", Value::Null)).unwrap(),
            42
        );
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        assert!(owner.is_active());
        assert!(!c.has("svc"));
        assert!(c.bind_rpc("svc").is_none());
        assert!(block_on(c.call_rpc("svc", "ping", Value::Null)).is_err());
        p.closed_clean();
        assert!(owner.is_active());
        owner.dispose();
    }

    #[test]
    fn caller_listener_releases_dead_lease() {
        let (p, c, _src, owner, guest) = setup("on");
        assert_eq!(c.bail("future", &Value::Null), Some(json!(7)));
        p.crash();
        assert_eq!(state(&guest), FiberState::Disposed);
        assert!(owner.is_active());
        assert!(c.bail("future", &Value::Null).is_none());
        p.closed_clean();
        assert!(owner.is_active());
        owner.dispose();
    }
}

mod admission {
    use super::*;

    #[test]
    fn disconnected_install_cannot_reserve_a_service_name() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        a.crash();
        assert!(a.host.install(&c, Value::Null).is_err());
        assert!(block_on(a.host.install_async(&c, Value::Null)).is_err());
        assert!(c.component_dyn(a.host.component(), Value::Null).is_err());
        assert!(block_on(c.component_dyn_async(a.host.component(), Value::Null)).is_err());
        a.closed_clean();
        let fallback = b.ready(&c);
        still(&c, &fallback, "B");
    }

    #[test]
    fn known_dead_replacement_does_not_disturb_healthy_source() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let f = a.ready(&c);
        b.crash();
        assert!(block_on(a.host.replace_in_async(&c, &b.host)).is_err());
        assert!(a.host.replace_in(&c, &b.host).is_err());
        assert!(
            c.replace_component(a.host.component(), b.host.component())
                .is_err()
        );
        assert!(
            block_on(c.replace_component_async(a.host.component(), b.host.component())).is_err()
        );
        still(&c, &f, "A");
        b.closed_clean();
        a.crash();
        retired(&c, &f);
    }

    #[test]
    fn disconnected_module_and_its_erased_adapter_cannot_be_reused() {
        let (c, a, b) = (Context::new(), Peer::new(A), Peer::new(B));
        let healthy = a.host.load_module(a.dir.write("live.mjs", A)).unwrap();
        let dead = b.host.load_module(b.dir.write("dead.mjs", B)).unwrap();
        let f = healthy.install(&c, Value::Null).unwrap();
        b.crash();
        assert!(dead.install(&c, Value::Null).is_err());
        assert!(block_on(dead.install_async(&c, Value::Null)).is_err());
        assert!(c.component_dyn(dead.component(), Value::Null).is_err());
        assert!(healthy.replace_in(&c, &dead).is_err());
        assert!(block_on(healthy.replace_in_async(&c, &dead)).is_err());
        assert!(
            c.replace_component(healthy.component(), dead.component())
                .is_err()
        );
        still(&c, &f, "A");
        drop(dead);
        b.closed_clean();
        drop(healthy);
        a.crash();
        retired(&c, &f);
    }

    #[test]
    fn dropping_active_host_withdraws_services() {
        let (p, c) = (Peer::new(A), Context::new());
        let f = p.ready(&c);
        drop(p);
        retired(&c, &f);
    }
}
