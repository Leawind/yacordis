//! Frame completion and cancellation during nested host calls. Keep the
//! host waker under test control so even a failed cancellation can unwind.
mod common;

use common::{TempPluginDir, block_on, block_on_timeout};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Poll, Waker};
use std::time::Duration;
use yacordis::{Context, FiberState};
use yacordis_node::{NodeLoader, NodeOptions};

const LIMIT: Duration = Duration::from_secs(5);
const ENTRY: &str = r#"
export function apply(ctx) {
  let ended = 0
  ctx.on('outer', async route => {
    try {
      if (route === 'serial') return await ctx.serial('inner', null)
      if (route === 'parallel') return await ctx.parallel('inner', null)
      if (route === 'both') return await Promise.all([
        ctx.callRpc('native', 'pause', null), ctx.serial('second', null)
      ])
      return await ctx.callRpc('native', 'pause', null)
    } finally { ended++ }
  })
  ctx.on('status', async () => {
    await new Promise(resolve => setImmediate(resolve))
    return ended
  })
  let unawaited
  let background
  ctx.on('return-early', () => {
    unawaited = ctx.callRpc('native', 'pause', null).catch(() => 'rejected')
    setImmediate(() => {
      const hasCaller = ctx.caller !== undefined
      background = ctx.callRpc('native', 'pause', null).then(value => [hasCaller, value]).catch(() => 'rejected')
    })
    return 'done'
  })
  ctx.on('unawaited-result', () => unawaited)
  ctx.on('background', () => {
    setTimeout(() => { background = ctx.callRpc('native', 'pause', null).catch(() => 'rejected') }, 0)
    return true
  })
  ctx.on('background-result', () => background)
  ctx.middleware('chain', async (v, next) => {
    try { return await next(v) } finally { ended++ }
  })
  ctx.middleware('own', async () => {
    try { return await ctx.callRpc('native', 'pause', null) } finally { ended++ }
  })
}
"#;

#[derive(Clone)]
struct Pause {
    entered: mpsc::Sender<()>,
    dropped: mpsc::Sender<()>,
    worker_exit: Option<mpsc::Sender<()>>,
    state: Arc<Mutex<(bool, Vec<Waker>)>>,
}

struct Receipt(mpsc::Sender<()>);
impl Drop for Receipt {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

impl Pause {
    fn new() -> (Self, mpsc::Receiver<()>, mpsc::Receiver<()>) {
        let (entered, started) = mpsc::channel();
        let (dropped, finished) = mpsc::channel();
        (
            Self {
                entered,
                dropped,
                worker_exit: None,
                state: Arc::default(),
            },
            started,
            finished,
        )
    }
    async fn wait(self) {
        if let Some(exit) = self.worker_exit {
            // The dedicated background thread still owns its host-call lease
            // when the RPC future drops. Observe both boundaries separately.
            thread_local! {
                static EXIT: std::cell::OnceCell<Receipt> = const { std::cell::OnceCell::new() };
            }
            EXIT.with(|slot| assert!(slot.set(Receipt(exit)).is_ok()));
        }
        let _receipt = Receipt(self.dropped);
        self.entered.send(()).unwrap();
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            if state.0 {
                return Poll::Ready(());
            }
            if !state.1.iter().any(|w| w.will_wake(cx.waker())) {
                state.1.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }
    fn open(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        let wakers = std::mem::take(&mut state.1);
        drop(state);
        for waker in wakers {
            waker.wake();
        }
    }
    fn install(&self, ctx: &Context) {
        let rpc = self.clone();
        ctx.provide(&["native"], move |c| {
            let wait = rpc.clone();
            c.set_rpc(
                "native",
                Arc::new(move |_, _, _| {
                    let pause = wait.clone();
                    Box::pin(async move {
                        pause.wait().await;
                        Ok(json!(42))
                    })
                }),
            )?;
            Ok(())
        })
        .unwrap();
        let event = self.clone();
        ctx.on_async("inner", move |_, _| {
            let wait = event.clone();
            async move {
                wait.wait().await;
                Some(json!(42))
            }
        })
        .unwrap();
        let middleware = self.clone();
        ctx.middleware_async("chain", move |_, v, _| {
            let wait = middleware.clone();
            async move {
                wait.wait().await;
                Ok(v)
            }
        })
        .unwrap();
    }
}

#[derive(Clone, Copy)]
enum Stop {
    Exit,
    Deadline,
}

fn exercise(route: &'static str, stop: Stop) {
    let dir = TempPluginDir::new("nested-wait");
    let ctx = Context::new();
    let (mut pause, entered, dropped) = Pause::new();
    let (exit, exited) = mpsc::channel();
    if route == "background" {
        pause.worker_exit = Some(exit);
    }
    let mut options = NodeOptions::default();
    if matches!(stop, Stop::Deadline) {
        options = options.with_call_timeout(Duration::from_millis(500));
    }
    let host = NodeLoader::load_with_options(dir.write("plugin.mjs", ENTRY), &options).unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    assert_eq!(fiber.state(), FiberState::Active);
    let baseline = host.resource_counts();
    pause.install(&ctx);
    std::thread::scope(|s| {
        let op = s.spawn(|| match route {
            "chain" | "own" => block_on(ctx.waterfall_async(route, Value::Null, |v| v)).is_err(),
            "sync" => ctx.bail("outer", &json!("rpc")).is_none(),
            "background" => ctx.bail("background", &Value::Null) == Some(json!(true)),
            _ => block_on(ctx.serial("outer", &json!(route))).is_none(),
        });
        let started = entered.recv_timeout(LIMIT);
        if matches!(stop, Stop::Exit) {
            let _ = host.load_module(dir.write("stop.mjs", "process.exit(57)"));
        }
        let cancelled = dropped.recv_timeout(Duration::from_secs(2));
        // Always make a stuck host future ready before joining the thread.
        pause.open();
        started.expect("the nested host future was never polled");
        assert!(
            cancelled.is_ok(),
            "nested {route} remained blocked after the outer call ended"
        );
        assert!(op.join().unwrap(), "the cancelled call reported success");
    });
    match stop {
        Stop::Exit => {
            assert!(!host.is_alive());
            assert!(fiber.wait_for(FiberState::Disposed, LIMIT));
            if route == "background" {
                exited
                    .recv_timeout(LIMIT)
                    .expect("background worker did not retire");
            }
        }
        Stop::Deadline => {
            assert!(fiber.is_active());
            assert_eq!(
                ctx.bail("status", &Value::Null),
                Some(json!(1)),
                "guest never unwound its pending call"
            );
            assert_eq!(host.resource_counts(), baseline);
            block_on_timeout(fiber.dispose_async(), LIMIT);
        }
    }
    assert!(ctx.has("native"), "the unrelated provider was disposed");
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

#[test]
fn disconnect_interrupts_a_suspended_host_rpc() {
    exercise("rpc", Stop::Exit)
}

#[test]
fn disconnect_interrupts_sync_dispatch_awaiting_a_host_rpc() {
    exercise("sync", Stop::Exit)
}

#[test]
fn disconnect_interrupts_middleware_awaiting_next() {
    exercise("chain", Stop::Exit)
}

#[test]
fn disconnect_interrupts_middleware_awaiting_a_host_rpc() {
    exercise("own", Stop::Exit)
}

#[test]
fn disconnect_interrupts_background_work_awaiting_a_host_rpc() {
    exercise("background", Stop::Exit)
}

#[test]
fn deadline_interrupts_a_nested_serial_event() {
    exercise("serial", Stop::Deadline)
}

#[test]
fn deadline_interrupts_a_nested_parallel_event() {
    exercise("parallel", Stop::Deadline)
}

#[test]
fn deadline_interrupts_middleware_awaiting_next() {
    exercise("chain", Stop::Deadline)
}

#[test]
fn deadline_interrupts_middleware_awaiting_a_host_rpc() {
    exercise("own", Stop::Deadline)
}

#[test]
fn deadline_interrupts_sync_dispatch_awaiting_a_host_rpc() {
    exercise("sync", Stop::Deadline)
}

fn return_early(sync: bool) {
    let dir = TempPluginDir::new("unawaited-rpc");
    let ctx = Context::new();
    let (pause, entered, dropped) = Pause::new();
    let options = if sync {
        NodeOptions::default().with_call_timeout(LIMIT)
    } else {
        NodeOptions::default()
    };
    let host = NodeLoader::load_with_options(dir.write("plugin.mjs", ENTRY), &options).unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    let baseline = host.resource_counts();
    pause.install(&ctx);

    let (send, completed) = mpsc::channel();
    std::thread::scope(|s| {
        let sibling = s.spawn(|| block_on_timeout(ctx.serial("outer", &json!("rpc")), LIMIT));
        let waiting = entered.recv_timeout(LIMIT);
        s.spawn(|| {
            let outcome = if sync {
                ctx.bail("return-early", &Value::Null)
            } else {
                block_on_timeout(ctx.serial("return-early", &Value::Null), LIMIT)
            };
            let _ = send.send(outcome);
        });
        // The in-frame RPC and the later setImmediate RPC can reach their
        // respective host threads in either order.
        let started = (0..2).all(|_| entered.recv_timeout(LIMIT).is_ok());
        let result = completed.recv_timeout(Duration::from_secs(2));
        let retired = dropped.try_iter().count();
        // Even on a regression, unblock all host handlers before joining.
        pause.open();
        waiting.expect("sibling never started");
        assert!(started, "expected both the in-frame and background RPCs");
        assert_eq!(result, Ok(Some(json!("done"))));
        assert_eq!(retired, 1, "only the returning frame should lose its RPC");
        assert_eq!(sibling.join().unwrap(), Some(json!(42)));
    });
    assert_eq!(
        block_on_timeout(ctx.serial("unawaited-result", &Value::Null), LIMIT),
        Some(json!("rejected"))
    );
    assert_eq!(
        block_on_timeout(ctx.serial("background-result", &Value::Null), LIMIT),
        Some(json!([false, 42]))
    );
    assert_eq!(dropped.try_iter().count(), 2);
    assert_eq!(host.resource_counts(), baseline);
    block_on_timeout(fiber.dispose_async(), LIMIT);
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

#[test]
fn async_listener_result_interrupts_its_unawaited_rpc() {
    return_early(false)
}

#[test]
fn sync_listener_result_interrupts_its_unawaited_rpc() {
    return_early(true)
}

#[test]
fn disconnect_wakes_all_concurrent_sync_dispatchers() {
    const CALLERS: usize = 6;
    let dir = TempPluginDir::new("concurrent-waits");
    let ctx = Context::new();
    let (pause, entered, dropped) = Pause::new();
    let host = NodeLoader::load_file(dir.write("plugin.mjs", ENTRY)).unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    pause.install(&ctx);
    std::thread::scope(|s| {
        let callers: Vec<_> = (0..CALLERS)
            .map(|_| s.spawn(|| ctx.bail("outer", &json!("rpc"))))
            .collect();
        let started = (0..CALLERS).all(|_| entered.recv_timeout(LIMIT).is_ok());
        let _ = host.load_module(dir.write("stop.mjs", "process.exit(57)"));
        let cancelled = (0..CALLERS).all(|_| dropped.recv_timeout(LIMIT).is_ok());
        pause.open();
        assert!(
            started && cancelled,
            "not all waiting calls were interrupted"
        );
        for caller in callers {
            assert_eq!(caller.join().unwrap(), None);
        }
    });
    assert!(fiber.wait_for(FiberState::Disposed, LIMIT));
    assert!(ctx.has("native"));
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

#[test]
fn disposer_deadline_releases_a_nested_rpc_and_continues_teardown() {
    let dir = TempPluginDir::new("disposer-wait");
    let ctx = Context::new();
    let (pause, entered, dropped) = Pause::new();
    pause.install(&ctx);
    let host = NodeLoader::load_with_options(
        dir.write(
            "plugin.mjs",
            r#"
let cleaned = []
let unwound = false
export function apply(ctx, probe) {
    if (probe) {
        ctx.on('cleaned', async () => {
            await new Promise(resolve => setImmediate(resolve))
            return { cleaned, unwound }
        })
        return
    }
    return [
        () => cleaned.push('last'),
        async () => {
            cleaned.push('first')
            try { await ctx.callRpc('native', 'pause', null) }
            finally { unwound = true }
        },
    ]
}
"#,
        ),
        &NodeOptions::default().with_disposer_timeout(Duration::from_millis(500)),
    )
    .unwrap();
    let probe = host.install(&ctx, json!(true)).unwrap();
    let baseline = host.resource_counts();
    let guest = host.install(&ctx, json!(false)).unwrap();
    std::thread::scope(|s| {
        let disposal = s.spawn(|| block_on_timeout(guest.dispose_async(), LIMIT));
        let started = entered.recv_timeout(LIMIT);
        let cancelled = dropped.recv_timeout(Duration::from_secs(2));
        pause.open();
        started.expect("disposer did not enter the RPC");
        cancelled.expect("disposer timeout failed to interrupt the RPC");
        assert!(disposal.join().unwrap());
    });
    assert_eq!(
        ctx.bail("cleaned", &Value::Null),
        Some(json!({ "cleaned": ["first", "last"], "unwound": true }))
    );
    assert_eq!(host.resource_counts(), baseline);
    block_on_timeout(probe.dispose_async(), LIMIT);
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

fn late_setup(kind: &str) {
    let dir = TempPluginDir::new("late-setup");
    let entry = dir.write(
        "setup.mjs",
        r#"
export function apply(ctx) {
    let release
    const cleaned = []
    const setup = async () => {
        await new Promise(resolve => { release = resolve })
        return [
            () => cleaned.push('first'),
            async () => { cleaned.push('second'); throw new Error('cleanup failed') }
        ]
    }
    ctx.on('start', async kind => {
        if (kind === 'child') await ctx.use({ name: 'late-child', apply: setup })
        else await ctx.effect('late', setup)
        return true
    })
    ctx.on('release', async () => {
        if (!release) throw new Error('setup was never entered')
        release()
        await new Promise(resolve => setImmediate(resolve))
        return cleaned
    })
}
"#,
    );
    let ctx = Context::new();
    let host = NodeLoader::load_with_options(
        entry,
        &NodeOptions::default().with_call_timeout(Duration::from_millis(500)),
    )
    .unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    let baseline = host.resource_counts();
    assert_eq!(
        block_on_timeout(ctx.serial("start", &json!(kind)), LIMIT),
        None
    );
    block_on_timeout(ctx.quiesce_async(), LIMIT);
    assert_eq!(
        ctx.installed_components().len(),
        1,
        "abandoned child remained installed"
    );
    for _ in 0..2 {
        assert_eq!(
            ctx.bail("release", &Value::Null),
            Some(json!(["second", "first"]))
        );
    }
    assert_eq!(host.resource_counts(), baseline);
    assert!(fiber.is_active());
    block_on_timeout(fiber.dispose_async(), LIMIT);
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

#[test]
fn timed_out_effect_runs_late_disposers_once_in_reverse_order() {
    late_setup("effect")
}

#[test]
fn timed_out_child_install_retires_the_child_and_its_late_disposers() {
    late_setup("child")
}

#[test]
fn dropping_the_listener_preserves_started_child_disposal_but_skips_the_queued_one() {
    let dir = TempPluginDir::new("cancel-child-dispose");
    let entry = dir.write(
        "parent.mjs",
        r#"
export function apply(ctx) {
  let first, queued, outcomes
  const log = []
  ctx.on('install-children', async () => {
    first = await ctx.use({
      name: 'first', provides: ['slot'],
      apply(child) {
        child.set('slot', 'first')
        return [
          () => log.push('last'),
          async () => {
            log.push('started')
            log.push(await child.callRpc('native', 'pause', null))
          },
        ]
      },
    })
    queued = await ctx.use({
      name: 'queued',
      apply(child) {
        child.on('ping', n => n + 1)
        return () => log.push('queued')
      },
    })
    return true
  })
  ctx.on('dispose-children', () => {
    // Both requests go on the wire before Node can handle the first disposer.
    outcomes = Promise.allSettled([first.dispose(), queued.dispose()])
      .then(results => results.map(result => result.status))
    return outcomes
  })
  ctx.on('probe', async () => [await outcomes, await queued.state(), log])
  ctx.on('finish', async () => [await first.dispose(), await queued.dispose(), log])
}
"#,
    );
    let ctx = Context::new();
    let (pause, entered, dropped) = Pause::new();
    pause.install(&ctx);
    let host = NodeLoader::load_with_options(
        entry,
        &NodeOptions::default().with_disposer_timeout(Duration::MAX),
    )
    .unwrap();
    let parent = block_on_timeout(host.install_async(&ctx, Value::Null), LIMIT).unwrap();
    let baseline = host.resource_counts();
    let call = |event| block_on_timeout(ctx.serial(event, &Value::Null), LIMIT);
    assert_eq!(call("install-children"), Some(json!(true)));
    assert_eq!(*ctx.get::<Value>("slot").unwrap(), json!("first"));
    let next = ctx
        .provide(&["slot"], |scope| {
            scope.set("slot", Arc::new(json!("next")))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(next.snapshot().conflicts, ["slot"]);

    // The disposer may be polled by the lifecycle executor, so reaching
    // its RPC does not itself wake the listener's caller.
    let (cancel, _watching, _) = Pause::new();
    let (done, cancelled) = mpsc::channel();
    std::thread::scope(|s| {
        let listener = s.spawn(|| {
            let _done = Receipt(done);
            let mut outer = Box::pin(ctx.serial("dispose-children", &Value::Null));
            let mut stop = Box::pin(cancel.clone().wait());
            block_on_timeout(
                std::future::poll_fn(|cx| {
                    if stop.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                    assert!(outer.as_mut().poll(cx).is_pending());
                    Poll::Pending
                }),
                LIMIT,
            );
            drop(outer);
        });
        let started = entered.recv_timeout(LIMIT);
        cancel.open();
        let stopped = cancelled.recv_timeout(LIMIT);
        if stopped.is_err() {
            pause.open();
        }
        listener.join().unwrap();
        started.expect("the first child did not reach its asynchronous disposer");
        stopped.expect("dropping the listener waited for the child disposer");
    });

    let during = call("probe");
    let pong = block_on_timeout(ctx.serial("ping", &json!(41)), LIMIT);
    let conflict = next.snapshot().conflicts;
    let mut idle = Box::pin(ctx.quiesce_async());
    let cleaning = idle
        .as_mut()
        .poll(&mut std::task::Context::from_waker(Waker::noop()))
        .is_pending();
    let interrupted = dropped.try_recv().is_ok();
    pause.open();
    assert!(!interrupted, "outer cancellation dropped the disposer RPC");
    assert!(cleaning, "the runtime lost track of the pending teardown");
    assert_eq!(
        during,
        Some(json!([["rejected", "rejected"], "active", ["started"]]))
    );
    assert_eq!(pong, Some(json!(42)));
    assert_eq!(conflict, ["slot"]);
    dropped.recv_timeout(LIMIT).unwrap();
    block_on_timeout(idle, LIMIT);
    assert!(next.is_active());
    assert_eq!(*ctx.get::<Value>("slot").unwrap(), json!("next"));
    // Check completion before retrying either handle from a fresh frame.
    assert_eq!(
        call("probe"),
        Some(json!([
            ["rejected", "rejected"],
            "active",
            ["started", 42, "last"]
        ]))
    );
    assert_eq!(
        call("finish"),
        Some(json!([false, true, ["started", 42, "last", "queued"]]))
    );
    assert!(parent.is_active() && host.is_alive());
    assert_eq!(host.resource_counts(), baseline);
    assert!(block_on_timeout(parent.dispose_async(), LIMIT));
    assert!(entered.try_recv().is_err(), "a disposer ran twice");
    assert_eq!(host.resource_counts(), (0, 0));
    assert!(block_on_timeout(next.dispose_async(), LIMIT));
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}

#[test]
fn dropping_one_frame_preserves_a_sibling_and_the_order_of_queued_host_calls() {
    let dir = TempPluginDir::new("sibling-waits");
    let ctx = Context::new();
    let (pause, entered, dropped) = Pause::new();
    let host =
        NodeLoader::load_with_options(dir.write("plugin.mjs", ENTRY), &NodeOptions::default())
            .unwrap();
    let fiber = host.install(&ctx, Value::Null).unwrap();
    let baseline = host.resource_counts();
    pause.install(&ctx);
    let (second, calls) = mpsc::channel();
    ctx.on("second", move |_, _| {
        second.send(()).unwrap();
        Some(json!(43))
    })
    .unwrap();

    assert_eq!(ctx.bail("background", &Value::Null), Some(json!(true)));
    entered.recv_timeout(LIMIT).unwrap();
    let route = json!("both");
    let mut first = Box::pin(ctx.serial("outer", &route));
    let mut sibling = Box::pin(ctx.serial("outer", &route));
    for operation in [&mut first, &mut sibling] {
        block_on_timeout(
            std::future::poll_fn(|cx| {
                assert!(operation.as_mut().poll(cx).is_pending());
                if entered.try_recv().is_ok() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
            LIMIT,
        );
    }
    drop(first);
    dropped.recv_timeout(LIMIT).unwrap();
    assert_eq!(ctx.bail("status", &Value::Null), Some(json!(1)));
    assert!(
        calls.try_recv().is_err(),
        "a queued call overtook a pending one"
    );
    pause.open();
    assert_eq!(block_on_timeout(sibling, LIMIT), Some(json!([42, 43])));
    assert_eq!(ctx.bail("background-result", &Value::Null), Some(json!(42)));
    dropped.recv_timeout(LIMIT).unwrap();
    dropped.recv_timeout(LIMIT).unwrap();
    assert_eq!(calls.try_iter().count(), 1);
    assert_eq!(ctx.bail("status", &Value::Null), Some(json!(2)));
    assert_eq!(host.resource_counts(), baseline);
    block_on_timeout(fiber.dispose_async(), LIMIT);
    block_on_timeout(host.unload_async(), LIMIT).unwrap();
}
