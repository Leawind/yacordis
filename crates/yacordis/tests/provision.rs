//! Ownership is per fiber, publication is per execution (Cordis #503).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::prelude::*;

struct Provider {
    names: &'static [&'static str],
    dependencies: Inject,
}

fn provider(names: &'static [&'static str]) -> Arc<dyn Component> {
    Arc::new(Provider {
        names,
        dependencies: Inject::none(),
    })
}

impl Component for Provider {
    fn provides(&self) -> Vec<String> {
        self.names.iter().map(|name| name.to_string()).collect()
    }

    fn inject(&self) -> Inject {
        self.dependencies.clone()
    }

    fn schema(&self) -> Option<Schema> {
        Some(Schema::string())
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        for name in self.names {
            ctx.set(name, Arc::new(config.clone()))?;
        }
        if config == "fail" {
            return Err(ComponentError::new("failed after publishing"));
        }
        Ok(())
    }
}

#[test]
fn writes_cannot_create_a_reservation_or_borrow_one_from_another_scope() {
    let root = Context::new();
    assert!(matches!(
        root.set("db", Arc::new(1)),
        Err(CordisError::NotProvided { .. })
    ));
    let invalid = root
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set("db", Arc::new(0))?;
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    assert_eq!(invalid.state(), FiberState::Failed);
    assert!(!root.has("db"));

    let (tx, rx) = mpsc::channel();
    let first = root
        .provide(&["db", "db"], move |ctx| {
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let owner = rx.try_recv().unwrap();
    assert!(!root.has("db"));
    assert!(matches!(
        root.set("db", Arc::new(0)),
        Err(CordisError::ForeignService { .. })
    ));
    assert!(matches!(
        owner.isolate("db").set("db", Arc::new(0)),
        Err(CordisError::NotProvided { .. })
    ));
    let waiter = root
        .provide(&["db"], |ctx| {
            ctx.set("db", Arc::new(3))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(waiter.snapshot().conflicts, ["db"]);
    let inner = owner
        .effect("set the value", |ctx| {
            ctx.set("db", Arc::new(1))?;
            ctx.set("db", Arc::new(2))?;
            Ok(())
        })
        .unwrap();
    inner.dispose();
    assert_eq!(*root.get::<i32>("db").unwrap(), 2);
    assert_eq!(waiter.state(), FiberState::Pending);
    first.dispose();
    assert_eq!(waiter.state(), FiberState::Active);
    assert!(matches!(
        owner.set("db", Arc::new(4)),
        Err(CordisError::InactiveContext { .. })
    ));
    assert_eq!(*root.get::<i32>("db").unwrap(), 3);
    waiter.dispose();
    invalid.dispose();
}

#[test]
fn overlapping_declarations_include_optional_injections_and_never_register() {
    let ctx = Context::new();
    for deps in [Inject::required(&["db"]), Inject::optional(&["db"])] {
        let err = ctx
            .inject_provide(deps, &["cache", "db"], |_| panic!("invalid setup ran"))
            .unwrap_err();
        assert!(err.to_string().contains("cannot inject and provide"));
        assert!(ctx.installed_components().is_empty());
    }
    let provider = ctx.provide(&["db", "cache"], |_| Ok(())).unwrap();
    assert!(provider.is_active());
    provider.dispose();
}

#[test]
fn child_providers_are_owned_by_the_installing_effect() {
    let root = Context::new();
    let outer = root
        .effect("temporary provider", |ctx| {
            ctx.provide(&["temp"], |provider| {
                provider.set("temp", Arc::new(1))?;
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    let next = root
        .provide(&["temp"], |provider| {
            provider.set("temp", Arc::new(2))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(*root.get::<i32>("temp").unwrap(), 1);
    assert_eq!(next.state(), FiberState::Pending);
    outer.dispose();
    assert_eq!(*root.get::<i32>("temp").unwrap(), 2);
    next.dispose();
    assert!(!root.has("temp"));
}

#[test]
fn pending_snapshot_tracks_missing_dependencies_and_conflicts_independently() {
    let root = Context::new();
    let available = root.provide(&["ready"], |_| Ok(())).unwrap();
    let owner = root.provide(&["output"], |_| Ok(())).unwrap();
    let waiter = root
        .inject_provide(
            Inject::required(&["ready", "input"]).opt("optional"),
            &["output", "free"],
            |_| Ok(()),
        )
        .unwrap();
    let both = waiter.snapshot();
    assert_eq!(both.state, FiberState::Pending);
    assert_eq!(both.missing, ["input"]);
    assert_eq!(both.conflicts, ["output"]);

    let input = root.provide(&["input"], |_| Ok(())).unwrap();
    let conflict = waiter.snapshot();
    assert_eq!(conflict.state, FiberState::Pending);
    assert!(conflict.missing.is_empty());
    assert_eq!(conflict.conflicts, ["output"]);

    input.dispose();
    owner.dispose();
    let missing = waiter.snapshot();
    assert_eq!(missing.state, FiberState::Pending);
    assert_eq!(missing.missing, ["input"]);
    assert!(missing.conflicts.is_empty());

    let input = root.provide(&["input"], |_| Ok(())).unwrap();
    let ready = waiter.snapshot();
    assert_eq!(ready.state, FiberState::Active);
    assert!(ready.missing.is_empty() && ready.conflicts.is_empty());
    waiter.dispose();
    input.dispose();
    available.dispose();
}

#[test]
fn requests_are_atomic_and_snapshots_report_live_conflicts_in_declaration_order() {
    let ctx = Context::new();
    let a = ctx.component_dyn(provider(&["a"]), json!("first")).unwrap();
    let both = ctx
        .component_dyn(provider(&["a", "b", "a"]), json!("both"))
        .unwrap();
    let original = both.snapshot();
    assert_eq!(original.state, FiberState::Pending);
    assert!(!ctx.has("b"));
    let b = ctx.component_dyn(provider(&["b"]), json!("other")).unwrap();
    assert!(b.is_active());
    assert_eq!(both.snapshot().conflicts, ["a", "b"]);
    a.dispose();
    assert_eq!(both.snapshot().conflicts, ["b"]);
    assert_eq!(original.conflicts, ["a"]);
    assert!(!ctx.has("a"));
    b.dispose();
    assert!(both.is_active());
    assert_eq!(*ctx.get::<Value>("a").unwrap(), "both");
    assert_eq!(*ctx.get::<Value>("b").unwrap(), "both");
}

#[test]
fn simultaneous_requests_for_the_same_set_never_split_ownership() {
    let ctx = Context::new();
    let start = std::sync::Barrier::new(2);
    let install = |names: &'static [&'static str], value| {
        start.wait();
        ctx.component_dyn(provider(names), json!(value)).unwrap()
    };
    let (a, b) = std::thread::scope(|scope| {
        let a = scope.spawn(|| install(&["a", "b"], "first"));
        let b = scope.spawn(|| install(&["b", "a"], "second"));
        (a.join().unwrap(), b.join().unwrap())
    });
    let (winner, waiting) = if a.is_active() { (a, b) } else { (b, a) };
    assert!(winner.is_active());
    assert_eq!(waiting.snapshot().conflicts.len(), 2);
    assert_eq!(ctx.get::<Value>("a"), ctx.get::<Value>("b"));
    winner.dispose();
    assert!(waiting.is_active());
    assert_eq!(*ctx.get::<Value>("a").unwrap(), waiting.config().unwrap());
}

#[test]
fn an_in_flight_validation_reserves_only_its_own_realm() {
    struct Validating;
    impl AsyncComponent for Validating {
        fn provides(&self) -> Vec<String> {
            vec!["a".into()]
        }
        fn validate_async(&self, _: Value) -> MaybeAsync<'static, Result<Value, String>> {
            MaybeAsync::Pending(Box::pin(std::future::pending()))
        }
        fn apply(&self, _: Context, _: Value) -> BoxFuture<'static, ComponentResult> {
            unreachable!()
        }
    }
    let ctx = Context::new();
    let owner = ctx.component_async_impl(Validating, Value::Null).unwrap();
    assert_eq!(owner.state(), FiberState::Validating);
    let waiter = ctx
        .component_dyn(provider(&["a"]), json!("shared"))
        .unwrap();
    let other = ctx
        .isolate("a")
        .component_dyn(provider(&["a"]), json!("other"))
        .unwrap();
    assert_eq!(waiter.snapshot().conflicts, ["a"]);
    assert!(other.is_active());
    owner.dispose();
    assert!(waiter.is_active());
    assert_eq!(*ctx.get::<Value>("a").unwrap(), "shared");
}

#[test]
fn waiting_for_dependencies_reserves_names_and_skips_blocked_competitors() {
    let ctx = Context::new();
    let owner = ctx
        .component(
            Provider {
                names: &["a"],
                dependencies: Inject::required(&["missing"]),
            },
            json!("first"),
        )
        .unwrap();
    assert_eq!(owner.snapshot().missing, ["missing"]);
    assert!(matches!(
        ctx.set("a", Arc::new(0)),
        Err(CordisError::ForeignService { .. })
    ));
    let b = ctx.component_dyn(provider(&["b"]), json!("b")).unwrap();
    let both = ctx
        .component_dyn(provider(&["a", "b"]), json!("both"))
        .unwrap();
    let first = ctx
        .component_dyn(provider(&["a"]), json!("winner"))
        .unwrap();
    let second = ctx.component_dyn(provider(&["a"]), json!("next")).unwrap();
    owner.dispose();
    assert!(first.is_active());
    assert_eq!(both.snapshot().conflicts, ["a", "b"]);
    assert_eq!(second.snapshot().conflicts, ["a"]);
    first.dispose();
    assert!(second.is_active());
    second.dispose();
    b.dispose();
    assert!(both.is_active());
}

#[test]
fn failure_and_restart_keep_the_slot_but_never_expose_unready_values() {
    let ctx = Context::new();
    let owner = ctx.component_dyn(provider(&["foo"]), json!(0)).unwrap();
    assert_eq!(owner.state(), FiberState::Failed);
    let waiter = ctx
        .component_dyn(provider(&["foo"]), json!("waiting"))
        .unwrap();
    assert_eq!(waiter.snapshot().conflicts, ["foo"]);
    assert!(owner.update(json!("fail")).is_err());
    assert_eq!(owner.state(), FiberState::Failed);
    assert!(!ctx.has("foo"));
    assert_eq!(waiter.snapshot().conflicts, ["foo"]);
    owner.update(json!("ok")).unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let consumer = ctx
        .inject(Inject::required(&["foo"]), move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    owner.restart().unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(waiter.snapshot().conflicts, ["foo"]);
    owner.dispose();
    assert!(waiter.is_active() && consumer.is_active());
    assert_eq!(runs.load(Ordering::SeqCst), 3);
}

#[test]
fn acquiring_a_contested_slot_does_not_clear_a_validation_failure() {
    let ctx = Context::new();
    let first = ctx
        .component_dyn(provider(&["foo"]), json!("first"))
        .unwrap();
    let failed = ctx.component_dyn(provider(&["foo"]), json!(0)).unwrap();
    assert_eq!(failed.state(), FiberState::Failed);
    first.dispose();
    assert_eq!(failed.state(), FiberState::Failed);
    let waiter = ctx
        .component_dyn(provider(&["foo"]), json!("waiter"))
        .unwrap();
    assert_eq!(waiter.snapshot().conflicts, ["foo"]);
    failed.dispose();
    assert!(waiter.is_active());
}

#[test]
fn waiting_replacement_and_disposal_unregister_old_requests() {
    let ctx = Context::new();
    let a = ctx.component_dyn(provider(&["a"]), json!("a")).unwrap();
    let b = ctx.component_dyn(provider(&["b"]), json!("b")).unwrap();
    let old = provider(&["a"]);
    let waiting = ctx.component_dyn(old.clone(), json!("waiter")).unwrap();
    let removed = ctx
        .component_dyn(provider(&["b"]), json!("removed"))
        .unwrap();
    removed.dispose();
    ctx.replace_component(old, provider(&["b"])).unwrap();
    a.dispose();
    assert_eq!(waiting.snapshot().conflicts, ["b"]);
    b.dispose();
    assert!(waiting.is_active());
    assert_eq!(removed.state(), FiberState::Disposed);
    assert!(!ctx.has("a"));
}

#[test]
fn contested_replacement_releases_even_the_common_names() {
    let ctx = Context::new();
    let left = provider(&["a"]);
    let right = provider(&["b"]);
    let a = ctx.component_dyn(left.clone(), json!("a")).unwrap();
    let b = ctx.component_dyn(right.clone(), json!("b")).unwrap();
    let both = provider(&["a", "b"]);
    ctx.replace_component(left, both.clone()).unwrap();
    assert_eq!(a.snapshot().conflicts, ["b"]);
    ctx.replace_component(right, both).unwrap();
    assert_eq!(a.snapshot().conflicts, ["a", "b"]);
    assert!(b.is_active());
    b.dispose();
    assert!(a.is_active());
}

#[test]
fn replacement_releases_pending_claims_before_its_new_service_is_ready() {
    struct Suspended(mpsc::Sender<()>);
    impl AsyncComponent for Suspended {
        fn provides(&self) -> Vec<String> {
            vec!["new".into()]
        }
        fn apply(&self, ctx: Context, config: Value) -> BoxFuture<'static, ComponentResult> {
            let started = self.0.clone();
            Box::pin(async move {
                ctx.set("new", Arc::new(config))?;
                started.send(()).unwrap();
                std::future::pending().await
            })
        }
    }
    let root = Context::new();
    let old = Arc::new(Provider {
        names: &["old"],
        dependencies: Inject::required(&["missing"]),
    });
    let owner = root.component_dyn(old.clone(), json!("owner")).unwrap();
    let waiter = root
        .component_dyn(provider(&["old"]), json!("waiter"))
        .unwrap();
    assert_eq!(waiter.snapshot().conflicts, ["old"]);
    let (send, started) = mpsc::channel();
    root.replace_component(old, Arc::new(AsyncAdapter::new(Suspended(send))))
        .unwrap();
    started.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(owner.state(), FiberState::Loading);
    assert!(!root.has("new"));
    assert!(waiter.is_ready());
    assert_eq!(*root.get::<Value>("old").unwrap(), json!("waiter"));
    owner.dispose();
    assert_eq!(
        owner.settle(Duration::from_secs(3)).state,
        FiberState::Disposed
    );
    assert!(waiter.is_ready());
}

#[test]
fn replacement_keeps_the_old_reservation_through_its_last_disposer() {
    let ctx = Context::new();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    struct Old(mpsc::Sender<()>, Arc<Mutex<mpsc::Receiver<()>>>);
    impl Component for Old {
        fn provides(&self) -> Vec<String> {
            vec!["a".into()]
        }
        fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
            let tx = self.0.clone();
            let rx = self.1.clone();
            ctx.effect("drain", move |_| {
                Ok(EffectOutcome::One(Box::new(move || {
                    tx.send(()).unwrap();
                    rx.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                })))
            })?;
            ctx.set("a", Arc::new(0u8))?;
            Ok(())
        }
    }
    let old: Arc<dyn Component> = Arc::new(Old(started_tx, Arc::new(Mutex::new(release_rx))));
    let owner = ctx.component_dyn(old.clone(), json!("owner")).unwrap();
    let a = ctx.component_dyn(provider(&["a"]), json!("a")).unwrap();
    let c = ctx.clone();
    let replace = std::thread::spawn(move || c.replace_component(old, provider(&["b"])));
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(!ctx.has("a"));
    assert_eq!(a.snapshot().conflicts, ["a"]);
    release_tx.send(()).unwrap();
    replace.join().unwrap().unwrap();
    assert!(owner.is_active() && a.is_active());
    assert_eq!(*ctx.get::<Value>("a").unwrap(), "a");
    assert_eq!(*ctx.get::<Value>("b").unwrap(), "owner");
}

#[test]
fn invalid_replacements_and_dynamic_injections_leave_the_owner_untouched() {
    let ctx = Context::new();
    let original = provider(&["a"]);
    let a = ctx.component_dyn(original.clone(), json!("ok")).unwrap();
    let invalid = Arc::new(Provider {
        names: &["a"],
        dependencies: Inject::optional(&["a"]),
    });
    assert!(ctx.replace_component(original.clone(), invalid).is_err());
    assert!(a.set_inject(Inject::required(&["a"])).is_err());
    assert!(a.is_active());
    assert_eq!(*ctx.get::<Value>("a").unwrap(), "ok");
    ctx.replace_component(original, provider(&["b"])).unwrap();
    assert!(!ctx.has("a"));
    assert!(ctx.has("b"));
}

struct Count;
impl ServiceSpec for Count {
    const NAME: &'static str = "count";
    type Value = u32;
}

#[test]
fn a_live_declaration_admits_untyped_consumers_before_assignment() {
    let root = Context::new();
    let context = root.isolate("count");
    let (tx, rx) = mpsc::channel();
    let provider = context
        .provide(&["count"], move |owner| {
            tx.send(owner.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let owner = rx.try_recv().unwrap();
    let (tx, rx) = mpsc::channel();
    let untyped = context
        .inject(Inject::required(&["count"]), move |ctx| {
            tx.send(ctx.service::<Count>().map(|v| *v)).unwrap();
            Ok(())
        })
        .unwrap();
    let typed = context
        .inject(Inject::new().req_service::<Count>(), |_| Ok(()))
        .unwrap();
    assert!(untyped.is_active());
    assert_eq!(rx.try_recv().unwrap(), None);
    assert!(!context.has("count"));
    assert_eq!(typed.snapshot().missing, ["count"]);
    owner.set_service::<Count>(Arc::new(42)).unwrap();
    assert!(typed.is_active());
    assert!(
        rx.try_recv().is_err(),
        "assignment does not reinstall an untyped consumer"
    );
    assert!(!root.has("count"));
    provider.restart().unwrap();
    assert!(untyped.is_active());
    assert_eq!(rx.try_recv().unwrap(), None);
    assert_eq!(typed.state(), FiberState::Pending);
    assert!(!context.has("count"));
    provider.dispose();
    assert_eq!(untyped.state(), FiberState::Pending);
}

#[test]
fn typed_requirements_track_type_changes_while_dynamic_consumers_remain_compatible() {
    let ctx = Context::new();
    let (tx, rx) = mpsc::channel();
    ctx.provide(&["count"], move |owner| {
        owner.set("count", Arc::new(10u64))?;
        tx.send(owner.clone()).unwrap();
        Ok(())
    })
    .unwrap();
    let owner = rx.try_recv().unwrap();
    let typed = ctx
        .inject(Inject::new().req_service::<Count>(), |ctx| {
            assert!(ctx.service::<Count>().is_some());
            Ok(())
        })
        .unwrap();
    let dynamic = ctx
        .inject(Inject::required(&["count"]), |_| Ok(()))
        .unwrap();
    assert_eq!(typed.snapshot().missing, ["count"]);
    assert!(ctx.has("count"));
    assert!(!ctx.has_service::<Count>());
    assert!(dynamic.is_active());
    owner.set_service::<Count>(Arc::new(10)).unwrap();
    assert!(ctx.has_service::<Count>());
    assert!(typed.is_active());
    owner.set("count", Arc::new(10u64)).unwrap();
    assert!(!ctx.has_service::<Count>());
    assert_eq!(typed.state(), FiberState::Pending);
    assert!(dynamic.is_active());
}

#[test]
fn restored_readiness_invalidates_queued_unloads_for_later_consumers() {
    let root = Context::new();
    let (tx, rx) = mpsc::channel();
    let provider = root
        .provide(&["count"], move |ctx| {
            ctx.set_service::<Count>(Arc::new(1))?;
            tx.send(ctx.clone()).unwrap();
            Ok(())
        })
        .unwrap();
    let owner = rx.try_recv().unwrap();
    let deps = Inject::new().req_service::<Count>();
    let first = root
        .inject(deps.clone(), {
            let owner = owner.clone();
            move |ctx| {
                let owner = owner.clone();
                ctx.effect("restore count", |_| {
                    Ok(Box::new(move || {
                        if owner.fiber().is_ready() {
                            owner.set_service::<Count>(Arc::new(2)).unwrap();
                        }
                    }) as Disposer)
                })?;
                Ok(())
            }
        })
        .unwrap();
    let second = root.inject(deps, |_| Ok(())).unwrap();
    let first_signal = first.signal();
    let second_signal = second.signal();
    owner.set("count", Arc::new(0u64)).unwrap();
    assert_eq!(*root.service::<Count>().unwrap(), 2);
    assert!(first.is_active() && first_signal.is_cancelled());
    assert!(second.is_active() && !second_signal.is_cancelled());
    provider.dispose();
    assert!(second_signal.is_cancelled());
    assert_eq!(second.state(), FiberState::Pending);
    root.dispose_all();
}

#[test]
fn incompatible_types_for_the_same_name_are_rejected() {
    struct Other;
    impl ServiceSpec for Other {
        const NAME: &'static str = Count::NAME;
        type Value = u64;
    }
    let ctx = Context::new();
    let deps = Inject::new().req_service::<Count>().req_service::<Other>();
    assert!(ctx.inject(deps, |_| Ok(())).is_err());
    assert!(ctx.installed_components().is_empty());
}

#[test]
fn nested_publications_wait_for_the_outer_batch_and_run_in_fifo_order() {
    let root = Context::new();
    let other = Context::new();
    let old = root
        .component_dyn(provider(&["old"]), json!("old"))
        .unwrap();
    let (send, observed) = mpsc::channel();
    root.on("internal/service", move |_, args| {
        send.send(args.clone()).unwrap();
        None
    })
    .unwrap();
    let (state, seen) = mpsc::channel();
    let waiting = root.inject(Inject::required(&["a"]), |_| Ok(())).unwrap();
    let watcher = waiting.clone();
    let host = root.clone();
    root.inject(Inject::required(&["start"]), move |_| {
        let first = host.component_dyn(provider(&["a"]), json!("first"))?;
        let second = host.component_dyn(provider(&["b"]), json!("second"))?;
        let late = host.inject(Inject::required(&["a"]), |_| Ok(()))?;
        let independent = other.component_dyn(provider(&["a"]), json!("other"))?;
        old.dispose();
        state
            .send((
                first.snapshot(),
                second.state(),
                first.is_ready(),
                host.has("a"),
                watcher.state(),
                late.state(),
                independent.state(),
                first,
                late,
            ))
            .unwrap();
        Ok(())
    })
    .unwrap();
    let host = root.clone();
    root.inject(Inject::required(&["a"]), move |_| {
        host.component_dyn(provider(&["c"]), json!("third"))?;
        Ok(())
    })
    .unwrap();
    root.component_dyn(provider(&["start"]), json!("start"))
        .unwrap();
    let (snap, second, ready, visible, early_state, late_state, isolated, first, late) =
        seen.try_recv().unwrap();
    assert_eq!(snap.state, FiberState::Loading);
    assert!(!snap.is_settled() && !ready && !visible);
    assert_eq!(second, FiberState::Loading);
    assert_eq!(
        (early_state, late_state),
        (FiberState::Pending, FiberState::Pending)
    );
    assert_eq!(isolated, FiberState::Active);
    assert!(first.is_active() && waiting.is_active() && late.is_active());
    assert_eq!(
        observed.try_iter().collect::<Vec<_>>(),
        [
            json!(["start", "start"]),
            json!(["a", "first"]),
            json!(["b", "second"]),
            json!(["old", null]),
            json!(["c", "third"]),
        ]
    );
    root.dispose_all();
}

fn observe_data(root: &Context) -> mpsc::Receiver<(&'static str, Value)> {
    let (log, events) = mpsc::channel();
    let host_log = log.clone();
    root.on("internal/service", move |_, args| {
        if args[0] == "data" {
            log.send(("service", args[1].clone())).unwrap();
        }
        None
    })
    .unwrap();
    root.service_events()
        .on("publication", move |ctx, args| {
            if args[0] == "data" {
                let current = ctx
                    .get::<Value>("data")
                    .as_deref()
                    .cloned()
                    .unwrap_or_default();
                host_log.send(("publication", current)).unwrap();
            }
            None
        })
        .unwrap();
    events
}

fn pause_after_withdrawals(root: Context, owners: Vec<FiberHandle>) -> impl FnOnce() {
    let timeout = Duration::from_secs(5);
    let (pause, paused) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    // A manual notification opens a batch without holding a synchronous
    // installation open. The other thread can return from component_dyn.
    root.service_events()
        .once("service", move |_, _| {
            for owner in &owners {
                owner.dispose();
                assert_eq!(owner.state(), FiberState::Disposed);
            }
            pause.send(()).unwrap();
            wait.lock().unwrap().recv_timeout(timeout * 2).unwrap();
            None
        })
        .unwrap();
    let (finish, drained) = mpsc::channel();
    std::thread::spawn(move || {
        root.notify_service("start");
        finish.send(()).unwrap();
    });
    paused.recv_timeout(timeout).unwrap();
    move || {
        resume.send(()).unwrap();
        drained.recv_timeout(timeout).unwrap();
    }
}

#[test]
fn cross_thread_service_name_handoff_orders_withdrawal_before_the_new_owner() {
    let timeout = Duration::from_secs(5);
    let root = Context::new();
    let scope = root.isolate("data");
    let old = scope
        .component_dyn(provider(&["data"]), json!("old"))
        .unwrap();
    let old_id = old.id();
    let old_binding = scope.bind_service("data").unwrap();
    let events = observe_data(&scope);
    let (bind, seen) = mpsc::channel();
    let consumer = scope
        .inject(Inject::required(&["data"]), move |ctx| {
            bind.send((*ctx.get::<Value>("data").unwrap()).clone())
                .unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(seen.try_recv().unwrap(), json!("old"));
    let resume = pause_after_withdrawals(root.clone(), vec![old]);
    assert_eq!(consumer.state(), FiberState::Pending);
    assert!(!old_binding.is_current());

    let other = root
        .component_dyn(provider(&["data"]), json!("other"))
        .unwrap();
    assert!(other.is_ready());
    assert!(events.try_recv().is_err() && seen.try_recv().is_err());
    let host = scope.clone();
    let (install, installed) = mpsc::channel();
    std::thread::spawn(move || {
        install
            .send(host.component_dyn(provider(&["data"]), json!("new")))
            .unwrap();
    });
    let new = installed.recv_timeout(timeout).unwrap().unwrap();
    assert_ne!(new.id(), old_id);
    assert!(new.is_ready() && consumer.is_active());
    let binding = scope.bind_service("data").unwrap();
    let before = events.try_iter().collect::<Vec<_>>();
    resume();
    assert_eq!(
        (before, events.try_iter().collect::<Vec<_>>()),
        (
            vec![
                ("service", Value::Null),
                ("publication", Value::Null),
                ("service", json!("new")),
                ("publication", json!("new")),
            ],
            Vec::new()
        )
    );
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [json!("new")]);
    assert_eq!(*binding.get::<Value>().unwrap(), json!("new"));
    assert_eq!(*root.get::<Value>("data").unwrap(), json!("other"));
    new.dispose();
    assert_eq!(consumer.state(), FiberState::Pending);
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [("service", Value::Null), ("publication", Value::Null)]
    );
    assert!(other.is_ready());
    root.dispose_all();
}

#[test]
fn cross_thread_handoff_claims_each_previous_batch_once_and_leaves_later_entries_alone() {
    let root = Context::new();
    let pair = root
        .component_dyn(provider(&["a", "b"]), json!("pair"))
        .unwrap();
    let single = root
        .component_dyn(provider(&["c"]), json!("single"))
        .unwrap();
    let (record, events) = mpsc::channel();
    root.on("internal/service", move |_, args| {
        record.send(args.clone()).unwrap();
        None
    })
    .unwrap();
    let resume_old = pause_after_withdrawals(root.clone(), vec![pair, single]);
    let new = root
        .component_dyn(provider(&["b", "c", "a"]), json!("all"))
        .unwrap();
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [
            json!(["a", null]),
            json!(["b", null]),
            json!(["c", null]),
            json!(["b", "all"]),
            json!(["c", "all"]),
            json!(["a", "all"]),
        ]
    );
    let resume_new = pause_after_withdrawals(root.clone(), vec![new]);
    resume_old();
    assert!(events.try_recv().is_err());
    resume_new();
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [json!(["b", null]), json!(["c", null]), json!(["a", null]),]
    );
    root.dispose_all();
}

#[test]
fn cross_thread_replacement_retires_the_old_publication_queue_entry() {
    let timeout = Duration::from_secs(5);
    for restart in [false, true] {
        let root = Context::new();
        let events = observe_data(&root);
        let expect_announcement = |value: Value| {
            assert_eq!(events.try_recv().unwrap(), ("service", value.clone()));
            assert_eq!(events.try_recv().unwrap(), ("publication", value));
        };
        let (bind, values) = mpsc::channel();
        let consumer = root
            .inject(Inject::required(&["data"]), move |ctx| {
                bind.send((*ctx.get::<Value>("data").unwrap()).clone())
                    .unwrap();
                Ok(())
            })
            .unwrap();

        let old = provider(&["data"]);
        let active = restart.then(|| root.component_dyn(old.clone(), json!("initial")).unwrap());
        let (queued, paused) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let host = root.clone();
        let source = old.clone();
        root.inject(Inject::required(&["start"]), move |_| {
            let item = if let Some(active) = &active {
                active.restart()?;
                active.clone()
            } else {
                host.component_dyn(source.clone(), json!("initial"))?
            };
            item.update(json!("stale"))?;
            queued.send((item.clone(), item.signal())).unwrap();
            wait.lock().unwrap().recv_timeout(timeout * 2).unwrap();
            Ok(())
        })
        .unwrap();

        let host = root.clone();
        let (finished, drained) = mpsc::channel();
        std::thread::spawn(move || {
            finished.send(host.provide(&["start"], |_| Ok(()))).unwrap();
        });
        let (item, old_signal) = paused.recv_timeout(timeout).unwrap();
        assert_eq!(item.state(), FiberState::Loading);
        assert_eq!(consumer.state(), FiberState::Pending);
        assert!(!root.has("data"));
        if restart {
            assert_eq!(values.try_recv().unwrap(), json!("initial"));
            expect_announcement(json!("initial"));
        }
        assert!(events.try_recv().is_err());
        let replacement = Arc::new(yacordis::provider(
            &["data"],
            |ctx: &Context, config: &Value| {
                ctx.set("data", Arc::new(json!(["new", config])))?;
                Ok(())
            },
        ));
        let host = root.clone();
        let (done, result) = mpsc::channel();
        std::thread::spawn(move || {
            done.send(host.replace_component(old, replacement)).unwrap();
        });
        let updated = result
            .recv_timeout(timeout)
            .expect("replacement waited for the old batch")
            .unwrap();
        assert_eq!(updated[0].id(), item.id());
        assert!(item.is_active() && consumer.is_active());
        let current = root.bind_service("data").unwrap();
        let new = json!(["new", "initial"]);
        if restart {
            expect_announcement(Value::Null);
        }
        assert_eq!(values.try_recv().unwrap(), new);
        expect_announcement(new.clone());
        let new_signal = item.signal();
        resume.send(()).unwrap();
        drained.recv_timeout(timeout).unwrap().unwrap();
        assert!(old_signal.is_cancelled() && !new_signal.is_cancelled());
        assert_eq!(item.config(), Some(json!("initial")));
        assert_eq!(*current.get::<Value>().unwrap(), new);
        assert!(consumer.is_active());
        assert!(events.try_recv().is_err() && values.try_recv().is_err());
        item.dispose();
        assert!(!current.is_current());
        assert_eq!(consumer.state(), FiberState::Pending);
        expect_announcement(Value::Null);
        assert!(events.try_recv().is_err());
        root.dispose_all();
    }
}

#[test]
fn queued_publication_can_be_invalidated_before_it_becomes_visible() {
    for dispose_self in [false, true] {
        let root = Context::new();
        let dep = root
            .component_dyn(provider(&["dep"]), json!("dep"))
            .unwrap();
        let (tx, events) = mpsc::channel();
        root.on("internal/service", move |_, args| {
            if args[0] == "a" {
                tx.send(args.clone()).unwrap();
            }
            None
        })
        .unwrap();
        let (send, recv) = mpsc::channel();
        let host = root.clone();
        root.inject(Inject::required(&["start"]), move |_| {
            let item = host.component_dyn(
                Arc::new(Provider {
                    names: &["a"],
                    dependencies: Inject::required(&["dep"]),
                }),
                json!("test"),
            )?;
            let signal = item.signal();
            if dispose_self {
                item.dispose();
            } else {
                dep.dispose();
            }
            send.send((item, signal)).unwrap();
            Ok(())
        })
        .unwrap();
        root.component_dyn(provider(&["start"]), json!("start"))
            .unwrap();
        let (item, signal) = recv.try_recv().unwrap();
        assert!(signal.is_cancelled());
        assert_eq!(
            item.state(),
            if dispose_self {
                FiberState::Disposed
            } else {
                FiberState::Pending
            }
        );
        assert_eq!(events.try_iter().collect::<Vec<_>>(), Vec::<Value>::new());
        root.dispose_all();
    }
}

#[test]
fn publication_announces_all_names_before_a_new_consumer_can_subscribe() {
    let root = Context::new();
    let (record, events) = mpsc::channel();
    let host = record.clone();
    root.on("internal/service", move |_, args| {
        host.send(args.clone()).unwrap();
        None
    })
    .unwrap();
    let consumer = root
        .inject(Inject::required(&["a"]), move |ctx| {
            let record = record.clone();
            ctx.on("internal/service", move |_, _| {
                record.send(json!("late listener")).unwrap();
                None
            })?;
            Ok(())
        })
        .unwrap();
    root.component_dyn(provider(&["a", "b"]), json!("live"))
        .unwrap();
    assert!(consumer.is_active());
    let mut published = events.try_iter().collect::<Vec<_>>();
    published.sort_by_key(Value::to_string);
    assert_eq!(published, [json!(["a", "live"]), json!(["b", "live"])]);
}

#[test]
fn notification_checks_all_subscribers_before_loading_the_first() {
    #[derive(Default)]
    struct Ready {
        enabled: AtomicBool,
        checked: Mutex<std::collections::HashSet<u64>>,
    }
    impl ServiceSpec for Ready {
        const NAME: &'static str = "ready";
        type Value = Self;
    }
    impl Service for Ready {
        fn check(&self, caller: &Context) -> bool {
            if !self.enabled.load(Ordering::SeqCst) {
                return false;
            }
            self.checked
                .lock()
                .unwrap()
                .insert(caller.fiber().id().unwrap());
            true
        }
    }
    let root = Context::new();
    let ready = Arc::new(Ready::default());
    root.register_service(ready.clone(), Value::Null).unwrap();
    let (send, seen) = mpsc::channel();
    for _ in 0..2 {
        let ready = ready.clone();
        let send = send.clone();
        root.inject(Inject::required(&["ready"]), move |_| {
            send.send(ready.checked.lock().unwrap().len()).unwrap();
            Ok(())
        })
        .unwrap();
    }
    ready.enabled.store(true, Ordering::SeqCst);
    root.notify_service("ready");
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [2, 2]);
}

#[test]
fn loading_cannot_publish_after_a_checked_provider_enters_unloading() {
    const TIMEOUT: Duration = Duration::from_secs(3);
    struct Barrier {
        armed: AtomicBool,
        dispose: mpsc::Sender<()>,
        unloading: Mutex<mpsc::Receiver<()>>,
    }
    impl ServiceSpec for Barrier {
        const NAME: &'static str = "barrier";
        type Value = Self;
    }
    impl Service for Barrier {
        fn check(&self, _: &Context) -> bool {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.dispose.send(()).unwrap();
                self.unloading
                    .lock()
                    .unwrap()
                    .recv_timeout(TIMEOUT)
                    .unwrap();
            }
            true
        }
    }
    let root = Context::new();
    let owner = root.component_dyn(provider(&["a"]), json!("live")).unwrap();
    let id = owner.id().unwrap();
    let (dispose, requested) = mpsc::channel();
    let (entered, unloading) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let (published, events) = mpsc::channel();
    root.on("internal/status", move |_, args| {
        if args[0]["id"] == id && args[0]["state"] == "unloading" {
            entered.send(()).unwrap();
            resume.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        }
        None
    })
    .unwrap();
    root.on("internal/service", move |_, args| {
        if args[0] == "b" {
            published.send(args.clone()).unwrap();
        }
        None
    })
    .unwrap();
    let barrier = Arc::new(Barrier {
        armed: AtomicBool::new(false),
        dispose,
        unloading: Mutex::new(unloading),
    });
    root.register_service(barrier.clone(), Value::Null).unwrap();
    let worker = std::thread::spawn(move || {
        requested.recv_timeout(TIMEOUT).unwrap();
        owner.dispose()
    });
    let consumer = root
        .inject_provide(Inject::required(&["a", "barrier"]), &["b"], move |ctx| {
            ctx.set("b", Arc::new(json!("transient")))?;
            // The final readiness pass has examined a when it reaches barrier.
            barrier.armed.store(true, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    let state = consumer.state();
    release.send(()).unwrap();
    assert!(worker.join().unwrap());
    assert_eq!(state, FiberState::Pending);
    assert_eq!(events.try_iter().collect::<Vec<_>>(), Vec::<Value>::new());
    assert_eq!(consumer.snapshot().missing, ["a"]);
}

#[test]
fn reentrant_readiness_change_supersedes_an_older_check() {
    struct Recovering(AtomicBool);
    impl ServiceSpec for Recovering {
        const NAME: &'static str = "recovering";
        type Value = Self;
    }
    impl Service for Recovering {
        fn check(&self, caller: &Context) -> bool {
            let ready = self.0.swap(true, Ordering::SeqCst);
            if !ready {
                caller.notify_service(Self::NAME);
            }
            ready
        }
    }
    let root = Context::new();
    let service = Arc::new(Recovering(AtomicBool::new(false)));
    root.register_service(service, Value::Null).unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let handle = root
        .inject(Inject::new().req_service::<Recovering>(), move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    assert!(handle.is_active());
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn a_panicking_readiness_check_is_reported_and_can_recover() {
    struct Faulty(AtomicBool);
    impl ServiceSpec for Faulty {
        const NAME: &'static str = "faulty";
        type Value = Self;
    }
    impl Service for Faulty {
        fn check(&self, _: &Context) -> bool {
            assert!(self.0.load(Ordering::SeqCst), "connection not ready");
            true
        }
    }
    let root = Context::new();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let log = errors.clone();
    root.on_component_error(move |_, fiber, message| {
        log.lock().unwrap().push((fiber.id(), message.to_owned()));
    })
    .unwrap();
    let svc = Arc::new(Faulty(AtomicBool::new(false)));
    let owner = root.register_service(svc.clone(), Value::Null).unwrap();
    let consumer = root
        .inject(Inject::required(&["faulty"]), |_| Ok(()))
        .unwrap();
    assert_eq!(consumer.snapshot().missing, ["faulty"]);
    assert!(
        errors
            .lock()
            .unwrap()
            .iter()
            .any(|(id, error)| { *id == owner.id() && error.contains("connection not ready") })
    );
    svc.0.store(true, Ordering::SeqCst);
    root.notify_service("faulty");
    assert!(consumer.is_active());
}

#[derive(Default)]
struct Guard {
    ready: AtomicBool,
    starts: AtomicUsize,
}
impl ServiceSpec for Guard {
    const NAME: &'static str = "guard";
    type Value = Self;
}
impl Service for Guard {
    fn check(&self, caller: &Context) -> bool {
        self.ready.load(Ordering::SeqCst) && caller.has("permit")
    }
    fn start(&self, _: &Context, _: &Value) -> ComponentResult {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn checks_use_the_requesting_context_and_notifications_stay_in_their_realm() {
    let root = Context::new();
    root.provide(&["permit"], |c| {
        c.set("permit", Arc::new(true))?;
        Ok(())
    })
    .unwrap();
    let inside = root.isolate("guard");
    let guard = Arc::new(Guard::default());
    let owner = root.register_service(guard.clone(), Value::Null).unwrap();
    inside.register_service(guard.clone(), Value::Null).unwrap();
    let waiting = root.register_service(guard.clone(), Value::Null).unwrap();
    assert_eq!(guard.starts.load(Ordering::SeqCst), 2);
    assert_eq!(waiting.snapshot().conflicts, ["guard"]);
    let consumer = |ctx: &Context| {
        ctx.inject(Inject::new().req_service::<Guard>(), |_| Ok(()))
            .unwrap()
    };
    let global = consumer(&root);
    let scoped = consumer(&inside);
    let denied = consumer(&inside.isolate("permit"));
    assert_eq!(scoped.snapshot().missing, ["guard"]);
    guard.ready.store(true, Ordering::SeqCst);
    inside.notify_service("guard");
    assert!(scoped.is_active());
    assert_eq!(denied.state(), FiberState::Pending);
    assert_eq!(global.state(), FiberState::Pending);
    root.notify_service("guard");
    assert!(global.is_active());
    guard.ready.store(false, Ordering::SeqCst);
    root.notify_service("guard");
    assert_eq!(global.state(), FiberState::Pending);
    assert!(scoped.is_active());
    owner.dispose();
    assert!(waiting.is_active());
    assert_eq!(guard.starts.load(Ordering::SeqCst), 3);
}
