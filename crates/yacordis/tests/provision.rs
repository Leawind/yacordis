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
