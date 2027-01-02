//! In-place component replacement (v4 `registry.replace()`, #266).

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::ComponentOwner;
use yacordis::prelude::*;

struct External(ComponentOwner);

impl Component for External {
    fn fiber_owner(&self) -> Option<ComponentOwner> {
        Some(self.0.clone())
    }

    fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
        Ok(())
    }
}

#[test]
fn replacement_observer_moving_the_first_member_cannot_orphan_the_second() {
    let root = Context::new();
    let old = Arc::new(External(ComponentOwner::default()));
    let next = Arc::new(External(ComponentOwner::default()));
    let last = Arc::new(External(ComponentOwner::default()));
    let first = root.component_dyn(old.clone(), Value::Null).unwrap();
    let second = root.component_dyn(old.clone(), Value::Null).unwrap();
    let source = next.clone();
    let target = last.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    root.component_events()
        .once("replace", move |ctx, _| {
            let _ = tx.send(ctx.replace_component(source.clone(), target.clone()));
            None
        })
        .unwrap();

    // The first move temporarily empties the group that the outer loop is
    // still targeting. Its next member needs a current registry entry.
    let outer = root.replace_component(old.clone(), next.clone());
    let moved = rx.try_recv().unwrap().unwrap();
    assert_eq!(moved.len(), 1);
    assert!(outer.unwrap_err().to_string().contains("superseded"));
    root.quiesce();
    assert!(first.is_active() && second.is_active());
    let mut tracked: Vec<_> = root
        .installed_components()
        .into_iter()
        .flat_map(|entry| entry.fibers)
        .map(|fiber| fiber.id)
        .collect();
    tracked.sort_unstable();
    assert_eq!(tracked, [first.id().unwrap(), second.id().unwrap()]);
    assert!(old.0.snapshot().is_empty());
    assert_eq!(last.0.snapshot()[0].id(), moved[0].id().unwrap());
    assert_eq!(next.0.snapshot().len(), 1);
    root.replace_component_and_wait(next, last.clone()).unwrap();
    assert_eq!(last.0.snapshot().len(), 2);
    first.dispose();
    second.dispose();
    assert!(root.installed_components().is_empty());
}

#[test]
fn a_snapshot_cannot_dispose_an_in_domain_replacement_or_a_returning_component() {
    let ctx = Context::new();
    let owner = ComponentOwner::default();
    let a = Arc::new(External(owner.clone()));
    let b = Arc::new(External(owner.clone()));
    let fiber = ctx.component_dyn(a.clone(), Value::Null).unwrap();
    let first_a = owner.snapshot().pop().unwrap();
    ctx.replace_component(a.clone(), b.clone()).unwrap();
    assert!(!first_a.dispose());
    let old_b = owner.snapshot().pop().unwrap();
    ctx.replace_component(b, a).unwrap();
    assert!(!first_a.dispose());
    assert!(!old_b.dispose());
    assert!(fiber.is_active());
    assert_eq!(owner.snapshot().len(), 1);
    assert!(owner.snapshot()[0].dispose());
    assert_eq!(fiber.state(), FiberState::Disposed);
    assert!(owner.seal_if_empty());
}

#[test]
fn refused_close_leaves_admission_open_and_sealed_targets_leave_the_source_untouched() {
    let owner = ComponentOwner::default();
    let other = ComponentOwner::default();
    let source = Arc::new(External(owner.clone()));
    let sealed = Arc::new(External(other.clone()));
    let ctx = Context::new();
    let fiber = ctx.component_dyn(source.clone(), Value::Null).unwrap();
    assert!(!owner.seal_if_empty());
    assert!(!owner.is_sealed());
    {
        let peer = Context::new();
        peer.component_dyn(source.clone(), Value::Null).unwrap();
        assert_eq!(owner.snapshot().len(), 2);
    }
    assert_eq!(
        owner.snapshot().len(),
        1,
        "dropped context retained a binding"
    );
    assert!(other.seal_if_empty());
    assert!(ctx.component_dyn(sealed.clone(), Value::Null).is_err());
    assert!(ctx.replace_component(source, sealed).is_err());
    assert!(other.snapshot().is_empty());
    assert!(fiber.is_active());
    assert!(owner.snapshot()[0].dispose());
    assert_eq!(fiber.state(), FiberState::Disposed);
}

#[test]
fn a_replacement_disposed_by_its_own_apply_cannot_report_success() {
    let ctx = Context::new();
    let old = svc_provider("before");
    let fiber = ctx.component_dyn(old.clone(), Value::Null).unwrap();
    let new = Arc::new(|ctx: &Context, _: &Value| {
        ctx.fiber().dispose();
        Ok(())
    });
    assert!(ctx.replace_component(old, new).is_err());
    assert_eq!(fiber.state(), FiberState::Disposed);
    assert!(!ctx.has("svc"));
}

#[test]
fn updating_a_component_does_not_invalidate_its_binding() {
    let ctx = Context::new();
    let owner = ComponentOwner::default();
    let fiber = ctx.component(External(owner.clone()), json!(1)).unwrap();
    let original = owner.snapshot().pop().unwrap();
    fiber.update(json!(2)).unwrap();
    assert!(original.dispose());
    assert!(!original.dispose());
    assert!(owner.snapshot().is_empty());
}

/// Distinct closures are distinct component identities, hence one closure
/// per value.
fn svc_provider(value: &'static str) -> Arc<dyn Component> {
    Arc::new(provider(
        &["svc"],
        move |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.set("svc", Arc::new(json!(value)))?;
            Ok(())
        },
    ))
}

fn read_svc(ctx: &Context) -> Option<Value> {
    ctx.get_raw("svc")
        .and_then(|any| any.downcast_ref::<Value>().cloned())
}

#[test]
fn replace_preserves_fiber_identity_and_updates_dependents() {
    let ctx = Context::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();

    let p1 = svc_provider("v1");
    let provider_handle = ctx
        .component_dyn(p1.clone(), json!(null))
        .expect("install p1");
    let old_id = provider_handle.id();

    let dependent = ctx
        .inject(Inject::required(&["svc"]), {
            let seen = seen.clone();
            move |ctx: &Context| {
                seen.lock()
                    .unwrap()
                    .push(read_svc(ctx).expect("svc visible"));
                Ok(())
            }
        })
        .expect("install dependent");
    assert_eq!(*seen.lock().unwrap(), [json!("v1")]);

    let p2 = svc_provider("v2");
    let handles = ctx.replace_component(p1, p2).expect("replace");
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].id(), old_id, "fiber id must survive replace");
    assert_eq!(provider_handle.id(), old_id);

    assert_eq!(*seen.lock().unwrap(), [json!("v1"), json!("v2")]);
    assert_eq!(dependent.state(), FiberState::Active);
    assert_eq!(read_svc(&ctx), Some(json!("v2")));

    let fresh = ctx
        .component_dyn(svc_provider("v1"), json!(null))
        .expect("reinstall old identity");
    assert_ne!(fresh.id(), old_id);
}

#[test]
fn replace_recovers_a_failed_fiber() {
    let ctx = Context::new();

    let broken: Arc<dyn Component> =
        Arc::new(|_: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("boom")) });
    let handle = ctx
        .component_dyn(broken.clone(), json!(null))
        .expect("install");
    assert_eq!(handle.state(), FiberState::Failed);

    let handles = ctx
        .replace_component(broken, svc_provider("fixed"))
        .expect("replace");
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].state(), FiberState::Active);
    assert_eq!(read_svc(&ctx), Some(json!("fixed")));
}

#[test]
fn replace_keeps_config_and_runs_every_fiber_of_the_component() {
    let ctx = Context::new();
    let configs: Arc<Mutex<Vec<Value>>> = Arc::default();

    // Two installs of the same Arc share one component identity.
    let component_v1: Arc<dyn Component> =
        Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let h1 = ctx
        .component_dyn(component_v1.clone(), json!({ "n": 1 }))
        .expect("install #1");
    let h2 = ctx
        .component_dyn(component_v1.clone(), json!({ "n": 2 }))
        .expect("install #2");

    let configs_for_body = configs.clone();
    let component_v2: Arc<dyn Component> =
        Arc::new(move |_: &Context, config: &Value| -> ComponentResult {
            configs_for_body.lock().unwrap().push(config.clone());
            Ok(())
        });
    let handles = ctx
        .replace_component(component_v1, component_v2)
        .expect("replace");
    assert_eq!(handles.len(), 2);
    assert_eq!(handles[0].id(), h1.id());
    assert_eq!(handles[1].id(), h2.id());
    let mut seen = configs.lock().unwrap().clone();
    seen.sort_by_key(|value| value["n"].as_i64().unwrap());
    assert_eq!(seen, [json!({ "n": 1 }), json!({ "n": 2 })]);
}

#[test]
fn replace_of_uninstalled_component_errors() {
    let ctx = Context::new();
    let err = ctx
        .replace_component(svc_provider("v1"), svc_provider("v2"))
        .expect_err("not installed");
    assert!(
        err.to_string().contains("not installed"),
        "unexpected error: {err}"
    );
}

#[test]
fn replace_swaps_declared_inject() {
    let ctx = Context::new();
    let activated: Arc<Mutex<Vec<&'static str>>> = Arc::default();

    let v1: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let handle = ctx
        .component_dyn(v1.clone(), json!(null))
        .expect("install v1");
    assert_eq!(handle.state(), FiberState::Active);

    let activated_for_body = activated.clone();
    let v2: Arc<dyn Component> = Arc::new(move |_: &Context, _: &Value| -> ComponentResult {
        activated_for_body.lock().unwrap().push("v2 body");
        Ok(())
    });
    let inject = Inject::required(&["missing"]);
    let v2 = Arc::new(InjectClosure2 {
        inject,
        component: v2,
    });
    ctx.replace_component(v1, v2).expect("replace");
    assert_eq!(handle.state(), FiberState::Pending);
    assert!(activated.lock().unwrap().is_empty());

    ctx.provide(&["missing"], |c| {
        c.set("missing", Arc::new(json!(true)))?;
        Ok(())
    })
    .expect("provide");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(*activated.lock().unwrap(), ["v2 body"]);
}

struct InjectClosure2 {
    inject: Inject,
    component: Arc<dyn Component>,
}

impl Component for InjectClosure2 {
    fn inject(&self) -> Inject {
        self.inject.clone()
    }
    fn name(&self) -> Option<&str> {
        self.component.name()
    }
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        self.component.apply(ctx, config)
    }
}

#[test]
fn dependency_replacement_during_setup_retires_the_old_scope_before_reactivation() {
    let root = Context::new();
    let previous = svc_provider("old");
    let provider = root.component_dyn(previous.clone(), Value::Null).unwrap();
    let (active, views) = std::sync::mpsc::channel();
    let consumer = root
        .component(
            InjectClosure2 {
                inject: Inject::required(&["svc"]),
                component: Arc::new(move |ctx: &Context, _: &Value| {
                    active.send(ctx.clone()).unwrap();
                    Ok(())
                }),
            },
            Value::Null,
        )
        .unwrap();
    let view = views.try_recv().unwrap();
    let (retire, retired) = std::sync::mpsc::channel();
    let result = view.effect("external registration", |inner| {
        let cleanup = inner.clone();
        let nested = retire.clone();
        inner.effect("already registered", |_| {
            Ok(Box::new(move || nested.send(read_svc(&cleanup)).unwrap()) as Disposer)
        })?;
        inner.on("temporary", |_, _| Some(json!(true)))?;
        root.replace_component(previous, svc_provider("new"))?;
        assert_eq!(retired.try_recv().unwrap(), Some(json!("old")));
        assert_eq!(root.bail("temporary", &Value::Null), None);
        assert!(inner.events().on("too late", |_, _| None).is_err());
        Ok(Box::new(move || retire.send(None).unwrap()) as Disposer)
    });
    assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
    assert_eq!(retired.try_recv().unwrap(), None);
    let current = views.try_recv().unwrap();
    assert_eq!(current.fiber().id(), consumer.id());
    assert_eq!(read_svc(&current), Some(json!("new")));
    view.on("fresh", |_, _| Some(json!(true))).unwrap();
    assert_eq!(root.bail("fresh", &Value::Null), Some(json!(true)));
    provider.dispose();
    assert_eq!(root.bail("fresh", &Value::Null), None);
    assert_eq!(consumer.state(), FiberState::Pending);
    consumer.dispose();
}

#[test]
fn replace_keeps_old_dependencies_readable_during_old_cleanup() {
    let ctx = Context::new();
    let log: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
    let provider_a = ctx
        .component_dyn(
            Arc::new(provider(
                &["a"],
                |ctx: &Context, _: &Value| -> ComponentResult {
                    ctx.set("a", Arc::new(json!(1)))?;
                    Ok(())
                },
            )) as Arc<dyn Component>,
            json!(null),
        )
        .expect("provider a");
    assert!(provider_a.is_active());

    struct Old {
        provider: FiberHandle,
        log: Arc<Mutex<Vec<Option<Value>>>>,
    }
    impl Component for Old {
        fn inject(&self) -> Inject {
            Inject::required(&["a"])
        }
        fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
            let provider = self.provider.clone();
            let log = self.log.clone();
            let cleanup_ctx = ctx.clone();
            ctx.effect("old-cleanup", move |_| {
                let provider = provider.clone();
                let log = log.clone();
                let ctx = cleanup_ctx.clone();
                Ok(Some(Box::new(move || {
                    // The provider goes away while the old execution unloads;
                    // reading `a` must still resolve the old committed binding.
                    provider.dispose();
                    let value = ctx.get::<Value>("a").map(|v| v.as_ref().clone());
                    log.lock().unwrap().push(value);
                }) as Disposer))
            })?;
            Ok(())
        }
    }

    let old: Arc<dyn Component> = Arc::new(Old {
        provider: provider_a.clone(),
        log: log.clone(),
    });
    let handle = ctx
        .component_dyn(old.clone(), json!(null))
        .expect("install old");
    let id = handle.id().expect("live id");
    assert_eq!(handle.state(), FiberState::Active);
    assert!(log.lock().unwrap().is_empty());

    let new_component: Arc<dyn Component> = Arc::new(InjectClosure2 {
        inject: Inject::required(&["b"]),
        component: Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) }),
    });
    ctx.replace_component(old, new_component).expect("replace");

    assert_eq!(handle.id(), Some(id), "fiber identity survives replace");
    assert_eq!(handle.state(), FiberState::Pending, "b is still missing");
    assert_eq!(provider_a.state(), FiberState::Disposed);
    assert_eq!(read_svc(&ctx), None, "old provider is gone from the store");
    assert_eq!(
        *log.lock().unwrap(),
        [Some(json!(1))],
        "old execution read its previously declared dependency"
    );

    ctx.provide(&["b"], |c| {
        c.set("b", Arc::new(json!(2)))?;
        Ok(())
    })
    .expect("provide b");
    assert_eq!(handle.state(), FiberState::Active);
}

#[test]
fn replace_reads_declarations_without_holding_the_fiber_lock() {
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let handle = ctx
        .component_dyn(old.clone(), json!(null))
        .expect("install old");
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();

    struct Probe {
        handle: FiberHandle,
        calls: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Component for Probe {
        fn inject(&self) -> Inject {
            self.calls.lock().unwrap().push("inject");
            let active = self.handle.state() == FiberState::Active;
            self.calls.lock().unwrap().push(if active {
                "inject:active"
            } else {
                "inject:other"
            });
            Inject::required(&["missing"])
        }
        fn provides(&self) -> Vec<String> {
            self.calls.lock().unwrap().push("provides");
            let active = self.handle.state() == FiberState::Active;
            self.calls.lock().unwrap().push(if active {
                "provides:active"
            } else {
                "provides:other"
            });
            Vec::new()
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let new: Arc<dyn Component> = Arc::new(Probe {
        handle: handle.clone(),
        calls: calls.clone(),
    });
    ctx.replace_component(old, new).expect("replace");
    assert_eq!(handle.state(), FiberState::Pending);
    assert_eq!(
        *calls.lock().unwrap(),
        ["inject", "inject:active", "provides", "provides:active"]
    );
}

#[test]
fn replace_aborts_when_the_inject_callback_disposes_the_fiber() {
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let handle = ctx
        .component_dyn(old.clone(), json!(null))
        .expect("install old");
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();

    struct DisposingProbe {
        handle: FiberHandle,
        calls: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Component for DisposingProbe {
        fn inject(&self) -> Inject {
            self.calls.lock().unwrap().push("inject");
            self.handle.dispose();
            Inject::none()
        }
        fn provides(&self) -> Vec<String> {
            self.calls.lock().unwrap().push("provides");
            Vec::new()
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let new: Arc<dyn Component> = Arc::new(DisposingProbe {
        handle: handle.clone(),
        calls: calls.clone(),
    });
    let err = ctx
        .replace_component(old, new)
        .expect_err("replacement must abort once its callback disposed the fiber");
    assert!(
        matches!(err, CordisError::InactiveContext { .. }),
        "unexpected error: {err}"
    );
    assert_eq!(handle.state(), FiberState::Disposed);
    assert_eq!(*calls.lock().unwrap(), ["inject", "provides"]);
}

#[test]
fn replace_aborts_when_a_callback_replaces_the_fiber() {
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let handle = ctx
        .component_dyn(old.clone(), json!(null))
        .expect("install old");
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let slot: Arc<Mutex<Option<Arc<dyn Component>>>> = Arc::default();
    let replacement: Arc<dyn Component> = Arc::new(provider(
        &["svc"],
        |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.set("svc", Arc::new(json!("nested")))?;
            Ok(())
        },
    ));

    struct ReplacingProbe {
        slot: Arc<Mutex<Option<Arc<dyn Component>>>>,
        ctx: Context,
        replacement: Arc<dyn Component>,
        calls: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Component for ReplacingProbe {
        fn inject(&self) -> Inject {
            self.calls.lock().unwrap().push("inject");
            let me = self.slot.lock().unwrap().clone().expect("self component");
            let ok = self
                .ctx
                .replace_component(me, self.replacement.clone())
                .is_ok();
            self.calls
                .lock()
                .unwrap()
                .push(if ok { "nested:ok" } else { "nested:err" });
            Inject::none()
        }
        fn provides(&self) -> Vec<String> {
            self.calls.lock().unwrap().push("provides");
            Vec::new()
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let probe: Arc<dyn Component> = Arc::new(ReplacingProbe {
        slot: slot.clone(),
        ctx: ctx.clone(),
        replacement,
        calls: calls.clone(),
    });
    *slot.lock().unwrap() = Some(probe.clone());
    let err = ctx
        .replace_component(old, probe)
        .expect_err("outer replacement must abort after a nested replacement");
    assert!(
        matches!(err, CordisError::ComponentError(_)),
        "unexpected error: {err}"
    );
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(read_svc(&ctx), Some(json!("nested")));
    assert_eq!(*calls.lock().unwrap(), ["inject", "nested:ok", "provides"]);
}

#[test]
fn failed_replacement_after_reentrant_update_keeps_the_original_runtime_identity() {
    let ctx = Context::new();
    let old: Arc<dyn Component> = Arc::new(|_: &Context, _: &Value| -> ComponentResult { Ok(()) });
    let handle = ctx
        .component_dyn(old.clone(), json!({ "n": 0 }))
        .expect("install old");
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let update_result: Arc<Mutex<Option<bool>>> = Arc::default();

    struct UpdatingProbe {
        handle: FiberHandle,
        calls: Arc<Mutex<Vec<&'static str>>>,
        update_result: Arc<Mutex<Option<bool>>>,
    }
    impl Component for UpdatingProbe {
        fn name(&self) -> Option<&str> {
            Some("updating-probe")
        }
        fn inject(&self) -> Inject {
            self.calls.lock().unwrap().push("inject");
            let ok = self.handle.update(json!({ "n": 1 })).is_ok();
            *self.update_result.lock().unwrap() = Some(ok);
            Inject::none()
        }
        fn provides(&self) -> Vec<String> {
            self.calls.lock().unwrap().push("provides");
            Vec::new()
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let probe: Arc<dyn Component> = Arc::new(UpdatingProbe {
        handle: handle.clone(),
        calls: calls.clone(),
        update_result: update_result.clone(),
    });
    let err = ctx
        .replace_component(old.clone(), probe)
        .expect_err("replacement must abort after the callback updated the config");
    assert!(
        matches!(err, CordisError::ComponentError(_)),
        "unexpected error: {err}"
    );
    assert_eq!(*calls.lock().unwrap(), ["inject", "provides"]);
    assert_eq!(*update_result.lock().unwrap(), Some(true));
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(handle.config(), Some(json!({ "n": 1 })));

    let summaries = ctx.installed_components();
    assert!(
        summaries
            .iter()
            .all(|summary| summary.name.as_deref() != Some("updating-probe")),
        "aborted replacement must not own the active runtime: {summaries:?}"
    );
    assert!(
        summaries.iter().any(|summary| summary
            .fibers
            .iter()
            .any(|fiber| Some(fiber.id) == handle.id())),
        "the active fiber must remain registered under the original component"
    );

    let replacement: Arc<dyn Component> = Arc::new(provider(
        &["svc"],
        |ctx: &Context, _: &Value| -> ComponentResult {
            ctx.set("svc", Arc::new(json!("after-update")))?;
            Ok(())
        },
    ));
    ctx.replace_component(old, replacement)
        .expect("replace must resolve the still-active original component identity");
    assert_eq!(handle.state(), FiberState::Active);
    assert_eq!(read_svc(&ctx), Some(json!("after-update")));
}

#[test]
fn installation_observer_replacement_owns_validation_and_activation() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Target(AtomicUsize, AtomicUsize);
    impl Component for Target {
        fn schema(&self) -> Option<Schema> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let root = Context::new();
    let old = svc_provider("before");
    let target = Arc::new(Target::default());
    let source = old.clone();
    let next = target.clone();
    let (send, recv) = std::sync::mpsc::channel();
    root.component_events()
        .once("fiber", move |ctx, _| {
            let result = ctx.replace_component(source.clone(), next.clone());
            let _ = send.send(result);
            None
        })
        .unwrap();
    let handle = root.component_dyn(old, Value::Null).unwrap();
    assert_eq!(recv.try_recv().unwrap().unwrap()[0].id(), handle.id());
    assert!(handle.is_active());
    assert_eq!(target.0.load(Ordering::SeqCst), 1, "duplicate validation");
    assert_eq!(target.1.load(Ordering::SeqCst), 1, "duplicate activation");
    assert!(!root.has("svc"));
    handle.dispose();
}

#[test]
fn child_metadata_cannot_attach_across_a_parent_replacement() {
    struct Child(Arc<dyn Component>, Arc<dyn Component>, Context);
    impl Component for Child {
        fn inject(&self) -> Inject {
            self.2
                .replace_component(self.0.clone(), self.1.clone())
                .unwrap();
            Inject::none()
        }
        fn provides(&self) -> Vec<String> {
            vec!["child".into()]
        }
        fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
            ctx.set("child", Arc::new(1))?;
            Ok(())
        }
    }
    for scoped in [false, true] {
        let root = Context::new();
        let (send, recv) = std::sync::mpsc::channel();
        let parent = Arc::new(move |ctx: &Context, _: &Value| {
            send.send(ctx.clone()).unwrap();
            Ok(())
        });
        let handle = root.component_dyn(parent.clone(), Value::Null).unwrap();
        let view = recv.try_recv().unwrap();
        let child = Child(parent, svc_provider("new"), root.clone());
        let result = if scoped {
            let mut installed = None;
            let setup = view.effect("install child", |inner| {
                installed = Some(inner.component(child, Value::Null));
                Ok(())
            });
            assert!(matches!(setup, Err(CordisError::InactiveContext { .. })));
            installed.unwrap()
        } else {
            view.component(child, Value::Null)
        };
        assert!(
            !root.has("child"),
            "the obsolete child ran on the new parent"
        );
        assert!(matches!(result, Err(CordisError::InactiveContext { .. })));
        assert_eq!(read_svc(&root), Some(json!("new")));
        assert_eq!(root.installed_components().len(), 1);
        // The same context can start a fresh installation in the new execution.
        let child = view
            .provide(&["child"], |ctx| {
                ctx.set("child", Arc::new(2))?;
                Ok(())
            })
            .unwrap();
        assert_eq!(*root.get::<i32>("child").unwrap(), 2);
        handle.dispose();
        assert!(child.is_disposed());
    }
}

#[test]
fn reentrant_install_can_retire_the_previous_last_group_member() {
    struct Reentrant(Arc<Mutex<Option<FiberHandle>>>);
    impl Component for Reentrant {
        fn inject(&self) -> Inject {
            if let Some(previous) = self.0.lock().unwrap().take() {
                previous.dispose();
            }
            Inject::required(&["db"])
        }

        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let ctx = Context::new();
    let slot = Arc::default();
    let component: Arc<dyn Component> = Arc::new(Reentrant(Arc::clone(&slot)));
    let first = ctx.component_dyn(component.clone(), Value::Null).unwrap();
    *slot.lock().unwrap() = Some(first.clone());
    let second = ctx.component_dyn(component.clone(), Value::Null).unwrap();
    assert!(first.is_disposed());
    let summaries = ctx.installed_components();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].fibers.len(), 1);
    assert_eq!(Some(summaries[0].fibers[0].id), second.id());
    ctx.provide(&["db"], |c| {
        c.set("db", Arc::new(1_u8))?;
        Ok(())
    })
    .unwrap();
    assert!(second.is_active());
    ctx.replace_component(component, svc_provider("new"))
        .unwrap();
    assert_eq!(read_svc(&ctx), Some(json!("new")));
}

#[test]
fn replacement_membership_is_published_only_after_metadata_is_accepted() {
    use std::sync::mpsc;
    use std::time::Duration;

    struct Probe {
        started: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    impl Component for Probe {
        fn name(&self) -> Option<&str> {
            Some("proposed")
        }
        fn inject(&self) -> Inject {
            self.started.send(()).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            Inject::none()
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    let ctx = Context::new();
    let old = svc_provider("before");
    let original = ctx.component_dyn(old.clone(), Value::Null).unwrap();
    let (started, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let new = Arc::new(Probe {
        started,
        resume: Mutex::new(resume),
    });
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| ctx.replace_component(old, new));
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        let observed = ctx.installed_components();
        release.send(()).unwrap();
        worker.join().unwrap().unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].name.as_deref(), Some("anonymous"));
        assert_eq!(Some(observed[0].fibers[0].id), original.id());
    });
    let current = ctx.installed_components();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].name.as_deref(), Some("proposed"));
    assert_eq!(Some(current[0].fibers[0].id), original.id());
}

#[test]
fn invalid_replacement_keeps_membership_and_inject_index() {
    struct Invalid;
    impl Component for Invalid {
        fn inject(&self) -> Inject {
            Inject::required(&["svc"])
        }
        fn provides(&self) -> Vec<String> {
            vec!["svc".into()]
        }
        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            unreachable!()
        }
    }

    let ctx = Context::new();
    let old = svc_provider("before");
    let active = ctx.component_dyn(old.clone(), Value::Null).unwrap();
    assert!(
        ctx.replace_component(old.clone(), Arc::new(Invalid))
            .is_err()
    );
    assert_eq!(read_svc(&ctx), Some(json!("before")));
    assert!(active.is_active());
    ctx.replace_component(old, svc_provider("after")).unwrap();
    assert_eq!(read_svc(&ctx), Some(json!("after")));
}

#[test]
fn typed_adapter_preserves_the_identity_used_by_replacement() {
    struct Typed;
    impl TypedComponent for Typed {
        type Config = ();
        fn identity(&self) -> ComponentIdentity {
            ComponentIdentity::Type(std::any::TypeId::of::<Self>())
        }
        fn apply(&self, _: &Context, _: &()) -> ComponentResult {
            Ok(())
        }
    }

    let ctx = Context::new();
    ctx.component_typed(Typed, Value::Null).unwrap();
    ctx.component_typed(Typed, Value::Null).unwrap();
    let summaries = ctx.installed_components();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].fibers.len(), 2);
    let old = Arc::new(TypedAdapter::new(Typed));
    let new = Arc::new(|_: &Context, _: &Value| Ok(()));
    assert_eq!(ctx.replace_component(old, new).unwrap().len(), 2);
}

#[test]
fn replacing_component_with_itself_does_not_duplicate_fiber() {
    let ctx = Context::new();
    let comp: Arc<dyn Component> = svc_provider("self");
    let handle = ctx
        .component_dyn(comp.clone(), json!(null))
        .expect("install component");
    let handles = ctx
        .replace_component(comp.clone(), comp)
        .expect("replace with self");
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].id(), handle.id());

    let summaries = ctx.installed_components();
    assert_eq!(summaries.len(), 1, "{summaries:?}");
    assert_eq!(summaries[0].fibers.len(), 1, "{summaries:?}");
}
