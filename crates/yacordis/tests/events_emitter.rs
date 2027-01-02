//! Host-independent event sources and host-scoped event routing.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use serde_json::{Value, json};
use yacordis::prelude::*;

type Log = Arc<Mutex<Vec<String>>>;
type ErrorLog = Arc<Mutex<Vec<(Option<u64>, String)>>>;

fn push(log: &Log, msg: &str) {
    log.lock().unwrap().push(msg.to_owned());
}

fn logged(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

#[test]
fn nested_registration_through_a_captured_outer_context_uses_the_inner_scope() {
    let root = Context::new();
    root.effect("outer", |outer| {
        let inner = outer.effect("inner", |_| {
            outer.on("probe", |_, _| Some(Value::Bool(true)))?;
            Ok(())
        })?;
        assert_eq!(outer.bail("probe", &Value::Null), Some(Value::Bool(true)));
        inner.dispose();
        assert_eq!(outer.bail("probe", &Value::Null), None);
        Ok(())
    })
    .unwrap()
    .dispose();
}

#[test]
fn separate_runtimes_never_share_the_root_scope() {
    let a = Context::new();
    let b = Context::new();
    a.effect("owned by a", |_| {
        b.on("probe", |_, _| Some(Value::Bool(true)))?;
        b.provide(&["db"], |c| {
            c.set("db", Arc::new(1_u8))?;
            Ok(())
        })?;
        Ok(())
    })
    .unwrap()
    .dispose();
    assert_eq!(b.bail("probe", &Value::Null), Some(Value::Bool(true)));
    assert!(b.has("db"));
}

#[test]
fn emitters_isolate_same_event_names() {
    let ctx = Context::new();
    let first = EventEmitter::new(&ctx);
    let second = EventEmitter::new(&ctx);
    let log: Log = Arc::default();

    let first_listener = first
        .on("tick", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "first");
                None
            }
        })
        .expect("first listener");

    second.emit("tick", &json!(null));
    assert!(logged(&log).is_empty(), "{:?}", logged(&log));

    first.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["first"]);

    second
        .on("tick", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "second");
                None
            }
        })
        .expect("second listener");
    first.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["first", "first"]);
    second.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["first", "first", "second"]);

    first_listener.dispose();
    first.emit("tick", &json!(null));
    second.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["first", "first", "second", "second"]);
}

#[test]
fn emitter_listener_ends_with_its_subscriber_fiber() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<EventEmitter>>> = Arc::default();
    let log: Log = Arc::default();
    let slot_for_body = slot.clone();
    let log_for_body = log.clone();

    let owner = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let emitter = EventEmitter::new(ctx);
                emitter.on("tick", {
                    let log = log_for_body.clone();
                    move |_, _: &Value| {
                        push(&log, "tick");
                        None
                    }
                })?;
                *slot_for_body.lock().unwrap() = Some(emitter);
                Ok(())
            },
            json!(null),
        )
        .expect("install owner");
    let emitter = slot.lock().unwrap().clone().expect("emitter");

    emitter.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["tick"]);

    assert!(owner.dispose());
    emitter.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["tick"], "disposed fiber's listener is gone");
    assert!(matches!(
        emitter.on("late", |_, _| None),
        Err(CordisError::InactiveContext { .. })
    ));
}

#[test]
fn sync_emit_reports_an_async_listener_constructor_panic_and_continues() {
    let root = Context::new();
    let errors: ErrorLog = Arc::default();
    let sink = errors.clone();
    root.on_component_error(move |_, fiber, error| {
        sink.lock().unwrap().push((fiber.id(), error.to_owned()));
    })
    .unwrap();
    let owner = root
        .inject(Inject::none(), |ctx| {
            ctx.on_async("explode", |_, _| -> std::future::Ready<Option<Value>> {
                panic!("before future construction")
            })?;
            Ok(())
        })
        .unwrap();
    let log: Log = Arc::default();
    let sink = log.clone();
    root.on("explode", move |_, _| {
        push(&sink, "after");
        None
    })
    .unwrap();

    root.emit("explode", &Value::Null);
    assert_eq!(logged(&log), ["after"]);
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].0, owner.id());
    assert!(errors[0].1.contains("before future construction"));
}

#[test]
fn listener_panic_is_reported_to_its_owner_fiber() {
    let ctx = Context::new();
    let errors: ErrorLog = Arc::default();
    let sink = errors.clone();
    ctx.on_component_error(move |_, fiber, error| {
        sink.lock().unwrap().push((fiber.id(), error.to_owned()));
    })
    .expect("register error listener");

    let slot: Arc<Mutex<Option<EventEmitter>>> = Arc::default();
    let slot_for_body = slot.clone();
    let owner = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let emitter = EventEmitter::new(ctx);
                emitter.on("explode", |_, _: &Value| -> Option<Value> {
                    panic!("owner listener boom")
                })?;
                *slot_for_body.lock().unwrap() = Some(emitter);
                Ok(())
            },
            json!(null),
        )
        .expect("install owner");
    let owner_id = owner.id().expect("owner id");
    let emitter = slot.lock().unwrap().clone().expect("emitter");

    emitter.emit("explode", &json!(null));
    let captured = errors.lock().unwrap().clone();
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert_eq!(captured[0].0, Some(owner_id), "panic attributed to owner");
    assert!(
        captured[0]
            .1
            .contains("listener panicked: owner listener boom"),
        "{captured:?}"
    );
}

#[test]
fn consumed_once_listeners_retire_their_batches_on_a_live_fiber() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let persistent = ctx.on("tick", |_, _| None).unwrap();
    let baseline = yacordis::test_support::effect_batches(&ctx);
    let calls = Arc::new(AtomicUsize::new(0));
    for _ in 0..64 {
        let calls = calls.clone();
        ctx.once("tick", move |_, _| {
            calls.fetch_add(1, Ordering::Relaxed);
            None
        })
        .unwrap();
        emitter.once("tick", |_, _| Some(json!(true))).unwrap();
        ctx.emit("tick", &Value::Null);
        assert_eq!(emitter.bail("tick", &Value::Null), Some(json!(true)));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 64);
    assert_eq!(yacordis::test_support::effect_batches(&ctx), baseline);
    assert!(persistent.is_alive());
}

#[test]
fn unloading_after_one_shot_dispatch_releases_the_unfired_listener() {
    let ctx = Context::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = ctx
        .component(
            move |scope: &Context, _: &Value| -> ComponentResult {
                scope.once("fired", |_, _| Some(Value::Bool(true)))?;
                let capture = Arc::new(());
                let weak = Arc::downgrade(&capture);
                let pending = scope.once("pending", move |_, _| {
                    let _ = &capture;
                    Some(Value::Bool(true))
                })?;
                tx.send((pending, weak)).unwrap();
                Ok(())
            },
            Value::Null,
        )
        .unwrap();
    let (pending, weak) = rx.try_recv().unwrap();
    assert_eq!(ctx.bail("fired", &Value::Null), Some(Value::Bool(true)));
    assert!(pending.is_alive());
    assert!(weak.upgrade().is_some());
    assert!(owner.dispose());
    assert!(!pending.is_alive());
    assert!(weak.upgrade().is_none());
    assert_eq!(ctx.bail("pending", &Value::Null), None);
}

#[test]
fn unfired_once_listener_releases_its_captures_with_the_runtime() {
    let token = Arc::new(());
    let weak = Arc::downgrade(&token);
    {
        let ctx = Context::new();
        let emitter = EventEmitter::new(&ctx);
        let captured = token.clone();
        emitter
            .once("never", move |_, _: &Value| {
                let _ = &captured;
                None
            })
            .expect("register once listener");
    }
    drop(token);
    assert!(
        weak.upgrade().is_none(),
        "an unfired once listener must release captures when the runtime drops"
    );
}

#[test]
fn removing_the_last_listener_drops_its_capture_outside_the_lock() {
    struct EmitOnDrop {
        emitter: Arc<Mutex<Option<EventEmitter>>>,
    }

    impl Drop for EmitOnDrop {
        fn drop(&mut self) {
            if let Some(emitter) = self.emitter.lock().unwrap().clone() {
                emitter.emit("drop-reentry", &json!(null));
            }
        }
    }

    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let slot = Arc::new(Mutex::new(Some(emitter.clone())));
    let guard = EmitOnDrop {
        emitter: slot.clone(),
    };
    let handle = emitter
        .on("evt", move |_, _: &Value| {
            let _ = &guard;
            None
        })
        .expect("register listener");
    handle.dispose();
}

#[test]
fn once_fires_once_across_reentrant_and_concurrent_dispatch() {
    let ctx = Context::new();
    let emitter = Arc::new(EventEmitter::new(&ctx));

    // A recursive dispatch from an earlier listener sees the one-shot
    // listener while it is still pending; claiming it must be atomic.
    let nested = Arc::new(AtomicBool::new(false));
    let reentrant_calls = Arc::new(AtomicUsize::new(0));
    emitter
        .on("nested", {
            let emitter = emitter.clone();
            let nested = nested.clone();
            move |_, _: &Value| {
                if !nested.swap(true, Ordering::SeqCst) {
                    emitter.emit("nested", &json!(null));
                }
                None
            }
        })
        .expect("regular listener");
    emitter
        .once("nested", {
            let calls = reentrant_calls.clone();
            move |_, _: &Value| {
                calls.fetch_add(1, Ordering::SeqCst);
                None
            }
        })
        .expect("once listener");
    emitter.emit("nested", &json!(null));
    emitter.emit("nested", &json!(null));
    assert_eq!(reentrant_calls.load(Ordering::SeqCst), 1);

    // Two dispatches take their snapshots before either reaches the
    // one-shot listeners. Every one-shot listener still runs exactly once.
    let barrier = Arc::new(Barrier::new(2));
    let gate = emitter
        .on("race", {
            let barrier = barrier.clone();
            move |_, _: &Value| {
                barrier.wait();
                None
            }
        })
        .expect("gate listener");
    let race_calls = Arc::new(AtomicUsize::new(0));
    let baseline = yacordis::test_support::effect_batches(&ctx);
    for _ in 0..64 {
        emitter
            .once("race", {
                let calls = race_calls.clone();
                move |_, _: &Value| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    None
                }
            })
            .expect("once listener");
    }
    thread::scope(|scope| {
        for _ in 0..2 {
            let emitter = emitter.clone();
            scope.spawn(move || emitter.emit("race", &json!(null)));
        }
    });
    assert_eq!(race_calls.load(Ordering::SeqCst), 64);
    assert_eq!(yacordis::test_support::effect_batches(&ctx), baseline);
    gate.dispose();
    emitter.emit("race", &json!(null));
    assert_eq!(race_calls.load(Ordering::SeqCst), 64);
}

#[test]
fn bound_view_follows_the_subscriber_fiber() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let log: Log = Arc::default();
    assert!(
        emitter.bind(&Context::new()).is_none(),
        "views cannot cross runtimes"
    );

    let emitter_for_body = emitter.clone();
    let log_for_body = log.clone();
    let subscriber = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let view = emitter_for_body.bind(ctx).expect("same runtime view");
                view.on("tick", {
                    let log = log_for_body.clone();
                    move |_, _: &Value| {
                        push(&log, "subscriber");
                        None
                    }
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install subscriber");

    emitter.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["subscriber"]);

    assert!(subscriber.dispose());
    emitter.emit("tick", &json!(null));
    assert_eq!(
        logged(&log),
        ["subscriber"],
        "disposed subscriber must not receive events"
    );
}

#[test]
fn service_held_emitter_registers_under_the_subscriber_owner() {
    let ctx = Context::new();
    let slot: Arc<Mutex<Option<EventEmitter>>> = Arc::default();
    let log: Log = Arc::default();
    let slot_for_provider = slot.clone();
    let provider = ctx
        .provide(&["emitter"], move |ctx| {
            let emitter = EventEmitter::new(ctx);
            *slot_for_provider.lock().unwrap() = Some(emitter.clone());
            ctx.set("emitter", Arc::new(emitter))?;
            Ok(())
        })
        .expect("install provider");
    let emitter = slot.lock().unwrap().clone().expect("held emitter");

    let log_for_subscriber = log.clone();
    let subscriber = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let held = ctx.get::<EventEmitter>("emitter").expect("service emitter");
                let view = held.bind(ctx).expect("same runtime view");
                view.on("tick", {
                    let log = log_for_subscriber.clone();
                    move |_, _: &Value| {
                        push(&log, "subscriber");
                        None
                    }
                })?;
                Ok(())
            },
            json!(null),
        )
        .expect("install subscriber");

    emitter.emit("tick", &json!(null));
    assert_eq!(logged(&log), ["subscriber"]);

    assert!(subscriber.dispose());
    emitter.emit("tick", &json!(null));
    assert_eq!(
        logged(&log),
        ["subscriber"],
        "the subscriber's fiber owns its listener, not the service provider"
    );
    assert!(provider.dispose());
}

#[test]
fn dispatch_skips_removed_and_defers_added_listeners() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let log: Log = Arc::default();
    let removed: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let added = Arc::new(AtomicBool::new(false));

    emitter
        .on("evt", {
            let emitter = emitter.clone();
            let log = log.clone();
            let removed = removed.clone();
            let added = added.clone();
            move |_, _: &Value| {
                push(&log, "a");
                if let Some(handle) = removed.lock().unwrap().take() {
                    handle.dispose();
                }
                if !added.swap(true, Ordering::SeqCst) {
                    emitter
                        .on("evt", {
                            let log = log.clone();
                            move |_, _: &Value| {
                                push(&log, "added");
                                None
                            }
                        })
                        .expect("add listener mid-dispatch");
                }
                None
            }
        })
        .expect("register a");
    let b = emitter
        .on("evt", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "b");
                None
            }
        })
        .expect("register b");
    *removed.lock().unwrap() = Some(b);
    emitter
        .on("evt", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "c");
                None
            }
        })
        .expect("register c");

    emitter.emit("evt", &json!(null));
    assert_eq!(logged(&log), ["a", "c"]);
    log.lock().unwrap().clear();
    emitter.emit("evt", &json!(null));
    assert_eq!(logged(&log), ["a", "c", "added"]);
}

#[test]
fn bail_returns_first_some_and_skips_removed_listeners() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let log: Log = Arc::default();
    let removed: Arc<Mutex<Option<EffectHandle>>> = Arc::default();

    emitter
        .on_prepend("pick", {
            let log = log.clone();
            let removed = removed.clone();
            move |_, _: &Value| {
                push(&log, "a");
                if let Some(handle) = removed.lock().unwrap().take() {
                    handle.dispose();
                }
                None
            }
        })
        .expect("register a");
    let b = emitter
        .on("pick", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "b");
                Some(json!("b"))
            }
        })
        .expect("register b");
    *removed.lock().unwrap() = Some(b);
    emitter
        .on("pick", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "c");
                Some(json!("c"))
            }
        })
        .expect("register c");
    emitter
        .on("pick", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "d");
                Some(json!("d"))
            }
        })
        .expect("register d");

    assert_eq!(emitter.bail("pick", &json!(null)), Some(json!("c")));
    assert_eq!(logged(&log), ["a", "c"]);
}

#[test]
fn waterfall_skips_removed_and_defers_added_middleware() {
    let ctx = Context::new();
    let emitter = EventEmitter::new(&ctx);
    let log: Log = Arc::default();
    let removed: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let added = Arc::new(AtomicBool::new(false));

    emitter
        .middleware("pipe", {
            let emitter = emitter.clone();
            let log = log.clone();
            let removed = removed.clone();
            let added = added.clone();
            move |_, value, next| {
                push(&log, "a");
                if let Some(handle) = removed.lock().unwrap().take() {
                    handle.dispose();
                }
                if !added.swap(true, Ordering::SeqCst) {
                    emitter
                        .middleware("pipe", {
                            let log = log.clone();
                            move |_, value, next| {
                                push(&log, "d");
                                next.call(value)
                            }
                        })
                        .expect("add middleware mid-dispatch");
                }
                next.call(value)
            }
        })
        .expect("middleware a");
    let b = emitter
        .middleware("pipe", {
            let log = log.clone();
            move |_, value, next| {
                push(&log, "b");
                next.call(value)
            }
        })
        .expect("middleware b");
    *removed.lock().unwrap() = Some(b);
    emitter
        .middleware("pipe", {
            let log = log.clone();
            move |_, value, next| {
                push(&log, "c");
                next.call(value)
            }
        })
        .expect("middleware c");

    let out = emitter
        .waterfall("pipe", json!(1), |value| {
            push(&log, "fallback");
            value
        })
        .expect("waterfall");
    assert_eq!(out, json!(1));
    assert_eq!(logged(&log), ["a", "c", "fallback"]);
    log.lock().unwrap().clear();

    let out = emitter
        .waterfall("pipe", json!(2), |value| {
            push(&log, "fallback");
            value
        })
        .expect("second waterfall");
    assert_eq!(out, json!(2));
    assert_eq!(logged(&log), ["a", "c", "d", "fallback"]);
}

#[test]
fn host_scoped_events_do_not_collide_with_global_names() {
    let ctx = Context::new();
    let log: Log = Arc::default();

    ctx.on("fiber", {
        let log = log.clone();
        move |_, _: &Value| {
            push(&log, "global-fiber");
            None
        }
    })
    .expect("global fiber listener");
    ctx.on("internal/fiber", {
        let log = log.clone();
        move |_, _: &Value| {
            push(&log, "legacy-fiber");
            None
        }
    })
    .expect("legacy fiber listener");
    ctx.component_events()
        .on("fiber", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "host-fiber");
                None
            }
        })
        .expect("host fiber listener");

    let owner = ctx
        .component(
            |_: &Context, _: &Value| -> ComponentResult { Ok(()) },
            json!(null),
        )
        .expect("install owner");
    let fiber_events = logged(&log);
    assert!(
        fiber_events.contains(&"host-fiber".to_owned()),
        "{fiber_events:?}"
    );
    assert!(
        fiber_events.contains(&"legacy-fiber".to_owned()),
        "{fiber_events:?}"
    );
    assert!(
        !fiber_events.contains(&"global-fiber".to_owned()),
        "global event name must not receive host events: {fiber_events:?}"
    );
    assert!(owner.dispose());

    log.lock().unwrap().clear();
    ctx.on("service", {
        let log = log.clone();
        move |_, _: &Value| {
            push(&log, "global-service");
            None
        }
    })
    .expect("global service listener");
    ctx.on("internal/service", {
        let log = log.clone();
        move |_, _: &Value| {
            push(&log, "legacy-service");
            None
        }
    })
    .expect("legacy service listener");
    ctx.service_events()
        .on("service", {
            let log = log.clone();
            move |_, _: &Value| {
                push(&log, "host-service");
                None
            }
        })
        .expect("host service listener");

    let provider = ctx
        .provide(&["svc"], |ctx| {
            ctx.set("svc", Arc::new(json!(1)))?;
            Ok(())
        })
        .expect("install provider");
    let service_events = logged(&log);
    assert!(
        service_events.contains(&"host-service".to_owned()),
        "{service_events:?}"
    );
    assert!(
        service_events.contains(&"legacy-service".to_owned()),
        "{service_events:?}"
    );
    assert!(
        !service_events.contains(&"global-service".to_owned()),
        "global event name must not receive host events: {service_events:?}"
    );
    assert!(provider.dispose());
}

#[test]
fn fiber_events_do_not_cross_other_fibers() {
    let ctx = Context::new();
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let install = |tag: &'static str| {
        let calls = calls.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                let calls = calls.clone();
                ctx.fiber_events()
                    .middleware("update", move |_, config, next| {
                        calls.lock().unwrap().push(tag);
                        next.call(config)
                    })?;
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install fiber")
    };

    let first = install("first");
    let second = install("second");
    first.update(json!({ "n": 1 })).expect("update first");
    assert_eq!(calls.lock().unwrap().as_slice(), ["first"]);
    second.update(json!({ "n": 1 })).expect("update second");
    assert_eq!(calls.lock().unwrap().as_slice(), ["first", "second"]);
    calls.lock().unwrap().clear();
    first.update(json!({ "n": 2 })).expect("update first again");
    assert_eq!(calls.lock().unwrap().as_slice(), ["first"]);
}

#[test]
fn fiber_update_short_circuit_keeps_the_running_instance() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let target = {
        let runs = runs.clone();
        let seen = seen.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                runs.fetch_add(1, Ordering::SeqCst);
                let seen = seen.clone();
                ctx.fiber_events()
                    .middleware("update", move |_, config, _next| {
                        seen.lock().unwrap().push(config);
                        Ok(json!(null))
                    })?;
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install target")
    };
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    target
        .update(json!({ "n": 1 }))
        .expect("short-circuit update");
    target
        .update(json!({ "n": 2 }))
        .expect("second short-circuit update");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "a handled update keeps the running instance"
    );
    assert_eq!(target.config(), Some(json!({ "n": 2 })));
    assert_eq!(target.state(), FiberState::Active);
    assert_eq!(
        *seen.lock().unwrap(),
        [json!({ "n": 1 }), json!({ "n": 2 })]
    );
}

#[test]
fn fiber_update_listener_is_removed_when_the_fiber_restarts() {
    let ctx = Context::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let target = {
        let runs = runs.clone();
        let calls = calls.clone();
        ctx.component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                    let calls = calls.clone();
                    ctx.fiber_events()
                        .middleware("update", move |_, config, next| {
                            calls.fetch_add(1, Ordering::SeqCst);
                            next.call(config)
                        })?;
                }
                Ok(())
            },
            json!({ "n": 0 }),
        )
        .expect("install target")
    };

    target.update(json!({ "n": 1 })).expect("first update");
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    target.update(json!({ "n": 2 })).expect("second update");
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the old execution's update listener was removed on restart"
    );
    assert_eq!(target.config(), Some(json!({ "n": 2 })));
}

struct OncePing;

impl NativeEvent for OncePing {
    const NAME: &'static str = "once/concurrent-native";
    type Args = ();
    type Ret = ();
}

#[test]
fn once_listener_fires_exactly_once_under_concurrent_emit() {
    let ctx = Context::new();
    let json_hits = Arc::new(AtomicUsize::new(0));
    let native_hits = Arc::new(AtomicUsize::new(0));
    let jh = json_hits.clone();
    let nh = native_hits.clone();
    ctx.once("once/concurrent-json", move |_, _| {
        jh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .expect("once json");
    ctx.once_native::<OncePing>(move |_, ()| {
        nh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .expect("once native");

    let barrier = Arc::new(std::sync::Barrier::new(8));
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let ctx = ctx.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                ctx.emit("once/concurrent-json", &json!(null));
                ctx.emit_native::<OncePing>(&());
            });
        }
    });
    assert_eq!(json_hits.load(Ordering::SeqCst), 1);
    assert_eq!(native_hits.load(Ordering::SeqCst), 1);
}

#[test]
fn once_listener_panic_and_reentrant_removal_stay_consistent() {
    let ctx = Context::new();
    // Part 1: panicking `once` listener is consumed on first emit while sibling keeps firing.
    let panic_hits = Arc::new(AtomicUsize::new(0));
    let sibling_hits = Arc::new(AtomicUsize::new(0));
    let ph = panic_hits.clone();
    let sh = sibling_hits.clone();
    let panicking = ctx
        .once("once/panic", move |_, _| {
            ph.fetch_add(1, Ordering::SeqCst);
            panic!("once boom");
        })
        .expect("once panic");
    ctx.on("once/panic", move |_, _| {
        sh.fetch_add(1, Ordering::SeqCst);
        None
    })
    .expect("sibling");
    ctx.emit("once/panic", &json!(null));
    ctx.emit("once/panic", &json!(null));
    assert!(!panicking.is_alive());
    assert_eq!(panic_hits.load(Ordering::SeqCst), 1);
    assert_eq!(sibling_hits.load(Ordering::SeqCst), 2);

    // Part 2: `once` listener disposing itself and a downstream sibling mid-dispatch.
    let self_handle: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let down_handle: Arc<Mutex<Option<EffectHandle>>> = Arc::default();
    let ran_self = Arc::new(AtomicUsize::new(0));
    let ran_down = Arc::new(AtomicUsize::new(0));

    let sh_cap = self_handle.clone();
    let dh_cap = down_handle.clone();
    let rs = ran_self.clone();
    let h_self = ctx
        .once("once/reentrant", move |ctx, _| {
            rs.fetch_add(1, Ordering::SeqCst);
            if let Some(h) = sh_cap.lock().unwrap().take() {
                h.dispose();
            }
            if let Some(h) = dh_cap.lock().unwrap().take() {
                h.dispose();
            }
            ctx.emit("once/reentrant", &Value::Null);
            None
        })
        .expect("once self");
    *self_handle.lock().unwrap() = Some(h_self);

    let rd = ran_down.clone();
    let h_down = ctx
        .on("once/reentrant", move |_, _| {
            rd.fetch_add(1, Ordering::SeqCst);
            None
        })
        .expect("downstream");
    *down_handle.lock().unwrap() = Some(h_down);

    ctx.emit("once/reentrant", &json!(null));
    ctx.emit("once/reentrant", &json!(null));
    assert_eq!(ran_self.load(Ordering::SeqCst), 1);
    assert_eq!(ran_down.load(Ordering::SeqCst), 0);
}
