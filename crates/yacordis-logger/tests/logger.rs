use std::sync::Arc;

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_logger::{
    LOGGER_SERVICE, LogLevel, LogRecord, LogSink, LoggerComponent, LoggerContextExt,
    LoggerIntercept, LoggerService, MemorySink, SinkHandle,
};

#[test]
fn records_flow_to_sinks_with_component_scopes() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");

    let memory = Arc::new(MemorySink::new());
    let service = ctx.logger().expect("logger service");
    service.add_arc_sink(memory.clone());
    service.set_level(Some(LogLevel::Debug));

    let emitter = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.log_info("hello from emitter");
                ctx.log_debug("verbose detail");
                Ok(())
            },
            json!(null),
        )
        .expect("install emitter");

    let records = memory.records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].level, LogLevel::Info);
    assert_eq!(records[0].scope, "anonymous");
    assert_eq!(records[0].message, "hello from emitter");
    assert_eq!(records[1].level, LogLevel::Debug);
    assert_eq!(records[1].message, "verbose detail");
    emitter.dispose();
}

#[test]
fn level_threshold_filters_records() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");

    let memory = Arc::new(MemorySink::new());
    let service = ctx.logger().expect("logger service");
    service.add_arc_sink(memory.clone());

    ctx.log_debug("hidden by default");
    assert_eq!(memory.records().len(), 0);

    ctx.log_warn("visible");
    assert_eq!(memory.records().len(), 1);

    ctx.log_error("boom");
    let records = memory.records();
    assert_eq!(records[1].level, LogLevel::Error);
    assert_eq!(records[1].scope, "root");
}

#[test]
fn sink_removal_and_service_withdrawal() {
    let ctx = Context::new();
    let logger_fiber = ctx
        .component(LoggerComponent, json!(null))
        .expect("install logger");

    let memory = Arc::new(MemorySink::new());
    let service = ctx.logger().expect("logger service");
    let sink_handle = service.add_arc_sink(memory.clone());

    ctx.log_info("kept");
    assert_eq!(memory.records().len(), 1);

    sink_handle.remove();
    ctx.log_info("dropped");
    assert_eq!(memory.records().len(), 1, "sink removed");

    logger_fiber.dispose();
    assert!(ctx.logger().is_none());
    ctx.log_info("no service, no crash");
}

#[test]
fn scoped_level_restores_on_fiber_unload() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");

    let mutator = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set_scoped_level(Some(LogLevel::Debug))
                    .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install mutator");

    let service = ctx.logger().expect("logger service");
    assert_eq!(service.level(), Some(LogLevel::Debug));

    mutator.dispose();
    assert_eq!(
        service.level(),
        None,
        "unloading the mutator restores the previous threshold"
    );
}

#[test]
fn scoped_sink_is_removed_with_its_fiber() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");

    let memory = Arc::new(MemorySink::new());
    let memory_for_body = memory.clone();
    let owner = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                // The handle is dropped immediately: the scope release is
                // carried by the effect, not by the handle.
                let _ = ctx.add_scoped_arc_sink(memory_for_body.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install sink owner");
    assert!(owner.is_active());

    ctx.log_info("while installed");
    assert_eq!(memory.records().len(), 1);

    owner.dispose();
    ctx.log_info("after unload");
    assert_eq!(
        memory.records().len(),
        1,
        "the sink left with its fiber even though the handle was dropped"
    );
}

#[test]
fn nested_scoped_levels_restore_in_reverse_order() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");
    let service = ctx.logger().expect("logger service");

    let outer = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set_scoped_level(Some(LogLevel::Warn))
                    .map_err(ComponentError::new)?;
                let inner = ctx.inject(Inject::none(), |ctx: &Context| {
                    ctx.set_scoped_level(Some(LogLevel::Debug))
                        .map_err(ComponentError::new)?;
                    Ok(())
                })?;
                assert!(inner.is_active());
                Ok(())
            },
            json!(null),
        )
        .expect("install outer");

    assert_eq!(service.level(), Some(LogLevel::Debug));
    outer.dispose();
    assert_eq!(
        service.level(),
        None,
        "inner restore runs first, then the outer one"
    );
}

#[test]
fn component_errors_are_logged_with_component_scope() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");
    let memory = Arc::new(MemorySink::new());
    ctx.logger()
        .expect("logger service")
        .add_arc_sink(memory.clone());

    let failed = ctx
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult { Err(ComponentError::new("boom")) },
            json!(null),
        )
        .expect("install failing component");
    assert_eq!(failed.state(), FiberState::Failed);

    let records = memory.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].level, LogLevel::Error);
    assert_eq!(records[0].scope, "anonymous");
    assert!(
        records[0].message.contains("component failed: boom"),
        "{records:?}"
    );
}

#[test]
fn component_errors_use_the_fibers_isolation_logger() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install root logger");
    let root_memory = Arc::new(MemorySink::new());
    ctx.logger()
        .expect("root logger service")
        .add_arc_sink(root_memory.clone());

    let isolated = ctx.isolate(LOGGER_SERVICE);
    isolated
        .component(LoggerComponent, json!(null))
        .expect("install isolated logger");
    let isolated_memory = Arc::new(MemorySink::new());
    isolated
        .logger()
        .expect("isolated logger service")
        .add_arc_sink(isolated_memory.clone());

    let failed = isolated
        .component(
            |_ctx: &Context, _: &Value| -> ComponentResult {
                Err(ComponentError::new("isolated boom"))
            },
            json!(null),
        )
        .expect("install failing component");
    assert_eq!(failed.state(), FiberState::Failed);

    assert!(
        root_memory.records().is_empty(),
        "root logger received an isolated error: {:?}",
        root_memory.records()
    );
    let records = isolated_memory.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert!(records[0].message.contains("isolated boom"), "{records:?}");
}

#[test]
fn panicking_sink_does_not_block_other_sinks() {
    struct BrokenSink;

    impl LogSink for BrokenSink {
        fn write(&self, _: &LogRecord) {
            panic!("broken sink");
        }
    }

    let service = LoggerService::new();
    let memory = Arc::new(MemorySink::new());
    service.add_arc_sink(Arc::new(BrokenSink));
    service.add_arc_sink(memory.clone());

    service.log(LogLevel::Info, "test", "still delivered");

    let records = memory.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].message, "still delivered");
}

#[test]
fn removed_sink_panics_in_both_write_and_drop() {
    use std::sync::{OnceLock, mpsc};

    // A regression aborts the process before the test harness can catch it.
    const CHILD: &str = "YACORDIS_LOGGER_DOUBLE_PANIC_TEST";
    if std::env::var_os(CHILD).is_none() {
        let name = "removed_sink_panics_in_both_write_and_drop";
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, "1")
            .env("RUST_BACKTRACE", "0")
            .output()
            .unwrap();
        assert!(
            child.status.success() && String::from_utf8_lossy(&child.stdout).contains(name),
            "isolated logger test exited with {}\n{}\n{}",
            child.status,
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        return;
    }

    #[derive(Clone, Copy)]
    enum Removal {
        InWrite,
        OnAnotherThread,
        AfterWrite,
    }

    struct BrokenSink {
        handle: OnceLock<SinkHandle>,
        removal: Removal,
        events: mpsc::Sender<&'static str>,
    }

    impl LogSink for BrokenSink {
        fn write(&self, _: &LogRecord) {
            let handle = self.handle.get().unwrap();
            match self.removal {
                Removal::InWrite => handle.remove(),
                Removal::OnAnotherThread => std::thread::scope(|scope| {
                    scope.spawn(|| handle.remove()).join().unwrap();
                }),
                Removal::AfterWrite => {}
            }
            self.events.send("write").unwrap();
            panic!("write failed");
        }
    }

    impl Drop for BrokenSink {
        fn drop(&mut self) {
            self.events.send("drop").unwrap();
            panic!("drop failed");
        }
    }

    for removal in [
        Removal::InWrite,
        Removal::OnAnotherThread,
        Removal::AfterWrite,
    ] {
        let service = LoggerService::new();
        let (events, observed) = mpsc::channel();
        let sink = Arc::new(BrokenSink {
            handle: OnceLock::new(),
            removal,
            events,
        });
        let handle = service.add_arc_sink(sink.clone());
        assert!(sink.handle.set(handle.clone()).is_ok());
        drop(sink);
        let tail = Arc::new(MemorySink::new());
        service.add_arc_sink(tail.clone());

        service.log(LogLevel::Info, "test", "first");
        if matches!(removal, Removal::AfterWrite) {
            handle.remove();
        }
        assert_eq!(observed.try_iter().collect::<Vec<_>>(), ["write", "drop"]);
        handle.remove();
        service.log(LogLevel::Info, "test", "second");
        let records = tail.records();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].message, "first");
        assert_eq!(records[1].message, "second");
    }
}

#[test]
fn a_sink_may_reenter_the_service_without_deadlocking() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct SelfInstalling {
        service: Mutex<Option<Arc<LoggerService>>>,
        calls: AtomicUsize,
    }

    impl LogSink for SelfInstalling {
        fn write(&self, _: &LogRecord) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // A sink that installs another sink re-enters the very lock the
            // emission used to hold.
            if let Some(service) = self.service.lock().unwrap().clone() {
                let _late = service.add_sink(MemorySink::new());
            }
        }
    }

    let service = LoggerService::new();
    let sink = Arc::new(SelfInstalling {
        service: Mutex::new(None),
        calls: AtomicUsize::new(0),
    });
    service.add_arc_sink(sink.clone());
    *sink.service.lock().unwrap() = Some(service.clone());

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let emitter = service.clone();
    std::thread::spawn(move || {
        emitter.log(LogLevel::Info, "test", "hello");
        let _ = done_tx.send(());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(5)),
        Ok(()),
        "emission deadlocked against a sink that re-entered it"
    );
    assert_eq!(sink.calls.load(Ordering::SeqCst), 1);
}

#[test]
fn dropping_removed_sink_may_reenter_service_without_deadlocking() {
    use std::time::Duration;

    struct ReenterOnDrop {
        service: Arc<LoggerService>,
    }

    impl LogSink for ReenterOnDrop {
        fn write(&self, _: &LogRecord) {}
    }

    impl Drop for ReenterOnDrop {
        fn drop(&mut self) {
            self.service.log(LogLevel::Info, "drop", "cleanup");
            let _ = self.service.add_sink(MemorySink::new());
        }
    }

    let service = LoggerService::new();
    let handle = service.add_sink(ReenterOnDrop {
        service: service.clone(),
    });
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        handle.remove();
        let _ = done_tx.send(());
    });
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(2)),
        Ok(()),
        "dropping a removed sink must not deadlock on the sinks lock"
    );
}

#[test]
fn out_of_order_scoped_level_unload_preserves_remaining_override() {
    let ctx = Context::new();
    ctx.component(LoggerComponent, json!(null))
        .expect("install logger");
    let service = ctx.logger().expect("logger service");

    let fiber_a = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set_scoped_level(Some(LogLevel::Debug))
                    .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install fiber A");
    let fiber_b = ctx
        .component(
            |ctx: &Context, _: &Value| -> ComponentResult {
                ctx.set_scoped_level(Some(LogLevel::Error))
                    .map_err(ComponentError::new)?;
                Ok(())
            },
            json!(null),
        )
        .expect("install fiber B");
    assert_eq!(service.level(), Some(LogLevel::Error));

    fiber_a.dispose();
    assert_eq!(
        service.level(),
        Some(LogLevel::Error),
        "disposing A must not clobber B's active override"
    );

    fiber_b.dispose();
    assert_eq!(
        service.level(),
        None,
        "disposing the last override restores the base level"
    );
}

#[test]
fn intercept_service_isolates_level_and_scope_per_subtree() {
    let ctx = Context::new();
    let logger = ctx
        .component(LoggerComponent, json!(null))
        .expect("install logger");
    let memory = Arc::new(MemorySink::new());
    ctx.logger()
        .expect("logger service")
        .add_arc_sink(memory.clone());

    let verbose = ctx
        .component(
            |c: &Context, _: &Value| -> ComponentResult {
                c.intercept_service::<LoggerService>(
                    LoggerIntercept::new()
                        .with_level(LogLevel::Debug)
                        .with_scope("verbose"),
                )?;
                c.log_debug("visible in verbose subtree");
                let child = c.component(
                    |cc: &Context, _: &Value| -> ComponentResult {
                        cc.log_debug("inherited from parent intercept");
                        Ok(())
                    },
                    json!(null),
                )?;
                assert!(child.is_active());
                Ok(())
            },
            json!(null),
        )
        .expect("install verbose");

    let quiet = ctx
        .component(
            |c: &Context, _: &Value| -> ComponentResult {
                c.intercept_service::<LoggerService>(
                    LoggerIntercept::new().with_level(LogLevel::Error),
                )?;
                c.log_warn("muted in quiet subtree");
                c.log_error("kept in quiet subtree");
                Ok(())
            },
            json!(null),
        )
        .expect("install quiet");

    // Root stays at default Info and is unaffected by either subtree.
    ctx.log_debug("hidden on root");
    ctx.log_info("visible on root");

    let records = memory.records();
    assert_eq!(records.len(), 4, "{records:?}");
    assert_eq!(records[0].scope, "verbose");
    assert_eq!(records[0].message, "visible in verbose subtree");
    assert_eq!(records[1].scope, "verbose");
    assert_eq!(records[1].message, "inherited from parent intercept");
    assert_eq!(records[2].level, LogLevel::Error);
    assert_eq!(records[2].message, "kept in quiet subtree");
    assert_eq!(records[3].scope, "root");
    assert_eq!(records[3].message, "visible on root");

    memory.clear();
    assert!(memory.is_empty());
    assert_eq!(memory.len(), 0);

    verbose.dispose();
    quiet.dispose();
    logger.dispose();
}

#[test]
fn early_scoped_sink_remove_retires_effect_batch_and_missing_service_errors() {
    let bare = Context::new();
    assert!(bare.set_scoped_level(Some(LogLevel::Debug)).is_err());
    assert!(bare.add_scoped_sink(MemorySink::new()).is_err());
    assert!(
        bare.add_scoped_arc_sink(Arc::new(MemorySink::new()))
            .is_err()
    );

    let ctx = Context::new();
    let logger = ctx
        .component(LoggerComponent, json!(null))
        .expect("install logger");
    let slot: Arc<std::sync::Mutex<Option<Context>>> = Arc::default();
    let slot_body = slot.clone();
    let owner = ctx
        .component(
            move |c: &Context, _: &Value| -> ComponentResult {
                *slot_body.lock().unwrap() = Some(c.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install owner");
    let owner_ctx = slot.lock().unwrap().clone().expect("owner ctx");

    for _ in 0..20 {
        let handle = owner_ctx
            .add_scoped_sink(MemorySink::new())
            .expect("add scoped sink");
        handle.remove();
    }
    assert!(
        yacordis::test_support::fiber_residue(&owner).0 <= 2,
        "early sink removal leaked batches: {:?}",
        yacordis::test_support::fiber_residue(&owner)
    );
    drop(owner_ctx);
    owner.dispose();
    assert!(owner.is_disposed());
    logger.dispose();
}

#[test]
fn reentrant_log_and_panicking_sink_drop_are_contained() {
    struct ReentrantSink(Arc<LoggerService>);
    impl LogSink for ReentrantSink {
        fn write(&self, record: &LogRecord) {
            self.0.log(LogLevel::Error, "reenter", &record.message);
        }
    }

    let service = LoggerService::new();
    let memory = Arc::new(MemorySink::new());
    service.add_sink(ReentrantSink(service.clone()));
    service.add_arc_sink(memory.clone());
    service.log(LogLevel::Info, "outer", "once");
    assert_eq!(memory.len(), 1);

    struct SelfRemovingPanicDrop {
        handle: std::sync::Mutex<Option<SinkHandle>>,
    }
    impl LogSink for SelfRemovingPanicDrop {
        fn write(&self, _: &LogRecord) {
            if let Some(h) = self.handle.lock().unwrap().take() {
                h.remove();
            }
        }
    }
    impl Drop for SelfRemovingPanicDrop {
        fn drop(&mut self) {
            panic!("concurrent drop boom");
        }
    }
    let service3 = LoggerService::new();
    let tail = Arc::new(MemorySink::new());
    let sink = Arc::new(SelfRemovingPanicDrop {
        handle: std::sync::Mutex::new(None),
    });
    let h3 = service3.add_arc_sink(sink.clone());
    *sink.handle.lock().unwrap() = Some(h3);
    service3.add_arc_sink(tail.clone());
    drop(sink);
    service3.log(LogLevel::Info, "s", "still reaches tail");
    assert_eq!(tail.len(), 1);
    assert_eq!(
        format!("{}", tail.records()[0]),
        "[INFO] [s] still reaches tail"
    );
    assert_eq!(LogLevel::Debug.to_string(), "DEBUG");
    assert_eq!(LogLevel::Info.to_string(), "INFO");
    assert_eq!(LogLevel::Warn.to_string(), "WARN");
    assert_eq!(LogLevel::Error.to_string(), "ERROR");
}
