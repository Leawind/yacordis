use std::sync::Arc;

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_logger::{
    LOGGER_SERVICE, LogLevel, LogRecord, LogSink, LoggerComponent, LoggerContextExt, LoggerService,
    MemorySink,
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
