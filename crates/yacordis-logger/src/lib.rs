//! Leveled logging service for yacordis hosts and components.
//!
//! Install [`LoggerComponent`] to provide the `logger` service; anything
//! that can resolve it gains leveled logging with pluggable sinks, and
//! component fibers get a natural scope (their component name) attached
//! to every record. The service also logs component errors reported by
//! the core registry.
//!
//! ```no_run
//! use yacordis::prelude::*;
//! use yacordis_logger::{LoggerComponent, LoggerContextExt};
//! use serde_json::json;
//!
//! let ctx = Context::new();
//! ctx.component(LoggerComponent, json!(null)).unwrap();
//!
//! struct Worker;
//! impl Component for Worker {
//!     fn name(&self) -> Option<&str> { Some("worker") }
//!     fn apply(&self, ctx: &Context, _: &serde_json::Value) -> yacordis::ComponentResult {
//!         ctx.log_info("started");
//!         Ok(())
//!     }
//! }
//! # let _ = ctx.component(Worker, json!(null)).unwrap();
//! ```

#![deny(missing_docs)]

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::SystemTime;

use serde_json::Value;
use yacordis::{Component, ComponentError, ComponentResult, Context, Disposer, FiberHandle};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
/// Severity of a log record.
pub enum LogLevel {
    /// Verbose diagnostics.
    Debug,
    /// Normal operational messages.
    Info,
    /// Something looks wrong but execution continues.
    Warn,
    /// An operation failed.
    Error,
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            LogLevel::Debug => "DEBUG",
            LogLevel::Info => "INFO",
            LogLevel::Warn => "WARN",
            LogLevel::Error => "ERROR",
        };
        f.write_str(s)
    }
}

/// The name under which [`LoggerComponent`] provides [`LoggerService`].
pub const LOGGER_SERVICE: &str = "logger";

impl yacordis::ServiceSpec for LoggerService {
    const NAME: &'static str = LOGGER_SERVICE;
    type Value = LoggerService;
}

/// One log record handed to every sink.
#[derive(Debug, Clone)]
pub struct LogRecord {
    /// Severity.
    pub level: LogLevel,
    /// Emitting scope (usually the component's name).
    pub scope: String,
    /// The message.
    pub message: String,
    /// When the record was created.
    pub timestamp: SystemTime,
}

/// Where log records go. Sinks receive every record the service accepts
/// (level filtering already applied). A sink that panics is isolated and
/// later sinks still receive the record.
pub trait LogSink: Send + Sync + 'static {
    /// Write one record.
    fn write(&self, record: &LogRecord);
}

/// A sink writing human-readable lines to stderr.
#[derive(Debug, Default)]
pub struct StderrSink;

impl LogSink for StderrSink {
    fn write(&self, record: &LogRecord) {
        eprintln!("[{}] [{}] {}", record.level, record.scope, record.message);
    }
}

/// A sink collecting records into a shared in-memory buffer (handy in
/// tests and for console UIs).
#[derive(Debug, Default)]
pub struct MemorySink {
    records: RwLock<Vec<LogRecord>>,
}

impl LogSink for MemorySink {
    fn write(&self, record: &LogRecord) {
        self.records.write().unwrap().push(record.clone());
    }
}

impl MemorySink {
    /// A new empty sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot of the records collected so far.
    #[must_use]
    pub fn records(&self) -> Vec<LogRecord> {
        self.records.read().unwrap().clone()
    }
}

struct SinkEntry {
    id: u64,
    sink: Arc<dyn LogSink>,
}

#[derive(Default)]
struct LevelState {
    base: Option<LogLevel>,
    scoped: Vec<(u64, Option<LogLevel>)>,
}

/// The logging service: level threshold + ordered sinks.
#[derive(Default)]
pub struct LoggerService {
    levels: RwLock<LevelState>,
    sinks: RwLock<Vec<SinkEntry>>,
    sn: AtomicU64,
}

impl LoggerService {
    /// A new service with no sinks and the default level (`Info`).
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Set the minimum level; `None` restores the default (`Info`).
    ///
    /// The change is a plain mutation of the shared service and is not
    /// reverted by any fiber unload — hosts use this directly; components
    /// use [`LoggerContextExt::set_scoped_level`], which reverts the
    /// override when the calling fiber unloads.
    pub fn set_level(&self, level: Option<LogLevel>) {
        self.levels.write().unwrap().base = level;
    }

    /// The current minimum level; `None` means the default (`Info`).
    #[must_use]
    pub fn level(&self) -> Option<LogLevel> {
        let levels = self.levels.read().unwrap();
        levels
            .scoped
            .last()
            .map(|(_, level)| *level)
            .unwrap_or(levels.base)
    }

    fn push_scoped_level(&self, id: u64, level: Option<LogLevel>) {
        self.levels.write().unwrap().scoped.push((id, level));
    }

    fn remove_scoped_level(&self, id: u64) {
        self.levels
            .write()
            .unwrap()
            .scoped
            .retain(|(entry_id, _)| *entry_id != id);
    }

    /// Register a sink (on an `Arc`'d service); returns a handle that
    /// removes it when disposed.
    ///
    /// Registration is not tracked by any fiber scope: the sink stays
    /// registered until the handle is disposed or the service dies.
    /// Components use [`LoggerContextExt::add_scoped_sink`], which removes
    /// the sink automatically when the calling fiber unloads.
    pub fn add_sink(self: &Arc<Self>, sink: impl LogSink) -> SinkHandle {
        self.add_arc_sink(Arc::new(sink))
    }

    /// Register an already-shared sink.
    pub fn add_arc_sink(self: &Arc<Self>, sink: Arc<dyn LogSink>) -> SinkHandle {
        let id = self.sn.fetch_add(1, Ordering::Relaxed);
        self.sinks.write().unwrap().push(SinkEntry { id, sink });
        SinkHandle {
            service: Arc::downgrade(self),
            id,
        }
    }

    /// Emit a record if `level` passes the threshold.
    ///
    /// Sinks are snapshotted, then called without the registry lock:
    /// a sink that re-enters the service (`set_level`, `add_sink`) must
    /// not deadlock against the emission that is calling it.
    pub fn log(&self, level: LogLevel, scope: &str, message: &str) {
        let min = self.level().unwrap_or(LogLevel::Info);
        if level < min {
            return;
        }
        let record = LogRecord {
            level,
            scope: scope.to_owned(),
            message: message.to_owned(),
            timestamp: SystemTime::now(),
        };
        let sinks: Vec<Arc<dyn LogSink>> = self
            .sinks
            .read()
            .unwrap()
            .iter()
            .map(|entry| entry.sink.clone())
            .collect();
        for sink in sinks {
            // A broken sink must not block the remaining sinks or unwind
            // into framework code that was only emitting a log.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                sink.write(&record);
            }));
        }
    }
}

/// Handle that removes a sink when disposed (idempotent).
#[derive(Clone)]
pub struct SinkHandle {
    service: Weak<LoggerService>,
    id: u64,
}

impl SinkHandle {
    /// Remove the sink. No-op when the service is already gone.
    pub fn remove(&self) {
        if let Some(service) = self.service.upgrade() {
            let removed = {
                let mut sinks = service.sinks.write().unwrap();
                sinks
                    .iter()
                    .position(|entry| entry.id == self.id)
                    .map(|index| sinks.remove(index))
            };
            // Drop the sink outside the lock so its destructor may
            // re-enter the service without deadlocking.
            drop(removed);
        }
    }
}

/// Logging helpers for any context that resolves the `logger` service.
pub trait LoggerContextExt {
    /// The logging service, when [`LoggerComponent`] is installed and active.
    fn logger(&self) -> Option<Arc<LoggerService>>;

    /// Emit a record scoped to the current fiber.
    fn log(&self, level: LogLevel, message: &str);

    /// Emit at `Error` level.
    fn log_error(&self, message: &str) {
        self.log(LogLevel::Error, message);
    }

    /// Emit at `Warn` level.
    fn log_warn(&self, message: &str) {
        self.log(LogLevel::Warn, message);
    }

    /// Emit at `Info` level.
    fn log_info(&self, message: &str) {
        self.log(LogLevel::Info, message);
    }

    /// Emit at `Debug` level (filtered by the default threshold).
    fn log_debug(&self, message: &str) {
        self.log(LogLevel::Debug, message);
    }

    /// Set the level threshold scoped to the current fiber: the previous
    /// threshold is restored when the fiber unloads (an effect, so the
    /// change composes with nesting and reverts in reverse order).
    fn set_scoped_level(&self, level: Option<LogLevel>) -> Result<(), String>;

    /// Register a sink scoped to the current fiber: removed automatically
    /// when the fiber unloads. The returned handle removes it early.
    fn add_scoped_sink(&self, sink: impl LogSink) -> Result<SinkHandle, String>;

    /// Register an already-shared sink scoped to the current fiber:
    /// removed automatically when the fiber unloads.
    fn add_scoped_arc_sink(&self, sink: Arc<dyn LogSink>) -> Result<SinkHandle, String>;
}

impl LoggerContextExt for Context {
    fn logger(&self) -> Option<Arc<LoggerService>> {
        self.get::<LoggerService>(LOGGER_SERVICE)
    }

    fn log(&self, level: LogLevel, message: &str) {
        let Some(service) = self.logger() else {
            return;
        };
        let scope = self.fiber().name().unwrap_or_else(|| "root".to_owned());
        service.log(level, &scope, message);
    }

    fn set_scoped_level(&self, level: Option<LogLevel>) -> Result<(), String> {
        let service = self
            .logger()
            .ok_or_else(|| "logger service not available".to_owned())?;
        let id = service.sn.fetch_add(1, Ordering::Relaxed);
        service.push_scoped_level(id, level);
        let restore = service.clone();
        if let Err(error) = self.effect("logger/level", move |_| {
            let disposer: Disposer = Box::new(move || restore.remove_scoped_level(id));
            Ok(Some(disposer))
        }) {
            service.remove_scoped_level(id);
            return Err(error.to_string());
        }
        Ok(())
    }

    fn add_scoped_sink(&self, sink: impl LogSink) -> Result<SinkHandle, String> {
        self.add_scoped_arc_sink(Arc::new(sink))
    }

    fn add_scoped_arc_sink(&self, sink: Arc<dyn LogSink>) -> Result<SinkHandle, String> {
        let service = self
            .logger()
            .ok_or_else(|| "logger service not available".to_owned())?;
        let handle = service.add_arc_sink(sink);
        // The removal is an effect of the calling fiber: unload reverts
        // the registration even when the handle itself was dropped.
        let remove = handle.clone();
        if let Err(error) = self.effect("logger/sink", move |_| {
            let remove = remove.clone();
            let disposer: Disposer = Box::new(move || remove.remove());
            Ok(Some(disposer))
        }) {
            handle.remove();
            return Err(error.to_string());
        }
        Ok(handle)
    }
}

/// Provides the `logger` service with a default [`StderrSink`].
pub struct LoggerComponent;

impl Component for LoggerComponent {
    fn name(&self) -> Option<&str> {
        Some("logger")
    }

    fn provides(&self) -> Vec<String> {
        vec![LOGGER_SERVICE.to_owned()]
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        let service = LoggerService::new();
        service.add_sink(StderrSink);
        ctx.provide(LOGGER_SERVICE, service.clone())
            .map_err(ComponentError::new)?;
        let subscribed = service.clone();
        ctx.on_component_error(
            move |error_ctx: &Context, fiber: &FiberHandle, error: &str| {
                let Some(active) = error_ctx.get::<LoggerService>(LOGGER_SERVICE) else {
                    return;
                };
                if !Arc::ptr_eq(&active, &subscribed) {
                    return;
                }
                let scope = fiber.name().unwrap_or_else(|| "root".to_owned());
                active.log(LogLevel::Error, &scope, error);
            },
        )
        .map_err(|error| ComponentError::new(error.to_string()))?;
        Ok(())
    }
}
