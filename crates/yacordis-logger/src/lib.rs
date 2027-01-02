//! Leveled logging service for yacordis hosts and components.
//!
//! Install [`LoggerComponent`] to provide the `logger` service; anything
//! that can resolve it gains leveled logging with pluggable sinks, and
//! component fibers get a natural scope (their component name) attached
//! to every record. The service also logs component errors reported by
//! the core registry.
//!
//! Spatial overrides can be layered per fiber subtree using
//! `ctx.intercept_service::<LoggerService>(LoggerIntercept::new().with_level(...))`.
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

use std::any::TypeId;
use std::cell::Cell;
use std::fmt;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::SystemTime;

use serde_json::Value;
use yacordis::{
    Component, ComponentError, ComponentIdentity, ComponentResult, Context, Disposer, EffectHandle,
    FiberHandle, InterceptableService,
};

thread_local! {
    /// Prevents unbounded recursion if a sink calls `LoggerService::log`
    /// while handling a record on the same thread.
    static IN_SINK: Cell<bool> = const { Cell::new(false) };
}

struct InSinkGuard(bool);

impl InSinkGuard {
    fn enter() -> Option<Self> {
        if IN_SINK.get() {
            return None;
        }
        Some(Self(IN_SINK.replace(true)))
    }
}

impl Drop for InSinkGuard {
    fn drop(&mut self) {
        IN_SINK.set(self.0);
    }
}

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

/// Per-fiber intercept override for [`LoggerService`].
///
/// Register with `ctx.intercept_service::<LoggerService>(...)` to override
/// the threshold level or scope name strictly within the calling fiber subtree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoggerIntercept {
    /// Minimum severity threshold for logs emitted in this subtree.
    pub level: Option<LogLevel>,
    /// Override scope label attached to logs emitted in this subtree.
    pub scope: Option<String>,
}

impl LoggerIntercept {
    /// Create an empty intercept layer.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the minimum severity threshold for this subtree.
    #[must_use]
    pub fn with_level(mut self, level: LogLevel) -> Self {
        self.level = Some(level);
        self
    }

    /// Override the emitting scope label for this subtree.
    #[must_use]
    pub fn with_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }
}

impl yacordis::ServiceSpec for LoggerService {
    const NAME: &'static str = LOGGER_SERVICE;
    type Value = LoggerService;
}

impl InterceptableService for LoggerService {
    type Intercept = LoggerIntercept;

    fn merge_intercept(layers: &[&Self::Intercept]) -> Self::Intercept {
        let mut merged = LoggerIntercept::default();
        for layer in layers {
            if let Some(level) = layer.level {
                merged.level = Some(level);
            }
            if let Some(scope) = &layer.scope {
                merged.scope = Some(scope.clone());
            }
        }
        merged
    }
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

impl fmt::Display for LogRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] [{}] {}", self.level, self.scope, self.message)
    }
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
        let _ = writeln!(std::io::stderr().lock(), "{record}");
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

    /// Number of records currently stored.
    #[must_use]
    pub fn len(&self) -> usize {
        self.records.read().unwrap().len()
    }

    /// Whether no records are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.read().unwrap().is_empty()
    }

    /// Remove all stored records.
    pub fn clear(&self) {
        self.records.write().unwrap().clear();
    }
}

struct SinkEntry {
    id: u64,
    sink: Arc<dyn LogSink>,
}

// Either the registry or a snapshot can release the last reference.
fn drop_sink_guarded(sink: Arc<dyn LogSink>) {
    let _ = catch_unwind(AssertUnwindSafe(|| drop(sink)));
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

    fn has_sinks(&self) -> bool {
        !self.sinks.read().unwrap().is_empty()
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
            effect: Arc::new(Mutex::new(None)),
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
        self.emit_unchecked(level, scope, message);
    }

    fn emit_unchecked(&self, level: LogLevel, scope: &str, message: &str) {
        let Some(_reentry) = InSinkGuard::enter() else {
            return;
        };
        let sinks: Vec<Arc<dyn LogSink>> = self
            .sinks
            .read()
            .unwrap()
            .iter()
            .map(|entry| entry.sink.clone())
            .collect();
        if sinks.is_empty() {
            return;
        }
        let record = LogRecord {
            level,
            scope: scope.to_owned(),
            message: message.to_owned(),
            timestamp: SystemTime::now(),
        };
        for sink in sinks {
            // Keep the Arc alive until write has finished unwinding. A second
            // panic from Drop during that unwind would abort the process.
            let _ = catch_unwind(AssertUnwindSafe(|| sink.write(&record)));
            drop_sink_guarded(sink);
        }
    }
}

/// Handle that removes a sink when disposed (idempotent).
#[derive(Clone)]
pub struct SinkHandle {
    service: Weak<LoggerService>,
    id: u64,
    effect: Arc<Mutex<Option<EffectHandle>>>,
}

impl SinkHandle {
    fn remove_entry(&self) {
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
            if let Some(entry) = removed {
                drop_sink_guarded(entry.sink);
            }
        }
    }

    /// Remove the sink and retire any scoped fiber effect. No-op when the
    /// service is already gone.
    pub fn remove(&self) {
        self.remove_entry();
        let effect = self.effect.lock().unwrap().take();
        if let Some(effect) = effect {
            effect.dispose();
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
    ///
    /// For strict spatial subtree isolation, use
    /// `ctx.intercept_service::<LoggerService>(LoggerIntercept::new().with_level(...))`.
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
        let intercept = self.resolve_intercept::<LoggerService>();
        let min = intercept
            .as_ref()
            .and_then(|layer| layer.level)
            .or_else(|| service.level())
            .unwrap_or(LogLevel::Info);
        if level < min || !service.has_sinks() {
            return;
        }
        let scope = intercept
            .and_then(|layer| layer.scope)
            .or_else(|| self.fiber().name())
            .unwrap_or_else(|| "root".to_owned());
        service.emit_unchecked(level, &scope, message);
    }

    fn set_scoped_level(&self, level: Option<LogLevel>) -> Result<(), String> {
        let service = self
            .logger()
            .ok_or_else(|| "logger service not available".to_owned())?;
        self.effect("logger/level", move |_| {
            let id = service.sn.fetch_add(1, Ordering::Relaxed);
            service.push_scoped_level(id, level);
            let restore = service.clone();
            let disposer: Disposer = Box::new(move || restore.remove_scoped_level(id));
            Ok(Some(disposer))
        })
        .map_err(|error| error.to_string())?;
        Ok(())
    }

    fn add_scoped_sink(&self, sink: impl LogSink) -> Result<SinkHandle, String> {
        self.add_scoped_arc_sink(Arc::new(sink))
    }

    fn add_scoped_arc_sink(&self, sink: Arc<dyn LogSink>) -> Result<SinkHandle, String> {
        let service = self
            .logger()
            .ok_or_else(|| "logger service not available".to_owned())?;
        let slot: Arc<Mutex<Option<SinkHandle>>> = Arc::new(Mutex::new(None));
        let slot_for_setup = slot.clone();
        // Register the sink inside the effect setup so an inactive or
        // unloading fiber fails before mutating the sink list.
        let effect = self
            .effect("logger/sink", move |_| {
                let handle = service.add_arc_sink(sink);
                *slot_for_setup.lock().unwrap() = Some(handle.clone());
                let remove = handle.clone();
                let disposer: Disposer = Box::new(move || {
                    let _ = remove.effect.lock().unwrap().take();
                    remove.remove_entry();
                });
                Ok(Some(disposer))
            })
            .map_err(|error| error.to_string())?;
        let handle = slot
            .lock()
            .unwrap()
            .take()
            .expect("logger/sink setup ran before effect returned");
        *handle.effect.lock().unwrap() = Some(effect);
        Ok(handle)
    }
}

/// Provides the `logger` service with a default [`StderrSink`].
pub struct LoggerComponent;

impl Component for LoggerComponent {
    fn name(&self) -> Option<&str> {
        Some("logger")
    }

    fn identity(&self) -> ComponentIdentity {
        ComponentIdentity::Type(TypeId::of::<Self>())
    }

    fn provides(&self) -> Vec<String> {
        vec![LOGGER_SERVICE.to_owned()]
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        let service = LoggerService::new();
        service.add_sink(StderrSink);
        ctx.set(LOGGER_SERVICE, service.clone())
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
