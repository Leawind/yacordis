//! The unload gate: one [`LibraryLease`] per mapped component binary.
//!
//! Unloading a cdylib is only honest on a *proven* quiet state: no
//! component code in flight, no fiber that can still run component code.
//! The lease collects exactly that evidence while the library is mapped:
//!
//! - a **gate** that every entry into component code passes through
//!   (apply, listeners, effect setups, work units, disposers, callback
//!   drops), counting in-flight calls per kind and refusing entries once
//!   the library is closed;
//! - a **ledger of adapters** (the root one created at load time and one
//!   per child install from component code), so a fiber still holding a
//!   component instance is observable;
//! - a **ledger of fibers** installed through the official install paths,
//!   for naming what blocks an unload.
//!
//! Closing is serialized against entering on the same gate lock, so no
//! call can jump into unmapped code: either the close observed an empty
//! in-flight count and shut the gate first, or an entry got through and
//! the close refuses. A refused unload keeps the library mapped — the
//! keep-mapped strategy is the backstop that turns contract violations
//! into memory leaks instead of crashes.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use libloading::Library;
use yacordis::{Component, FiberHandle, FiberState};

use crate::adapter::FfiComponent;
use crate::verify::{ImageRange, LibraryAudit};

/// Why an unload was refused.
#[derive(Debug)]
pub enum UnloadError {
    /// Component code of this library is still executing: an in-flight
    /// framework call that has not been drained yet, or a call that
    /// escaped the framework scheduling domain (an I1 violation).
    /// Names the call kinds and their counts.
    InFlight {
        /// e.g. `["work × 1"]`.
        calls: Vec<String>,
    },
    /// A fiber installed from this library has not been disposed; unloading
    /// would revoke code a live fiber can still run. Names the fibers.
    FibersAlive {
        /// e.g. `["demo-greeter#3 (active)"]`.
        fibers: Vec<String>,
    },
    /// A component instance of this library is still held outside every
    /// tracked fiber — installed outside the official install paths, or a
    /// child component instance not yet torn down. Names the components.
    ComponentsAlive {
        /// e.g. `["demo-greeter"]`.
        components: Vec<String>,
    },
    /// One or more live OS threads still have their start address inside the
    /// library's mapped executable image (an I1 violation such as raw
    /// `std::thread::spawn` or a private Tokio runtime). Unmapping would cause
    /// immediate UB, so the library degrades to keep-mapped.
    RogueThreads {
        /// Number of detected rogue threads executing code from this library.
        count: usize,
    },
    /// The OS refused to unmap the library. The gate stays closed
    /// (fail-closed: every later entry into the library is refused) and
    /// the mapping degrades to keep-mapped.
    System(String),
}

impl std::fmt::Display for UnloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UnloadError::InFlight { calls } => {
                write!(f, "cannot unload: component code is still executing (")?;
                for (index, call) in calls.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{call}")?;
                }
                write!(f, "); dispose the owning fibers first")
            }
            UnloadError::FibersAlive { fibers } => {
                write!(
                    f,
                    "cannot unload: fibers are still installed from this library ("
                )?;
                for (index, fiber) in fibers.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{fiber}")?;
                }
                write!(f, "); dispose them first")
            }
            UnloadError::ComponentsAlive { components } => {
                write!(f, "cannot unload: component instances are still held (")?;
                for (index, component) in components.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{component}")?;
                }
                write!(f, "); dispose their fibers first")
            }
            UnloadError::RogueThreads { count } => {
                write!(
                    f,
                    "cannot unload: {count} rogue OS thread(s) still originate in this library's image (I1 violation); keeping mapped"
                )
            }
            UnloadError::System(error) => {
                write!(
                    f,
                    "cannot unload: the OS refused to unmap the library: {error}"
                )
            }
        }
    }
}

impl std::error::Error for UnloadError {}

struct GateState {
    closed: bool,
    /// In-flight component-code entries by call kind ("apply", "listener",
    /// "work", …). Empty ⇔ no component code is executing anywhere.
    in_flight: HashMap<&'static str, usize>,
}

pub(crate) struct LibraryLease {
    /// Entry gate into component code. `enter` and `close` serialize here,
    /// so closing can never race a call into unmapped code.
    gate: Mutex<GateState>,
    /// The mapped library; taken out at close and unmapped by the closer.
    library: Mutex<Option<Library>>,
    /// Adapters born from this library (root + one per child install),
    /// weakly — dying adapters stop counting on their own.
    adapters: Mutex<Vec<Weak<FfiComponent>>>,
    /// Fibers installed through the official install paths, for violation
    /// reporting. `FiberHandle::state()` self-reports `Disposed`.
    fibers: Mutex<Vec<(FiberHandle, String)>>,
    /// The artifact path, for diagnostics.
    path: PathBuf,
    /// Mapped executable image range for runtime rogue-thread detection.
    image_range: Option<ImageRange>,
    /// Live component-owned async futures (`SendFuture`).
    active_futures: AtomicUsize,
    /// Net host-allocated boundary buffers attributed to this library.
    allocated_buffers: AtomicUsize,
    /// Whether closing the lease also deletes the mapped file (an
    /// ephemeral materialized copy).
    remove_on_close: AtomicBool,
}

// SAFETY: the Library is only ever taken out and unmapped behind its
// mutex (close and Drop serialize on it), and libloading already
// guarantees `Send`.
unsafe impl Send for LibraryLease {}
unsafe impl Sync for LibraryLease {}

impl LibraryLease {
    pub(crate) fn new(
        library: Library,
        path: PathBuf,
        image_range: Option<ImageRange>,
    ) -> Arc<Self> {
        Arc::new(Self {
            gate: Mutex::new(GateState {
                closed: false,
                in_flight: HashMap::new(),
            }),
            library: Mutex::new(Some(library)),
            adapters: Mutex::new(Vec::new()),
            fibers: Mutex::new(Vec::new()),
            path,
            image_range,
            active_futures: AtomicUsize::new(0),
            allocated_buffers: AtomicUsize::new(0),
            remove_on_close: AtomicBool::new(false),
        })
    }

    pub(crate) fn inc_future(&self) {
        self.active_futures.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn dec_future(&self) {
        self.active_futures.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn note_buffer_alloc(&self) {
        self.allocated_buffers.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_buffer_free(&self) {
        let mut current = self.allocated_buffers.load(Ordering::Relaxed);
        while current > 0 {
            match self.allocated_buffers.compare_exchange_weak(
                current,
                current - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(next) => current = next,
            }
        }
    }

    pub(crate) fn audit(&self) -> LibraryAudit {
        let in_flight_calls: usize = self.gate.lock().unwrap().in_flight.values().sum();
        let live_fibers = {
            let mut fibers = self.fibers.lock().unwrap();
            fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
            fibers.len()
        };
        LibraryAudit {
            live_fibers,
            in_flight_calls,
            live_futures: self.active_futures.load(Ordering::Acquire),
            live_handles: crate::handles::HandleTable::global().len(),
            live_blobs: crate::blobs::blobs().len(),
            allocated_buffers: self.allocated_buffers.load(Ordering::Relaxed),
        }
    }

    /// Delete the mapped file when the lease closes.
    ///
    /// Set by ephemeral materialized loads on Windows, where a mapped
    /// image cannot be deleted; other platforms unlink the copy as soon as
    /// it is mapped and never need this.
    #[cfg(windows)]
    pub(crate) fn mark_remove_on_close(&self) {
        self.remove_on_close.store(true, Ordering::Relaxed);
    }

    /// Best effort: a copy still mapped elsewhere, or one the platform
    /// keeps locked, stays for `Loader::prune_materialized`.
    fn remove_copy(&self) {
        if self.remove_on_close.load(Ordering::Relaxed) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    /// The artifact path this lease was loaded from.
    pub(crate) fn path(&self) -> &PathBuf {
        &self.path
    }

    /// Whether the library is closed (successfully unloaded, or sealed
    /// after a failed unmap).
    pub(crate) fn is_closed(&self) -> bool {
        self.gate.lock().unwrap().closed
    }

    /// Enter component code of this library. `None` means the gate is
    /// closed: the call must not run.
    pub(crate) fn enter(&self, kind: &'static str) -> Option<EntryGuard<'_>> {
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            return None;
        }
        *gate.in_flight.entry(kind).or_insert(0) += 1;
        Some(EntryGuard { lease: self, kind })
    }

    /// Register a component adapter born from this library.
    pub(crate) fn register_adapter(&self, adapter: Weak<FfiComponent>) {
        let mut adapters = self.adapters.lock().unwrap();
        adapters.retain(|entry| entry.strong_count() > 0);
        adapters.push(adapter);
    }

    /// Register a fiber installed through an official install path
    /// ([`ComponentLibrary::install`](crate::ComponentLibrary::install) or
    /// a component-code child install). Disposed fibers are pruned here.
    pub(crate) fn register_fiber(&self, handle: FiberHandle, name: Option<String>) {
        let mut fibers = self.fibers.lock().unwrap();
        fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
        fibers.push((handle, name.unwrap_or_else(|| "unnamed".to_owned())));
    }

    /// Move the ledger entries for `handles` from `source` to this lease.
    ///
    /// Called after
    /// [`ComponentLibrary::replace_in`](crate::ComponentLibrary::replace_in)
    /// swapped the fibers to this library's component, so the unload proof
    /// follows the fibers that now run this library's code. Handles absent
    /// from the source ledger (installed outside the official paths) are
    /// recorded here too, named from the fiber.
    pub(crate) fn adopt_fibers_from(&self, source: &LibraryLease, handles: &[FiberHandle]) {
        let fallback_names: Vec<String> = handles
            .iter()
            .map(|handle| handle.name().unwrap_or_else(|| "unnamed".to_owned()))
            .collect();
        let adopted: Vec<(FiberHandle, String)> = {
            let mut source_fibers = source.fibers.lock().unwrap();
            source_fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
            handles
                .iter()
                .enumerate()
                .map(|(index, handle)| {
                    let id = handle.id();
                    match source_fibers.iter().position(|(entry, _)| entry.id() == id) {
                        Some(position) => source_fibers.remove(position),
                        None => (handle.clone(), fallback_names[index].clone()),
                    }
                })
                .collect()
        };
        let mut target_fibers = self.fibers.lock().unwrap();
        target_fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
        for entry in adopted {
            if !target_fibers
                .iter()
                .any(|(existing, _)| existing.id() == entry.0.id())
            {
                target_fibers.push(entry);
            }
        }
    }

    /// Fast pre-check: refuse while component code is in flight, without
    /// waiting for anything.
    pub(crate) fn check_in_flight(&self) -> Result<(), UnloadError> {
        let gate = self.gate.lock().unwrap();
        if gate.in_flight.is_empty() {
            Ok(())
        } else {
            Err(in_flight_error(&gate.in_flight))
        }
    }

    /// Close the lease: unmap the library. Every piece of quiet-state
    /// evidence is (re-)checked under the gate lock, so the decision is
    /// atomic against new entries into component code. After a successful
    /// close, every later entry is refused (and callback drops skip
    /// component-side cleanup) — the gate is the reason unmapping is safe.
    ///
    /// `root` is the library's own adapter; any other live adapter is a
    /// violation.
    pub(crate) fn close(&self, root: &Arc<FfiComponent>) -> Result<(), UnloadError> {
        let mut gate = self.gate.lock().unwrap();
        if gate.closed {
            // Another close already sealed the gate and owns the mapping.
            return Ok(());
        }
        if !gate.in_flight.is_empty() {
            return Err(in_flight_error(&gate.in_flight));
        }
        let live_futures = self.active_futures.load(Ordering::Acquire);
        if live_futures > 0 {
            return Err(UnloadError::InFlight {
                calls: vec![format!("async future × {live_futures}")],
            });
        }
        if let Some(range) = self.image_range {
            let rogue = crate::verify::count_rogue_threads(range);
            if rogue > 0 {
                return Err(UnloadError::RogueThreads { count: rogue });
            }
        }
        if let Some(fibers) = live_fibers(&self.fibers) {
            return Err(UnloadError::FibersAlive { fibers });
        }
        // Every fiber holding a component instance holds a clone of some
        // adapter. Child adapters are ledgered; the root is exempt from
        // the ledger (it belongs to the library handle), so its own strong
        // count is the evidence that no fiber holds a clone of it.
        let mut held: Vec<String> = Vec::new();
        if Arc::strong_count(root) > 1 {
            held.push(
                root.name()
                    .map(str::to_owned)
                    .unwrap_or_else(|| "unnamed".to_owned()),
            );
        }
        if let Some(components) = live_adapters(&self.adapters, root) {
            held.extend(components);
        }
        if !held.is_empty() {
            return Err(UnloadError::ComponentsAlive { components: held });
        }
        gate.closed = true;
        // Take the mapping and disarm the root apply state under the gate
        // lock. The mapping stays held locally while the disarmed state is
        // released, so its drop trampoline runs mapped and before unmap;
        // a concurrent close observes the closed gate and returns above.
        let library = self.library.lock().unwrap().take();
        let Some(library) = library else {
            // Unreachable while the gate-close invariant holds; fail closed
            // without running code that may already be unmapped.
            return Ok(());
        };
        let apply = root.disarm_apply();
        let apply_async = root.disarm_apply_async();
        drop(gate);
        crate::adapter::release_disarmed_state(apply);
        if let Some(async_cb) = apply_async {
            crate::adapter::release_disarmed_async_state(async_cb);
        }
        // On failure the gate stays closed (fail-closed): the mapping
        // degrades to keep-mapped and every later entry is refused.
        let result = library
            .close()
            .map_err(|error| UnloadError::System(error.to_string()));
        if result.is_ok() {
            self.remove_copy();
        }
        result
    }
}

impl Drop for LibraryLease {
    fn drop(&mut self) {
        // Last owner gone (the library handle and every adapter dropped):
        // no fiber can run component code again, so the mapping goes with
        // the lease. A live entry guard would pin an `Arc` of this lease,
        // so the in-flight check below is unreachable by construction —
        // if that ever changes, keep-mapped is the backstop, not a crash.
        let library = self.library.lock().unwrap().take();
        if self.gate.lock().unwrap().in_flight.is_empty() {
            drop(library);
            self.remove_copy();
        } else {
            std::mem::forget(library);
        }
    }
}

/// Holds one counted entry into component code. Dropping it leaves.
pub(crate) struct EntryGuard<'a> {
    lease: &'a LibraryLease,
    kind: &'static str,
}

impl Drop for EntryGuard<'_> {
    fn drop(&mut self) {
        let mut gate = self.lease.gate.lock().unwrap();
        if let Some(count) = gate.in_flight.get_mut(self.kind) {
            *count -= 1;
            if *count == 0 {
                gate.in_flight.remove(self.kind);
            }
        }
    }
}

fn in_flight_error(in_flight: &HashMap<&'static str, usize>) -> UnloadError {
    let mut calls: Vec<String> = in_flight
        .iter()
        .map(|(kind, count)| format!("{kind} × {count}"))
        .collect();
    calls.sort();
    UnloadError::InFlight { calls }
}

fn live_fibers(fibers: &Mutex<Vec<(FiberHandle, String)>>) -> Option<Vec<String>> {
    let mut fibers = fibers.lock().unwrap();
    fibers.retain(|(handle, _)| handle.state() != FiberState::Disposed);
    if fibers.is_empty() {
        return None;
    }
    Some(
        fibers
            .iter()
            .map(|(handle, name)| {
                format!(
                    "{name}#{} ({})",
                    handle.id().unwrap_or(0),
                    handle.state().as_str()
                )
            })
            .collect(),
    )
}

fn live_adapters(
    adapters: &Mutex<Vec<Weak<FfiComponent>>>,
    root: &Arc<FfiComponent>,
) -> Option<Vec<String>> {
    let mut adapters = adapters.lock().unwrap();
    adapters.retain(|entry| entry.strong_count() > 0);
    let mut alive: Vec<String> = Vec::new();
    for entry in adapters.iter() {
        let Some(adapter) = entry.upgrade() else {
            continue;
        };
        if Arc::ptr_eq(root, &adapter) {
            continue;
        }
        alive.push(
            adapter
                .name()
                .map(str::to_owned)
                .unwrap_or_else(|| "unnamed".to_owned()),
        );
    }
    if alive.is_empty() { None } else { Some(alive) }
}
