//! Runtime installer for cordis components distributed as prebuilt cdylib
//! binaries.
//!
//! This is the Rust answer to cordis's loader: applications install
//! brand-new components — downloaded from the internet, dropped in as
//! files, or built from source on the spot — into a **running** context.
//!
//! Components are ordinary `cdylib` crates built against
//! [`yacordis-component-api`](yacordis_component_api); the boundary is a C ABI
//! (JSON bytes + handles + callback trampolines), so a component binary
//! works across the host's rustc versions and dependency graphs.
//!
//! ```no_run
//! use yacordis_loader::Loader;
//!
//! fn run() -> Result<(), Box<dyn std::error::Error>> {
//!     let ctx = yacordis::Context::new();
//!     ctx.provide(&["database"], |c| {
//!         c.set("database", std::sync::Arc::new(serde_json::json!({ "uri": "pg://host/test" })))?;
//!         Ok(())
//!     })?;
//!
//!     // From a file (or URL with the `download` feature):
//!     let component = Loader::load_file("./greeter.so")?;
//!
//!     println!("installing {}", component.manifest.name.clone().unwrap_or_default());
//!     let handle = component.install(&ctx, serde_json::json!({ "greeting": "hello" }))?;
//!
//!     // Fully dynamic lifecycle, same as native components:
//!     handle.update(serde_json::json!({ "greeting": "hola" }))?;
//!     handle.dispose();
//!     Ok(())
//! }
//! ```
//!
//! The developer path — write a component, build, install without
//! restarting — is [`Loader::build_and_load`], which shells out to
//! `cargo` and loads the fresh cdylib.
//!
//! # Guest event listeners
//!
//! The guest SDK passes the registering component's context to listeners.
//! [`yacordis_component_api::Context::caller`] exposes the dispatcher's
//! services through a read-only handle for that invocation, including across
//! async polls. New registrations stay on the listening component's fiber
//! and use the library lease of the executing callback.
//!
//! # Blobs
//!
//! Bulk data crosses the boundary by reference rather than as JSON: a
//! component writes into host-owned memory and puts the handle in a
//! message. The host side of that contract is [`blobs`]: you get the bytes
//! of a blob a component returned by [`blobs::take`], and hand it bytes
//! through a [`blobs::HostBlob`]. Bytes a component produced can go back to
//! components unchanged through [`blobs::HostBlob::from_shared`].
//!
//! # Unloading
//!
//! Components unload for real. [`ComponentLibrary::unload`] (and its
//! non-blocking async counterpart [`ComponentLibrary::unload_async`], paired
//! with [`ComponentLibrary::install_async`] and [`ComponentLibrary::audit`])
//! unmaps the binary once the host has proven a quiet state — every fiber
//! disposed, no component code or async future in flight, and no rogue OS
//! threads originating in the mapped image — and on Windows that releases the
//! file lock. When the proof fails, the unload is refused with the violation
//! named (an [`UnloadError`], including [`UnloadError::RogueThreads`]) and
//! the library stays mapped: a contract violation degrades at worst to a
//! memory leak, never to a crash.
//!
//! A host that rebuilds an artifact before unloading it loads a
//! materialized copy ([`Loader::load_materialized`]) instead of mapping the
//! artifact in place: the mapped file is then a content-addressed copy, so
//! the producer's path stays writable while the previous copy is still
//! mapped, and a rebuild cannot truncate the bytes under an existing
//! mapping on Unix. In-place loading remains right for prebuilt binaries
//! that never change under the process. When even the copy should not
//! outlive its mapping, the ephemeral variants
//! ([`Loader::load_materialized_ephemeral`],
//! [`Loader::load_bytes_ephemeral`]) map a private copy and remove it —
//! at load on POSIX, at unload on Windows — leaving nothing behind on a
//! failed load either.
//!
//! The proof is the component author's responsibility to make possible.
//! The contract's invariants, in code terms:
//!
//! - **I1 (single scheduling domain)** — only run code when the framework
//!   calls you (`apply`, effect setups, listeners, work callbacks,
//!   disposers). Never `std::thread::spawn` or run a scheduler of your
//!   own: a thread that outlives the framework's calls is in flight
//!   forever, unload either refuses or — if the thread never calls back
//!   into the framework, where the host could see it — cannot prove
//!   anything and unmapping becomes undefined behavior. Framework work
//!   (`ctx.run_blocking`, `ctx.spawn`) is drained by dispose, so it
//!   never blocks an unload.
//! - **I2 (resource ownership)** — acquire everything through the
//!   `Context` (services, effects, listeners, child components, blobs) and
//!   free what you allocate through the buffer protocol; nothing escapes
//!   the component body scope. On dispose the host audits its own half (all
//!   context handles reclaimed); your half is what makes the effect
//!   rollback actually clean.
//! - **I3 (no cross-install state)** — no mutable state that survives
//!   across installs: behavior is a pure function of (config, service
//!   view, received events). No interior-mutable `static`s carrying
//!   behavior. A reloaded component is a fresh instance, which is what
//!   makes unload → rebuild → reload in place produce correct semantics.
//!
//! Prebuilt distribution cannot re-run the build-time source checks
//! (`Loader::build` with `lint: true`, [`lint_source`], [`lint_clippy`], and
//! [`check_source`] enforce both bundled `ast-grep` rules and semantic
//! `clippy::disallowed_methods` checks), so unloading a binary you did not
//! build from linted sources relies on trust plus the runtime unload proof
//! (including [`UnloadError::RogueThreads`] and [`LibraryAudit`]). Blob
//! handles are process-level capabilities like every other handle, and their
//! ids are global and sequential: a component that guesses another's id can
//! read or release another fiber's blob, so that isolation rests on trust too.

#![deny(missing_docs)]

mod adapter;
pub mod blobs;
mod digest;
mod fiber_ledger;
mod frames;
mod handles;
mod lease;
mod loader;
mod registry;
mod verify;
mod vtable;

pub use digest::{sha256 as sha256_digest, sha256_hex};
#[doc(hidden)]
pub use fiber_ledger::FiberLedger;
pub use lease::UnloadError;
pub use loader::{
    BuildOptions, ComponentLibrary, ComponentManifest, LoadError, Loader, MaterializedArtifact,
    lint_source,
};
pub use registry::{
    Constraint, Entry, RegistryError, RegistryIndex, Repository, Sha256Verifier, Verifier, Version,
};
pub use verify::{LibraryAudit, check_source, lint_clippy};

/// Re-export of the ABI crate so hosts and components can agree on types.
pub use yacordis_component_api as abi;

/// Dispose-time audit hook (I2, resource ownership — host half): collect every context
/// handle and blob reference bound to `fiber_id`. Exposed for tests and host tooling.
#[doc(hidden)]
pub fn audit_fiber_handles(fiber_id: u64) -> usize {
    let collected = handles::HandleTable::global().audit_fiber(fiber_id);
    blobs::blobs().audit_fiber(fiber_id);
    collected
}

/// Number of blob references currently held. Exposed for tests and host
/// tooling.
#[doc(hidden)]
#[must_use]
pub fn live_blobs() -> usize {
    blobs::blobs().len()
}

/// Number of host handles currently held in the process-global handle table.
#[doc(hidden)]
#[must_use]
pub fn live_handles() -> usize {
    handles::HandleTable::global().len()
}
