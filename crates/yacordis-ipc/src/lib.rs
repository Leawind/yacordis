//! Language-agnostic out-of-process component host and wire protocol for
//! [`yacordis`].
//!
//! Spawns an external process speaking the length-prefixed JSON + binary IPC
//! protocol and adapts it into an `Arc<dyn yacordis::Component>` with the same
//! lifecycle, effect scoping, blob interop, and unload-verification contract
//! as `yacordis_loader::ComponentLibrary`.

#![deny(missing_docs)]

mod component;
mod error;
mod host;
mod lease;
mod protocol;
mod schema;
mod session;
mod transport;

use std::time::{Duration, Instant};

pub use error::IpcError;
pub use host::{IpcComponentHost, IpcModuleComponent, IpcOptions};
pub use protocol::{
    ENV_ENDPOINT, ENV_PROTOCOL, ENV_TOKEN, Frame, MAX_FRAME_BYTES, PROTOCOL_VERSION,
    constant_time_eq, generate_token, inject_of, parse_inject, parse_manifest, read_frame,
    write_frame,
};
pub use schema::parse_schema;
pub use session::{DisconnectCallback, DisconnectInfo, LogSink, log_level};
pub use transport::TransportKind;
pub use yacordis_loader::{ComponentManifest, UnloadError};

// A timeout beyond the monotonic clock's range has no reachable deadline.
// Keep zero as an immediate deadline, distinct from an unbounded wait.
fn deadline_after(timeout: Duration) -> Option<Instant> {
    Instant::now().checked_add(timeout)
}
