//! Error types for out-of-process component sessions.

use std::fmt;

/// Why spawning or communicating with an out-of-process component failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum IpcError {
    /// Failed to spawn the component subprocess.
    Spawn(std::io::Error),
    /// Transport setup or I/O failed.
    Transport(std::io::Error),
    /// The subprocess did not connect and finish its handshake in time.
    StartupTimeout {
        /// Captured stderr emitted before timeout.
        stderr: String,
    },
    /// The subprocess exited before finishing its handshake.
    ProcessExited {
        /// Exit code when available.
        status: Option<i32>,
        /// Captured stderr emitted before exit.
        stderr: String,
    },
    /// Guest reported an incompatible IPC protocol version.
    ProtocolMismatch {
        /// Version reported by the guest.
        found: u32,
        /// Version expected by the host.
        expected: u32,
    },
    /// Guest failed the per-session authentication token check.
    AuthFailed,
    /// Guest manifest was missing or malformed.
    Manifest(String),
    /// Guest violated the framing or message protocol.
    Protocol(String),
    /// A required external runtime binary (such as `node`) could not be found or validated.
    RuntimeNotFound {
        /// Program name or path requested.
        program: String,
        /// Human-readable reason.
        message: String,
    },
}

impl fmt::Display for IpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IpcError::Spawn(err) => write!(f, "failed to spawn component process: {err}"),
            IpcError::Transport(err) => write!(f, "IPC transport error: {err}"),
            IpcError::StartupTimeout { stderr } => {
                if stderr.trim().is_empty() {
                    write!(f, "component process timed out during startup")
                } else {
                    write!(
                        f,
                        "component process timed out during startup:\n{}",
                        stderr.trim()
                    )
                }
            }
            IpcError::ProcessExited { status, stderr } => {
                let code = match status {
                    Some(c) => format!("exit code {c}"),
                    None => "signal".to_owned(),
                };
                if stderr.trim().is_empty() {
                    write!(f, "component process exited before handshake ({code})")
                } else {
                    write!(
                        f,
                        "component process exited before handshake ({code}):\n{}",
                        stderr.trim()
                    )
                }
            }
            IpcError::ProtocolMismatch { found, expected } => write!(
                f,
                "IPC protocol version {found} does not match host version {expected}"
            ),
            IpcError::AuthFailed => write!(f, "component process failed handshake authentication"),
            IpcError::Manifest(why) => write!(f, "invalid component manifest: {why}"),
            IpcError::Protocol(why) => write!(f, "IPC protocol error: {why}"),
            IpcError::RuntimeNotFound { program, message } => {
                write!(f, "runtime `{program}` unavailable: {message}")
            }
        }
    }
}

impl std::error::Error for IpcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            IpcError::Spawn(err) | IpcError::Transport(err) => Some(err),
            _ => None,
        }
    }
}
