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

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn ipc_error_display_and_source_cover_all_variants() {
        let io = std::io::Error::other("io");
        let spawn = IpcError::Spawn(io);
        assert!(spawn.to_string().contains("spawn"));
        assert!(spawn.source().is_some());

        let transport = IpcError::Transport(std::io::Error::other("tr"));
        assert!(transport.to_string().contains("transport"));
        assert!(transport.source().is_some());

        assert!(
            IpcError::StartupTimeout {
                stderr: String::new()
            }
            .to_string()
            .contains("timed out")
        );
        assert!(
            IpcError::StartupTimeout {
                stderr: "boom".into()
            }
            .to_string()
            .contains("boom")
        );
        assert!(
            IpcError::ProcessExited {
                status: Some(2),
                stderr: "bad".into()
            }
            .to_string()
            .contains("exit code 2")
        );
        assert!(
            IpcError::ProcessExited {
                status: None,
                stderr: String::new()
            }
            .to_string()
            .contains("signal")
        );
        assert!(
            IpcError::ProtocolMismatch {
                found: 1,
                expected: 2
            }
            .to_string()
            .contains("1")
        );
        assert!(IpcError::AuthFailed.to_string().contains("auth"));
        assert!(IpcError::Manifest("m".into()).to_string().contains('m'));
        assert!(IpcError::Protocol("p".into()).to_string().contains('p'));
        assert!(
            IpcError::RuntimeNotFound {
                program: "node".into(),
                message: "missing".into()
            }
            .to_string()
            .contains("node")
        );
        assert!(IpcError::AuthFailed.source().is_none());
    }
}
