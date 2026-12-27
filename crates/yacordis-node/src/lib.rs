//! Node.js and TypeScript component loader for [`yacordis`].
//!
//! Spawns a local `node` subprocess running the embedded `@yacordis/sdk`
//! runner over [`yacordis_ipc`], adapting JavaScript and TypeScript modules
//! into `Arc<dyn yacordis::Component>` with the same lifecycle, `$blob`
//! interop, hot-replacement, and verified-unload contract as native and
//! `cdylib` components.

#![deny(missing_docs)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

pub use yacordis_ipc::{IpcComponentHost, IpcError, IpcOptions, LogSink, TransportKind, log_level};
pub use yacordis_loader::{ComponentManifest, UnloadError};

const PROTOCOL_MJS: &str = include_str!("../runtime/protocol.mjs");
const SDK_MJS: &str = include_str!("../runtime/sdk.mjs");
const RUNNER_MJS: &str = include_str!("../runtime/runner.mjs");

/// Metadata returned by [`NodeLoader::detect_node`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// Path or program name used to invoke Node.js.
    pub binary: PathBuf,
    /// Version string printed by `node --version` (for example `"v24.21.0"`).
    pub version: String,
}

/// Options for spawning a Node.js component subprocess.
#[derive(Clone, Default)]
pub struct NodeOptions {
    /// Explicit path to the `node` executable; defaults to `"node"` on `PATH`.
    pub node_binary: Option<PathBuf>,
    /// Working directory override for the component subprocess.
    pub cwd: Option<PathBuf>,
    /// Additional environment variables passed to the subprocess.
    pub env: Vec<(String, String)>,
    /// Extra CLI flags passed to `node` before the runner script path.
    pub node_args: Vec<String>,
    /// Underlying IPC transport, timeout, frame limit, and logging options.
    pub ipc: IpcOptions,
}

impl NodeOptions {
    /// Override the `node` executable path.
    #[must_use]
    pub fn with_node_binary(mut self, binary: impl Into<PathBuf>) -> Self {
        self.node_binary = Some(binary.into());
        self
    }

    /// Override the subprocess working directory.
    #[must_use]
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Append an environment variable for the subprocess.
    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    /// Append a CLI flag passed to `node` before the runner script.
    #[must_use]
    pub fn with_node_arg(mut self, arg: impl Into<String>) -> Self {
        self.node_args.push(arg.into());
        self
    }

    /// Override the underlying [`IpcOptions`].
    #[must_use]
    pub fn with_ipc(mut self, ipc: IpcOptions) -> Self {
        self.ipc = ipc;
        self
    }
}

/// Loader entry points for out-of-process Node.js components.
pub struct NodeLoader;

impl NodeLoader {
    /// Probe the `node` executable and report its resolved version.
    pub fn detect_node(binary: Option<&Path>) -> Result<NodeInfo, IpcError> {
        let program = match binary {
            Some(path) => path.to_path_buf(),
            None => PathBuf::from("node"),
        };
        let output = Command::new(&program)
            .arg("--version")
            .output()
            .map_err(|err| IpcError::RuntimeNotFound {
                program: program.display().to_string(),
                message: err.to_string(),
            })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            return Err(IpcError::RuntimeNotFound {
                program: program.display().to_string(),
                message: if stderr.is_empty() {
                    format!("exited with {}", output.status)
                } else {
                    stderr
                },
            });
        }
        let version = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if version.is_empty() {
            return Err(IpcError::RuntimeNotFound {
                program: program.display().to_string(),
                message: "returned an empty version string".to_owned(),
            });
        }
        Ok(NodeInfo {
            binary: program,
            version,
        })
    }

    /// Spawn a Node.js component from `entry` using default [`NodeOptions`].
    pub fn load_file(entry: impl AsRef<Path>) -> Result<IpcComponentHost, IpcError> {
        Self::load_with_options(entry, &NodeOptions::default())
    }

    /// Spawn a Node.js component from `entry` with custom [`NodeOptions`].
    pub fn load_with_options(
        entry: impl AsRef<Path>,
        options: &NodeOptions,
    ) -> Result<IpcComponentHost, IpcError> {
        let entry_path = entry.as_ref();
        let entry_abs = if entry_path.is_absolute() {
            entry_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(IpcError::Transport)?
                .join(entry_path)
        };
        let runner_path = materialize_runtime()?;
        let node = match &options.node_binary {
            Some(path) => path.as_path(),
            None => Path::new("node"),
        };
        let mut command = Command::new(node);
        for arg in &options.node_args {
            command.arg(arg);
        }
        command.arg(&runner_path).arg(&entry_abs);

        let mut ipc = options.ipc.clone();
        if let Some(cwd) = &options.cwd {
            ipc.cwd = Some(cwd.clone());
        }
        if !options.env.is_empty() {
            ipc.env.extend(options.env.iter().cloned());
        }
        IpcComponentHost::spawn(&mut command, &ipc)
    }
}

/// Materialize the embedded `@yacordis/sdk` runtime scripts into a
/// content-addressed temporary directory, atomically writing each file so
/// concurrent hosts never observe partial contents.
fn materialize_runtime() -> Result<PathBuf, IpcError> {
    static MATERIALIZED: OnceLock<PathBuf> = OnceLock::new();
    if let Some(runner) = MATERIALIZED.get() {
        if runner.is_file() {
            return Ok(runner.clone());
        }
    }

    let mut combined = Vec::with_capacity(PROTOCOL_MJS.len() + SDK_MJS.len() + RUNNER_MJS.len());
    combined.extend_from_slice(PROTOCOL_MJS.as_bytes());
    combined.extend_from_slice(b"\0");
    combined.extend_from_slice(SDK_MJS.as_bytes());
    combined.extend_from_slice(b"\0");
    combined.extend_from_slice(RUNNER_MJS.as_bytes());
    let digest = yacordis_loader::sha256_hex(&combined);
    let prefix = &digest[..16];

    let dir = std::env::temp_dir().join(format!("yacordis-node-runtime-{prefix}"));
    std::fs::create_dir_all(&dir).map_err(IpcError::Transport)?;

    for (name, contents) in [
        ("protocol.mjs", PROTOCOL_MJS),
        ("sdk.mjs", SDK_MJS),
        ("runner.mjs", RUNNER_MJS),
    ] {
        write_if_missing_atomic(&dir.join(name), contents.as_bytes())?;
    }

    let runner = dir.join("runner.mjs");
    let _ = MATERIALIZED.set(runner.clone());
    Ok(runner)
}

fn write_if_missing_atomic(target: &Path, bytes: &[u8]) -> Result<(), IpcError> {
    if target.is_file() {
        return Ok(());
    }
    let pid = std::process::id();
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("runtime.mjs");
    let tmp = target.with_file_name(format!(".{name}.{pid}.tmp"));
    std::fs::write(&tmp, bytes).map_err(IpcError::Transport)?;
    if let Err(err) = std::fs::rename(&tmp, target) {
        let _ = std::fs::remove_file(&tmp);
        if !target.is_file() {
            return Err(IpcError::Transport(err));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    #[test]
    fn embedded_runtime_matches_packages_yacordis_sdk() {
        let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let sdk_src = crate_dir.join("../../packages/yacordis-sdk/src");
        for (name, embedded) in [
            ("protocol.mjs", super::PROTOCOL_MJS),
            ("sdk.mjs", super::SDK_MJS),
            ("runner.mjs", super::RUNNER_MJS),
        ] {
            let disk = std::fs::read_to_string(sdk_src.join(name))
                .unwrap_or_else(|e| panic!("failed to read {name}: {e}"));
            let norm_disk = disk.replace("\r\n", "\n");
            let norm_embedded = embedded.replace("\r\n", "\n");
            assert_eq!(
                norm_embedded, norm_disk,
                "embedded runtime/{name} drifted from packages/yacordis-sdk/src/{name}"
            );
        }
    }
}
