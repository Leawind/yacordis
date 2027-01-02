//! Node.js and TypeScript component loader for [`yacordis`].
//!
//! Spawns a local `node` subprocess running the embedded `@yacordis/sdk`
//! runner over [`yacordis_ipc`], adapting JavaScript and TypeScript modules
//! into `Arc<dyn yacordis::Component>` with the same lifecycle, `$blob`
//! interop, hot-replacement, and verified-unload contract as native and
//! `cdylib` components.

#![deny(missing_docs)]

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

mod memory;
pub use memory::{MemoryMonitor, NodeMemoryUsage};
mod supervisor;
pub use supervisor::{NodeSupervisor, RestartPolicy, SupervisedPlugin, SupervisorState};

pub use yacordis_ipc::{
    DisconnectCallback, DisconnectInfo, IpcComponentHost, IpcError, IpcModuleComponent, IpcOptions,
    LogSink, TransportKind, log_level,
};
pub use yacordis_loader::{ComponentManifest, UnloadError};

const PROTOCOL_MJS: &str = include_str!("../sdk/dist/protocol.mjs");
const SDK_MJS: &str = include_str!("../sdk/dist/sdk.mjs");
const RUNNER_MJS: &str = include_str!("../sdk/dist/runner.mjs");

/// Default minimum Node.js major version required for native TypeScript type
/// stripping and modern ESM features.
pub const DEFAULT_MIN_NODE_MAJOR: u32 = 22;

/// Metadata returned by [`NodeLoader::detect_node`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// Path or program name used to invoke Node.js.
    pub binary: PathBuf,
    /// Version string printed by `node --version` (for example `"v24.21.0"`).
    pub version: String,
    /// Parsed major version number (for example `Some(24)`).
    pub major: Option<u32>,
}

/// Options for spawning a Node.js component subprocess or shared [`NodeWorker`].
#[derive(Clone)]
pub struct NodeOptions {
    /// Explicit path to the `node` executable; defaults to `"node"` on `PATH`.
    pub node_binary: Option<PathBuf>,
    /// Minimum required Node.js major version (`Some(22)` by default; `None`
    /// disables version probing).
    pub min_node_major: Option<u32>,
    /// Working directory override for the component subprocess.
    pub cwd: Option<PathBuf>,
    /// Additional environment variables passed to the subprocess.
    pub env: Vec<(String, String)>,
    /// Extra CLI flags passed to `node` before the runner script path.
    pub node_args: Vec<String>,
    /// Optional per-process memory samples. Disabled by default.
    pub memory_monitor: Option<MemoryMonitor>,
    /// Underlying IPC transport, timeout, frame limit, and logging options.
    pub ipc: IpcOptions,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self {
            node_binary: None,
            min_node_major: Some(DEFAULT_MIN_NODE_MAJOR),
            cwd: None,
            env: Vec::new(),
            node_args: Vec::new(),
            memory_monitor: None,
            ipc: IpcOptions::default(),
        }
    }
}

impl NodeOptions {
    /// Override the `node` executable path.
    #[must_use]
    pub fn with_node_binary(mut self, binary: impl Into<PathBuf>) -> Self {
        self.node_binary = Some(binary.into());
        self
    }

    /// Override the minimum required Node.js major version (`None` disables the
    /// version check).
    #[must_use]
    pub fn with_min_node_major(mut self, major: Option<u32>) -> Self {
        self.min_node_major = major;
        self
    }

    /// Enable isolated subprocess environment (clears inherited parent secrets
    /// such as API keys while preserving essential OS variables).
    #[must_use]
    pub fn with_isolated_env(mut self) -> Self {
        self.ipc.env_clear = true;
        self
    }

    /// Set a per-call timeout for guest invocations.
    #[must_use]
    pub fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.ipc.call_timeout = Some(timeout);
        self
    }

    /// Override the maximum time allowed for each guest disposer on teardown.
    #[must_use]
    pub fn with_disposer_timeout(mut self, timeout: Duration) -> Self {
        self.ipc.disposer_timeout = timeout;
        self
    }

    /// Register a callback invoked if the Node.js subprocess crashes or
    /// disconnects unexpectedly.
    #[must_use]
    pub fn with_on_disconnect(mut self, callback: DisconnectCallback) -> Self {
        self.ipc.on_disconnect = Some(callback);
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

    /// Limit V8's old generation in MiB. This does not cap process RSS,
    /// native allocations or ArrayBuffers. A shared worker shares the budget.
    #[must_use]
    pub fn with_max_old_space_size_mib(self, mib: NonZeroU32) -> Self {
        self.with_node_arg(format!("--max-old-space-size={mib}"))
    }

    /// Sample the guest process's memory on its event loop. Samples may be
    /// delayed or missing if the guest blocks, crashes or suppresses them.
    #[must_use]
    pub fn with_memory_monitor(
        mut self,
        interval: Duration,
        observe: impl Fn(NodeMemoryUsage) + Send + Sync + 'static,
    ) -> Self {
        self.memory_monitor = Some(MemoryMonitor::new(interval, observe));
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
        let mut command = Command::new(&program);
        command.arg("--version");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            command.creation_flags(CREATE_NO_WINDOW);
        }
        let output = command.output().map_err(|err| IpcError::RuntimeNotFound {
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
        let major = parse_node_major(&version);
        Ok(NodeInfo {
            binary: program,
            version,
            major,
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
        if let Some(min_major) = options.min_node_major {
            ensure_node_version(options.node_binary.as_deref(), min_major)?;
        }
        let entry_abs = absolutize(entry.as_ref())?;
        let runner_path = materialize_runtime()?;
        let mut command = build_node_command(options, &runner_path);
        command.arg(&entry_abs);

        let ipc = build_ipc_options(options, &mut command);
        IpcComponentHost::spawn(&mut command, &ipc)
    }
}

/// A shared Node.js worker subprocess capable of hosting multiple independent
/// JavaScript / TypeScript component modules in one OS process.
///
/// Use [`NodeWorker`] when hosting many lightweight plugins (such as importers
/// or utility tools) to amortize Node.js startup time and baseline RSS memory,
/// while preserving independent fiber lifecycles, cache-busted hot reloads,
/// and verified unloading.
pub struct NodeWorker {
    host: IpcComponentHost,
}

impl NodeWorker {
    /// Spawn a shared Node.js worker using default [`NodeOptions`].
    pub fn spawn() -> Result<Self, IpcError> {
        Self::spawn_with_options(&NodeOptions::default())
    }

    /// Spawn a shared Node.js worker with custom [`NodeOptions`].
    pub fn spawn_with_options(options: &NodeOptions) -> Result<Self, IpcError> {
        if let Some(min_major) = options.min_node_major {
            ensure_node_version(options.node_binary.as_deref(), min_major)?;
        }
        let runner_path = materialize_runtime()?;
        let mut command = build_node_command(options, &runner_path);
        command.arg("--worker");

        let ipc = build_ipc_options(options, &mut command);
        let host = IpcComponentHost::spawn(&mut command, &ipc)?;
        Ok(Self { host })
    }

    /// Dynamically import `entry` inside this shared Node.js worker process.
    ///
    /// Each call appends a cache-busting query token to the module URL so
    /// re-loading a modified file on disk picks up fresh code cleanly.
    pub fn load_file(&self, entry: impl AsRef<Path>) -> Result<IpcModuleComponent, IpcError> {
        let entry_abs = absolutize(entry.as_ref())?;
        self.host.load_module(&entry_abs)
    }

    /// Whether the worker subprocess is still connected and not unloaded.
    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.host.is_alive()
    }

    /// Termination evidence for an unexpected disconnect, if any.
    #[must_use]
    pub fn disconnect_info(&self) -> Option<DisconnectInfo> {
        self.host.disconnect_info()
    }

    /// Whether this worker has already been unloaded.
    #[must_use]
    pub fn is_unloaded(&self) -> bool {
        self.host.is_unloaded()
    }

    /// Prove quiet state and shut down the shared worker subprocess.
    pub fn unload(&self) -> Result<(), UnloadError> {
        self.host.unload()
    }

    /// Async counterpart of [`NodeWorker::unload`].
    pub async fn unload_async(&self) -> Result<(), UnloadError> {
        self.host.unload_async().await
    }
}

fn absolutize(entry_path: &Path) -> Result<PathBuf, IpcError> {
    if entry_path.is_absolute() {
        Ok(entry_path.to_path_buf())
    } else {
        Ok(std::env::current_dir()
            .map_err(IpcError::Transport)?
            .join(entry_path))
    }
}

fn build_node_command(options: &NodeOptions, runner_path: &Path) -> Command {
    let node = match &options.node_binary {
        Some(path) => path.as_path(),
        None => Path::new("node"),
    };
    let mut command = Command::new(node);
    for arg in &options.node_args {
        command.arg(arg);
    }
    command.arg(runner_path);
    command
}

fn build_ipc_options(options: &NodeOptions, command: &mut Command) -> IpcOptions {
    let mut ipc = options.ipc.clone();
    if let Some(cwd) = &options.cwd {
        ipc.cwd = Some(cwd.clone());
    }
    if !options.env.is_empty() {
        ipc.env.extend(options.env.iter().cloned());
    }
    if let Some(monitor) = &options.memory_monitor {
        monitor.attach(command, &mut ipc);
    }
    ipc
}

fn parse_node_major(version: &str) -> Option<u32> {
    let trimmed = version.trim().strip_prefix('v').unwrap_or(version.trim());
    trimmed.split('.').next()?.parse::<u32>().ok()
}

fn ensure_node_version(binary: Option<&Path>, min_major: u32) -> Result<NodeInfo, IpcError> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, NodeInfo>>> = OnceLock::new();
    let key = binary
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("node"));
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let info = if let Some(cached) = cache.lock().unwrap().get(&key).cloned() {
        cached
    } else {
        let probed = NodeLoader::detect_node(binary)?;
        cache.lock().unwrap().insert(key, probed.clone());
        probed
    };
    match info.major {
        Some(major) if major >= min_major => Ok(info),
        Some(_) => Err(IpcError::RuntimeNotFound {
            program: info.binary.display().to_string(),
            message: format!(
                "Node.js {} is too old (requires >= v{min_major}); upgrade Node.js or configure NodeOptions::node_binary",
                info.version
            ),
        }),
        None => Err(IpcError::RuntimeNotFound {
            program: info.binary.display().to_string(),
            message: format!(
                "could not parse Node.js major version from `{}` (requires >= v{min_major})",
                info.version
            ),
        }),
    }
}

/// Materialize the embedded `@yacordis/sdk` runtime scripts into a
/// content-addressed temporary directory, atomically writing each file so
/// concurrent hosts never observe partial contents.
fn materialize_runtime() -> Result<PathBuf, IpcError> {
    static MATERIALIZED: OnceLock<PathBuf> = OnceLock::new();
    if let Some(runner) = MATERIALIZED.get() {
        if let Some(dir) = runner.parent() {
            if ["protocol.mjs", "sdk.mjs", "runner.mjs"]
                .iter()
                .all(|name| dir.join(name).is_file())
            {
                return Ok(runner.clone());
            }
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
    use std::sync::atomic::{AtomicU64, Ordering};

    if target.is_file() {
        return Ok(());
    }
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let pid = std::process::id();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("runtime.mjs");
    let tmp = target.with_file_name(format!(".{name}.{pid}.{seq}.tmp"));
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
    use super::*;

    #[test]
    fn parse_node_major_and_options_builders() {
        assert_eq!(parse_node_major("v24.21.0\n"), Some(24));
        assert_eq!(parse_node_major("22.1.0"), Some(22));
        assert_eq!(parse_node_major("unknown"), None);

        let opts = NodeOptions::default()
            .with_node_binary("/bin/node")
            .with_min_node_major(None)
            .with_isolated_env()
            .with_call_timeout(Duration::from_secs(3))
            .with_disposer_timeout(Duration::from_secs(4))
            .with_cwd("/tmp")
            .with_env("K", "V")
            .with_node_arg("--expose-gc");
        assert_eq!(opts.node_binary, Some(PathBuf::from("/bin/node")));
        assert_eq!(opts.min_node_major, None);
        assert!(opts.ipc.env_clear);
        assert_eq!(opts.ipc.call_timeout, Some(Duration::from_secs(3)));
        assert_eq!(opts.ipc.disposer_timeout, Duration::from_secs(4));
        assert_eq!(opts.cwd, Some(PathBuf::from("/tmp")));
        assert_eq!(opts.env, vec![("K".to_owned(), "V".to_owned())]);
        assert_eq!(opts.node_args, vec!["--expose-gc".to_owned()]);
    }

    #[test]
    fn write_if_missing_atomic_handles_concurrent_threads_without_collision() {
        let dir = std::env::temp_dir().join(format!("yacordis-node-atomic-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("sdk.mjs");
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let target = target.clone();
                scope.spawn(move || {
                    write_if_missing_atomic(&target, b"export const ok = true\n").unwrap();
                });
            }
        });
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "export const ok = true\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn materialize_runtime_writes_all_three_scripts() {
        let runner = materialize_runtime().expect("materialize runtime");
        let dir = runner.parent().expect("parent dir");
        for name in ["protocol.mjs", "sdk.mjs", "runner.mjs"] {
            assert!(dir.join(name).is_file(), "missing {name}");
        }
    }
}
