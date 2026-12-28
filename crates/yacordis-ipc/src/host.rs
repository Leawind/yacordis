//! Public host API for spawning, installing, replacing, and unloading
//! out-of-process components.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use yacordis::{Component, Context, CordisError, FiberHandle};
use yacordis_loader::{ComponentManifest, UnloadError, blobs};

use crate::component::IpcComponent;
use crate::error::IpcError;
use crate::lease::SessionLease;
use crate::protocol::{
    ENV_ENDPOINT, ENV_PROTOCOL, ENV_TOKEN, MAX_FRAME_BYTES, PROTOCOL_VERSION, constant_time_eq,
    generate_token, inject_of, parse_manifest, read_frame, write_frame,
};
use crate::session::{IpcSession, LogSink};
use crate::transport::{Listener, TransportKind};

/// Options controlling how an [`IpcComponentHost`] spawns and supervises a
/// guest component process.
#[derive(Clone)]
pub struct IpcOptions {
    /// Local transport mechanism (`Auto`, `Tcp`, or `Unix` on Unix).
    pub transport: TransportKind,
    /// Maximum time to wait for the subprocess to connect and finish handshake.
    pub startup_timeout: Duration,
    /// Maximum time to wait for graceful shutdown after sending `shutdown`.
    pub shutdown_timeout: Duration,
    /// Maximum payload size in bytes for a single wire frame.
    pub max_frame_bytes: usize,
    /// Optional sink for guest `log` calls and stdout/stderr lines.
    pub log_sink: Option<LogSink>,
    /// Optional working directory override for the subprocess.
    pub cwd: Option<PathBuf>,
    /// Extra environment variables appended to the subprocess command.
    pub env: Vec<(String, String)>,
}

impl Default for IpcOptions {
    fn default() -> Self {
        Self {
            transport: TransportKind::Auto,
            startup_timeout: Duration::from_secs(15),
            shutdown_timeout: Duration::from_secs(5),
            max_frame_bytes: MAX_FRAME_BYTES,
            log_sink: None,
            cwd: None,
            env: Vec::new(),
        }
    }
}

/// One running out-of-process component host.
///
/// API shape mirrors `yacordis_loader::ComponentLibrary`: install into any
/// `yacordis::Context`, replace fibers in place via [`replace_in`](Self::replace_in),
/// and shut down cleanly via [`unload`](Self::unload). Dropping an unloaded
/// host forcefully terminates and reaps the subprocess so no zombies remain.
pub struct IpcComponentHost {
    lease: Arc<SessionLease>,
    /// Parsed manifest reported by the guest during handshake.
    pub manifest: ComponentManifest,
    adapter: Arc<IpcComponent>,
    session: Mutex<Option<Arc<IpcSession>>>,
    shutdown_timeout: Duration,
}

impl IpcComponentHost {
    /// Spawn `command` as an out-of-process yacordis component and complete
    /// the IPC handshake.
    pub fn spawn(command: &mut Command, options: &IpcOptions) -> Result<Self, IpcError> {
        let listener = Listener::bind(options.transport).map_err(IpcError::Transport)?;
        let token = generate_token()?;

        command
            .env(ENV_ENDPOINT, listener.endpoint())
            .env(ENV_TOKEN, &token)
            .env(ENV_PROTOCOL, PROTOCOL_VERSION.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if let Some(cwd) = &options.cwd {
            command.current_dir(cwd);
        }
        for (key, value) in &options.env {
            command.env(key, value);
        }

        let mut child = command.spawn().map_err(IpcError::Spawn)?;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let stderr_thread = stderr.and_then(|err| {
            IpcSession::spawn_stderr_drainer(
                err,
                Arc::clone(&stderr_tail),
                options.log_sink.clone(),
            )
        });

        let mut stream =
            listener.accept_for_child(&mut child, options.startup_timeout, &stderr_tail)?;

        // Perform hello/welcome handshake.
        let hello = match read_frame(&mut stream.reader, options.max_frame_bytes) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                let _ = child.kill();
                let status = child.wait().ok().and_then(|s| s.code());
                if let Some(t) = stderr_thread {
                    let _ = t.join();
                }
                let stderr = stderr_tail.lock().unwrap().clone();
                return Err(IpcError::ProcessExited { status, stderr });
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(t) = stderr_thread {
                    let _ = t.join();
                }
                return Err(IpcError::Transport(err));
            }
        };

        let cleanup_fail =
            |mut child: std::process::Child, stderr_thread: Option<std::thread::JoinHandle<()>>| {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(t) = stderr_thread {
                    let _ = t.join();
                }
            };

        if hello.header["type"].as_str() != Some("hello") {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::Protocol(
                "expected `hello` as first message".to_owned(),
            ));
        }

        let found_proto = hello.header["protocol"].as_u64().unwrap_or(0) as u32;
        if found_proto != PROTOCOL_VERSION {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::ProtocolMismatch {
                found: found_proto,
                expected: PROTOCOL_VERSION,
            });
        }

        let provided_token = hello.header["token"].as_str().unwrap_or("");
        if !constant_time_eq(provided_token, &token) {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::AuthFailed);
        }

        let manifest_val = hello
            .header
            .get("manifest")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let manifest = match parse_manifest(&manifest_val) {
            Ok(m) => m,
            Err(err) => {
                cleanup_fail(child, stderr_thread);
                return Err(err);
            }
        };

        if let Err(err) = write_frame(
            &mut stream.writer,
            &json!({
                "type": "welcome",
                "protocol": PROTOCOL_VERSION,
                "max_frame_bytes": options.max_frame_bytes,
            }),
            &[],
        ) {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::Transport(err));
        }

        let lease = SessionLease::new();
        let session = IpcSession::start(
            Arc::clone(&lease),
            stream.reader,
            stream.writer,
            stream.closer,
            child,
            stdout,
            None,
            stderr_tail,
            options.max_frame_bytes,
            options.log_sink.clone(),
        );
        if let Some(t) = stderr_thread {
            session.adopt_thread(t);
        }

        let adapter = IpcComponent::create_root(
            manifest.name.clone(),
            inject_of(&manifest),
            manifest.provides.clone(),
            Arc::clone(&session),
            &lease,
        );

        Ok(Self {
            lease,
            manifest,
            adapter,
            session: Mutex::new(Some(session)),
            shutdown_timeout: options.shutdown_timeout,
        })
    }

    /// Return the erased component adapter for passing to `ctx.component_dyn`.
    #[must_use]
    pub fn component(&self) -> Arc<dyn Component> {
        self.adapter.clone()
    }

    /// Install this component into `ctx`.
    pub fn install(
        &self,
        ctx: &Context,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        if self.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "install a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        let handle = ctx.component_dyn(self.component(), config)?;
        self.lease.register_fiber(
            handle.clone(),
            handle.name().or_else(|| self.manifest.name.clone()),
        );
        if !ctx.work_executor().is_executor_thread() && !yacordis::executing_lifecycle_op() {
            let _ = handle.settle(Duration::from_secs(30));
            ctx.quiesce();
        }
        Ok(handle)
    }

    /// Install this component into `ctx` and asynchronously wait until the
    /// fiber reaches a settled state (`Active`, `Pending`, `Failed`, or `Disposed`).
    pub async fn install_async(
        &self,
        ctx: &Context,
        config: impl Into<Value>,
    ) -> Result<FiberHandle, CordisError> {
        if self.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "install a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        let handle = ctx.component_dyn(self.component(), config)?;
        self.lease.register_fiber(
            handle.clone(),
            handle.name().or_else(|| self.manifest.name.clone()),
        );
        let _ = handle.settled().await;
        Ok(handle)
    }

    /// Replace every fiber installed from this host with `replacement`'s
    /// component in place, transferring ownership in the unload ledger.
    pub fn replace_in(
        &self,
        ctx: &Context,
        replacement: &IpcComponentHost,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        if self.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        if replacement.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace with a component from an unloaded IPC host",
                fiber: replacement.manifest.name.clone(),
            });
        }
        let handles = ctx.replace_component(self.component(), replacement.component())?;
        if !Arc::ptr_eq(&self.lease, &replacement.lease) {
            replacement.lease.adopt_fibers_from(&self.lease, &handles);
        }
        if !ctx.work_executor().is_executor_thread() && !yacordis::executing_lifecycle_op() {
            for handle in &handles {
                let _ = handle.settle(Duration::from_secs(30));
            }
            ctx.quiesce();
        }
        Ok(handles)
    }

    /// Async counterpart of [`IpcComponentHost::replace_in`]: replaces all
    /// fibers in place and awaits every replaced fiber to settle.
    pub async fn replace_in_async(
        &self,
        ctx: &Context,
        replacement: &IpcComponentHost,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        if self.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        if replacement.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace with a component from an unloaded IPC host",
                fiber: replacement.manifest.name.clone(),
            });
        }
        let handles = ctx.replace_component(self.component(), replacement.component())?;
        if !Arc::ptr_eq(&self.lease, &replacement.lease) {
            replacement.lease.adopt_fibers_from(&self.lease, &handles);
        }
        for handle in &handles {
            let _ = handle.settled().await;
        }
        Ok(handles)
    }

    /// Prove quiet state, close the entry gate, shut down the subprocess, and
    /// release all host resources. Idempotent once unloaded.
    pub fn unload(&self) -> Result<(), UnloadError> {
        if self.lease.is_closed() {
            return Ok(());
        }
        self.lease.check_in_flight()?;
        if !yacordis::executing_lifecycle_op() {
            yacordis::quiesce();
        }
        blobs::sweep();
        let closed_now = self.lease.try_close(&self.adapter)?;
        if !closed_now {
            return Ok(());
        }
        let session = self
            .session
            .lock()
            .unwrap()
            .take()
            .or_else(|| self.adapter.detach_session());
        let _ = self.adapter.detach_session();
        if let Some(session) = session {
            session.shutdown(self.shutdown_timeout);
        }
        blobs::sweep();
        Ok(())
    }

    /// Async counterpart of [`IpcComponentHost::unload`]: awaits
    /// [`yacordis::quiesce_async`] without blocking the executor thread before
    /// closing the gate and shutting down the subprocess.
    pub async fn unload_async(&self) -> Result<(), UnloadError> {
        if self.lease.is_closed() {
            return Ok(());
        }
        self.lease.check_in_flight()?;
        if !yacordis::executing_lifecycle_op() {
            yacordis::quiesce_async().await;
        }
        blobs::sweep();
        let closed_now = self.lease.try_close(&self.adapter)?;
        if !closed_now {
            return Ok(());
        }
        let session = self
            .session
            .lock()
            .unwrap()
            .take()
            .or_else(|| self.adapter.detach_session());
        let _ = self.adapter.detach_session();
        if let Some(session) = session {
            session.shutdown(self.shutdown_timeout);
        }
        blobs::sweep();
        Ok(())
    }

    /// Whether this host has already been unloaded.
    #[must_use]
    pub fn is_unloaded(&self) -> bool {
        self.lease.is_closed()
    }
}

impl Drop for IpcComponentHost {
    fn drop(&mut self) {
        self.lease.force_close();
        let session = self
            .session
            .lock()
            .unwrap()
            .take()
            .or_else(|| self.adapter.detach_session());
        let _ = self.adapter.detach_session();
        if let Some(session) = session {
            session.shutdown(Duration::from_millis(200));
        }
    }
}
