//! Public host API for spawning, installing, replacing, and unloading
//! out-of-process components.

use std::path::{Path, PathBuf};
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
use crate::session::{DisconnectCallback, GuestCallback, IpcSession, LogSink};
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
    /// Optional per-call timeout applied to guest `apply`, listener, and
    /// middleware invocations (`None` disables the timeout).
    pub call_timeout: Option<Duration>,
    /// Maximum time to wait for each guest disposer during fiber teardown.
    pub disposer_timeout: Duration,
    /// Maximum payload size in bytes for a single wire frame.
    pub max_frame_bytes: usize,
    /// When `true`, clears inherited parent environment variables before
    /// spawning the subprocess (re-applying only essential OS variables and
    /// [`env_passthrough`](Self::env_passthrough) / [`env`](Self::env)).
    pub env_clear: bool,
    /// Additional parent environment variable names forwarded when
    /// [`env_clear`](Self::env_clear) is `true`.
    pub env_passthrough: Vec<String>,
    /// Optional sink for guest `log` calls and stdout/stderr lines.
    pub log_sink: Option<LogSink>,
    /// Optional callback invoked when the guest process disconnects
    /// unexpectedly (crash/OOM) rather than via `unload`.
    pub on_disconnect: Option<DisconnectCallback>,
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
            call_timeout: None,
            disposer_timeout: Duration::from_secs(5),
            max_frame_bytes: MAX_FRAME_BYTES,
            env_clear: false,
            env_passthrough: Vec::new(),
            log_sink: None,
            on_disconnect: None,
            cwd: None,
            env: Vec::new(),
        }
    }
}

impl IpcOptions {
    /// Enable isolated subprocess environment (clears inherited parent secrets
    /// such as API keys while preserving essential OS variables).
    #[must_use]
    pub fn with_isolated_env(mut self) -> Self {
        self.env_clear = true;
        self
    }

    /// Forward an additional parent environment variable when
    /// [`env_clear`](Self::env_clear) is enabled.
    #[must_use]
    pub fn with_env_passthrough(mut self, key: impl Into<String>) -> Self {
        self.env_passthrough.push(key.into());
        self
    }

    /// Set a per-call timeout for guest invocations.
    #[must_use]
    pub fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = Some(timeout);
        self
    }

    /// Override the maximum time allowed for each guest disposer on teardown.
    #[must_use]
    pub fn with_disposer_timeout(mut self, timeout: Duration) -> Self {
        self.disposer_timeout = timeout;
        self
    }

    /// Register a callback invoked if the guest process crashes or disconnects
    /// unexpectedly.
    #[must_use]
    pub fn with_on_disconnect(mut self, callback: DisconnectCallback) -> Self {
        self.on_disconnect = Some(callback);
        self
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

        if options.env_clear {
            command.env_clear();
            for key in essential_os_env_keys() {
                if let Some(val) = std::env::var_os(key) {
                    command.env(key, val);
                }
            }
            for key in &options.env_passthrough {
                if let Some(val) = std::env::var_os(key) {
                    command.env(key, val);
                }
            }
        }

        if let Some(cwd) = &options.cwd {
            command.current_dir(cwd);
        }
        for (key, value) in &options.env {
            command.env(key, value);
        }

        command
            .env(ENV_ENDPOINT, listener.endpoint())
            .env(ENV_TOKEN, &token)
            .env(ENV_PROTOCOL, PROTOCOL_VERSION.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            command.creation_flags(CREATE_NO_WINDOW);
        }

        let mut child = command.spawn().map_err(IpcError::Spawn)?;
        #[cfg(windows)]
        attach_to_kill_on_close_job(&child);
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let mut stderr_thread = stderr.and_then(|err| {
            IpcSession::spawn_stderr_drainer(
                err,
                Arc::clone(&stderr_tail),
                options.log_sink.clone(),
            )
        });

        let deadline = std::time::Instant::now() + options.startup_timeout;
        let mut stream =
            listener.accept_for_child(&mut child, deadline, &stderr_tail, &mut stderr_thread)?;

        let cleanup_fail =
            |mut child: std::process::Child, stderr_thread: Option<std::thread::JoinHandle<()>>| {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(t) = stderr_thread {
                    let _ = t.join();
                }
            };

        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            cleanup_fail(child, stderr_thread);
            let stderr = stderr_tail.lock().unwrap().clone();
            return Err(IpcError::StartupTimeout { stderr });
        }
        if let Err(err) = stream.set_read_timeout(Some(remaining)) {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::Transport(err));
        }

        // Perform hello/welcome handshake bounded by `startup_timeout`.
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
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ) =>
            {
                cleanup_fail(child, stderr_thread);
                let stderr = stderr_tail.lock().unwrap().clone();
                return Err(IpcError::StartupTimeout { stderr });
            }
            Err(err) => {
                cleanup_fail(child, stderr_thread);
                return Err(IpcError::Transport(err));
            }
        };
        if let Err(err) = stream.set_read_timeout(None) {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::Transport(err));
        }

        if hello.header["type"].as_str() != Some("hello") {
            cleanup_fail(child, stderr_thread);
            return Err(IpcError::Protocol(
                "expected `hello` as first message".to_owned(),
            ));
        }

        let found_proto = hello.header["protocol"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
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
            Box::new(stream.reader),
            stream.writer,
            stream.closer,
            child,
            stdout,
            None,
            stderr_tail,
            options.max_frame_bytes,
            options.call_timeout,
            options.disposer_timeout,
            options.log_sink.clone(),
            options.on_disconnect.clone(),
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
        self.lease.fibers.register(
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
        self.lease.fibers.register(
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
            replacement
                .lease
                .fibers
                .adopt_from(&self.lease.fibers, &handles);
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
        let handles = ctx
            .replace_component_async(self.component(), replacement.component())
            .await?;
        if !Arc::ptr_eq(&self.lease, &replacement.lease) {
            replacement
                .lease
                .fibers
                .adopt_from(&self.lease.fibers, &handles);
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
        self.lease.fibers.settle();
        if let Some(session) = self.close_gate()? {
            session.shutdown(self.shutdown_timeout);
            blobs::sweep();
        }
        Ok(())
    }

    /// Async counterpart of [`IpcComponentHost::unload`]: awaits
    /// only this host’s fibers without blocking the executor thread before
    /// closing the gate and shutting down the subprocess.
    pub async fn unload_async(&self) -> Result<(), UnloadError> {
        if self.lease.is_closed() {
            return Ok(());
        }
        self.lease.check_in_flight()?;
        self.lease.fibers.settle_async().await;
        if let Some(session) = self.close_gate()? {
            session.shutdown_async(self.shutdown_timeout).await;
        }
        Ok(())
    }

    fn close_gate(&self) -> Result<Option<Arc<IpcSession>>, UnloadError> {
        blobs::sweep();
        if !self.lease.try_close(&self.adapter)? {
            return Ok(None);
        }
        Ok(self.detach_session())
    }

    fn detach_session(&self) -> Option<Arc<IpcSession>> {
        let session = self.session.lock().unwrap().take();
        session.or(self.adapter.detach_session())
    }

    /// Whether this host has already been unloaded.
    #[must_use]
    pub fn is_unloaded(&self) -> bool {
        self.lease.is_closed()
    }

    /// Number of live host context and lifecycle handle entries, including
    /// derived contexts. Useful for auditing a long-lived guest before shutdown.
    #[doc(hidden)]
    #[must_use]
    pub fn resource_counts(&self) -> (usize, usize) {
        self.session
            .lock()
            .unwrap()
            .as_ref()
            .map_or((0, 0), |session| session.resource_counts())
    }

    /// Whether the underlying subprocess is still connected and not unloaded.
    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.session
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|session| session.is_alive())
    }

    /// Dynamically load an additional component module inside this running
    /// subprocess (used by shared multi-component workers such as `NodeWorker`).
    pub fn load_module(&self, entry: impl AsRef<Path>) -> Result<IpcModuleComponent, IpcError> {
        let session = self
            .session
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| IpcError::Protocol("component host is unloaded".to_owned()))?;
        let (callback_id, manifest) = session.load_module(entry.as_ref())?;
        let adapter = IpcComponent::create_child(
            manifest.name.clone(),
            inject_of(&manifest),
            manifest.provides.clone(),
            session.clone(),
            GuestCallback::new(session, callback_id),
            Arc::clone(&self.lease),
        );
        Ok(IpcModuleComponent {
            lease: Arc::clone(&self.lease),
            manifest,
            adapter,
        })
    }
}

/// One component module loaded dynamically inside a shared [`IpcComponentHost`]
/// worker process.
pub struct IpcModuleComponent {
    lease: Arc<SessionLease>,
    /// Parsed manifest reported by the loaded module.
    pub manifest: ComponentManifest,
    adapter: Arc<IpcComponent>,
}

impl IpcModuleComponent {
    /// Return the erased component adapter for passing to `ctx.component_dyn`.
    #[must_use]
    pub fn component(&self) -> Arc<dyn Component> {
        self.adapter.clone()
    }

    /// Install this loaded module into `ctx`.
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
        self.lease.fibers.register(
            handle.clone(),
            handle.name().or_else(|| self.manifest.name.clone()),
        );
        if !ctx.work_executor().is_executor_thread() && !yacordis::executing_lifecycle_op() {
            let _ = handle.settle(Duration::from_secs(30));
            ctx.quiesce();
        }
        Ok(handle)
    }

    /// Async counterpart of [`IpcModuleComponent::install`].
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
        self.lease.fibers.register(
            handle.clone(),
            handle.name().or_else(|| self.manifest.name.clone()),
        );
        let _ = handle.settled().await;
        Ok(handle)
    }

    /// Replace every fiber installed from this module with `replacement` in place.
    pub fn replace_in(
        &self,
        ctx: &Context,
        replacement: &IpcModuleComponent,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        if self.lease.is_closed() || replacement.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        let handles = ctx.replace_component(self.component(), replacement.component())?;
        if !Arc::ptr_eq(&self.lease, &replacement.lease) {
            replacement
                .lease
                .fibers
                .adopt_from(&self.lease.fibers, &handles);
        }
        if !ctx.work_executor().is_executor_thread() && !yacordis::executing_lifecycle_op() {
            for handle in &handles {
                let _ = handle.settle(Duration::from_secs(30));
            }
            ctx.quiesce();
        }
        Ok(handles)
    }

    /// Async counterpart of [`IpcModuleComponent::replace_in`].
    pub async fn replace_in_async(
        &self,
        ctx: &Context,
        replacement: &IpcModuleComponent,
    ) -> Result<Vec<FiberHandle>, CordisError> {
        if self.lease.is_closed() || replacement.lease.is_closed() {
            return Err(CordisError::InactiveContext {
                action: "replace a component from an unloaded IPC host",
                fiber: self.manifest.name.clone(),
            });
        }
        let handles = ctx
            .replace_component_async(self.component(), replacement.component())
            .await?;
        if !Arc::ptr_eq(&self.lease, &replacement.lease) {
            replacement
                .lease
                .fibers
                .adopt_from(&self.lease.fibers, &handles);
        }
        for handle in &handles {
            let _ = handle.settled().await;
        }
        Ok(handles)
    }
}

fn essential_os_env_keys() -> &'static [&'static str] {
    #[cfg(windows)]
    {
        &[
            "PATH",
            "Path",
            "SYSTEMROOT",
            "SystemRoot",
            "WINDIR",
            "COMSPEC",
            "ComSpec",
            "PATHEXT",
            "USERPROFILE",
            "TEMP",
            "TMP",
            "APPDATA",
            "LOCALAPPDATA",
        ]
    }
    #[cfg(not(windows))]
    {
        &["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "USER"]
    }
}

#[cfg(windows)]
fn attach_to_kill_on_close_job(child: &std::process::Child) {
    use std::os::windows::io::AsRawHandle;
    use std::sync::OnceLock;

    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: u32 = 9;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x2000;

    #[repr(C)]
    #[derive(Default)]
    struct JobObjectBasicLimitInformation {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: u32,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    #[derive(Default)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    unsafe extern "system" {
        fn CreateJobObjectW(
            attributes: *mut core::ffi::c_void,
            name: *const u16,
        ) -> *mut core::ffi::c_void;
        fn SetInformationJobObject(
            job: *mut core::ffi::c_void,
            class: u32,
            info: *const core::ffi::c_void,
            len: u32,
        ) -> i32;
        fn AssignProcessToJobObject(
            job: *mut core::ffi::c_void,
            process: *mut core::ffi::c_void,
        ) -> i32;
        fn CloseHandle(handle: *mut core::ffi::c_void) -> i32;
    }

    struct JobHandle(*mut core::ffi::c_void);
    // SAFETY: Win32 kernel Job Object handles are process-wide and thread-safe
    // to share for `AssignProcessToJobObject`.
    unsafe impl Send for JobHandle {}
    unsafe impl Sync for JobHandle {}

    static JOB: OnceLock<Option<JobHandle>> = OnceLock::new();
    let job = JOB.get_or_init(|| unsafe {
        let handle = CreateJobObjectW(std::ptr::null_mut(), std::ptr::null());
        if handle.is_null() {
            return None;
        }
        let mut info = JobObjectExtendedLimitInformation::default();
        info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = SetInformationJobObject(
            handle,
            JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
            (&raw const info).cast(),
            std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
        );
        if ok == 0 {
            let _ = CloseHandle(handle);
            return None;
        }
        Some(JobHandle(handle))
    });

    if let Some(job) = job {
        unsafe {
            let _ = AssignProcessToJobObject(job.0, child.as_raw_handle().cast());
        }
    }
}

impl Drop for IpcComponentHost {
    fn drop(&mut self) {
        self.lease.force_close();
        if let Some(session) = self.detach_session() {
            session.shutdown(Duration::from_millis(200));
        }
    }
}
