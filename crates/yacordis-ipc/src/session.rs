//! Full-duplex IPC session, non-blocking reader demux, call-stack tunneling,
//! and host-operation dispatch.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::Path;
use std::pin::Pin;
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::{
    AsyncDisposer, AsyncNext, BoxFuture, ComponentError, Context, CordisError, Disposer,
    EffectHandle, EffectOutcome, FiberHandle, FiberState, Inject, IsolateLabel, IsolateNamespace,
};
use yacordis_loader::ComponentManifest;
use yacordis_loader::blobs::{self, BlobFrame};

use crate::component::IpcComponent;
use crate::deadline_after;
use crate::error::IpcError;
use crate::lease::SessionLease;
use crate::protocol::{Frame, inject_of, parse_inject, parse_manifest, read_frame, write_frame};
use crate::schema::parse_schema;

/// Optional sink receiving guest `log` calls and forwarded stdout/stderr lines.
/// Long lines are forwarded in chunks of up to 64 KiB of input. A panic in
/// the sink does not abort a guest call or stop draining the process pipes.
pub type LogSink = Arc<dyn Fn(i32, &str, &str) + Send + Sync>;

fn deliver_log(sink: &LogSink, level: i32, target: &str, message: &str) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sink(level, target, message);
    }));
}

/// Optional callback invoked when a guest subprocess disconnects unexpectedly
/// (for example on crash or OOM) rather than through an intentional `unload`.
pub type DisconnectCallback = Arc<dyn Fn(&str) + Send + Sync>;

/// Evidence captured when a live guest unexpectedly loses its transport.
/// Guest output is diagnostic data, not a trustworthy exit classification.
#[derive(Clone, Debug)]
pub struct DisconnectInfo {
    /// Operating system process ID assigned at spawn.
    pub pid: u32,
    /// Exit status, if available. The host terminates unresponsive guests.
    pub status: Option<std::process::ExitStatus>,
    /// Transport error or unexpected termination reported by the reader.
    pub reason: String,
    /// Last 64 KiB of guest standard error, on a best-effort basis.
    pub stderr_tail: String,
    /// A fatal allocation failure was reported by the guest. A system
    /// memory kill can leave no such diagnostic.
    pub suspected_oom: bool,
}

/// Log levels matching `yacordis-component-api::abi::log_level`.
pub mod log_level {
    /// Verbose diagnostics.
    pub const DEBUG: i32 = 0;
    /// Normal operational messages.
    pub const INFO: i32 = 1;
    /// Warning condition.
    pub const WARN: i32 = 2;
    /// Error condition.
    pub const ERROR: i32 = 3;
}

const MAX_STDERR_TAIL_BYTES: usize = 64 * 1024;
const MAX_LOG_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone)]
struct ContextEntry {
    ctx: Context,
    root_ctx_id: u64,
}

enum LifecycleHandle {
    Effect(EffectHandle),
    Fiber(FiberHandle),
}

/// The anonymous child adapter is private to this installation. Until a
/// guest handle is published, dropping the request must undo installation,
/// even if the parent is a long-lived event listener.
struct PendingChild(Option<FiberHandle>);

impl Drop for PendingChild {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            child.dispose();
        }
    }
}

/// An apply gets a fresh id even when its fiber survives a reload. Index by
/// that id so that late cleanup cannot revoke a newer execution's handles.
#[derive(Default)]
struct Execution {
    // Zero for apply. A caller starts with one lease for the current frame.
    // Guest callbacks registered through it or a derived context can extend it.
    caller_leases: usize,
    derived: Vec<u64>,
    handles: HashSet<u64>,
    transfers: Option<Arc<Mutex<Transfers>>>,
}

// Dropping a context or effect can recursively release guest callbacks.
// Move them out of the table lock. Ordinary calls have no derived entries or
// handles, so their two empty vectors require no allocation.
struct RetiredExecution {
    _root: Option<ContextEntry>,
    _derived: Vec<ContextEntry>,
    _handles: Vec<LifecycleHandle>,
    _transfers: Option<Arc<Mutex<Transfers>>>,
}

#[derive(Default)]
struct Resources {
    contexts: HashMap<u64, ContextEntry>,
    executions: HashMap<u64, Execution>,
    // Shared across reloads, private to this guest. Reserve one namespace
    // lazily instead of retaining an entry for every short-lived label.
    isolate_namespace: Option<IsolateNamespace>,
    handles: HashMap<u64, (u64, LifecycleHandle)>,
    // Unlike listeners and middleware, an RPC publication has no guest
    // lifecycle handle. Keep its weak revoker until the callback retires.
    caller_rpcs: HashMap<u64, Disposer>,
}

impl Resources {
    fn isolate_label(&mut self, value: &Value) -> Result<IsolateLabel, String> {
        let id = value
            .as_u64()
            .and_then(|id| u32::try_from(id).ok())
            .ok_or_else(|| "isolate requires an unsigned 32-bit `label_id`".to_owned())?;
        Ok(self
            .isolate_namespace
            .get_or_insert_with(IsolateNamespace::new)
            .label(id))
    }

    fn register(&mut self, ctx_id: u64, ctx: Context, transient: bool) {
        self.contexts.insert(
            ctx_id,
            ContextEntry {
                ctx,
                root_ctx_id: ctx_id,
            },
        );
        self.executions.insert(
            ctx_id,
            Execution {
                caller_leases: usize::from(transient),
                ..Execution::default()
            },
        );
    }

    // A caller may expire between context resolution and registration.
    // Only a known apply context can skip retaining a caller lease.
    fn retain_caller(&mut self, ctx_id: u64) -> Result<Option<u64>, String> {
        let root = self
            .contexts
            .get(&ctx_id)
            .ok_or_else(|| format!("unknown or disposed context id `{ctx_id}`"))?
            .root_ctx_id;
        let execution = self.executions.get_mut(&root).unwrap();
        if execution.caller_leases == 0 {
            return Ok(None);
        }
        execution.caller_leases += 1;
        Ok(Some(root))
    }

    fn derive(&mut self, ctx_id: u64, new_id: u64, ctx: Context) -> Result<(), String> {
        let root_ctx_id = self
            .contexts
            .get(&ctx_id)
            .ok_or_else(|| format!("unknown or disposed context id `{ctx_id}`"))?
            .root_ctx_id;
        if new_id == 0 || new_id % 2 != 0 || self.contexts.contains_key(&new_id) {
            return Err(format!("invalid derived context id `{new_id}`"));
        }
        self.executions
            .get_mut(&root_ctx_id)
            .unwrap()
            .derived
            .push(new_id);
        self.contexts
            .insert(new_id, ContextEntry { ctx, root_ctx_id });
        Ok(())
    }

    fn insert_handle(&mut self, ctx_id: u64, id: u64, handle: LifecycleHandle) {
        let Some(entry) = self.contexts.get(&ctx_id) else {
            // A background registration raced the end of the execution.
            return;
        };
        let root = entry.root_ctx_id;
        self.executions.get_mut(&root).unwrap().handles.insert(id);
        self.handles.insert(id, (root, handle));
    }

    fn get(&self, id: &u64) -> Option<&LifecycleHandle> {
        self.handles.get(id).map(|(_, handle)| handle)
    }

    fn take_handle(&mut self, id: u64) -> Option<LifecycleHandle> {
        let (root, handle) = self.handles.remove(&id)?;
        if let Some(exec) = self.executions.get_mut(&root) {
            exec.handles.remove(&id);
        }
        Some(handle)
    }

    fn transfers(&mut self, ctx_id: u64) -> Result<Arc<Mutex<Transfers>>, String> {
        let root = self
            .contexts
            .get(&ctx_id)
            .ok_or_else(|| format!("unknown or disposed context id `{ctx_id}`"))?
            .root_ctx_id;
        Ok(self
            .executions
            .get_mut(&root)
            .unwrap()
            .transfers
            .get_or_insert_with(Default::default)
            .clone())
    }

    fn release(&mut self, root: u64) -> Option<RetiredExecution> {
        let execution = self.executions.get_mut(&root)?;
        if execution.caller_leases > 1 {
            execution.caller_leases -= 1;
            return None;
        }
        let execution = self.executions.remove(&root)?;
        Some(RetiredExecution {
            _root: self.contexts.remove(&root),
            _derived: execution
                .derived
                .into_iter()
                .filter_map(|id| self.contexts.remove(&id))
                .collect(),
            _handles: execution
                .handles
                .into_iter()
                .filter_map(|id| self.handles.remove(&id).map(|(_, handle)| handle))
                .collect(),
            _transfers: execution.transfers,
        })
    }
}

struct HostCall {
    req_id: u64,
    frame_id: u64,
    ctx_id: u64,
    op: String,
    params: Value,
    binary: Vec<u8>,
}

impl HostCall {
    async fn invoke_rpc(mut self, ctx: &Context) -> Result<(Value, Vec<u8>), String> {
        let service = required_str(&self.params, "service")?;
        let method = required_str(&self.params, "method")?;
        let args = self
            .params
            .get_mut("args")
            .map(Value::take)
            .unwrap_or(Value::Null);
        let result = if self.op == "call_rpc_positional" {
            let Value::Array(args) = args else {
                return Err("call_rpc_positional requires an argument list".to_owned());
            };
            ctx.call_rpc_positional(&service, method, args).await
        } else {
            ctx.call_rpc(&service, method, args).await
        };
        result
            .map(|value| (value, Vec::new()))
            .map_err(|err| err.to_string())
    }
}

/// A reply can arrive after its consumer went away, or sit in a queue
/// until that consumer is dropped. Own the callbacks across both windows
/// without keeping a session alive through its own frame table.
struct ReturnedDisposers {
    session: Weak<IpcSession>,
    ids: Vec<u64>,
}

impl Drop for ReturnedDisposers {
    fn drop(&mut self) {
        if !self.ids.is_empty() {
            if let Some(session) = self.session.upgrade() {
                for id in self.ids.drain(..).rev() {
                    session.send_drop_callback(id);
                }
            }
        }
    }
}

struct InvokeResult {
    ok: bool,
    bailed: bool,
    value: Option<Value>,
    disposers: Option<ReturnedDisposers>,
    error: Option<String>,
}

enum FrameEvent {
    HostCall(HostCall),
    InvokeResult(InvokeResult),
    Disconnected(String),
    TimedOut,
}

// Native wait primitives can have a narrower time range than Instant.
// Bound each individual wait and recheck the original deadline on wake.
const MAX_WAIT_SLICE: Duration = Duration::from_secs(3600);

fn recv_until<T>(rx: &Receiver<T>, deadline: Option<Instant>) -> Result<T, RecvTimeoutError> {
    let Some(deadline) = deadline else {
        return rx.recv().map_err(|_| RecvTimeoutError::Disconnected);
    };
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        // Stop even if the guest keeps sending nested host calls.
        if remaining.is_zero() {
            return Err(RecvTimeoutError::Timeout);
        }
        match rx.recv_timeout(remaining.min(MAX_WAIT_SLICE)) {
            Err(RecvTimeoutError::Timeout) if remaining > MAX_WAIT_SLICE => continue,
            event => return event,
        }
    }
}

type Deadline = (Instant, u64);

struct TimeoutRegistration(Deadline);

impl Drop for TimeoutRegistration {
    fn drop(&mut self) {
        // A completed or cancelled frame must not retain an entry for the
        // remainder of a potentially long timeout.
        let wheel = TimeoutWheel::global();
        wheel.entries.lock().unwrap().remove(&self.0);
    }
}

struct TimeoutWheel {
    entries: Mutex<BTreeMap<Deadline, Weak<AsyncFrameChannel>>>,
    cv: Condvar,
    next_id: AtomicU64,
    worker: OnceLock<JoinHandle<()>>,
}

impl TimeoutWheel {
    fn global() -> &'static Self {
        static WHEEL: OnceLock<TimeoutWheel> = OnceLock::new();
        WHEEL.get_or_init(|| TimeoutWheel {
            entries: Mutex::new(BTreeMap::new()),
            cv: Condvar::new(),
            next_id: AtomicU64::new(1),
            worker: OnceLock::new(),
        })
    }

    fn schedule(
        timeout: Option<Duration>,
        channel: &Arc<AsyncFrameChannel>,
    ) -> io::Result<Option<TimeoutRegistration>> {
        let Some(deadline) = timeout.and_then(deadline_after) else {
            return Ok(None);
        };
        let wheel = Self::global();
        let id = wheel.next_id.fetch_add(1, Ordering::Relaxed);
        let key = (deadline, id);
        let mut entries = wheel.entries.lock().unwrap();
        // Serialize first use with insertion. A failed spawn leaves the
        // table empty and later invocations can retry.
        if wheel.worker.get().is_none() {
            let worker = std::thread::Builder::new()
                .name("yacordis-ipc-timeout".to_owned())
                .spawn(timeout_wheel_loop)?;
            let _ = wheel.worker.set(worker);
        }
        entries.insert(key, Arc::downgrade(channel));
        if entries
            .first_key_value()
            .is_some_and(|(first, _)| *first == key)
        {
            wheel.cv.notify_one();
        }
        Ok(Some(TimeoutRegistration(key)))
    }
}

fn timeout_wheel_loop() {
    let wheel = TimeoutWheel::global();
    loop {
        let expired = {
            let mut entries = wheel.entries.lock().unwrap();
            loop {
                let Some((&(deadline, _), _)) = entries.first_key_value() else {
                    entries = wheel.cv.wait(entries).unwrap();
                    continue;
                };
                let now = Instant::now();
                if deadline <= now {
                    // Deliver the last expiry before sleeping on an empty queue.
                    break entries.pop_first().unwrap().1;
                }
                let wait = (deadline - now).min(MAX_WAIT_SLICE);
                entries = wheel.cv.wait_timeout(entries, wait).unwrap().0;
            }
        };
        if let Some(ch) = expired.upgrade() {
            let _ = ch.send(FrameEvent::TimedOut);
        }
    }
}

pub(crate) enum Invocation {
    Ok { bailed: bool, value: Option<Value> },
    Disposers(Vec<Disposer>),
    Failed(String),
}

pub(crate) enum AsyncInvocation {
    Ok { bailed: bool, value: Option<Value> },
    Disposers(Vec<AsyncDisposer>),
    Failed(String),
}

struct AsyncFrameState {
    queue: VecDeque<FrameEvent>,
    waker: Option<Waker>,
}

struct AsyncFrameChannel {
    state: Mutex<AsyncFrameState>,
    // Mutate under the queue lock. Nested calls can check cancellation
    // before each poll without another lock on the ready path.
    closed: AtomicBool,
}

impl AsyncFrameChannel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(AsyncFrameState {
                queue: VecDeque::new(),
                waker: None,
            }),
            closed: AtomicBool::new(false),
        })
    }

    fn send(&self, event: FrameEvent) -> bool {
        let waker = {
            let mut state = self.state.lock().unwrap();
            if self.closed.load(Ordering::Relaxed) {
                return false;
            }
            if matches!(event, FrameEvent::Disconnected(_) | FrameEvent::TimedOut) {
                self.closed.store(true, Ordering::Release);
            }
            state.queue.push_back(event);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        true
    }

    fn close(&self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            self.closed.store(true, Ordering::Release);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn recv(&self) -> AsyncFrameRecv<'_> {
        AsyncFrameRecv { ch: self }
    }

    /// While the consumer is polling a nested host future it isn't polling
    /// recv(). Watch the same termination signal without dispatching ordinary
    /// messages out of wire order or requiring the nested future to wake us.
    async fn run_nested<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            if !self.closed.load(Ordering::Acquire) {
                if let Poll::Ready(value) = future.as_mut().poll(cx) {
                    return Poll::Ready(Some(value));
                }
            }
            let mut state = self.state.lock().unwrap();
            if self.closed.load(Ordering::Relaxed) {
                // The interrupted operation cannot produce a host reply.
                // Leave only the terminal event for the outer receive loop,
                // releasing any abandoned callbacks outside the queue lock.
                let mut skipped = std::mem::take(&mut state.queue);
                if matches!(
                    skipped.back(),
                    Some(FrameEvent::Disconnected(_) | FrameEvent::TimedOut)
                ) {
                    state.queue.push_back(skipped.pop_back().unwrap());
                }
                drop(state);
                return Poll::Ready(None);
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

struct AsyncFrameRecv<'a> {
    ch: &'a AsyncFrameChannel,
}

impl Future for AsyncFrameRecv<'_> {
    type Output = Option<FrameEvent>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let mut state = self.ch.state.lock().unwrap();
        if let Some(ev) = state.queue.pop_front() {
            return Poll::Ready(Some(ev));
        }
        if self.ch.closed.load(Ordering::Relaxed) {
            return Poll::Ready(None);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

#[derive(Clone)]
enum FrameSink {
    Sync(Sender<FrameEvent>),
    Async(Arc<AsyncFrameChannel>),
}

impl FrameSink {
    fn send(&self, event: FrameEvent) -> bool {
        match self {
            FrameSink::Sync(tx) => tx.send(event).is_ok(),
            FrameSink::Async(ch) => ch.send(event),
        }
    }
}

struct ActiveFrameGuard {
    active_frames: Arc<Mutex<HashMap<u64, FrameSink>>>,
    frame_id: u64,
}

impl Drop for ActiveFrameGuard {
    fn drop(&mut self) {
        self.active_frames.lock().unwrap().remove(&self.frame_id);
    }
}

struct AsyncFrameGuard {
    session: Arc<IpcSession>,
    frame_id: u64,
    channel: Arc<AsyncFrameChannel>,
    finished: bool,
}

impl AsyncFrameGuard {
    fn disarm(&mut self) {
        self.finished = true;
    }
}

impl Drop for AsyncFrameGuard {
    fn drop(&mut self) {
        self.session
            .active_frames
            .lock()
            .unwrap()
            .remove(&self.frame_id);
        self.channel.close();
        if !self.finished {
            self.session.send_cancel_frame(self.frame_id);
        }
    }
}

struct SyncThreadWaker(std::thread::Thread);

impl Wake for SyncThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// One sync invocation per frame, plus the serial background worker (id 0).
/// Only a host future that actually suspends needs a disconnect registration.
struct ParkedCall<'a> {
    waiters: &'a Mutex<HashMap<u64, std::thread::Thread>>,
    frame_id: u64,
}

impl Drop for ParkedCall<'_> {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().remove(&self.frame_id);
    }
}

/// Keep the caller's context IDs valid until both the dispatch and any
/// registrations made through those IDs have ended.
struct CallerContextGuard {
    session: Arc<IpcSession>,
    ctx_id: u64,
    registration: Option<(u64, Arc<()>)>,
}

impl Drop for CallerContextGuard {
    fn drop(&mut self) {
        let mut resources = self.session.resources.lock().unwrap();
        // Replaced RPCs release their receipts immediately. Callback IDs
        // are unique for the lifetime of the guest session.
        let receipt = self
            .registration
            .as_ref()
            .and_then(|(id, _)| resources.caller_rpcs.remove(id));
        let released = resources.release(self.ctx_id);
        drop(resources);
        drop((receipt, released));
    }
}

/// Drops a guest callback entry when the host no longer holds it.
pub(crate) struct GuestCallback {
    session: Arc<IpcSession>,
    callback_id: u64,
    caller: Option<CallerContextGuard>,
}

impl GuestCallback {
    pub(crate) fn new(session: Arc<IpcSession>, callback_id: u64) -> Self {
        Self {
            session,
            callback_id,
            caller: None,
        }
    }

    fn registered(
        session: &Arc<IpcSession>,
        callback_id: u64,
        ctx_id: u64,
    ) -> Result<Self, String> {
        let mut callback = Self::new(session.clone(), callback_id);
        let root = session.resources.lock().unwrap().retain_caller(ctx_id)?;
        callback.caller = root.map(|ctx_id| CallerContextGuard {
            session: session.clone(),
            ctx_id,
            registration: Some((callback_id, session.lease.retain_caller_registration())),
        });
        Ok(callback)
    }

    // Even an empty effect has a live early-disposal handle. Keep the lease
    // until disposal, but release the guest's setup callback immediately.
    fn empty_effect(mut self) -> EffectOutcome {
        match self.caller.take() {
            Some(guard) => EffectOutcome::One(Box::new(move || drop(guard))),
            None => EffectOutcome::None,
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.callback_id
    }
}

impl Drop for GuestCallback {
    fn drop(&mut self) {
        self.session.send_drop_callback(self.callback_id);
    }
}

struct ShutdownState {
    bye_received: bool,
    reader_done: bool,
}

const BLOB_CHUNK_BYTES: usize = 4 * 1024 * 1024;

fn blob_chunk_limit(max_frame_bytes: usize) -> usize {
    BLOB_CHUNK_BYTES.min((max_frame_bytes / 2).max(1024))
}

struct PendingBlobUpload {
    total_len: Option<usize>,
    buf: Vec<u8>,
}

struct PendingBlobRead {
    minted_id: u64,
    data: Arc<blobs::BlobData>,
}

impl Drop for PendingBlobRead {
    fn drop(&mut self) {
        blobs::release(self.minted_id);
    }
}

#[derive(Default)]
struct Transfers {
    uploads: HashMap<u64, PendingBlobUpload>,
    reads: HashMap<u64, PendingBlobRead>,
}

type LoadModuleReplySender = mpsc::Sender<Result<(GuestCallback, ComponentManifest), String>>;

/// Drain both pipes before the handshake. A module can log more than a
/// pipe's capacity during import, before the IPC reader exists.
#[derive(Default)]
pub(crate) struct GuestOutput {
    stderr: Arc<Mutex<String>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl GuestOutput {
    pub(crate) fn start(child: &mut Child, sink: Option<LogSink>) -> io::Result<Self> {
        let mut output = Self::default();
        let threads = output.threads.get_mut().unwrap();
        if let Some(stderr) = child.stderr.take() {
            let tail = output.stderr.clone();
            let sink = sink.clone();
            threads.push(
                std::thread::Builder::new()
                    .name("yacordis-ipc-stderr".into())
                    .spawn(move || {
                        drain_output_stream(stderr, log_level::WARN, "stderr", sink, Some(tail))
                    })?,
            );
        }
        if let Some(stdout) = child.stdout.take() {
            threads.push(
                std::thread::Builder::new()
                    .name("yacordis-ipc-stdout".into())
                    .spawn(move || {
                        drain_output_stream(stdout, log_level::INFO, "stdout", sink, None)
                    })?,
            );
        }
        Ok(output)
    }

    /// After reaping, collect trailing diagnostics without waiting forever
    /// for a blocked user sink or an inherited pipe held by a descendant.
    pub(crate) fn finish(&self) {
        let mut threads = self.threads.lock().unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        while Instant::now() < deadline && threads.iter().any(|t| !t.is_finished()) {
            std::thread::sleep(Duration::from_millis(1));
        }
        for thread in threads.drain(..).filter(JoinHandle::is_finished) {
            let _ = thread.join();
        }
    }

    pub(crate) fn stderr_tail(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }
}

pub(crate) struct IpcSession {
    pub(crate) lease: Arc<SessionLease>,
    writer: Mutex<Box<dyn Write + Send>>,
    closer: Arc<dyn Fn() + Send + Sync>,
    next_frame_id: AtomicU64,
    /// Host mints odd ctx_ids (1, 3, 5, ...); guest mints even ctx_ids (2, 4, 6, ...).
    next_ctx_id: AtomicU64,
    next_blob_transfer_id: AtomicU64,
    next_control_req_id: AtomicU64,
    max_frame_bytes: usize,
    call_timeout: Option<Duration>,
    disposer_timeout: Duration,
    dead: AtomicBool,
    shutting_down: AtomicBool,
    active_frames: Arc<Mutex<HashMap<u64, FrameSink>>>,
    parked_calls: Mutex<HashMap<u64, std::thread::Thread>>,
    resources: Mutex<Resources>,
    pending_load_modules: Mutex<HashMap<u64, LoadModuleReplySender>>,
    log_sink: Option<LogSink>,
    on_disconnect: Option<DisconnectCallback>,
    shutdown_state: Mutex<ShutdownState>,
    shutdown_cv: Condvar,
    threads: Mutex<Vec<JoinHandle<()>>>,
    child: Mutex<Option<Child>>,
    pid: u32,
    exit_status: OnceLock<Option<std::process::ExitStatus>>,
    output: GuestOutput,
}

impl IpcSession {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        lease: Arc<SessionLease>,
        reader: Box<dyn Read + Send>,
        writer: Box<dyn Write + Send>,
        closer: Arc<dyn Fn() + Send + Sync>,
        child: Child,
        output: GuestOutput,
        max_frame_bytes: usize,
        call_timeout: Option<Duration>,
        disposer_timeout: Duration,
        log_sink: Option<LogSink>,
        on_disconnect: Option<DisconnectCallback>,
    ) -> io::Result<Arc<Self>> {
        let session = Arc::new(Self {
            lease,
            writer: Mutex::new(writer),
            closer,
            next_frame_id: AtomicU64::new(1),
            next_ctx_id: AtomicU64::new(1),
            next_blob_transfer_id: AtomicU64::new(1),
            next_control_req_id: AtomicU64::new(1),
            max_frame_bytes,
            call_timeout,
            disposer_timeout,
            dead: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            active_frames: Arc::new(Mutex::new(HashMap::new())),
            parked_calls: Mutex::new(HashMap::new()),
            resources: Mutex::new(Resources::default()),
            pending_load_modules: Mutex::new(HashMap::new()),
            log_sink,
            on_disconnect,
            shutdown_state: Mutex::new(ShutdownState {
                bye_received: false,
                reader_done: false,
            }),
            shutdown_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
            pid: child.id(),
            exit_status: OnceLock::new(),
            child: Mutex::new(Some(child)),
            output,
        });

        let launch = || -> io::Result<()> {
            let mut threads = session.threads.lock().unwrap();
            let (bg_tx, bg_rx) = mpsc::channel::<BackgroundHostCall>();
            let bg_session = Arc::clone(&session);
            threads.push(
                std::thread::Builder::new()
                    .name("yacordis-ipc-bg".to_owned())
                    .spawn(move || bg_worker_loop(bg_session, bg_rx))?,
            );
            let reader_session = Arc::clone(&session);
            threads.push(
                std::thread::Builder::new()
                    .name("yacordis-ipc-reader".to_owned())
                    .spawn(move || reader_loop(reader_session, reader, bg_tx, max_frame_bytes))?,
            );
            Ok(())
        };
        if let Err(err) = launch() {
            // No reader exists to observe a graceful shutdown.
            session.dead.store(true, Ordering::Release);
            session.shutdown(Duration::ZERO);
            return Err(err);
        }
        Ok(session)
    }

    /// Allocate a fresh odd context id and record it as the root of an `apply`
    /// execution.
    pub(crate) fn register_execution_context(&self, ctx: Context) -> u64 {
        let ctx_id = self.next_ctx_id.fetch_add(2, Ordering::Relaxed);
        self.resources.lock().unwrap().register(ctx_id, ctx, false);
        ctx_id
    }

    fn register_caller_context(self: &Arc<Self>, ctx: Context) -> (u64, CallerContextGuard) {
        let ctx_id = self.next_ctx_id.fetch_add(2, Ordering::Relaxed);
        self.resources.lock().unwrap().register(ctx_id, ctx, true);
        (
            ctx_id,
            CallerContextGuard {
                session: Arc::clone(self),
                ctx_id,
                registration: None,
            },
        )
    }

    pub(crate) fn release_execution(&self, ctx_id: u64) {
        // Drop staged buffers and release any read pins outside the table lock.
        let released = self.resources.lock().unwrap().release(ctx_id);
        drop(released);
    }

    // Serialize insertion with the disconnect sweep. A callback may have
    // entered setup before disconnect but finished after the sweep.
    fn track_effect(&self, ctx_id: u64, handle_id: u64, effect: EffectHandle) {
        let mut resources = self.resources.lock().unwrap();
        if self.dead.load(Ordering::Acquire) || !resources.contexts.contains_key(&ctx_id) {
            drop(resources);
            effect.dispose();
            return;
        }
        resources.insert_handle(ctx_id, handle_id, LifecycleHandle::Effect(effect));
    }

    fn track_caller_rpc(&self, callback_id: u64, revoke: Disposer) {
        let mut resources = self.resources.lock().unwrap();
        if self.dead.load(Ordering::Acquire) {
            drop(resources);
            revoke();
            return;
        }
        resources.caller_rpcs.insert(callback_id, revoke);
    }

    fn publish_child(
        &self,
        ctx_id: u64,
        handle_id: u64,
        mut child: PendingChild,
    ) -> Result<(), String> {
        let mut resources = self.resources.lock().unwrap();
        if self.dead.load(Ordering::Acquire) || !resources.contexts.contains_key(&ctx_id) {
            return Err("component installation outlived its context".to_owned());
        }
        resources.insert_handle(
            ctx_id,
            handle_id,
            LifecycleHandle::Fiber(child.0.take().unwrap()),
        );
        Ok(())
    }

    /// Release only callbacks backed by this guest. The caller owns its
    /// independent values. Child fibers use the regular fiber ownership path.
    /// Called after marking the session dead, never while holding a gate.
    pub(crate) fn revoke_caller_registrations(&self) {
        let (mut effects, rpcs) = {
            let mut resources = self.resources.lock().unwrap();
            let effects: Vec<_> = resources
                .handles
                .iter()
                .filter_map(|(&id, (root, handle))| match handle {
                    LifecycleHandle::Effect(effect)
                        if resources.executions.get(root)?.caller_leases > 0 =>
                    {
                        Some((id, effect.clone()))
                    }
                    _ => None,
                })
                .collect();
            (effects, std::mem::take(&mut resources.caller_rpcs))
        };
        // Dropping callbacks can release caller executions recursively.
        effects.sort_unstable_by_key(|(id, _)| std::cmp::Reverse(*id));
        for (_, effect) in effects {
            effect.dispose();
        }
        for revoke in rpcs.into_values() {
            revoke();
        }
    }

    fn context_entry(&self, ctx_id: u64) -> Option<ContextEntry> {
        self.resources
            .lock()
            .unwrap()
            .contexts
            .get(&ctx_id)
            .cloned()
    }

    pub(crate) fn resource_counts(&self) -> (usize, usize) {
        let resources = self.resources.lock().unwrap();
        (resources.contexts.len(), resources.handles.len())
    }

    fn transfers(&self, ctx_id: u64) -> Result<Arc<Mutex<Transfers>>, String> {
        self.resources.lock().unwrap().transfers(ctx_id)
    }

    fn emit_log(&self, level: i32, target: &str, message: &str) {
        if let Some(sink) = &self.log_sink {
            deliver_log(sink, level, target, message);
        } else {
            let label = match level {
                log_level::DEBUG => "DEBUG",
                log_level::INFO => "INFO",
                log_level::WARN => "WARN",
                _ => "ERROR",
            };
            let _ = writeln!(io::stderr(), "[{label}] [{target}] {message}");
        }
    }

    fn send_frame(&self, header: &Value, binary: &[u8]) -> io::Result<()> {
        let mut writer = self.writer.lock().unwrap();
        write_frame(&mut *writer, header, binary)
    }

    fn send_reply(
        &self,
        req_id: u64,
        ok: bool,
        value: Option<Value>,
        error: Option<String>,
        binary: &[u8],
    ) {
        if self.dead.load(Ordering::Acquire) {
            return;
        }
        let mut header = json!({
            "type": "host_reply",
            "req_id": req_id,
            "ok": ok,
        });
        if let Some(v) = value {
            header["value"] = v;
        }
        if let Some(err) = error {
            header["error"] = Value::String(err);
        }
        let _ = self.send_frame(&header, binary);
    }

    pub(crate) fn send_cancel_context(&self, ctx_id: u64) {
        if self.dead.load(Ordering::Acquire) {
            return;
        }
        let msg = json!({
            "type": "cancel",
            "ctx_id": ctx_id,
        });
        let _ = self.send_frame(&msg, &[]);
    }

    pub(crate) fn send_cancel_frame(&self, frame_id: u64) {
        if self.dead.load(Ordering::Acquire) {
            return;
        }
        let msg = json!({
            "type": "cancel",
            "frame_id": frame_id,
        });
        let _ = self.send_frame(&msg, &[]);
    }

    pub(crate) fn is_alive(&self) -> bool {
        !self.dead.load(Ordering::Acquire) && !self.lease.is_closed()
    }

    /// Ask a multi-module guest worker to dynamically import `entry_path` and
    /// return its registered `(callback_id, ComponentManifest)`.
    pub(crate) fn load_module(
        &self,
        entry_path: &Path,
    ) -> Result<(GuestCallback, ComponentManifest), IpcError> {
        if self.dead.load(Ordering::Acquire) {
            return Err(IpcError::Protocol(
                "component process disconnected".to_owned(),
            ));
        }

        let req_id = self.next_control_req_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        self.pending_load_modules.lock().unwrap().insert(req_id, tx);
        if self.dead.load(Ordering::Acquire) {
            self.pending_load_modules.lock().unwrap().remove(&req_id);
            return Err(IpcError::Protocol(
                "component process disconnected".to_owned(),
            ));
        }

        let req = json!({
            "type": "load_module",
            "req_id": req_id,
            "entry": entry_path.to_string_lossy(),
        });
        if let Err(err) = self.send_frame(&req, &[]) {
            self.pending_load_modules.lock().unwrap().remove(&req_id);
            return Err(IpcError::Transport(err));
        }

        let timeout = self.call_timeout.unwrap_or(Duration::from_secs(30));
        // A zero module timeout still accepts a reply already in the queue.
        let reply = if timeout.is_zero() {
            rx.recv_timeout(Duration::ZERO)
        } else {
            recv_until(&rx, deadline_after(timeout))
        };
        match reply {
            Ok(Ok(pair)) => Ok(pair),
            Ok(Err(message)) => Err(IpcError::Protocol(message)),
            Err(RecvTimeoutError::Timeout) => {
                self.pending_load_modules.lock().unwrap().remove(&req_id);
                Err(IpcError::Protocol(format!(
                    "load_module `{}` timed out after {timeout:?}",
                    entry_path.display()
                )))
            }
            Err(RecvTimeoutError::Disconnected) => Err(IpcError::Protocol(
                "component process disconnected during load_module".to_owned(),
            )),
        }
    }

    pub(crate) fn send_drop_callback(&self, callback_id: u64) {
        if self.dead.load(Ordering::Acquire) || self.lease.is_closed() {
            return;
        }
        let msg = json!({
            "type": "drop_callback",
            "callback_id": callback_id,
        });
        let _ = self.send_frame(&msg, &[]);
    }

    /// Invoke a guest callback with call-stack tunneling on the calling thread.
    ///
    /// Host calls tagged with this `frame_id` execute directly on the calling
    /// Rust thread so `yacordis`'s thread-local `EffectScope` collects nested
    /// registrations and atomic rollbacks identically to native components.
    pub(crate) fn invoke(
        self: &Arc<Self>,
        kind: &'static str,
        callback_id: u64,
        ctx_id: u64,
        caller_ctx_id: Option<u64>,
        args: &Value,
    ) -> Invocation {
        let Some(_gate) = self.lease.enter(kind) else {
            return Invocation::Failed("component host is unloaded".to_owned());
        };
        if self.dead.load(Ordering::Acquire) {
            return Invocation::Failed("component process disconnected".to_owned());
        }

        let frame_id = self.next_frame_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel::<FrameEvent>();
        self.active_frames
            .lock()
            .unwrap()
            .insert(frame_id, FrameSink::Sync(tx));
        let _guard = ActiveFrameGuard {
            active_frames: Arc::clone(&self.active_frames),
            frame_id,
        };
        if self.dead.load(Ordering::Acquire) {
            return Invocation::Failed("component process disconnected".to_owned());
        }

        let mut blob_frame = BlobFrame::enter();
        let mut request = json!({
            "type": "invoke",
            "frame_id": frame_id,
            "kind": kind,
            "callback_id": callback_id,
            "ctx_id": ctx_id,
            "args": args,
        });
        if let Some(cid) = caller_ctx_id {
            request["caller_ctx_id"] = Value::from(cid);
        }
        if let Err(err) = self.send_frame(&request, &[]) {
            return Invocation::Failed(format!("failed to send invoke frame: {err}"));
        }

        let timeout = if kind == "disposer" {
            Some(self.disposer_timeout)
        } else {
            self.call_timeout
        };
        let deadline = timeout.and_then(deadline_after);

        loop {
            let received = recv_until(&rx, deadline);
            match received {
                Ok(FrameEvent::HostCall(call)) => {
                    self.handle_host_call(call, deadline);
                }
                Ok(FrameEvent::InvokeResult(result)) => {
                    if !result.ok {
                        let message = result
                            .error
                            .unwrap_or_else(|| format!("guest {kind} callback failed"));
                        return Invocation::Failed(message);
                    }
                    if let Some(mut returned) = result.disposers {
                        let disposers = returned
                            .ids
                            .drain(..)
                            .filter_map(|disposer_id| {
                                let cb =
                                    GuestCallback::registered(self, disposer_id, ctx_id).ok()?;
                                let session = Arc::clone(self);
                                Some(Box::new(move || {
                                    if session.dead.load(Ordering::Acquire) {
                                        return;
                                    }
                                    if let Invocation::Failed(err) = session.invoke(
                                        "disposer",
                                        cb.id(),
                                        ctx_id,
                                        None,
                                        &Value::Null,
                                    ) {
                                        session.emit_log(
                                            log_level::WARN,
                                            "yacordis/ipc",
                                            &format!("disposer failed: {err}"),
                                        );
                                    }
                                }) as Disposer)
                            })
                            .collect();
                        return Invocation::Disposers(disposers);
                    }
                    if result.bailed {
                        blob_frame.keep_returned(result.value.as_ref());
                    }
                    return Invocation::Ok {
                        bailed: result.bailed,
                        value: result.value,
                    };
                }
                Ok(FrameEvent::Disconnected(reason)) => {
                    return Invocation::Failed(reason);
                }
                Ok(FrameEvent::TimedOut) | Err(RecvTimeoutError::Timeout) => {
                    self.send_cancel_frame(frame_id);
                    return Invocation::Failed(format!(
                        "IPC {kind} timed out after {:?}",
                        timeout.unwrap_or_default()
                    ));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Invocation::Failed("IPC frame channel closed".to_owned());
                }
            }
        }
    }

    /// Non-blocking async counterpart of [`IpcSession::invoke`].
    ///
    /// Multiplexes host calls and invoke results cooperatively over
    /// [`AsyncFrameChannel`] without blocking any executor thread. Dropping the
    /// returned future before completion sends `{ "type": "cancel", "frame_id" }`
    /// to the guest.
    pub(crate) fn invoke_async(
        self: &Arc<Self>,
        kind: &'static str,
        callback_id: u64,
        ctx_id: u64,
        caller_ctx_id: Option<u64>,
        args: Value,
        ctx_override: Option<(u64, Context)>,
    ) -> BoxFuture<'static, AsyncInvocation> {
        let session = Arc::clone(self);
        Box::pin(async move {
            let Some(_gate) = session.lease.enter_owned(kind) else {
                return AsyncInvocation::Failed("component host is unloaded".to_owned());
            };
            if session.dead.load(Ordering::Acquire) {
                return AsyncInvocation::Failed("component process disconnected".to_owned());
            }

            let frame_id = session.next_frame_id.fetch_add(1, Ordering::Relaxed);
            let ch = AsyncFrameChannel::new();
            session
                .active_frames
                .lock()
                .unwrap()
                .insert(frame_id, FrameSink::Async(Arc::clone(&ch)));
            let mut guard = AsyncFrameGuard {
                session: Arc::clone(&session),
                frame_id,
                channel: Arc::clone(&ch),
                finished: false,
            };
            if session.dead.load(Ordering::Acquire) {
                guard.disarm();
                return AsyncInvocation::Failed("component process disconnected".to_owned());
            }
            let mut blob_tracker = AsyncBlobTracker::default();

            let mut request = json!({
                "type": "invoke",
                "frame_id": frame_id,
                "kind": kind,
                "callback_id": callback_id,
                "ctx_id": ctx_id,
                "args": args,
            });
            if let Some(cid) = caller_ctx_id {
                request["caller_ctx_id"] = Value::from(cid);
            }
            let timeout = if kind == "disposer" {
                Some(session.disposer_timeout)
            } else {
                session.call_timeout
            };
            let _deadline = match TimeoutWheel::schedule(timeout, &ch) {
                Ok(registration) => registration,
                Err(err) => {
                    guard.disarm();
                    return AsyncInvocation::Failed(format!(
                        "failed to schedule IPC timeout: {err}"
                    ));
                }
            };
            if let Err(err) = session.send_frame(&request, &[]) {
                guard.disarm();
                return AsyncInvocation::Failed(format!("failed to send invoke frame: {err}"));
            }

            loop {
                match ch.recv().await {
                    Some(FrameEvent::HostCall(call)) => {
                        ch.run_nested(session.handle_host_call_async(
                            call,
                            ctx_override.clone(),
                            Some(&mut blob_tracker),
                        ))
                        .await;
                    }
                    Some(FrameEvent::InvokeResult(result)) => {
                        guard.disarm();
                        if !result.ok {
                            blob_tracker.settle(None);
                            let message = result
                                .error
                                .unwrap_or_else(|| format!("guest {kind} callback failed"));
                            return AsyncInvocation::Failed(message);
                        }
                        if let Some(mut returned) = result.disposers {
                            blob_tracker.settle(None);
                            let disposers = returned
                                .ids
                                .drain(..)
                                .filter_map(|disposer_id| {
                                    let cb = Arc::new(
                                        GuestCallback::registered(&session, disposer_id, ctx_id)
                                            .ok()?,
                                    );
                                    let disp_session = Arc::clone(&session);
                                    Some(Box::new(move || {
                                        let cb = Arc::clone(&cb);
                                        let disp_session = Arc::clone(&disp_session);
                                        Box::pin(async move {
                                            if disp_session.dead.load(Ordering::Acquire) {
                                                return;
                                            }
                                            if let AsyncInvocation::Failed(err) = disp_session
                                                .invoke_async(
                                                    "disposer",
                                                    cb.id(),
                                                    ctx_id,
                                                    None,
                                                    Value::Null,
                                                    None,
                                                )
                                                .await
                                            {
                                                disp_session.emit_log(
                                                    log_level::WARN,
                                                    "yacordis/ipc",
                                                    &format!("async disposer failed: {err}"),
                                                );
                                            }
                                        })
                                            as BoxFuture<'static, ()>
                                    }) as AsyncDisposer)
                                })
                                .collect();
                            return AsyncInvocation::Disposers(disposers);
                        }
                        if result.bailed {
                            blob_tracker.settle(result.value.as_ref());
                        } else {
                            blob_tracker.settle(None);
                        }
                        return AsyncInvocation::Ok {
                            bailed: result.bailed,
                            value: result.value,
                        };
                    }
                    Some(FrameEvent::Disconnected(reason)) => {
                        guard.disarm();
                        return AsyncInvocation::Failed(reason);
                    }
                    Some(FrameEvent::TimedOut) => {
                        guard.disarm();
                        session.send_cancel_frame(frame_id);
                        return AsyncInvocation::Failed(format!(
                            "IPC {kind} timed out after {:?}",
                            timeout.unwrap_or_default()
                        ));
                    }
                    None => {
                        guard.disarm();
                        return AsyncInvocation::Failed("IPC frame channel closed".to_owned());
                    }
                }
            }
        })
    }

    /// Non-blocking async counterpart of [`IpcSession::invoke_middleware`].
    pub(crate) fn invoke_middleware_async(
        self: &Arc<Self>,
        callback_id: u64,
        ctx_id: u64,
        caller_ctx_id: u64,
        value: Value,
        next: AsyncNext<Value>,
    ) -> BoxFuture<'static, Result<Value, CordisError>> {
        let session = Arc::clone(self);
        Box::pin(async move {
            let Some(_gate) = session.lease.enter_owned("middleware") else {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "component host is unloaded",
                )));
            };
            if session.dead.load(Ordering::Acquire) {
                return Err(CordisError::ComponentError(ComponentError::new(
                    "component process disconnected",
                )));
            }

            let frame_id = session.next_frame_id.fetch_add(1, Ordering::Relaxed);
            let ch = AsyncFrameChannel::new();
            session
                .active_frames
                .lock()
                .unwrap()
                .insert(frame_id, FrameSink::Async(Arc::clone(&ch)));
            let mut guard = AsyncFrameGuard {
                session: Arc::clone(&session),
                frame_id,
                channel: Arc::clone(&ch),
                finished: false,
            };
            if session.dead.load(Ordering::Acquire) {
                guard.disarm();
                return Err(CordisError::ComponentError(ComponentError::new(
                    "component process disconnected",
                )));
            }
            let mut blob_tracker = AsyncBlobTracker::default();

            let request = json!({
                "type": "invoke",
                "frame_id": frame_id,
                "kind": "middleware",
                "callback_id": callback_id,
                "ctx_id": ctx_id,
                "caller_ctx_id": caller_ctx_id,
                "args": value,
            });
            let _deadline = TimeoutWheel::schedule(session.call_timeout, &ch).map_err(|err| {
                guard.disarm();
                ComponentError::new(format!("failed to schedule IPC timeout: {err}"))
            })?;
            if let Err(err) = session.send_frame(&request, &[]) {
                guard.disarm();
                return Err(CordisError::ComponentError(ComponentError::new(format!(
                    "failed to send middleware invoke frame: {err}"
                ))));
            }

            let mut next_slot = Some(next);
            loop {
                match ch.recv().await {
                    Some(FrameEvent::HostCall(call)) if call.op == "middleware_next" => {
                        let req_id = call.req_id;
                        let next_val = call.params.get("value").cloned().unwrap_or(Value::Null);
                        match next_slot.take() {
                            Some(next_fn) => {
                                let next = async move { next_fn.call(next_val).await };
                                match ch.run_nested(next).await {
                                    Some(Ok(out)) => {
                                        session.send_reply(req_id, true, Some(out), None, &[])
                                    }
                                    Some(Err(err)) => session.send_reply(
                                        req_id,
                                        false,
                                        None,
                                        Some(err.to_string()),
                                        &[],
                                    ),
                                    None => continue,
                                }
                            }
                            None => session.send_reply(
                                req_id,
                                false,
                                None,
                                Some("middleware next() may only be called once".to_owned()),
                                &[],
                            ),
                        }
                    }
                    Some(FrameEvent::HostCall(call)) => {
                        ch.run_nested(session.handle_host_call_async(
                            call,
                            None,
                            Some(&mut blob_tracker),
                        ))
                        .await;
                    }
                    Some(FrameEvent::InvokeResult(result)) => {
                        guard.disarm();
                        if result.ok {
                            blob_tracker.settle(result.value.as_ref());
                            return Ok(result.value.unwrap_or(Value::Null));
                        }
                        blob_tracker.settle(None);
                        let message = result
                            .error
                            .unwrap_or_else(|| "guest middleware callback failed".to_owned());
                        return Err(CordisError::ComponentError(ComponentError::new(message)));
                    }
                    Some(FrameEvent::Disconnected(reason)) => {
                        guard.disarm();
                        return Err(CordisError::ComponentError(ComponentError::new(reason)));
                    }
                    Some(FrameEvent::TimedOut) => {
                        guard.disarm();
                        session.send_cancel_frame(frame_id);
                        return Err(CordisError::ComponentError(ComponentError::new(format!(
                            "IPC middleware timed out after {:?}",
                            session.call_timeout.unwrap_or_default()
                        ))));
                    }
                    None => {
                        guard.disarm();
                        return Err(CordisError::ComponentError(ComponentError::new(
                            "IPC frame channel closed",
                        )));
                    }
                }
            }
        })
    }

    /// Invoke a guest middleware callback while keeping the borrowed `next`
    /// continuation on the calling Rust stack frame.
    pub(crate) fn invoke_middleware<N>(
        self: &Arc<Self>,
        callback_id: u64,
        ctx_id: u64,
        caller_ctx_id: u64,
        value: Value,
        next: N,
    ) -> Result<Value, CordisError>
    where
        N: FnOnce(Value) -> Result<Value, CordisError>,
    {
        let Some(_gate) = self.lease.enter("middleware") else {
            return Err(CordisError::ComponentError(ComponentError::new(
                "component host is unloaded",
            )));
        };
        if self.dead.load(Ordering::Acquire) {
            return Err(CordisError::ComponentError(ComponentError::new(
                "component process disconnected",
            )));
        }

        let frame_id = self.next_frame_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel::<FrameEvent>();
        self.active_frames
            .lock()
            .unwrap()
            .insert(frame_id, FrameSink::Sync(tx));
        let _guard = ActiveFrameGuard {
            active_frames: Arc::clone(&self.active_frames),
            frame_id,
        };
        if self.dead.load(Ordering::Acquire) {
            return Err(CordisError::ComponentError(ComponentError::new(
                "component process disconnected",
            )));
        }

        let mut blob_frame = BlobFrame::enter();
        let request = json!({
            "type": "invoke",
            "frame_id": frame_id,
            "kind": "middleware",
            "callback_id": callback_id,
            "ctx_id": ctx_id,
            "caller_ctx_id": caller_ctx_id,
            "args": value,
        });
        if let Err(err) = self.send_frame(&request, &[]) {
            return Err(CordisError::ComponentError(ComponentError::new(format!(
                "failed to send middleware invoke frame: {err}"
            ))));
        }

        let deadline = self.call_timeout.and_then(deadline_after);
        let mut next_slot = Some(next);
        loop {
            let received = recv_until(&rx, deadline);
            match received {
                Ok(FrameEvent::HostCall(call)) if call.op == "middleware_next" => {
                    let req_id = call.req_id;
                    let next_val = call.params.get("value").cloned().unwrap_or(Value::Null);
                    match next_slot.take() {
                        Some(next_fn) => match next_fn(next_val) {
                            Ok(out) => self.send_reply(req_id, true, Some(out), None, &[]),
                            Err(err) => {
                                self.send_reply(req_id, false, None, Some(err.to_string()), &[])
                            }
                        },
                        None => self.send_reply(
                            req_id,
                            false,
                            None,
                            Some("middleware next() may only be called once".to_owned()),
                            &[],
                        ),
                    }
                }
                Ok(FrameEvent::HostCall(call)) => {
                    self.handle_host_call(call, deadline);
                }
                Ok(FrameEvent::InvokeResult(result)) => {
                    if result.ok {
                        blob_frame.keep_returned(result.value.as_ref());
                        return Ok(result.value.unwrap_or(Value::Null));
                    }
                    let message = result
                        .error
                        .unwrap_or_else(|| "guest middleware callback failed".to_owned());
                    return Err(CordisError::ComponentError(ComponentError::new(message)));
                }
                Ok(FrameEvent::Disconnected(reason)) => {
                    return Err(CordisError::ComponentError(ComponentError::new(reason)));
                }
                Ok(FrameEvent::TimedOut) | Err(RecvTimeoutError::Timeout) => {
                    self.send_cancel_frame(frame_id);
                    return Err(CordisError::ComponentError(ComponentError::new(format!(
                        "IPC middleware timed out after {:?}",
                        self.call_timeout.unwrap_or_default()
                    ))));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(CordisError::ComponentError(ComponentError::new(
                        "IPC frame channel closed",
                    )));
                }
            }
        }
    }

    fn handle_host_call(self: &Arc<Self>, call: HostCall, deadline: Option<Instant>) {
        let req_id = call.req_id;
        let outcome = self.execute_host_call_with_ctx(call, None, deadline);
        // Let the outer loop send cancellation instead of racing it with
        // an error reply for an interrupted host call.
        if self.dead.load(Ordering::Acquire) || deadline.is_some_and(|d| d <= Instant::now()) {
            return;
        }
        match outcome {
            Ok((value, binary)) => self.send_reply(req_id, true, Some(value), None, &binary),
            Err(error) => self.send_reply(req_id, false, None, Some(error), &[]),
        }
    }

    async fn handle_host_call_async(
        self: &Arc<Self>,
        call: HostCall,
        ctx_override: Option<(u64, Context)>,
        blob_tracker: Option<&mut AsyncBlobTracker>,
    ) {
        let req_id = call.req_id;
        let is_blob_mint = matches!(call.op.as_str(), "blob_write" | "blob_write_finish");
        match self.execute_host_call_async(call, ctx_override).await {
            Ok((value, binary)) => {
                if is_blob_mint {
                    if let (Some(tracker), Some(id)) =
                        (blob_tracker, value.get("$blob").and_then(Value::as_u64))
                    {
                        tracker.record(id);
                    }
                }
                self.send_reply(req_id, true, Some(value), None, &binary);
            }
            Err(error) => self.send_reply(req_id, false, None, Some(error), &[]),
        }
    }

    async fn execute_host_call_async(
        self: &Arc<Self>,
        call: HostCall,
        ctx_override: Option<(u64, Context)>,
    ) -> Result<(Value, Vec<u8>), String> {
        if self.dead.load(Ordering::Acquire) {
            return Err("component process disconnected".to_owned());
        }
        let op = call.op.as_str();

        match op {
            "dispose_handle" => {
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "dispose_handle requires numeric `handle_id`".to_owned())?;
                let removed = self.resources.lock().unwrap().take_handle(handle_id);
                let disposed = match removed {
                    Some(LifecycleHandle::Effect(effect)) => {
                        effect.dispose_async().await;
                        true
                    }
                    Some(LifecycleHandle::Fiber(fiber)) => fiber.dispose_async().await,
                    None => false,
                };
                return Ok((Value::Bool(disposed), Vec::new()));
            }
            "fiber_dispose" => {
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "fiber_dispose requires numeric `handle_id`".to_owned())?;
                let removed = self.resources.lock().unwrap().take_handle(handle_id);
                let disposed = match removed {
                    Some(LifecycleHandle::Fiber(fiber)) => fiber.dispose_async().await,
                    Some(LifecycleHandle::Effect(effect)) => {
                        effect.dispose_async().await;
                        true
                    }
                    None => false,
                };
                return Ok((Value::Bool(disposed), Vec::new()));
            }
            "fiber_update" => {
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "fiber_update requires numeric `handle_id`".to_owned())?;
                let config = call.params.get("config").cloned().unwrap_or(Value::Null);
                let fiber = {
                    let handles = self.resources.lock().unwrap();
                    match handles.get(&handle_id) {
                        Some(LifecycleHandle::Fiber(fiber)) => fiber.clone(),
                        _ => return Err(format!("unknown fiber handle `{handle_id}`")),
                    }
                };
                fiber
                    .update_async(config)
                    .await
                    .map_err(|err| err.to_string())?;
                return Ok((Value::Null, Vec::new()));
            }
            "fiber_set_inject" => {
                let inject_val = call.params.get("inject").cloned().unwrap_or(Value::Null);
                let (required, optional) =
                    parse_inject(&inject_val).map_err(|err| err.to_string())?;
                let mut inject = Inject::none();
                for name in required {
                    inject = inject.req(name);
                }
                for name in optional {
                    inject = inject.opt(name);
                }
                let handle_id = call.params.get("handle_id").and_then(Value::as_u64);
                let fiber = match handle_id {
                    Some(id) if id != 0 => {
                        let handles = self.resources.lock().unwrap();
                        match handles.get(&id) {
                            Some(LifecycleHandle::Fiber(fiber)) => fiber.clone(),
                            _ => return Err(format!("unknown fiber handle `{id}`")),
                        }
                    }
                    _ => {
                        let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                        ctx.fiber()
                    }
                };
                fiber
                    .set_inject_async(inject)
                    .await
                    .map_err(|err| err.to_string())?;
                return Ok((Value::Null, Vec::new()));
            }
            "serial" | "bail" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                return match ctx.serial(&name, &args).await {
                    Some(value) => Ok((json!({ "bailed": true, "value": value }), Vec::new())),
                    None => Ok((json!({ "bailed": false, "value": null }), Vec::new())),
                };
            }
            "parallel" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                ctx.parallel(&name, &args).await;
                return Ok((Value::Null, Vec::new()));
            }
            "call_rpc" | "call_rpc_positional" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                return call.invoke_rpc(&ctx).await;
            }
            "waterfall" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                let scope = call.params["scope"].as_str().unwrap_or("global");
                let name = required_str(&call.params, "name")?;
                let init = call.params.get("init").cloned().unwrap_or(Value::Null);
                let result = if scope == "fiber" {
                    ctx.fiber_events()
                        .waterfall_async(&name, init, |v| v)
                        .await
                        .map_err(|err| err.to_string())?
                } else {
                    ctx.waterfall_async(&name, init, |v| v)
                        .await
                        .map_err(|err| err.to_string())?
                };
                return Ok((result, Vec::new()));
            }
            "effect" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                let label = call.params["label"]
                    .as_str()
                    .unwrap_or("ipc-effect")
                    .to_owned();
                let callback_id = call.params["callback_id"]
                    .as_u64()
                    .ok_or_else(|| "effect requires numeric `callback_id`".to_owned())?;
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "effect requires numeric `handle_id`".to_owned())?;
                let cb = GuestCallback::registered(self, callback_id, call.ctx_id)?;
                let session = Arc::clone(self);
                let effect_ctx_id = call.ctx_id;
                let handle = ctx
                    .effect_async(label, move |inner_ctx| async move {
                        let outcome = session
                            .invoke_async(
                                "effect",
                                cb.id(),
                                effect_ctx_id,
                                None,
                                Value::Null,
                                Some((effect_ctx_id, inner_ctx)),
                            )
                            .await;
                        match outcome {
                            AsyncInvocation::Disposers(disposers) => {
                                Ok(EffectOutcome::AsyncMany(disposers))
                            }
                            AsyncInvocation::Ok { .. } => Ok(cb.empty_effect()),
                            AsyncInvocation::Failed(message) => Err(message.into()),
                        }
                    })
                    .await
                    .map_err(|err| err.to_string())?;
                self.track_effect(call.ctx_id, handle_id, handle);
                return Ok((Value::Null, Vec::new()));
            }
            "component" => {
                let ctx = self.resolve_ctx(call.ctx_id, ctx_override.as_ref())?;
                let manifest_val = call
                    .params
                    .get("manifest")
                    .ok_or_else(|| "component requires `manifest`".to_owned())?;
                let manifest = parse_manifest(manifest_val).map_err(|err| err.to_string())?;
                let callback_id = call.params["callback_id"]
                    .as_u64()
                    .ok_or_else(|| "component requires numeric `callback_id`".to_owned())?;
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "component requires numeric `handle_id`".to_owned())?;
                let config = call.params.get("config").cloned().unwrap_or(Value::Null);
                let child = IpcComponent::create_child(
                    manifest.name.clone(),
                    inject_of(&manifest),
                    manifest.provides.clone(),
                    Arc::clone(self),
                    GuestCallback::registered(self, callback_id, call.ctx_id)?,
                    Arc::clone(&self.lease),
                );
                let handle = ctx
                    .component_dyn(child, config)
                    .map_err(|err| err.to_string())?;
                let fiber_id = handle.id();
                let settled = handle.settled();
                let pending = PendingChild(Some(handle));
                let snapshot = settled.await;
                let state = snapshot.state.as_str();
                self.publish_child(call.ctx_id, handle_id, pending)?;
                return Ok((json!({ "fiber_id": fiber_id, "state": state }), Vec::new()));
            }
            _ => {}
        }

        self.execute_host_call_with_ctx(call, ctx_override.as_ref(), None)
    }

    fn resolve_ctx(
        &self,
        ctx_id: u64,
        ctx_override: Option<&(u64, Context)>,
    ) -> Result<Context, String> {
        if let Some((override_id, override_ctx)) = ctx_override {
            if *override_id == ctx_id {
                return Ok(override_ctx.clone());
            }
        }
        self.context_entry(ctx_id)
            .map(|entry| entry.ctx)
            .ok_or_else(|| format!("unknown or disposed context id `{ctx_id}`"))
    }

    /// Keep synchronous tunneling on the caller's thread, including the
    /// dynamic effect scope, but interrupt a parked wait on exit or deadline.
    fn wait_host<F: Future>(
        &self,
        frame_id: u64,
        deadline: Option<Instant>,
        fut: F,
    ) -> Result<F::Output, String> {
        let mut fut = std::pin::pin!(fut);
        let thread = std::thread::current();
        let waker = Waker::from(Arc::new(SyncThreadWaker(thread.clone())));
        let mut cx = TaskContext::from_waker(&waker);
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return Ok(out);
        }
        self.parked_calls.lock().unwrap().insert(frame_id, thread);
        let _parked = ParkedCall {
            waiters: &self.parked_calls,
            frame_id,
        };
        loop {
            // Recheck *after* registration. An unpark before park is retained.
            if self.dead.load(Ordering::Acquire) {
                return Err("component process disconnected".into());
            }
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err("IPC invocation timed out".into());
                }
                std::thread::park_timeout(remaining.min(MAX_WAIT_SLICE));
            } else {
                std::thread::park();
            }
            if self.dead.load(Ordering::Acquire) || deadline.is_some_and(|d| d <= Instant::now()) {
                continue;
            }
            if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
                return Ok(out);
            }
        }
    }

    fn execute_host_call_with_ctx(
        self: &Arc<Self>,
        call: HostCall,
        ctx_override: Option<&(u64, Context)>,
        deadline: Option<Instant>,
    ) -> Result<(Value, Vec<u8>), String> {
        if self.dead.load(Ordering::Acquire) {
            return Err("component process disconnected".to_owned());
        }
        let op = call.op.as_str();

        if op == "log" {
            let level = call.params["level"]
                .as_i64()
                .unwrap_or(log_level::INFO as i64) as i32;
            let target = call.params["target"].as_str().unwrap_or("yacordis/ipc");
            let message = call.params["message"].as_str().unwrap_or("");
            self.emit_log(level, target, message);
            return Ok((Value::Null, Vec::new()));
        }

        if op == "blob_release" {
            let handle = call.params["handle"]
                .as_u64()
                .ok_or_else(|| "blob_release requires numeric `handle`".to_owned())?;
            return Ok((Value::Bool(blobs::release(handle)), Vec::new()));
        }

        if op == "blob_write_abort" {
            let upload_id = call.params["upload_id"]
                .as_u64()
                .ok_or_else(|| "blob_write_abort requires numeric `upload_id`".to_owned())?;
            if let Ok(transfers) = self.transfers(call.ctx_id) {
                transfers.lock().unwrap().uploads.remove(&upload_id);
            }
            return Ok((Value::Null, Vec::new()));
        }

        if op == "blob_read_abort" {
            let read_id = call.params["read_id"]
                .as_u64()
                .ok_or_else(|| "blob_read_abort requires numeric `read_id`".to_owned())?;
            if let Ok(transfers) = self.transfers(call.ctx_id) {
                let removed = transfers.lock().unwrap().reads.remove(&read_id);
                drop(removed);
            }
            return Ok((Value::Null, Vec::new()));
        }

        if op == "dispose_handle" {
            let handle_id = call.params["handle_id"]
                .as_u64()
                .ok_or_else(|| "dispose_handle requires numeric `handle_id`".to_owned())?;
            let removed = self.resources.lock().unwrap().take_handle(handle_id);
            let disposed = match removed {
                Some(LifecycleHandle::Effect(effect)) => {
                    effect.dispose();
                    true
                }
                Some(LifecycleHandle::Fiber(fiber)) => fiber.dispose(),
                None => false,
            };
            return Ok((Value::Bool(disposed), Vec::new()));
        }

        if op == "fiber_dispose" {
            let handle_id = call.params["handle_id"]
                .as_u64()
                .ok_or_else(|| "fiber_dispose requires numeric `handle_id`".to_owned())?;
            let removed = self.resources.lock().unwrap().take_handle(handle_id);
            let disposed = match removed {
                Some(LifecycleHandle::Fiber(fiber)) => fiber.dispose(),
                Some(LifecycleHandle::Effect(effect)) => {
                    effect.dispose();
                    true
                }
                None => false,
            };
            return Ok((Value::Bool(disposed), Vec::new()));
        }

        if op == "fiber_update" {
            let handle_id = call.params["handle_id"]
                .as_u64()
                .ok_or_else(|| "fiber_update requires numeric `handle_id`".to_owned())?;
            let config = call.params.get("config").cloned().unwrap_or(Value::Null);
            let fiber = {
                let handles = self.resources.lock().unwrap();
                match handles.get(&handle_id) {
                    Some(LifecycleHandle::Fiber(fiber)) => fiber.clone(),
                    _ => return Err(format!("unknown fiber handle `{handle_id}`")),
                }
            };
            fiber.update(config).map_err(|err| err.to_string())?;
            return Ok((Value::Null, Vec::new()));
        }

        if op == "fiber_state" {
            let handle_id = call.params["handle_id"]
                .as_u64()
                .ok_or_else(|| "fiber_state requires numeric `handle_id`".to_owned())?;
            let state = {
                let handles = self.resources.lock().unwrap();
                match handles.get(&handle_id) {
                    Some(LifecycleHandle::Fiber(fiber)) => fiber.state(),
                    _ => FiberState::Disposed,
                }
            };
            let label = state.as_str();
            return Ok((Value::String(label.to_owned()), Vec::new()));
        }

        if op == "fiber_set_inject" {
            let inject_val = call.params.get("inject").cloned().unwrap_or(Value::Null);
            let (required, optional) = parse_inject(&inject_val).map_err(|err| err.to_string())?;
            let mut inject = Inject::none();
            for name in required {
                inject = inject.req(name);
            }
            for name in optional {
                inject = inject.opt(name);
            }
            let handle_id = call.params.get("handle_id").and_then(Value::as_u64);
            let fiber = match handle_id {
                Some(id) if id != 0 => {
                    let handles = self.resources.lock().unwrap();
                    match handles.get(&id) {
                        Some(LifecycleHandle::Fiber(fiber)) => fiber.clone(),
                        _ => return Err(format!("unknown fiber handle `{id}`")),
                    }
                }
                _ => self.resolve_ctx(call.ctx_id, ctx_override)?.fiber(),
            };
            fiber.set_inject(inject).map_err(|err| err.to_string())?;
            return Ok((Value::Null, Vec::new()));
        }

        if op == "middleware_next" {
            return Err(
                "middleware_next called outside an active middleware invocation".to_owned(),
            );
        }

        let ctx = self.resolve_ctx(call.ctx_id, ctx_override)?;

        match op {
            "set" if call.params.get("rpc_callback_id").is_none() => {
                let name = required_str(&call.params, "name")?;
                let value = call.params.get("value").cloned().unwrap_or(Value::Null);
                ctx.set(&name, Arc::new(value))
                    .map_err(|err| err.to_string())?;
                Ok((Value::Null, Vec::new()))
            }
            "intercept" => {
                let name = required_str(&call.params, "name")?;
                let value = call.params.get("value").cloned().unwrap_or(Value::Null);
                ctx.intercept(&name, value).map_err(|err| err.to_string())?;
                Ok((Value::Null, Vec::new()))
            }
            "get" => {
                let name = required_str(&call.params, "name")?;
                let found = ctx
                    .get_raw(&name)
                    .and_then(|any| any.downcast::<Value>().ok());
                match found {
                    Some(val) => Ok((json!({ "found": true, "value": *val }), Vec::new())),
                    None => Ok((json!({ "found": false, "value": null }), Vec::new())),
                }
            }
            "has" => {
                let name = required_str(&call.params, "name")?;
                Ok((Value::Bool(ctx.has(&name)), Vec::new()))
            }
            "isolate" => {
                let name = required_str(&call.params, "name")?;
                let new_ctx_id = call.params["new_ctx_id"]
                    .as_u64()
                    .ok_or_else(|| "isolate requires numeric `new_ctx_id`".to_owned())?;
                let mut resources = self.resources.lock().unwrap();
                let derived = match call.params.get("label_id") {
                    Some(value) => ctx.isolate_with(&name, resources.isolate_label(value)?),
                    None => ctx.isolate(&name),
                };
                resources.derive(call.ctx_id, new_ctx_id, derived)?;
                Ok((Value::Null, Vec::new()))
            }
            "on" | "once" | "set" => {
                let name = required_str(&call.params, "name")?;
                let callback_key = if op == "set" {
                    "rpc_callback_id"
                } else {
                    "callback_id"
                };
                let callback_id = call.params[callback_key]
                    .as_u64()
                    .ok_or_else(|| format!("{op} requires numeric `{callback_key}`"))?;
                let cb = Arc::new(GuestCallback::registered(self, callback_id, call.ctx_id)?);
                let caller_rpc = cb.caller.is_some();
                let cb_sync = Arc::clone(&cb);
                let cb_async = cb;
                let session_sync = Arc::clone(self);
                let session_async = Arc::clone(self);
                let listener_ctx_id = call.ctx_id;
                let listener_name_sync = name.clone();
                let listener_name_async = name.clone();
                let sync_fn = move |event_ctx: &Context, args: &Value| -> Option<Value> {
                    let (caller_ctx_id, _caller_guard) =
                        session_sync.register_caller_context(event_ctx.clone());
                    match session_sync.invoke(
                        "listener",
                        cb_sync.id(),
                        listener_ctx_id,
                        Some(caller_ctx_id),
                        args,
                    ) {
                        Invocation::Ok { bailed, value } => {
                            if bailed {
                                value
                            } else {
                                None
                            }
                        }
                        Invocation::Disposers(_) => None,
                        Invocation::Failed(message) => {
                            session_sync.emit_log(
                                log_level::ERROR,
                                "yacordis/ipc",
                                &format!("listener `{listener_name_sync}` failed: {message}"),
                            );
                            None
                        }
                    }
                };
                let async_fn = move |event_ctx: Context, args: Value| {
                    let cb_async = Arc::clone(&cb_async);
                    let session_async = Arc::clone(&session_async);
                    let listener_name_async = listener_name_async.clone();
                    async move {
                        let (caller_ctx_id, _caller_guard) =
                            session_async.register_caller_context(event_ctx);
                        match session_async
                            .invoke_async(
                                "listener",
                                cb_async.id(),
                                listener_ctx_id,
                                Some(caller_ctx_id),
                                args,
                                None,
                            )
                            .await
                        {
                            AsyncInvocation::Ok { bailed, value } => {
                                if bailed {
                                    value
                                } else {
                                    None
                                }
                            }
                            AsyncInvocation::Disposers(_) => None,
                            AsyncInvocation::Failed(message) => {
                                session_async.emit_log(
                                    log_level::ERROR,
                                    "yacordis/ipc",
                                    &format!("listener `{listener_name_async}` failed: {message}"),
                                );
                                None
                            }
                        }
                    }
                };
                if op == "set" {
                    let metadata = call.params["value"].clone();
                    if caller_rpc {
                        ctx.set_revocable_rpc_event(&name, metadata, sync_fn, async_fn, |revoke| {
                            self.track_caller_rpc(callback_id, revoke)
                        })
                        .map_err(|err| err.to_string())?;
                    } else {
                        ctx.set_rpc_event(&name, metadata, sync_fn, async_fn)
                            .map_err(|err| err.to_string())?;
                    }
                    return Ok((Value::Null, Vec::new()));
                }
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| format!("{op} requires numeric `handle_id`"))?;
                let prepend = call.params["prepend"].as_bool().unwrap_or(false);
                let handle = if op == "once" {
                    ctx.once_dual(name, sync_fn, async_fn)
                        .map_err(|err| err.to_string())?
                } else if prepend {
                    ctx.on_dual_prepend(name, sync_fn, async_fn)
                        .map_err(|err| err.to_string())?
                } else {
                    ctx.on_dual(name, sync_fn, async_fn)
                        .map_err(|err| err.to_string())?
                };
                self.track_effect(call.ctx_id, handle_id, handle);
                Ok((Value::Null, Vec::new()))
            }
            "emit" => {
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                ctx.emit(&name, &args);
                Ok((Value::Null, Vec::new()))
            }
            "bail" => {
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                match ctx.bail(&name, &args) {
                    Some(value) => Ok((json!({ "bailed": true, "value": value }), Vec::new())),
                    None => Ok((json!({ "bailed": false, "value": null }), Vec::new())),
                }
            }
            "serial" => {
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                match self.wait_host(call.frame_id, deadline, ctx.serial(&name, &args))? {
                    Some(value) => Ok((json!({ "bailed": true, "value": value }), Vec::new())),
                    None => Ok((json!({ "bailed": false, "value": null }), Vec::new())),
                }
            }
            "parallel" => {
                let name = required_str(&call.params, "name")?;
                let args = call.params.get("args").cloned().unwrap_or(Value::Null);
                self.wait_host(call.frame_id, deadline, ctx.parallel(&name, &args))?;
                Ok((Value::Null, Vec::new()))
            }
            "call_rpc" | "call_rpc_positional" => {
                self.wait_host(call.frame_id, deadline, call.invoke_rpc(&ctx))?
            }
            "middleware" => {
                let scope = call.params["scope"].as_str().unwrap_or("global");
                let name = required_str(&call.params, "name")?;
                let callback_id = call.params["callback_id"]
                    .as_u64()
                    .ok_or_else(|| "middleware requires numeric `callback_id`".to_owned())?;
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "middleware requires numeric `handle_id`".to_owned())?;
                let prepend = call.params["prepend"].as_bool().unwrap_or(false);
                let cb = Arc::new(GuestCallback::registered(self, callback_id, call.ctx_id)?);
                let cb_sync = Arc::clone(&cb);
                let cb_async = cb;
                let session_sync = Arc::clone(self);
                let session_async = Arc::clone(self);
                let mw_ctx_id = call.ctx_id;
                let sync_mw = move |event_ctx: &Context,
                                    value: Value,
                                    next: yacordis::Next<'_, Value>|
                      -> Result<Value, CordisError> {
                    let (caller_ctx_id, _caller_guard) =
                        session_sync.register_caller_context(event_ctx.clone());
                    session_sync.invoke_middleware(
                        cb_sync.id(),
                        mw_ctx_id,
                        caller_ctx_id,
                        value,
                        |v| next.call(v),
                    )
                };
                let async_mw = move |event_ctx: Context, value: Value, next: AsyncNext<Value>| {
                    let cb_async = Arc::clone(&cb_async);
                    let session_async = Arc::clone(&session_async);
                    async move {
                        let (caller_ctx_id, _caller_guard) =
                            session_async.register_caller_context(event_ctx);
                        session_async
                            .invoke_middleware_async(
                                cb_async.id(),
                                mw_ctx_id,
                                caller_ctx_id,
                                value,
                                next,
                            )
                            .await
                    }
                };
                let handle = if scope == "fiber" {
                    let emitter = ctx.fiber_events();
                    if prepend {
                        emitter
                            .middleware_dual_prepend(name, sync_mw, async_mw)
                            .map_err(|err| err.to_string())?
                    } else {
                        emitter
                            .middleware_dual(name, sync_mw, async_mw)
                            .map_err(|err| err.to_string())?
                    }
                } else if prepend {
                    ctx.middleware_dual_prepend(name, sync_mw, async_mw)
                        .map_err(|err| err.to_string())?
                } else {
                    ctx.middleware_dual(name, sync_mw, async_mw)
                        .map_err(|err| err.to_string())?
                };
                self.track_effect(call.ctx_id, handle_id, handle);
                Ok((Value::Null, Vec::new()))
            }
            "waterfall" => {
                let scope = call.params["scope"].as_str().unwrap_or("global");
                let name = required_str(&call.params, "name")?;
                let init = call.params.get("init").cloned().unwrap_or(Value::Null);
                let result = if scope == "fiber" {
                    ctx.fiber_events()
                        .waterfall(&name, init, |v| v)
                        .map_err(|err| err.to_string())?
                } else {
                    ctx.waterfall(&name, init, |v| v)
                        .map_err(|err| err.to_string())?
                };
                Ok((result, Vec::new()))
            }
            "provide_schema" => {
                let name = required_str(&call.params, "name")?;
                let schema_val = call
                    .params
                    .get("schema")
                    .ok_or_else(|| "provide_schema requires `schema`".to_owned())?;
                let schema = parse_schema(schema_val).map_err(|err| err.to_string())?;
                ctx.provide_schema(&name, schema)
                    .map_err(|err| err.to_string())?;
                Ok((Value::Null, Vec::new()))
            }
            "effect" => {
                let label = call.params["label"]
                    .as_str()
                    .unwrap_or("ipc-effect")
                    .to_owned();
                let callback_id = call.params["callback_id"]
                    .as_u64()
                    .ok_or_else(|| "effect requires numeric `callback_id`".to_owned())?;
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "effect requires numeric `handle_id`".to_owned())?;
                let cb = GuestCallback::registered(self, callback_id, call.ctx_id)?;
                let session = Arc::clone(self);
                let effect_ctx_id = call.ctx_id;
                let handle = ctx
                    .effect(label, move |_| {
                        match session.invoke("effect", cb.id(), effect_ctx_id, None, &Value::Null) {
                            Invocation::Disposers(disposers) => Ok(EffectOutcome::Many(disposers)),
                            Invocation::Ok { .. } => Ok(cb.empty_effect()),
                            Invocation::Failed(message) => Err(message.into()),
                        }
                    })
                    .map_err(|err| err.to_string())?;
                self.track_effect(call.ctx_id, handle_id, handle);
                Ok((Value::Null, Vec::new()))
            }
            "component" => {
                let manifest_val = call
                    .params
                    .get("manifest")
                    .ok_or_else(|| "component requires `manifest`".to_owned())?;
                let manifest = parse_manifest(manifest_val).map_err(|err| err.to_string())?;
                let callback_id = call.params["callback_id"]
                    .as_u64()
                    .ok_or_else(|| "component requires numeric `callback_id`".to_owned())?;
                let handle_id = call.params["handle_id"]
                    .as_u64()
                    .ok_or_else(|| "component requires numeric `handle_id`".to_owned())?;
                let config = call.params.get("config").cloned().unwrap_or(Value::Null);
                let child = IpcComponent::create_child(
                    manifest.name.clone(),
                    inject_of(&manifest),
                    manifest.provides.clone(),
                    Arc::clone(self),
                    GuestCallback::registered(self, callback_id, call.ctx_id)?,
                    Arc::clone(&self.lease),
                );
                let handle = ctx
                    .component_dyn(child, config)
                    .map_err(|err| err.to_string())?;
                let fiber_id = handle.id();
                let state = handle.state().as_str();
                self.publish_child(call.ctx_id, handle_id, PendingChild(Some(handle)))?;
                Ok((json!({ "fiber_id": fiber_id, "state": state }), Vec::new()))
            }
            "blob_write" => {
                let reference = blobs::mint(&ctx, call.binary)
                    .ok_or_else(|| "cannot mint blob on this context".to_owned())?;
                Ok((reference, Vec::new()))
            }
            "blob_write_begin" => {
                let total_len = match call.params.get("total_len") {
                    Some(Value::Null) | None => None,
                    Some(v) => {
                        let n = v.as_u64().ok_or_else(|| {
                            "blob_write_begin `total_len` must be numeric".to_owned()
                        })?;
                        Some(usize::try_from(n).map_err(|_| {
                            "blob `total_len` exceeds platform address space".to_owned()
                        })?)
                    }
                };
                let mut buf = Vec::new();
                if let Some(len) = total_len {
                    buf.try_reserve_exact(len).map_err(|_| {
                        format!("failed to allocate {len} bytes for chunked blob upload")
                    })?;
                }
                let upload_id = self.next_blob_transfer_id.fetch_add(1, Ordering::Relaxed);
                self.transfers(call.ctx_id)?
                    .lock()
                    .unwrap()
                    .uploads
                    .insert(upload_id, PendingBlobUpload { total_len, buf });
                Ok((json!({ "upload_id": upload_id }), Vec::new()))
            }
            "blob_write_chunk" => {
                let upload_id = call.params["upload_id"]
                    .as_u64()
                    .ok_or_else(|| "blob_write_chunk requires numeric `upload_id`".to_owned())?;
                let transfers = self.transfers(call.ctx_id)?;
                let uploads = &mut transfers.lock().unwrap().uploads;
                let upload = uploads
                    .get_mut(&upload_id)
                    .ok_or_else(|| format!("unknown blob upload `{upload_id}`"))?;
                let next_len = upload
                    .buf
                    .len()
                    .checked_add(call.binary.len())
                    .ok_or_else(|| "blob upload size overflow".to_owned())?;
                if let Some(total_len) = upload.total_len {
                    if next_len > total_len {
                        uploads.remove(&upload_id);
                        return Err(format!(
                            "blob upload `{upload_id}` exceeded declared length {total_len}"
                        ));
                    }
                } else if upload.buf.try_reserve(call.binary.len()).is_err() {
                    uploads.remove(&upload_id);
                    return Err(format!(
                        "failed to grow streaming blob upload `{upload_id}` to {next_len} bytes"
                    ));
                }
                upload.buf.extend_from_slice(&call.binary);
                Ok((Value::Null, Vec::new()))
            }
            "blob_write_finish" => {
                let upload_id = call.params["upload_id"]
                    .as_u64()
                    .ok_or_else(|| "blob_write_finish requires numeric `upload_id`".to_owned())?;
                let upload = self
                    .transfers(call.ctx_id)?
                    .lock()
                    .unwrap()
                    .uploads
                    .remove(&upload_id)
                    .ok_or_else(|| format!("unknown blob upload `{upload_id}`"))?;
                if let Some(total_len) = upload.total_len {
                    if upload.buf.len() != total_len {
                        return Err(format!(
                            "blob upload `{upload_id}` incomplete: got {} of {total_len} bytes",
                            upload.buf.len()
                        ));
                    }
                }
                let reference = blobs::mint(&ctx, upload.buf)
                    .ok_or_else(|| "cannot mint blob on this context".to_owned())?;
                Ok((reference, Vec::new()))
            }
            "blob_read" => {
                let reference = call
                    .params
                    .get("reference")
                    .ok_or_else(|| "blob_read requires `reference`".to_owned())?;
                match blobs::open(&ctx, reference) {
                    Some((minted_id, data)) => {
                        let len = data.len();
                        let chunk_limit = blob_chunk_limit(self.max_frame_bytes);
                        if len <= chunk_limit {
                            let bytes = data.as_slice().to_vec();
                            blobs::release(minted_id);
                            Ok((
                                json!({ "found": true, "len": len, "complete": true }),
                                bytes,
                            ))
                        } else {
                            let first_chunk = data.as_slice()[..chunk_limit].to_vec();
                            let read_id =
                                self.next_blob_transfer_id.fetch_add(1, Ordering::Relaxed);
                            let read = PendingBlobRead { minted_id, data };
                            self.transfers(call.ctx_id)?
                                .lock()
                                .unwrap()
                                .reads
                                .insert(read_id, read);
                            Ok((
                                json!({
                                    "found": true,
                                    "len": len,
                                    "complete": false,
                                    "read_id": read_id,
                                }),
                                first_chunk,
                            ))
                        }
                    }
                    None => Ok((json!({ "found": false }), Vec::new())),
                }
            }
            "blob_read_chunk" => {
                let read_id = call.params["read_id"]
                    .as_u64()
                    .ok_or_else(|| "blob_read_chunk requires numeric `read_id`".to_owned())?;
                let offset_u64 = call.params["offset"]
                    .as_u64()
                    .ok_or_else(|| "blob_read_chunk requires numeric `offset`".to_owned())?;
                let offset = usize::try_from(offset_u64)
                    .map_err(|_| "blob read `offset` exceeds platform address space".to_owned())?;
                let default_limit = blob_chunk_limit(self.max_frame_bytes);
                let max_len = call
                    .params
                    .get("max_len")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|&v| v > 0)
                    .map(|v| v.min(default_limit))
                    .unwrap_or(default_limit);

                let (slice, complete, finished_read) = {
                    let transfers = self.transfers(call.ctx_id)?;
                    let reads = &mut transfers.lock().unwrap().reads;
                    let entry = reads
                        .get(&read_id)
                        .ok_or_else(|| format!("unknown blob read `{read_id}`"))?;
                    let total_len = entry.data.len();
                    if offset > total_len {
                        return Err(format!(
                            "blob read `{read_id}` offset {offset} out of range (len {total_len})"
                        ));
                    }
                    let end = offset.saturating_add(max_len).min(total_len);
                    let slice = entry.data.as_slice()[offset..end].to_vec();
                    let complete = end >= total_len;
                    let finished_read = if complete {
                        reads.remove(&read_id)
                    } else {
                        None
                    };
                    (slice, complete, finished_read)
                };
                drop(finished_read);
                Ok((json!({ "complete": complete }), slice))
            }
            other => Err(format!("unknown host_call op `{other}`")),
        }
    }

    fn mark_disconnected(&self, reason: String) {
        // Once sealed, neither direct Context installs nor replacement
        // commits can add a binding after the disconnect snapshot.
        self.lease.fibers.seal();
        let was_dead = self.dead.swap(true, Ordering::AcqRel);
        let unexpected = !was_dead && !self.shutting_down.load(Ordering::Acquire);
        (self.closer)();
        // Take the tables without allocating a second list of every
        // waiter. A wake can synchronously re-enter the host.
        let senders = std::mem::take(&mut *self.active_frames.lock().unwrap());
        let load_waiters = std::mem::take(&mut *self.pending_load_modules.lock().unwrap());
        let parked = std::mem::take(&mut *self.parked_calls.lock().unwrap());
        for thread in parked.into_values() {
            thread.unpark();
        }
        for tx in senders.into_values() {
            let _ = tx.send(FrameEvent::Disconnected(reason.clone()));
        }
        for tx in load_waiters.into_values() {
            let _ = tx.send(Err(reason.clone()));
        }
        let mut state = self.shutdown_state.lock().unwrap();
        state.reader_done = true;
        self.shutdown_cv.notify_all();
        drop(state);

        if !unexpected {
            return;
        }

        // The transport is closed and all waiters have been notified. Reuse
        // this reader rather than requiring an extra thread under memory pressure.
        self.retire_guest();
        let status = self.reap();
        self.output.finish();
        let stderr_tail = self.output.stderr_tail();
        let suspected_oom = stderr_tail.lines().any(|line| {
            line.contains("FATAL ERROR")
                && (line.contains("out of memory") || line.contains("Allocation failed"))
        });
        let _ = self.lease.disconnect.set(DisconnectInfo {
            pid: self.pid,
            status,
            reason: reason.clone(),
            stderr_tail,
            suspected_oom,
        });
        if let Some(cb) = &self.on_disconnect {
            // All transport and cleanup work is complete. A callback may
            // itself await unload_async, whose worker must not join us.
            let me = std::thread::current().id();
            self.threads
                .lock()
                .unwrap()
                .retain(|t| t.thread().id() != me);
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(&reason)));
        }
    }

    fn retire_guest(&self) {
        let bindings = self.lease.fibers.snapshot();
        self.revoke_caller_registrations();
        for binding in &bindings {
            binding.dispose();
        }
        // A request during load or update can defer its actual cleanup.
        // Never wait on an unrelated replacement, or on our own lifecycle.
        if !yacordis::executing_lifecycle_op() {
            let deadline = deadline_after(self.disposer_timeout);
            for binding in &bindings {
                let remaining = deadline.map_or(Duration::MAX, |at| {
                    at.saturating_duration_since(Instant::now())
                });
                binding.settle(remaining);
            }
        }
    }

    fn reap(&self) -> Option<std::process::ExitStatus> {
        *self.exit_status.get_or_init(|| {
            let mut child = self.child.lock().unwrap().take()?;
            let deadline = Instant::now() + Duration::from_millis(500);
            while Instant::now() < deadline {
                match child.try_wait() {
                    Ok(Some(status)) => return Some(status),
                    Ok(None) => std::thread::sleep(Duration::from_millis(5)),
                    Err(_) => break,
                }
            }
            let _ = child.kill();
            child.wait().ok()
        })
    }

    /// The worker owns teardown through child reaping and the final sweep,
    /// even if the task awaiting this operation is cancelled.
    pub(crate) async fn shutdown_async(self: Arc<Self>, timeout: Duration) {
        let done = Arc::new(Mutex::new((None, None::<Waker>)));
        let notify = done.clone();
        let session = self.clone();
        let worker = std::thread::Builder::new()
            .name("yacordis-ipc-shutdown".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    session.shutdown(timeout);
                    blobs::sweep();
                }));
                let waker = {
                    let mut state = notify.lock().unwrap();
                    state.0 = Some(result);
                    state.1.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            });
        match worker {
            Ok(_) => {
                let result = std::future::poll_fn(|cx| {
                    let mut state = done.lock().unwrap();
                    if let Some(result) = state.0.take() {
                        return Poll::Ready(result);
                    }
                    state.1 = Some(cx.waker().clone());
                    Poll::Pending
                })
                .await;
                if let Err(payload) = result {
                    std::panic::resume_unwind(payload);
                }
            }
            Err(_) => {
                // If the OS refuses a worker, still reap the child.
                self.shutdown(timeout);
                blobs::sweep();
            }
        }
    }

    /// Gracefully shut down the guest process, waiting up to `timeout` for
    /// `bye` and process exit before force-killing.
    pub(crate) fn shutdown(&self, timeout: Duration) {
        self.shutting_down.store(true, Ordering::Release);
        if !self.dead.load(Ordering::Acquire) {
            let _ = self.send_frame(&json!({ "type": "shutdown" }), &[]);
            let deadline = deadline_after(timeout);
            let mut state = self.shutdown_state.lock().unwrap();
            while !state.bye_received && !state.reader_done {
                let Some(deadline) = deadline else {
                    state = self.shutdown_cv.wait(state).unwrap();
                    continue;
                };
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                state = self
                    .shutdown_cv
                    .wait_timeout(state, remaining.min(MAX_WAIT_SLICE))
                    .unwrap()
                    .0;
            }
        }

        self.lease.fibers.seal();
        self.dead.store(true, Ordering::Release);
        (self.closer)();
        // Drop can force-close a live host without a verified unload.
        self.retire_guest();
        self.reap();

        let resources = std::mem::take(&mut *self.resources.lock().unwrap());
        drop(resources);

        self.output.finish();
        let threads = std::mem::take(&mut *self.threads.lock().unwrap());
        let me = std::thread::current().id();
        for handle in threads {
            if handle.thread().id() != me {
                let _ = handle.join();
            }
        }
    }
}

fn required_str(params: &Value, key: &str) -> Result<String, String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing string parameter `{key}`"))
}

#[derive(Default)]
struct AsyncBlobTracker {
    minted: Vec<u64>,
    settled: bool,
}

impl AsyncBlobTracker {
    fn record(&mut self, id: u64) {
        self.minted.push(id);
    }

    fn settle(&mut self, returned: Option<&Value>) {
        if self.settled {
            return;
        }
        self.settled = true;
        let minted = std::mem::take(&mut self.minted);
        blobs::settle_minted(&minted, returned);
    }
}

impl Drop for AsyncBlobTracker {
    fn drop(&mut self) {
        if !self.settled && !self.minted.is_empty() {
            let minted = std::mem::take(&mut self.minted);
            blobs::settle_minted(&minted, None);
        }
    }
}

struct BackgroundHostCall {
    call: HostCall,
    ctx_override: Option<(u64, Context)>,
    // Preserve the caller execution while the background worker is queued.
    // A Context clone alone cannot support a later derive or registration.
    _caller: Option<CallerContextGuard>,
}

fn bg_worker_loop(session: Arc<IpcSession>, rx: Receiver<BackgroundHostCall>) {
    while let Ok(bg) = rx.recv() {
        let req_id = bg.call.req_id;
        let is_blob_mint = matches!(bg.call.op.as_str(), "blob_write" | "blob_write_finish");
        // Drop the lease gate, caller guard, and blob frame before writing
        // `host_reply` so any guest awaiting this call in a disposer observes
        // a retired host-side call before `unload` runs.
        let outcome = {
            let Some(_gate) = session.lease.enter("background host_call") else {
                drop(bg);
                session.send_reply(
                    req_id,
                    false,
                    None,
                    Some("component host is unloaded".to_owned()),
                    &[],
                );
                continue;
            };
            let mut blob_frame = BlobFrame::enter();
            let BackgroundHostCall {
                call,
                ctx_override,
                _caller,
            } = bg;
            let outcome = session.execute_host_call_with_ctx(call, ctx_override.as_ref(), None);
            if is_blob_mint {
                if let Ok((ref value, _)) = outcome {
                    blob_frame.keep_returned(Some(value));
                }
            }
            drop(_caller);
            drop(ctx_override);
            outcome
        };
        match outcome {
            Ok((value, binary)) => session.send_reply(req_id, true, Some(value), None, &binary),
            Err(error) => session.send_reply(req_id, false, None, Some(error), &[]),
        }
    }
}

fn reader_loop(
    session: Arc<IpcSession>,
    mut reader: Box<dyn Read + Send>,
    bg_tx: Sender<BackgroundHostCall>,
    max_frame_bytes: usize,
) {
    let reason = loop {
        match read_frame(&mut reader, max_frame_bytes) {
            Ok(Some(frame)) => {
                if let Some(exit_reason) = dispatch_frame(&session, frame, &bg_tx) {
                    break exit_reason;
                }
            }
            Ok(None) => {
                break "component process closed IPC connection".to_owned();
            }
            Err(err) => {
                break format!("IPC read failed: {err}");
            }
        }
    };
    drop(reader);
    drop(bg_tx);
    session.mark_disconnected(reason);
}

fn dispatch_frame(
    session: &Arc<IpcSession>,
    frame: Frame,
    bg_tx: &Sender<BackgroundHostCall>,
) -> Option<String> {
    let msg_type = frame.header["type"].as_str().unwrap_or("");
    match msg_type {
        "host_call" => {
            let call = HostCall {
                req_id: frame.header["req_id"].as_u64().unwrap_or(0),
                frame_id: frame.header["frame_id"].as_u64().unwrap_or(0),
                ctx_id: frame.header["ctx_id"].as_u64().unwrap_or(0),
                op: frame.header["op"].as_str().unwrap_or("").to_owned(),
                params: frame.header.get("params").cloned().unwrap_or(Value::Null),
                binary: frame.binary,
            };
            if call.frame_id != 0 {
                let maybe_tx = session
                    .active_frames
                    .lock()
                    .unwrap()
                    .get(&call.frame_id)
                    .cloned();
                let req_id = call.req_id;
                if let Some(tx) = maybe_tx {
                    if tx.send(FrameEvent::HostCall(call)) {
                        return None;
                    }
                }
                // Frame already ended, timed out, or was cancelled: never fall
                // through to the background worker for a scoped host call.
                session.send_reply(
                    req_id,
                    false,
                    None,
                    Some("invocation frame already ended".to_owned()),
                    &[],
                );
                return None;
            }
            // Snapshot the context in wire arrival order before any subsequent
            // `invoke_result` frame unblocks teardown and removes `ctx_id`.
            let pending = {
                let mut resources = session.resources.lock().unwrap();
                let ctx_override = resources
                    .contexts
                    .get(&call.ctx_id)
                    .map(|entry| (call.ctx_id, entry.ctx.clone()));
                let caller = ctx_override
                    .as_ref()
                    .and_then(|_| resources.retain_caller(call.ctx_id).unwrap())
                    .map(|ctx_id| CallerContextGuard {
                        session: session.clone(),
                        ctx_id,
                        registration: None,
                    });
                BackgroundHostCall {
                    call,
                    ctx_override,
                    _caller: caller,
                }
            };
            let _ = bg_tx.send(pending);
            None
        }
        "invoke_result" => {
            let frame_id = frame.header["frame_id"].as_u64().unwrap_or(0);
            let ids: Vec<_> = frame.header["disposers"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_u64)
                        .filter(|&id| id != 0)
                        .collect()
                })
                .unwrap_or_default();
            let result = InvokeResult {
                ok: frame.header["ok"].as_bool().unwrap_or(false),
                bailed: frame.header["bailed"].as_bool().unwrap_or(false),
                value: frame.header.get("value").cloned(),
                disposers: (!ids.is_empty()).then(|| ReturnedDisposers {
                    session: Arc::downgrade(session),
                    ids,
                }),
                error: frame.header["error"].as_str().map(str::to_owned),
            };
            let maybe_tx = session
                .active_frames
                .lock()
                .unwrap()
                .get(&frame_id)
                .cloned();
            if let Some(tx) = maybe_tx {
                let _ = tx.send(FrameEvent::InvokeResult(result));
            }
            None
        }
        "load_module_reply" => {
            let req_id = frame.header["req_id"].as_u64().unwrap_or(0);
            let maybe_tx = session.pending_load_modules.lock().unwrap().remove(&req_id);
            let reply = if !frame.header["ok"].as_bool().unwrap_or(false) {
                Err(frame.header["error"]
                    .as_str()
                    .unwrap_or("guest load_module failed")
                    .to_owned())
            } else if let Some(id) = frame.header["callback_id"].as_u64().filter(|&id| id != 0) {
                // Adopt before parsing, even if the request already timed out.
                // Dropping a buffered success must release the callback too.
                let callback = GuestCallback::new(session.clone(), id);
                let empty = json!({});
                parse_manifest(frame.header.get("manifest").unwrap_or(&empty))
                    .map(|manifest| (callback, manifest))
                    .map_err(|e| e.to_string())
            } else {
                Err("guest load_module returned invalid callback_id 0".to_owned())
            };
            if let Some(tx) = maybe_tx {
                let _ = tx.send(reply);
            }
            None
        }
        "bye" => {
            let mut state = session.shutdown_state.lock().unwrap();
            state.bye_received = true;
            session.shutdown_cv.notify_all();
            Some("component process exited cleanly".to_owned())
        }
        other => Some(format!("unexpected IPC message type `{other}`")),
    }
}

// Leave a partial UTF-8 character or CR from a split CRLF for the next read.
// At most three trailing bytes can begin an incomplete UTF-8 character.
fn log_chunk_end(buf: &[u8]) -> usize {
    if buf.last() == Some(&b'\r') {
        return buf.len() - 1;
    }
    (buf.len().saturating_sub(3)..buf.len())
        .find(|&i| {
            buf[i] >= 0xc2 && std::str::from_utf8(&buf[i..]).is_err_and(|e| e.error_len().is_none())
        })
        .unwrap_or(buf.len())
}

fn drain_output_stream<R: Read>(
    stream: R,
    level: i32,
    target: &str,
    sink: Option<LogSink>,
    tail: Option<Arc<Mutex<String>>>,
) {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::new();
    let mut continuation = false;
    loop {
        // Guest output need not contain a newline. Bound the input *before*
        // decoding so that a single line cannot exhaust the host's memory.
        let remaining = MAX_LOG_CHUNK_BYTES - buf.len();
        let mut bounded = reader.by_ref().take(remaining as u64);
        let _ = bounded.read_until(b'\n', &mut buf);
        if buf.is_empty() {
            break;
        }
        let full = buf.len() == MAX_LOG_CHUNK_BYTES && !buf.ends_with(b"\n");
        if !full {
            while matches!(buf.last(), Some(b'\n' | b'\r')) {
                buf.pop();
            }
        }
        let end = if full { log_chunk_end(&buf) } else { buf.len() };
        let line = String::from_utf8_lossy(&buf[..end]);
        if let Some(ref buf) = tail {
            let mut s = buf.lock().unwrap();
            if !continuation && !s.is_empty() {
                s.push('\n');
            }
            s.push_str(&line);
            if s.len() > MAX_STDERR_TAIL_BYTES {
                let mut cut = s.len() - MAX_STDERR_TAIL_BYTES;
                while cut < s.len() && !s.is_char_boundary(cut) {
                    cut += 1;
                }
                s.drain(..cut);
            }
        }
        if !continuation || !line.is_empty() {
            if let Some(ref f) = sink {
                deliver_log(f, level, target, &line);
            } else {
                let _ = writeln!(io::stderr(), "[{target}] {line}");
            }
        }
        buf.drain(..end);
        continuation = full;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_on_sync<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let waker = Waker::from(Arc::new(SyncThreadWaker(std::thread::current())));
        let mut cx = TaskContext::from_waker(&waker);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => {
                    let remaining = deadline
                        .checked_duration_since(Instant::now())
                        .expect("test future stalled");
                    std::thread::park_timeout(remaining);
                }
            }
        }
    }

    #[test]
    fn termination_preempts_a_ready_nested_continuation_and_queued_calls() {
        for exit in [false, true] {
            let ch = AsyncFrameChannel::new();
            let mut polls = 0;
            let mut task = Box::pin(ch.run_nested(std::future::poll_fn(|_| {
                polls += 1;
                if polls == 1 {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })));
            let mut cx = TaskContext::from_waker(Waker::noop());
            assert!(task.as_mut().poll(&mut cx).is_pending());
            let queued = || {
                FrameEvent::HostCall(HostCall {
                    req_id: 9,
                    frame_id: 1,
                    ctx_id: 1,
                    op: "set".into(),
                    params: Value::Null,
                    binary: vec![],
                })
            };
            assert!(ch.send(queued()));
            assert!(ch.send(if exit {
                FrameEvent::Disconnected("exit".into())
            } else {
                FrameEvent::TimedOut
            }));
            assert!(!ch.send(queued()));
            assert_eq!(task.as_mut().poll(&mut cx), Poll::Ready(None));
            drop(task);
            assert_eq!(polls, 1);
            match block_on_sync(ch.recv()) {
                Some(FrameEvent::Disconnected(_)) => assert!(exit),
                Some(FrameEvent::TimedOut) => assert!(!exit),
                _ => panic!("lost termination or executed stale work"),
            }
            assert!(block_on_sync(ch.recv()).is_none());
            assert!(block_on_sync(ch.run_nested(std::future::ready(()))).is_none());
        }
    }

    #[test]
    fn positional_rpc_rejects_malformed_arguments_before_dispatch() {
        let root = Context::new();
        let owner = root
            .provide(&["echo"], |ctx| {
                ctx.set_rpc(
                    "echo",
                    Arc::new(|_, _, _| panic!("invalid RPC reached the endpoint")),
                )?;
                Ok(())
            })
            .unwrap();
        for invalid in [Value::Null, json!(42), json!({"arg": 1})] {
            let call = HostCall {
                req_id: 1,
                frame_id: 0,
                ctx_id: 1,
                op: "call_rpc_positional".into(),
                params: json!({"service": "echo", "method": "capture", "args": invalid}),
                binary: vec![],
            };
            let err = block_on_sync(call.invoke_rpc(&root)).unwrap_err();
            assert!(err.contains("argument list"));
        }
        owner.dispose();
    }

    #[test]
    fn single_timeout_wakes_without_scheduling_a_successor() {
        let ch = AsyncFrameChannel::new();
        let mut recv = std::pin::pin!(ch.recv());
        let waker = Waker::from(Arc::new(SyncThreadWaker(std::thread::current())));
        let mut cx = TaskContext::from_waker(&waker);
        assert!(recv.as_mut().poll(&mut cx).is_pending());
        let _registration = TimeoutWheel::schedule(Some(Duration::ZERO), &ch).unwrap();
        let end = Instant::now() + Duration::from_secs(2);
        loop {
            if let Poll::Ready(event) = recv.as_mut().poll(&mut cx) {
                assert!(matches!(event, Some(FrameEvent::TimedOut)));
                break;
            }
            let remaining = end
                .checked_duration_since(Instant::now())
                .expect("lost last expiry");
            std::thread::park_timeout(remaining);
        }
    }

    #[test]
    fn dropping_a_completed_frame_retires_its_deadline() {
        let ch = AsyncFrameChannel::new();
        let registration = TimeoutWheel::schedule(Some(MAX_WAIT_SLICE * 2), &ch)
            .unwrap()
            .unwrap();
        let key = registration.0;
        drop(registration);
        assert!(
            !TimeoutWheel::global()
                .entries
                .lock()
                .unwrap()
                .contains_key(&key)
        );
    }

    #[test]
    fn unrepresentable_timeouts_do_not_register_async_timers() {
        let ch = AsyncFrameChannel::new();
        for timeout in [Duration::MAX, Duration::from_secs(u64::MAX - 1)] {
            assert!(
                TimeoutWheel::schedule(Some(timeout), &ch)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn guest_label_ids_are_session_local_and_never_truncated() {
        let mut first = Resources::default();
        let mut second = Resources::default();
        for invalid in [
            Value::Null,
            json!(-1),
            json!(0.5),
            json!("1"),
            json!(1u64 << 32),
        ] {
            assert!(first.isolate_label(&invalid).is_err());
        }
        assert!(first.isolate_namespace.is_none());
        let zero = first.isolate_label(&json!(0)).unwrap();
        let last = first.isolate_label(&json!(u32::MAX)).unwrap();
        assert_ne!(zero, last);
        assert_ne!(zero, IsolateLabel::new());
        assert_ne!(zero, second.isolate_label(&json!(0)).unwrap());
        assert_eq!(zero, first.isolate_label(&json!(0)).unwrap());
    }

    #[test]
    fn execution_cleanup_reclaims_derived_handles_and_incomplete_transfers() {
        let mut resources = Resources::default();
        let ctx = Context::new();
        resources.register(1, ctx.clone(), false);
        for i in 1..=100 {
            let root = 2 * i + 1;
            let derived = root + 1;
            resources.register(root, ctx.clone(), false);
            resources
                .derive(root, derived, ctx.isolate("local"))
                .unwrap();
            let transfers = resources.transfers(derived).unwrap();
            let staging = Arc::downgrade(&transfers);
            transfers.lock().unwrap().uploads.insert(
                i,
                PendingBlobUpload {
                    total_len: None,
                    buf: vec![42; 100],
                },
            );
            drop(transfers);
            let off = ctx.on("ping", |_, _| None).unwrap();
            resources.insert_handle(derived, i, LifecycleHandle::Effect(off.clone()));
            off.dispose();
            resources.release(root);
            assert!(staging.upgrade().is_none());
            assert_eq!(resources.contexts.len(), 1);
            assert_eq!(resources.executions.len(), 1);
            assert!(resources.handles.is_empty());
            assert!(resources.derive(root, derived, ctx.clone()).is_err());
        }
    }

    #[test]
    fn caller_registrations_keep_derived_ids_until_the_final_lease_ends() {
        let mut resources = Resources::default();
        let ctx = Context::new();
        resources.register(1, ctx.clone(), true);
        resources.derive(1, 2, ctx.isolate("local")).unwrap();
        assert_eq!(resources.retain_caller(2).unwrap(), Some(1));
        assert_eq!(resources.retain_caller(1).unwrap(), Some(1));
        let off = ctx.on("ping", |_, _| None).unwrap();
        resources.insert_handle(2, 7, LifecycleHandle::Effect(off));
        assert!(resources.release(1).is_none());
        let Some(LifecycleHandle::Effect(off)) = resources.take_handle(7) else {
            panic!("caller still owns its live subscription")
        };
        off.dispose();
        assert!(resources.release(1).is_none());
        assert!(resources.contexts.contains_key(&2));
        assert!(resources.release(1).is_some());
        assert!(resources.contexts.is_empty());
        assert!(resources.handles.is_empty());
        assert!(resources.executions.is_empty());
        assert!(resources.retain_caller(2).is_err());
        resources.register(3, ctx, false);
        assert_eq!(resources.retain_caller(3).unwrap(), None);
    }

    #[test]
    fn drain_output_stream_handles_non_utf8_without_stopping() {
        let data: &[u8] = b"first line\n\xff\xfe bad utf8\r\nlast line\n";
        let lines = Arc::new(Mutex::new(Vec::<String>::new()));
        let lines_c = Arc::clone(&lines);
        let tail = Arc::new(Mutex::new(String::new()));
        drain_output_stream(
            data,
            log_level::INFO,
            "stdout",
            Some(Arc::new(move |_, _, line| {
                lines_c.lock().unwrap().push(line.to_owned());
            })),
            Some(Arc::clone(&tail)),
        );
        let captured = lines.lock().unwrap();
        assert_eq!(captured.len(), 3);
        assert_eq!(captured[0], "first line");
        assert!(captured[1].contains('\u{FFFD}'));
        assert_eq!(captured[2], "last line");
    }

    #[test]
    fn bounded_output_preserves_utf8_and_diagnostics_after_a_sink_panics() {
        let prefix = "x".repeat(MAX_LOG_CHUNK_BYTES - 1);
        let long = format!(
            "{prefix}界{}FATAL ERROR: out of memory",
            "y".repeat(MAX_LOG_CHUNK_BYTES - 6)
        );
        let input = format!("panic\n{prefix}\r\n{long}");
        let (tx, rx) = mpsc::channel();
        let tail = Arc::new(Mutex::new(String::new()));
        drain_output_stream(
            input.as_bytes(),
            log_level::ERROR,
            "stderr",
            Some(Arc::new(move |_, _, line| {
                assert_ne!(line, "panic", "simulated broken log sink");
                tx.send(line.to_string()).unwrap();
            })),
            Some(Arc::clone(&tail)),
        );
        let lines: Vec<_> = rx.try_iter().collect();
        assert_eq!(lines[0], prefix);
        assert!(
            lines
                .iter()
                .all(|s| !s.is_empty() && s.len() <= MAX_LOG_CHUNK_BYTES)
        );
        assert_eq!(lines[1..].concat(), long);
        let tail = tail.lock().unwrap();
        assert!(tail.len() <= MAX_STDERR_TAIL_BYTES);
        assert!(tail.ends_with("FATAL ERROR: out of memory"));
        assert!(long.ends_with(tail.as_str()));
    }

    fn mock_tcp_session(
        callback: Option<DisconnectCallback>,
    ) -> (Arc<IpcSession>, std::net::TcpStream) {
        mock_tcp_session_with_timeout(callback, Duration::from_secs(2))
    }

    fn mock_tcp_session_with_timeout(
        callback: Option<DisconnectCallback>,
        timeout: Duration,
    ) -> (Arc<IpcSession>, std::net::TcpStream) {
        use std::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let guest = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        guest.set_nodelay(true).unwrap();
        guest
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        server.set_nodelay(true).unwrap();
        let reader_stream = server.try_clone().unwrap();
        let closer_stream = server.try_clone().unwrap();
        let dummy_child = if cfg!(windows) {
            std::process::Command::new("cmd")
                .args(["/C", "exit", "0"])
                .spawn()
                .unwrap()
        } else {
            std::process::Command::new("true").spawn().unwrap()
        };

        let lease = SessionLease::new();
        let session = IpcSession::start(
            lease,
            Box::new(BufReader::new(reader_stream)),
            Box::new(server),
            Arc::new(move || {
                let _ = closer_stream.shutdown(std::net::Shutdown::Both);
            }),
            dummy_child,
            GuestOutput::default(),
            1024 * 1024,
            Some(timeout),
            timeout,
            None,
            callback,
        )
        .unwrap();
        (session, guest)
    }

    fn expect_request(guest: &mut std::net::TcpStream, kind: &str) -> Value {
        let request = read_frame(guest, 1024).unwrap().unwrap();
        assert_eq!(request.header["type"], kind);
        request.header
    }

    fn expect_shutdown(mut guest: std::net::TcpStream, reply: bool) {
        expect_request(&mut guest, "shutdown");
        if reply {
            write_frame(&mut guest, &json!({"type": "bye"}), &[]).unwrap();
        }
        // The mock socket lives outside the dummy child. Keep it open until
        // the host closes its side, then release any outstanding reader.
        assert!(read_frame(&mut guest, 1024).unwrap().is_none());
    }

    fn install_pending(session: &Arc<IpcSession>, ctx: &Context) -> FiberHandle {
        let adapter = IpcComponent::create_root(
            None,
            Inject::required(&["absent"]),
            vec![],
            session.clone(),
            &session.lease,
        );
        ctx.component_dyn(adapter, Value::Null).unwrap()
    }

    #[test]
    fn oversized_timeouts_allow_disconnect_to_release_waiters_and_reap_the_child() {
        let (tx, rx) = mpsc::channel();
        let (session, mut guest) = mock_tcp_session_with_timeout(
            Some(Arc::new(move |why| tx.send(why.to_owned()).unwrap())),
            Duration::MAX,
        );
        let ctx = Context::new();
        let pending = install_pending(&session, &ctx);
        let importer = session.clone();
        let import = std::thread::spawn(move || importer.load_module(Path::new("pending")));
        expect_request(&mut guest, "load_module");
        let caller = session.clone();
        let call = std::thread::spawn(move || caller.invoke("listener", 1, 1, None, &Value::Null));
        expect_request(&mut guest, "invoke");
        assert_eq!(session.pending_load_modules.lock().unwrap().len(), 1);
        assert_eq!(session.active_frames.lock().unwrap().len(), 1);
        drop(guest);

        let reason = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(matches!(call.join().unwrap(), Invocation::Failed(msg) if msg == reason));
        assert!(matches!(import.join().unwrap(), Err(IpcError::Protocol(msg)) if msg == reason));
        assert!(session.pending_load_modules.lock().unwrap().is_empty());
        assert!(session.active_frames.lock().unwrap().is_empty());
        assert_eq!(pending.state(), FiberState::Disposed);
        assert!(session.lease.fibers.snapshot().is_empty());
        assert!(session.child.lock().unwrap().is_none());
        assert!(session.lease.disconnect.get().unwrap().status.is_some());
        session.shutdown(Duration::ZERO);
    }

    #[test]
    fn oversized_async_timeout_allows_cancelling_a_pending_frame() {
        let (session, mut guest) = mock_tcp_session_with_timeout(None, Duration::MAX);
        let mut call = session.invoke_async("listener", 1, 1, None, Value::Null, None);
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(call.as_mut().poll(&mut cx).is_pending());
        let request = expect_request(&mut guest, "invoke");
        assert_eq!(session.active_frames.lock().unwrap().len(), 1);
        drop(call);
        let cancel = expect_request(&mut guest, "cancel");
        assert_eq!(cancel["frame_id"], request["frame_id"]);
        assert!(session.active_frames.lock().unwrap().is_empty());
        let peer = std::thread::spawn(move || expect_shutdown(guest, true));
        session.shutdown(Duration::from_secs(2));
        peer.join().unwrap();
        assert!(session.child.lock().unwrap().is_none());
    }

    #[test]
    fn oversized_shutdown_timeout_still_finishes_on_bye() {
        for asynchronous in [false, true] {
            let (session, guest) = mock_tcp_session(None);
            let peer = std::thread::spawn(move || expect_shutdown(guest, true));
            if asynchronous {
                block_on_sync(session.clone().shutdown_async(Duration::MAX));
            } else {
                session.shutdown(Duration::MAX);
            }
            peer.join().unwrap();
            assert!(session.shutdown_state.lock().unwrap().bye_received);
            assert!(session.child.lock().unwrap().is_none());
            assert!(session.threads.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn zero_timeouts_cancel_unanswered_calls_and_skip_waiting_for_bye() {
        let (session, mut guest) = mock_tcp_session_with_timeout(None, Duration::ZERO);
        let peer = std::thread::spawn(move || {
            expect_request(&mut guest, "load_module");
            for kind in ["listener", "disposer"] {
                let request = expect_request(&mut guest, "invoke");
                assert_eq!(request["kind"], kind);
                let cancel = expect_request(&mut guest, "cancel");
                assert_eq!(cancel["frame_id"], request["frame_id"]);
            }
            expect_shutdown(guest, false);
        });
        assert!(matches!(
            session.load_module(Path::new("pending")),
            Err(IpcError::Protocol(msg)) if msg.contains("timed out")
        ));
        assert!(session.pending_load_modules.lock().unwrap().is_empty());
        assert!(matches!(
            session.invoke("listener", 1, 1, None, &Value::Null),
            Invocation::Failed(msg) if msg.contains("timed out")
        ));
        assert!(matches!(
            block_on_sync(session.invoke_async("disposer", 2, 1, None, Value::Null, None)),
            AsyncInvocation::Failed(msg) if msg.contains("timed out")
        ));
        assert!(session.active_frames.lock().unwrap().is_empty());
        session.shutdown(Duration::ZERO);
        peer.join().unwrap();
        assert!(session.child.lock().unwrap().is_none());
    }

    #[test]
    fn truncated_invocation_reply_releases_waiters_and_retires_pending_components() {
        let (tx, rx) = mpsc::channel();
        let (session, mut guest) = mock_tcp_session(Some(Arc::new(move |why| {
            tx.send(why.to_owned()).unwrap();
        })));
        let ctx = Context::new();
        let pending = install_pending(&session, &ctx);
        let ctx_id = session.register_execution_context(ctx);
        let sender = std::thread::spawn(move || {
            let invoke = read_frame(&mut guest, 1024 * 1024).unwrap().unwrap();
            let mut reply = Vec::new();
            write_frame(
                &mut reply,
                &json!({
                    "type": "invoke_result", "frame_id": invoke.header["frame_id"],
                    "ok": true, "bailed": true, "value": true,
                }),
                b"binary",
            )
            .unwrap();
            guest.write_all(&reply[..reply.len() - 1]).unwrap();
            guest.shutdown(std::net::Shutdown::Write).unwrap();
        });
        let result =
            block_on_sync(session.invoke_async("listener", 1, ctx_id, None, Value::Null, None));
        sender.join().unwrap();
        let reason = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(reason.contains("IPC read failed"), "{reason}");
        assert!(matches!(result, AsyncInvocation::Failed(msg) if msg.contains(&reason)));
        assert!(session.active_frames.lock().unwrap().is_empty());
        assert_eq!(pending.state(), FiberState::Disposed);
        assert!(session.lease.fibers.snapshot().is_empty());
        session.shutdown(Duration::from_millis(200));
    }

    #[test]
    fn module_replies_release_callbacks_on_timeout_rejection_and_abandonment() {
        let (session, mut guest) = mock_tcp_session(None);
        let mut reader = BufReader::new(guest.try_clone().unwrap());
        let pending = |id| {
            let (tx, rx) = mpsc::channel();
            session.pending_load_modules.lock().unwrap().insert(id, tx);
            rx
        };
        // 1 timed out before dispatch. 2 timed out after dispatch acquired
        // its sender. 3 failed validation. 4 abandons a buffered success.
        drop(pending(2));
        let rejected = pending(3);
        let abandoned = pending(4);
        let accepted = pending(5);
        for id in 1..=5 {
            let manifest = if id == 3 {
                json!({"name": 42})
            } else {
                json!({})
            };
            write_frame(
                &mut guest,
                &json!({
                    "type": "load_module_reply", "req_id": id, "ok": true,
                    "callback_id": id + 10, "manifest": manifest
                }),
                &[],
            )
            .unwrap();
        }
        assert!(
            rejected
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .is_err()
        );
        let live = accepted
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        drop(abandoned);
        // A marker in the same stream proves that the delivered module is
        // still owned by its consumer. No sleep or timing window is needed.
        session.send_drop_callback(99);
        drop(live);
        let mut drops = Vec::new();
        for _ in 0..6 {
            let frame = read_frame(&mut reader, 1024 * 1024).unwrap().unwrap();
            assert_eq!(frame.header["type"], "drop_callback");
            drops.push(frame.header["callback_id"].as_u64().unwrap());
        }
        assert_eq!(drops, [11, 12, 13, 14, 99, 15]);
    }

    #[test]
    fn abandoned_invoke_results_release_their_disposers() {
        let (session, mut guest) = mock_tcp_session(None);
        let mut reader = BufReader::new(guest.try_clone().unwrap());
        let ch = AsyncFrameChannel::new();
        session
            .active_frames
            .lock()
            .unwrap()
            .insert(2, FrameSink::Async(ch.clone()));
        let (tx, rx) = mpsc::channel();
        session
            .active_frames
            .lock()
            .unwrap()
            .insert(3, FrameSink::Sync(tx));
        // Frame 1 already ended. Frame 2 has a result enqueued but its
        // future is dropped before consuming it. Frame 3 is a barrier.
        for id in 1..=3 {
            write_frame(
                &mut guest,
                &json!({
                    "type": "invoke_result", "frame_id": id, "ok": true,
                    "disposers": [10 * id + 1, 10 * id + 2]
                }),
                &[],
            )
            .unwrap();
        }
        let received = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        session.active_frames.lock().unwrap().remove(&2);
        drop(ch);
        session.send_drop_callback(99);
        drop(received);
        for expected in [12, 11, 22, 21, 99, 32, 31] {
            let frame = read_frame(&mut reader, 1024 * 1024).unwrap().unwrap();
            assert_eq!(frame.header["type"], "drop_callback");
            assert_eq!(frame.header["callback_id"], expected);
        }
    }

    #[test]
    fn mock_tcp_session_covers_ended_frame_zero_cb_and_async_blob_settlement() {
        let (session, mut guest) = mock_tcp_session(None);
        let mut guest_reader = BufReader::new(guest.try_clone().unwrap());

        // 1. Ended frame_id != 0 replies with an error instead of hitting bg_worker.
        write_frame(
            &mut guest,
            &json!({
                "type": "host_call",
                "req_id": 10,
                "frame_id": 9999,
                "ctx_id": 1,
                "op": "has",
                "params": { "name": "x" },
            }),
            &[],
        )
        .unwrap();
        let reply = read_frame(&mut guest_reader, 1024 * 1024)
            .unwrap()
            .expect("host_reply");
        assert_eq!(reply.header["type"], "host_reply");
        assert_eq!(reply.header["req_id"], 10);
        assert_eq!(reply.header["ok"], false);
        assert!(
            reply.header["error"]
                .as_str()
                .unwrap_or("")
                .contains("already ended")
        );

        // 2. load_module_reply rejects callback_id == 0.
        let (tx, rx) = mpsc::channel();
        session.pending_load_modules.lock().unwrap().insert(5, tx);
        write_frame(
            &mut guest,
            &json!({
                "type": "load_module_reply",
                "req_id": 5,
                "ok": true,
                "callback_id": 0,
                "manifest": { "name": "bad", "provides": [] },
            }),
            &[],
        )
        .unwrap();
        let err = rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .err()
            .expect("invalid module callback");
        assert!(err.contains("callback_id 0"), "{err}");

        // 3. Background blob_write keeps its returned reference alive for adoption.
        let root = Context::new();
        let ctx_id = session.register_execution_context(root.clone());
        let base_blobs = yacordis_loader::live_blobs();
        write_frame(
            &mut guest,
            &json!({
                "type": "host_call",
                "req_id": 20,
                "frame_id": 0,
                "ctx_id": ctx_id,
                "op": "blob_write",
                "params": {},
            }),
            b"bg-bytes",
        )
        .unwrap();
        let bg_reply = read_frame(&mut guest_reader, 1024 * 1024)
            .unwrap()
            .expect("bg blob_write reply");
        assert_eq!(bg_reply.header["ok"], true);
        let bg_ref = bg_reply.header["value"].clone();
        assert_eq!(yacordis_loader::live_blobs(), base_blobs + 1);
        let data = blobs::take(&bg_ref).expect("adopt bg blob");
        assert_eq!(data.as_slice(), b"bg-bytes");

        // 4. invoke_async settles minted blobs (keeps returned, drops unreturned).
        let session_for_guest = Arc::clone(&session);
        let guest_thread = std::thread::spawn(move || {
            let invoke = read_frame(&mut guest_reader, 1024 * 1024)
                .unwrap()
                .expect("invoke");
            let frame_id = invoke.header["frame_id"].as_u64().unwrap();
            // Mint one blob to keep and one to discard.
            write_frame(
                &mut guest,
                &json!({
                    "type": "host_call",
                    "req_id": 31,
                    "frame_id": frame_id,
                    "ctx_id": ctx_id,
                    "op": "blob_write",
                    "params": {},
                }),
                b"keep-me",
            )
            .unwrap();
            let keep_reply = read_frame(&mut guest_reader, 1024 * 1024)
                .unwrap()
                .expect("keep reply");
            let keep_ref = keep_reply.header["value"].clone();

            write_frame(
                &mut guest,
                &json!({
                    "type": "host_call",
                    "req_id": 32,
                    "frame_id": frame_id,
                    "ctx_id": ctx_id,
                    "op": "blob_write",
                    "params": {},
                }),
                b"drop-me",
            )
            .unwrap();
            let _ = read_frame(&mut guest_reader, 1024 * 1024)
                .unwrap()
                .expect("drop reply");

            write_frame(
                &mut guest,
                &json!({
                    "type": "invoke_result",
                    "frame_id": frame_id,
                    "ok": true,
                    "bailed": true,
                    "value": { "blob": keep_ref },
                }),
                &[],
            )
            .unwrap();
            drop(session_for_guest);
            keep_ref
        });

        let inv =
            block_on_sync(session.invoke_async("listener", 1, ctx_id, None, Value::Null, None));
        let keep_ref = guest_thread.join().unwrap();
        assert!(matches!(inv, AsyncInvocation::Ok { bailed: true, .. }));
        assert_eq!(yacordis_loader::live_blobs(), base_blobs + 1);
        let kept = blobs::take(&keep_ref).expect("returned async blob kept");
        assert_eq!(kept.as_slice(), b"keep-me");
        assert_eq!(yacordis_loader::live_blobs(), base_blobs);

        session.shutdown(Duration::from_millis(200));
    }
}
