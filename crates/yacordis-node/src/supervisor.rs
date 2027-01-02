//! Opt-in worker supervision. The persistent owner of each registration is
//! a native child of the installing context, outside the guest's lifetime.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use serde_json::Value;
use yacordis::{ComponentError, Context, EffectOutcome, FiberHandle, FiberState};

use super::{DisconnectInfo, IpcError, NodeOptions, NodeWorker, absolutize};

/// Lifetime restart budget for one group. The initial launch is not a retry.
/// All retry attempts count, including successful launches followed by a crash.
#[derive(Clone, Copy, Debug)]
pub struct RestartPolicy {
    /// Maximum number of retries. Zero disables recovery.
    pub max_restarts: u32,
    /// Delay before the first retry. Doubles on each subsequent attempt.
    pub initial_delay: Duration,
    /// Upper bound on the delay between attempts.
    pub max_delay: Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_restarts: 0,
            initial_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(30),
        }
    }
}

/// Process state, independent of the activation state of individual plugins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorState {
    /// A live worker accepts installations.
    Running,
    /// Waiting to restart.
    Backoff,
    /// Launching a new guest or reimporting plugins.
    Restarting,
    /// Budget exhausted, or the host could not start its recovery thread.
    Exhausted,
    /// Explicitly stopped or no registrations remain after a disconnect.
    Stopped,
}

/// An explicitly managed process group. Use one supervisor per isolated
/// plugin, or install several plugins into one supervisor to share memory,
/// a crash boundary and a restart budget.
///
/// Recovery only reimports registered modules with their original config.
/// It never retries RPCs or events. No recovery thread exists during normal
/// operation. Dropping the supervisor removes every registration.
pub struct NodeSupervisor(Arc<Group>);

struct Group {
    options: NodeOptions,
    policy: RestartPolicy,
    changed: Condvar,
    inner: Mutex<Inner>,
}

struct Inner {
    worker: Option<Arc<NodeWorker>>,
    state: SupervisorState,
    attempts: u32,
    last_disconnect: Option<DisconnectInfo>,
    error: Option<String>,
    // Shutdown owns both sets. Only committed members can trigger a restart
    // or be imported into a replacement worker.
    installing: BTreeMap<u64, Arc<Member>>,
    members: BTreeMap<u64, Arc<Member>>,
}

struct Member {
    path: PathBuf,
    config: Value,
    scope: OnceLock<Context>,
    child: Mutex<Result<FiberHandle, String>>,
}

/// Stable control over one installation, independent of subprocess restarts.
/// Dispose this handle to unregister. Dropping the handle alone does not
/// remove the plugin, just like dropping a regular fiber handle.
#[derive(Clone)]
pub struct SupervisedPlugin {
    owner: FiberHandle,
    group: Weak<Group>,
}

impl SupervisedPlugin {
    fn member(&self) -> Option<Arc<Member>> {
        self.group.upgrade()?.active_member(self.owner.id()?)
    }

    /// Last installed guest fiber's state. Disposed during restart downtime.
    #[must_use]
    pub fn state(&self) -> FiberState {
        let Some(member) = self.member() else {
            return FiberState::Disposed;
        };
        member
            .child
            .lock()
            .unwrap()
            .as_ref()
            .map_or(FiberState::Failed, FiberHandle::state)
    }

    /// Current plugin import, installation or apply failure, if any.
    #[must_use]
    pub fn error(&self) -> Option<String> {
        let member = self.member()?;
        let child = member.child.lock().unwrap().clone();
        match child {
            Ok(fiber) => fiber.error().map(|e| e.to_string()),
            Err(err) => Some(err),
        }
    }

    /// Cancel future restores and dispose the current installation.
    pub fn dispose(&self) -> bool {
        self.owner.dispose()
    }

    /// Asynchronous counterpart of [Self::dispose].
    pub async fn dispose_async(&self) -> bool {
        self.owner.dispose_async().await
    }
}

impl NodeSupervisor {
    /// Start one process. Initial launch errors are returned to the caller.
    pub fn spawn(options: NodeOptions, policy: RestartPolicy) -> Result<Self, IpcError> {
        let group = Arc::new(Group {
            options,
            policy,
            changed: Condvar::new(),
            inner: Mutex::new(Inner {
                worker: None,
                state: SupervisorState::Restarting,
                attempts: 0,
                last_disconnect: None,
                error: None,
                installing: BTreeMap::new(),
                members: BTreeMap::new(),
            }),
        });
        let worker = group.launch(0)?;
        {
            let mut inner = group.inner.lock().unwrap();
            if !worker.is_alive() {
                return Err(IpcError::Protocol("worker exited during startup".into()));
            }
            inner.worker = Some(worker);
            inner.state = SupervisorState::Running;
        }
        Ok(Self(group))
    }

    /// Import a plugin and start its first activation in the supplied scope.
    /// Pending dependencies or asynchronous apply may delay activation.
    /// Importing a module blocks, so call this on a host management thread.
    /// Registration commits after child installation on the same live worker.
    /// An interrupted installation is excluded from recovery.
    pub fn install(
        &self,
        ctx: &Context,
        entry: impl AsRef<Path>,
        config: impl Into<Value>,
    ) -> Result<SupervisedPlugin, ComponentError> {
        // A parent restart keeps the same fiber id. Bind this request to
        // the execution that began it, including the blocking ESM import.
        let parent = ctx.fiber().signal();
        if parent.is_cancelled() {
            return Err(ComponentError::new("plugin scope inactive"));
        }
        let worker = self
            .0
            .inner
            .lock()
            .unwrap()
            .worker
            .clone()
            .ok_or_else(|| ComponentError::new("worker is not running"))?;
        let path = absolutize(entry.as_ref())?;
        let module = worker.load_file(&path)?;
        if parent.is_cancelled() {
            return Err(ComponentError::new("plugin installation interrupted"));
        }
        let member = Arc::new(Member {
            path,
            config: config.into(),
            scope: OnceLock::new(),
            child: Mutex::new(Err("not yet installed".into())),
        });
        let group = Arc::downgrade(&self.0);
        let slot = Arc::downgrade(&member);
        // The parent is stable across guest failures. Reusing its context
        // for each generation preserves isolation and ordinary teardown.
        let owner = ctx.provide(&[], move |scope| {
            let member = slot
                .upgrade()
                .ok_or_else(|| ComponentError::new("plugin removed"))?;
            member
                .scope
                .set(scope.clone())
                .map_err(|_| ComponentError::new("plugin already registered"))?;
            let id = scope.fiber().id().unwrap();
            let group = group.clone();
            scope.effect("yacordis-node/supervisor", move |_| {
                Ok(EffectOutcome::One(Box::new(move || {
                    if let Some(group) = group.upgrade() {
                        group.remove(id);
                    }
                })))
            })?;
            Ok(())
        })?;
        let register = || -> Result<(), ComponentError> {
            let scope = member
                .scope
                .get()
                .ok_or_else(|| ComponentError::new("plugin scope inactive"))?;
            let current = |inner: &Inner| {
                !parent.is_cancelled()
                    && owner.is_active()
                    && worker.is_alive()
                    && inner
                        .worker
                        .as_ref()
                        .is_some_and(|w| Arc::ptr_eq(w, &worker))
            };
            // Shutdown must be able to retire the owner before the first
            // apply can publish. Component callbacks run outside this lock.
            let id = owner.id().unwrap();
            {
                let mut inner = self.0.inner.lock().unwrap();
                if !current(&inner) {
                    return Err(ComponentError::new("plugin installation interrupted"));
                }
                inner.installing.insert(id, member.clone());
            }
            let child = scope.component_dyn(module.component(), member.config.clone())?;
            // Publish the child and its recovery eligibility atomically with
            // respect to disconnect, parent teardown and shutdown.
            let mut inner = self.0.inner.lock().unwrap();
            if !current(&inner) {
                return Err(ComponentError::new("plugin installation interrupted"));
            }
            let member = inner
                .installing
                .remove(&id)
                .ok_or_else(|| ComponentError::new("plugin installation interrupted"))?;
            *member.child.lock().unwrap() = Ok(child);
            inner.members.insert(id, member);
            Ok(())
        };
        if let Err(err) = register() {
            owner.dispose();
            return Err(err);
        }
        Ok(SupervisedPlugin {
            owner,
            group: Arc::downgrade(&self.0),
        })
    }

    /// Current state of the process group.
    #[must_use]
    pub fn state(&self) -> SupervisorState {
        self.0.inner.lock().unwrap().state
    }

    /// Total restarts attempted over this supervisor's lifetime.
    #[must_use]
    pub fn restart_count(&self) -> u32 {
        self.0.inner.lock().unwrap().attempts
    }

    /// Last published worker's termination evidence, retained after recovery.
    #[must_use]
    pub fn disconnect_info(&self) -> Option<DisconnectInfo> {
        self.0.inner.lock().unwrap().last_disconnect.clone()
    }

    /// Last failure to launch a replacement worker, cleared by successful launch.
    #[must_use]
    pub fn restart_error(&self) -> Option<String> {
        self.0.inner.lock().unwrap().error.clone()
    }

    /// Stop accepting plugins, interrupt any backoff and remove every
    /// registration. An already-started import can finish but cannot publish.
    pub fn shutdown(&self) {
        let (mut members, mut installing, worker) = {
            let mut inner = self.0.inner.lock().unwrap();
            inner.state = SupervisorState::Stopped;
            self.0.changed.notify_all();
            (
                std::mem::take(&mut inner.members),
                std::mem::take(&mut inner.installing),
                inner.worker.take(),
            )
        };
        // Preserve reverse installation order across overlapping installs.
        members.append(&mut installing);
        for member in members.into_values().rev() {
            member.scope.get().unwrap().fiber().dispose();
        }
        drop(worker);
    }
}

impl Drop for NodeSupervisor {
    fn drop(&mut self) {
        self.shutdown()
    }
}

impl Group {
    fn active_member(&self, id: u64) -> Option<Arc<Member>> {
        let member = self.inner.lock().unwrap().members.get(&id).cloned()?;
        member.scope.get()?.fiber().is_active().then_some(member)
    }

    fn remove(&self, id: u64) {
        let mut inner = self.inner.lock().unwrap();
        let removed = inner
            .members
            .remove(&id)
            .or_else(|| inner.installing.remove(&id));
        if inner.members.is_empty() && inner.worker.is_none() {
            inner.state = SupervisorState::Stopped;
            self.changed.notify_all();
        }
        drop(inner);
        drop(removed);
    }

    fn launch(self: &Arc<Self>, attempt: u32) -> Result<Arc<NodeWorker>, IpcError> {
        let group = Arc::downgrade(self);
        let mut opts = self.options.clone();
        let notify = opts.ipc.on_disconnect.take();
        opts.ipc.on_disconnect = Some(Arc::new(move |why| {
            if let Some(group) = group.upgrade() {
                group.disconnected(attempt);
            }
            if let Some(cb) = &notify {
                cb(why);
            }
        }));
        NodeWorker::spawn_with_options(&opts).map(Arc::new)
    }

    fn disconnected(self: &Arc<Self>, attempt: u32) {
        let (worker, retry) = {
            let mut inner = self.inner.lock().unwrap();
            if attempt != inner.attempts {
                return;
            }
            let Some(worker) = inner.worker.take() else {
                return;
            };
            inner.last_disconnect = worker.disconnect_info();
            inner.state = if inner.members.is_empty() {
                SupervisorState::Stopped
            } else if attempt >= self.policy.max_restarts {
                SupervisorState::Exhausted
            } else {
                SupervisorState::Backoff
            };
            (worker, inner.state == SupervisorState::Backoff)
        };
        if retry {
            let group = self.clone();
            if let Err(err) = std::thread::Builder::new()
                .name("yacordis-node-restart".into())
                .spawn(move || {
                    drop(worker);
                    group.recover()
                })
            {
                let mut inner = self.inner.lock().unwrap();
                if inner.state != SupervisorState::Stopped {
                    inner.error = Some(err.to_string());
                    inner.state = SupervisorState::Exhausted;
                }
            }
        }
    }

    fn recover(self: Arc<Self>) {
        loop {
            let (attempt, members) = {
                let mut inner = self.inner.lock().unwrap();
                if inner.state == SupervisorState::Stopped {
                    return;
                }
                if inner.attempts >= self.policy.max_restarts {
                    inner.state = SupervisorState::Exhausted;
                    return;
                }
                inner.state = SupervisorState::Backoff;
                let delay = self
                    .policy
                    .initial_delay
                    .saturating_mul(1u32 << inner.attempts.min(31))
                    .min(self.policy.max_delay);
                let (mut inner, _) = self
                    .changed
                    .wait_timeout_while(inner, delay, |s| s.state == SupervisorState::Backoff)
                    .unwrap();
                if inner.state == SupervisorState::Stopped {
                    return;
                }
                inner.attempts += 1;
                inner.state = SupervisorState::Restarting;
                (
                    inner.attempts,
                    inner.members.keys().copied().collect::<Vec<_>>(),
                )
            };

            // No group lock across subprocess calls, callbacks or disposal.
            let result = self.launch(attempt);
            if let Ok(worker) = &result {
                for id in members {
                    if !worker.is_alive() {
                        break;
                    }
                    // Keep only the path across a blocking import. Removing a
                    // registration must release its context, config and error
                    // even while this or another guest module is still loading.
                    let Some(path) = self.active_member(id).map(|member| member.path.clone())
                    else {
                        continue;
                    };
                    let module = worker.load_file(path);
                    let Some(member) = self.active_member(id) else {
                        continue;
                    };
                    let scope = member.scope.get().unwrap();
                    let child = module.map_err(|e| e.to_string()).and_then(|module| {
                        scope
                            .component_dyn(module.component(), member.config.clone())
                            .map_err(|e| e.to_string())
                    });
                    *member.child.lock().unwrap() = child;
                }
            }
            let mut inner = self.inner.lock().unwrap();
            if inner.state == SupervisorState::Stopped {
                return;
            }
            match result {
                Ok(worker) if worker.is_alive() => {
                    inner.worker = Some(worker);
                    inner.state = SupervisorState::Running;
                    inner.error = None;
                    return;
                }
                Ok(worker) => {
                    inner.error = Some("worker exited during restart".into());
                    drop(inner);
                    drop(worker);
                }
                Err(err) => inner.error = Some(err.to_string()),
            }
        }
    }
}
