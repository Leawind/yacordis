//! Adapter presenting an out-of-process IPC component as `Arc<dyn Component>`.

use std::any::Any;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use yacordis::{
    Component, ComponentError, ComponentResult, Context, EffectOutcome, Inject, MaybeAsync,
};

use crate::lease::SessionLease;
use crate::session::{AsyncInvocation, GuestCallback, Invocation, IpcSession};

/// Reserved callback id for the guest module's root `apply` entry point.
pub(crate) const ROOT_CALLBACK_ID: u64 = 0;

/// Component adapter backed by an active [`IpcSession`].
pub(crate) struct IpcComponent {
    name: Option<String>,
    inject: Inject,
    provides: Vec<String>,
    owner: yacordis::ComponentOwner,
    session: Mutex<Option<Arc<IpcSession>>>,
    /// `None` for the root component (id 0 is owned by the guest module);
    /// `Some(GuestCallback)` for child components so dropping the adapter
    /// notifies the guest to release the callback entry.
    _child_callback: Option<GuestCallback>,
    apply_callback_id: u64,
}

impl IpcComponent {
    pub(crate) fn create_root(
        name: Option<String>,
        inject: Inject,
        provides: Vec<String>,
        session: Arc<IpcSession>,
        lease: &Arc<SessionLease>,
    ) -> Arc<Self> {
        let adapter = Arc::new(Self {
            name,
            inject,
            provides,
            owner: lease.fibers.owner(),
            session: Mutex::new(Some(session)),
            _child_callback: None,
            apply_callback_id: ROOT_CALLBACK_ID,
        });
        lease.register_adapter(Arc::downgrade(&adapter));
        adapter
    }

    pub(crate) fn create_child(
        name: Option<String>,
        inject: Inject,
        provides: Vec<String>,
        session: Arc<IpcSession>,
        cb: GuestCallback,
        lease: Arc<SessionLease>,
    ) -> Arc<Self> {
        let callback_id = cb.id();
        let adapter = Arc::new(Self {
            name,
            inject,
            provides,
            owner: lease.fibers.owner(),
            session: Mutex::new(Some(session)),
            _child_callback: Some(cb),
            apply_callback_id: callback_id,
        });
        // Weak pointers from new_cyclic still have a strong count of zero
        // and can be pruned by a concurrent registration.
        lease.register_adapter(Arc::downgrade(&adapter));
        adapter
    }

    pub(crate) fn display_name(&self) -> String {
        self.name
            .clone()
            .unwrap_or_else(|| "unnamed-ipc-component".to_owned())
    }

    /// Detach the session reference so the adapter becomes inert after unload.
    pub(crate) fn detach_session(&self) -> Option<Arc<IpcSession>> {
        self.session.lock().unwrap().take()
    }

    /// Register cleanup first, so the context remains usable until all guest
    /// disposers and nested effects have completed.
    fn begin_apply(&self, ctx: &Context) -> Result<ApplyGuard, ComponentError> {
        let session = self
            .session
            .lock()
            .unwrap()
            .clone()
            .filter(|session| session.is_alive())
            .ok_or_else(|| ComponentError::new("component host is unloaded or disconnected"))?;
        let ctx_id = session.register_execution_context(ctx.clone());
        let cleanup = session.clone();
        if let Err(err) = ctx.effect("yacordis-ipc/context-cleanup", move |_| {
            Ok(EffectOutcome::One(Box::new(move || {
                cleanup.release_execution(ctx_id)
            })))
        }) {
            session.release_execution(ctx_id);
            return Err(ComponentError::new(err.to_string()));
        }
        Ok(ApplyGuard { session, ctx_id })
    }
}

/// A cancelled, failed or abandoned apply sends the same cancellation as a
/// successful execution entering teardown. Registering the guard last puts
/// the signal before the guest's own disposers in reverse teardown order.
struct ApplyGuard {
    session: Arc<IpcSession>,
    ctx_id: u64,
}

impl Drop for ApplyGuard {
    fn drop(&mut self) {
        self.session.send_cancel_context(self.ctx_id);
    }
}

impl ApplyGuard {
    fn finish(self, ctx: &Context, disposers: Option<EffectOutcome>) -> ComponentResult {
        if let Some(outcome) = disposers {
            ctx.effect("yacordis-ipc/apply-disposers", move |_| Ok(outcome))?;
        }
        ctx.effect("yacordis-ipc/fiber-cancel", move |_| {
            Ok(EffectOutcome::One(Box::new(move || drop(self))))
        })?;
        Ok(())
    }
}

impl Component for IpcComponent {
    fn fiber_owner(&self) -> Option<yacordis::ComponentOwner> {
        Some(self.owner.clone())
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    fn inject(&self) -> Inject {
        self.inject.clone()
    }

    fn provides(&self) -> Vec<String> {
        self.provides.clone()
    }

    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let guard = self.begin_apply(ctx)?;
        let disposers =
            match guard
                .session
                .invoke("apply", self.apply_callback_id, guard.ctx_id, None, config)
            {
                Invocation::Ok { .. } => None,
                Invocation::Disposers(disposers) => Some(EffectOutcome::Many(disposers)),
                Invocation::Failed(message) => return Err(ComponentError::new(message)),
            };
        guard.finish(ctx, disposers)
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        _parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        let guard = match self.begin_apply(&ctx) {
            Ok(guard) => guard,
            Err(error) => return MaybeAsync::Ready(Err(error)),
        };
        let apply_callback_id = self.apply_callback_id;
        MaybeAsync::Pending(Box::pin(async move {
            let disposers = match guard
                .session
                .invoke_async("apply", apply_callback_id, guard.ctx_id, None, config, None)
                .await
            {
                AsyncInvocation::Ok { .. } => None,
                AsyncInvocation::Disposers(disposers) => Some(EffectOutcome::AsyncMany(disposers)),
                AsyncInvocation::Failed(message) => return Err(ComponentError::new(message)),
            };
            guard.finish(&ctx, disposers)
        }))
    }
}
