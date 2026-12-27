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
    session: Mutex<Option<Arc<IpcSession>>>,
    /// `None` for the root component (id 0 is owned by the guest module);
    /// `Some(GuestCallback)` for child components so dropping the adapter
    /// notifies the guest to release the callback entry.
    child_callback: Option<GuestCallback>,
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
        Arc::new_cyclic(|weak| {
            lease.register_adapter(weak.clone());
            Self {
                name,
                inject,
                provides,
                session: Mutex::new(Some(session)),
                child_callback: None,
                apply_callback_id: ROOT_CALLBACK_ID,
            }
        })
    }

    pub(crate) fn create_child(
        name: Option<String>,
        inject: Inject,
        provides: Vec<String>,
        session: Arc<IpcSession>,
        callback_id: u64,
        lease: Arc<SessionLease>,
    ) -> Arc<Self> {
        let cb = GuestCallback::new(Arc::clone(&session), callback_id);
        Arc::new_cyclic(|weak| {
            lease.register_adapter(weak.clone());
            Self {
                name,
                inject,
                provides,
                session: Mutex::new(Some(session)),
                child_callback: Some(cb),
                apply_callback_id: callback_id,
            }
        })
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

    fn session(&self) -> Option<Arc<IpcSession>> {
        self.session.lock().unwrap().clone()
    }
}

impl Component for IpcComponent {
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
        let _keep_child = self.child_callback.as_ref().map(GuestCallback::id);
        let Some(session) = self.session() else {
            return Err(ComponentError::new("component host is unloaded"));
        };
        if session.lease.is_closed() {
            return Err(ComponentError::new("component host is unloaded"));
        }

        let (ctx_id, exec_ctx_ids) = session.register_execution_context(ctx.clone());

        // START bookend: runs LAST in reverse teardown order, after guest
        // disposers have finished reading the context.
        let cleanup_session = Arc::clone(&session);
        let cleanup_ids = Arc::clone(&exec_ctx_ids);
        if let Err(err) = ctx.effect("yacordis-ipc/context-cleanup", move |_| {
            let disposer = move || cleanup_session.remove_execution_contexts(&cleanup_ids);
            Ok(EffectOutcome::One(Box::new(disposer)))
        }) {
            session.remove_execution_contexts(&exec_ctx_ids);
            return Err(ComponentError::new(err.to_string()));
        }

        match session.invoke("apply", self.apply_callback_id, ctx_id, None, config) {
            Invocation::Ok { .. } => {
                // END bookend: runs FIRST in reverse teardown order, aborting
                // `ctx.fiber.signal` on the guest immediately when unload starts.
                let cancel_session = Arc::clone(&session);
                let _ = ctx.effect("yacordis-ipc/fiber-cancel", move |_| {
                    let disposer = move || cancel_session.send_cancel_context(ctx_id);
                    Ok(EffectOutcome::One(Box::new(disposer)))
                });
                Ok(())
            }
            Invocation::Disposers(disposers) => {
                if !disposers.is_empty()
                    && ctx
                        .effect("yacordis-ipc/apply-disposers", move |_| {
                            Ok(EffectOutcome::Many(disposers))
                        })
                        .is_err()
                {
                    session.send_cancel_context(ctx_id);
                    return Err(ComponentError::new(
                        "failed to register component apply cleanup disposers",
                    ));
                }
                let cancel_session = Arc::clone(&session);
                let _ = ctx.effect("yacordis-ipc/fiber-cancel", move |_| {
                    let disposer = move || cancel_session.send_cancel_context(ctx_id);
                    Ok(EffectOutcome::One(Box::new(disposer)))
                });
                Ok(())
            }
            Invocation::Failed(message) => {
                session.send_cancel_context(ctx_id);
                Err(ComponentError::new(message))
            }
        }
    }

    fn apply_async(
        &self,
        ctx: Context,
        config: Value,
        _parsed: Option<Arc<dyn Any + Send + Sync>>,
    ) -> MaybeAsync<'static, ComponentResult> {
        let _keep_child = self.child_callback.as_ref().map(GuestCallback::id);
        let Some(session) = self.session() else {
            return MaybeAsync::Ready(Err(ComponentError::new("component host is unloaded")));
        };
        if session.lease.is_closed() {
            return MaybeAsync::Ready(Err(ComponentError::new("component host is unloaded")));
        }

        let (ctx_id, exec_ctx_ids) = session.register_execution_context(ctx.clone());

        // START bookend: runs LAST in reverse teardown order, after guest
        // disposers have finished reading the context.
        let cleanup_session = Arc::clone(&session);
        let cleanup_ids = Arc::clone(&exec_ctx_ids);
        if let Err(err) = ctx.effect("yacordis-ipc/context-cleanup", move |_| {
            let disposer = move || cleanup_session.remove_execution_contexts(&cleanup_ids);
            Ok(EffectOutcome::One(Box::new(disposer)))
        }) {
            session.remove_execution_contexts(&exec_ctx_ids);
            return MaybeAsync::Ready(Err(ComponentError::new(err.to_string())));
        }

        let apply_callback_id = self.apply_callback_id;
        MaybeAsync::Pending(Box::pin(async move {
            struct CancelOnDrop {
                session: Arc<IpcSession>,
                ctx_id: u64,
                armed: bool,
            }
            impl Drop for CancelOnDrop {
                fn drop(&mut self) {
                    if self.armed {
                        self.session.send_cancel_context(self.ctx_id);
                    }
                }
            }

            let mut cancel_guard = CancelOnDrop {
                session: Arc::clone(&session),
                ctx_id,
                armed: true,
            };

            let outcome = session
                .invoke_async("apply", apply_callback_id, ctx_id, None, config, None)
                .await;
            cancel_guard.armed = false;

            match outcome {
                AsyncInvocation::Ok { .. } => {
                    let cancel_session = Arc::clone(&session);
                    let _ = ctx.effect("yacordis-ipc/fiber-cancel", move |_| {
                        let disposer = move || cancel_session.send_cancel_context(ctx_id);
                        Ok(EffectOutcome::One(Box::new(disposer)))
                    });
                    Ok(())
                }
                AsyncInvocation::Disposers(disposers) => {
                    if !disposers.is_empty()
                        && ctx
                            .effect("yacordis-ipc/apply-disposers", move |_| {
                                Ok(EffectOutcome::AsyncMany(disposers))
                            })
                            .is_err()
                    {
                        session.send_cancel_context(ctx_id);
                        return Err(ComponentError::new(
                            "failed to register component apply cleanup disposers",
                        ));
                    }
                    let cancel_session = Arc::clone(&session);
                    let _ = ctx.effect("yacordis-ipc/fiber-cancel", move |_| {
                        let disposer = move || cancel_session.send_cancel_context(ctx_id);
                        Ok(EffectOutcome::One(Box::new(disposer)))
                    });
                    Ok(())
                }
                AsyncInvocation::Failed(message) => {
                    session.send_cancel_context(ctx_id);
                    Err(ComponentError::new(message))
                }
            }
        }))
    }
}
