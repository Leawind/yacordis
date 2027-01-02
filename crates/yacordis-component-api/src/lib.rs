//! Stable C-ABI boundary between a cordis host and components compiled as
//! cdylib binaries.
//!
//! Prebuilt component binaries cannot be assumed to share the host's rustc
//! version or dependency set, so the boundary deliberately does **not**
//! pass Rust types across. Everything crosses as one of:
//!
//! - **JSON bytes** ([`RawSlice`] for borrowed read-only inputs, [`RawBuffer`]
//!   for owned outputs and manifests) — configs, event payloads, service
//!   values, error messages (`serde_json::Value` on both sides);
//! - **u64 handles** — references to host-side objects (contexts,
//!   fibers, effects) owned by the host's handle table;
//! - **[`Blob`] references** — host-owned byte regions that messages carry
//!   by handle, for bulk data that must not be encoded or copied;
//! - **[`Callback`] / [`AsyncCallback`] function pointers and [`RawFuture`] /
//!   [`RawWakerFfi`] poll bridges** — synchronous and runtime-agnostic
//!   asynchronous component code the host invokes later (component bodies,
//!   listeners, disposers, effect setups, and [`HostFuture`] calls).
//!
//! The [`Component`] / [`AsyncComponent`] traits plus [`Context`] mirror the
//! shape of the native `yacordis::Component` API, so a component source looks
//! the same either way; [`register_component!`] (sync) and
//! [`register_async_component!`] (async) generate the exported symbols.
//!
//! # Authoring a component
//!
//! ```no_run
//! use yacordis_component_api::prelude::*;
//!
//! struct Greeter;
//!
//! impl Component for Greeter {
//!     fn name(&self) -> Option<&str> { Some("greeter") }
//!     fn inject(&self) -> Inject { Inject::required(&["database"]) }
//!     fn provides(&self) -> Vec<String> { vec!["greeter".to_owned()] }
//!     fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
//!         let greeting = config["greeting"].as_str().unwrap_or("hello").to_owned();
//!         ctx.set("greeter", json!({ "greeting": greeting }))
//!             .map_err(ComponentError::new)?;
//!         ctx.on("greet", move |_, args| {
//!             Some(serde_json::json!({ "text": format!("{greeting}, {}!", args["who"]) }))
//!         }).map_err(ComponentError::new)?;
//!         Ok(())
//!     }
//! }
//!
//! register_component!(Greeter);
//! ```
//!
//! Build with `crate-type = ["cdylib"]`; the host loads the resulting
//! binary with `yacordis-loader`.
//!
//! The context passed to a guest event listener belongs to the component
//! that registered it. Use [`Context::caller`] for a read-only view of
//! the event dispatcher's services during that invocation.
//!
//! # Memory protocol
//!
//! - Synchronous read-only inputs cross as borrowed [`RawSlice`] views owned
//!   by the caller for the duration of the call; the callee never frees them.
//! - Owned outputs cross as [`RawBuffer`]s allocated through
//!   `HostVTable::alloc_buffer` (so host and component share one heap even
//!   with static CRTs) and freed once by the consumer via
//!   `HostVTable::free_buffer`.
//! - Pre-vtable manifests are allocated by the component and freed once by the
//!   host via `yacordis_component_free_buffer`.
//!
//! # Trust model
//!
//! Loading a cdylib executes third-party native code in-process — the
//! same trust level as `require()` in the TypeScript original; the ABI
//! is a compatibility layer.
//!
//! # Thread safety
//!
//! The host may invoke (and drop) callbacks from any thread; component
//! closures must be `Send + Sync` in effect. The constructors enforce
//! this at the type level before erasure into [`Callback`].

#![deny(missing_docs)]

use serde_json::Value;

mod abi;
pub mod async_abi;
pub mod blob;
mod buffer;
mod callback;
mod component;
mod context;

pub use abi::log_level;
pub use abi::{
    ABI_VERSION, AsyncCallback, BLOB_KEY, CODE_PANIC, CODE_REUSED, Callback, HostVTable,
    POLL_PANIC, POLL_PENDING, POLL_READY_DISPOSERS, POLL_READY_ERR, POLL_READY_OK, RawAsyncStart,
    RawBuffer, RawCallbacks, RawFuture, RawInvoke, RawSlice, RawWakerFfi,
};
pub use async_abi::{HostFuture, RawFutureOutput, raw_waker_from_std, std_waker_from_raw};
pub use blob::{Blob, visit_blobs};
pub use buffer::{
    alloc_buffer, buffer_from_slice, buffer_from_vec, buffer_into_vec, buffer_to_json,
    buffer_to_string, free_buffer,
};
pub use callback::Disposable;
pub use component::{AsyncComponent, Component, ComponentError, ComponentResult, Inject};
pub use context::{
    Context, DispatchContext, EffectHandle, ListenerHandle, LogLevel, WorkOutcome, WorkToken,
};

/// Generate the exported symbols the loader expects.
///
/// The expression constructs the component on first use. The instance
/// lives for the whole process.
///
/// ```no_run
/// use yacordis_component_api::prelude::*;
///
/// register_component!(|_: &Context, _: &Value| Ok(()));
/// ```
#[macro_export]
macro_rules! register_component {
    ($component:expr) => {
        static __CORDIS_COMPONENT: std::sync::OnceLock<Box<dyn $crate::Component>> =
            std::sync::OnceLock::new();

        fn __yacordis_component() -> &'static dyn $crate::Component {
            let boxed = __CORDIS_COMPONENT.get_or_init(|| Box::new($component));
            let reference: &'static dyn $crate::Component = &**boxed;
            reference
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_abi_version() -> u32 {
            $crate::ABI_VERSION
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_manifest() -> $crate::RawBuffer {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::__manifest(__yacordis_component())
            }))
            .unwrap_or($crate::RawBuffer::EMPTY)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_apply() -> $crate::Callback {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::__apply_callback(__yacordis_component())
            }))
            .unwrap_or($crate::Callback::NULL)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_free_buffer(buffer: $crate::RawBuffer) {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::free_buffer(buffer);
            }));
        }
    };
}

/// Generate the exported symbols for an [`AsyncComponent`] (`cdylib` using
/// the async poll/waker bridge).
#[macro_export]
macro_rules! register_async_component {
    ($component:expr) => {
        static __CORDIS_ASYNC_COMPONENT: std::sync::OnceLock<Box<dyn $crate::AsyncComponent>> =
            std::sync::OnceLock::new();

        fn __yacordis_async_component() -> &'static dyn $crate::AsyncComponent {
            let boxed = __CORDIS_ASYNC_COMPONENT.get_or_init(|| Box::new($component));
            let reference: &'static dyn $crate::AsyncComponent = &**boxed;
            reference
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_abi_version() -> u32 {
            $crate::ABI_VERSION
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_manifest() -> $crate::RawBuffer {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::__manifest_async(__yacordis_async_component())
            }))
            .unwrap_or($crate::RawBuffer::EMPTY)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_apply() -> $crate::Callback {
            $crate::Callback::NULL
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_apply_async() -> $crate::AsyncCallback {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::__apply_async_callback(__yacordis_async_component())
            }))
            .unwrap_or($crate::AsyncCallback::NULL)
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn yacordis_component_free_buffer(buffer: $crate::RawBuffer) {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                $crate::free_buffer(buffer);
            }));
        }
    };
}

/// Ergonomic imports for component authors.
pub mod prelude {
    pub use crate::async_abi::HostFuture;
    pub use crate::blob::Blob;
    pub use crate::callback::Disposable;
    pub use crate::component::{
        AsyncComponent, Component, ComponentError, ComponentResult, Inject,
    };
    pub use crate::context::{
        Context, DispatchContext, EffectHandle, ListenerHandle, LogLevel, WorkOutcome, WorkToken,
    };
    pub use crate::{register_async_component, register_component};
    pub use serde_json::{Value, json};
}

/// Serialize a component's manifest for the boundary.
#[must_use]
pub fn __manifest(component: &dyn Component) -> RawBuffer {
    context::build_manifest_with(
        std::ptr::null(),
        component.name(),
        &component.inject(),
        &component.provides(),
    )
}

/// Serialize an async component's manifest for the boundary.
#[must_use]
pub fn __manifest_async(component: &dyn AsyncComponent) -> RawBuffer {
    context::build_manifest_with(
        std::ptr::null(),
        component.name(),
        &component.inject(),
        &component.provides(),
    )
}

/// Build the async apply callback for a `'static` [`AsyncComponent`].
#[must_use]
pub fn __apply_async_callback(component: &'static dyn AsyncComponent) -> AsyncCallback {
    let storage: Box<&'static dyn AsyncComponent> = Box::new(component);
    let user_data = Box::into_raw(storage).cast::<std::os::raw::c_void>();
    AsyncCallback {
        user_data,
        start_fn: Some(apply_async_trampoline_static),
        drop_fn: Some(drop_apply_async_static),
    }
}

unsafe extern "C" fn drop_apply_async_static(user_data: *mut std::os::raw::c_void) {
    // SAFETY: `user_data` came from `__apply_async_callback`.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        drop(Box::from_raw(
            user_data.cast::<&'static dyn AsyncComponent>(),
        ));
    }));
}

unsafe extern "C" fn apply_async_trampoline_static(
    user_data: *mut std::os::raw::c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
) -> RawFuture {
    // SAFETY: `user_data` is a live `&'static dyn AsyncComponent`.
    let component = unsafe { &*user_data.cast::<&'static dyn AsyncComponent>() };
    let bytes = unsafe { args.as_bytes() };
    let config = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(bytes).unwrap_or(Value::Null)
    };
    let context = Context::from_raw(env, ctx);
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        component.apply(context, config)
    })) {
        Ok(fut) => RawFuture::from_mapped_future(env, fut, |result| match result {
            Ok(()) => RawFutureOutput::Empty,
            Err(err) => RawFutureOutput::Error(err.to_string()),
        }),
        Err(_) => RawFuture::ready_err(env, "async component apply panicked"),
    }
}

/// Build the apply callback for a component instance that lives for the
/// whole process (`&'static`).
#[must_use]
pub fn __apply_callback(component: &'static dyn Component) -> Callback {
    // Heap-allocate the wide reference so the non-generic trampoline can
    // reconstruct `&dyn Component` (raw pointers to unsized types cannot be
    // cast back with `as`); `drop_fn` frees the allocation when the host
    // drops the callback record.
    let storage: Box<&'static dyn Component> = Box::new(component);
    let user_data = Box::into_raw(storage).cast::<std::os::raw::c_void>();
    Callback {
        user_data,
        invoke: Some(apply_trampoline_static),
        drop_fn: Some(drop_apply_static),
    }
}

/// Free the heap-allocated wide reference owned by an apply callback.
unsafe extern "C" fn drop_apply_static(user_data: *mut std::os::raw::c_void) {
    // SAFETY: `user_data` is the pointer from `__apply_callback`; the host
    // calls `drop_fn` exactly once for the callback record.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        drop(Box::from_raw(user_data.cast::<&'static dyn Component>()));
    }));
}

extern "C" fn apply_trampoline_static(
    user_data: *mut std::os::raw::c_void,
    env: *const HostVTable,
    ctx: u64,
    args: RawSlice,
    out_json: *mut RawBuffer,
    _out_callbacks: *mut RawCallbacks,
) -> i32 {
    // SAFETY: user_data is the leaked `&'static dyn Component` storage from
    // `__apply_callback`; env is the host vtable.
    let component = unsafe { &*user_data.cast::<&'static dyn Component>() };
    // SAFETY: caller keeps `args` valid and immutable for the call duration.
    let bytes = unsafe { args.as_bytes() };
    let config = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(bytes).unwrap_or(Value::Null)
    };
    let context = Context::from_raw(env, ctx);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        match component.apply(&context, &config) {
            Ok(()) => 0,
            Err(err) => {
                if !out_json.is_null() {
                    let msg = err.to_string();
                    // SAFETY: `out_json` was verified non-null above.
                    unsafe {
                        *out_json = buffer::buffer_from_slice_with(env, msg.as_bytes());
                    }
                }
                3
            }
        }
    }));
    result.unwrap_or(CODE_PANIC)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::buffer::{buffer_to_json, free_buffer};

    struct ManifestComponent;

    impl Component for ManifestComponent {
        fn name(&self) -> Option<&str> {
            Some("manifest-demo")
        }

        fn inject(&self) -> Inject {
            Inject::required(&["database"]).opt("cache")
        }

        fn provides(&self) -> Vec<String> {
            vec!["greeter".into(), "greeter/extra".into()]
        }

        fn apply(&self, _: &Context, _: &Value) -> ComponentResult {
            Ok(())
        }
    }

    #[test]
    fn manifest_emits_provides_and_the_abi_version() {
        let raw = __manifest(&ManifestComponent);
        let doc = buffer_to_json(raw).expect("manifest json");
        free_buffer(raw);
        assert_eq!(doc["name"], json!("manifest-demo"));
        assert_eq!(doc["inject"]["required"], json!(["database"]));
        assert_eq!(doc["inject"]["optional"], json!(["cache"]));
        assert_eq!(doc["provides"], json!(["greeter", "greeter/extra"]));
        assert_eq!(doc["abi"], json!(ABI_VERSION));
    }

    #[test]
    fn apply_callback_owns_its_state_through_drop_fn() {
        static COMPONENT: ManifestComponent = ManifestComponent;
        let callback = __apply_callback(&COMPONENT);
        assert!(
            callback.invoke.is_some(),
            "apply callback has an entry point"
        );
        let drop_fn = callback.drop_fn.expect("apply callback has a drop_fn");

        let mut out_json = RawBuffer::EMPTY;
        let mut out_callbacks = RawCallbacks::EMPTY;
        let invoke = callback.invoke.expect("entry point");
        let code = unsafe {
            (invoke)(
                callback.user_data,
                std::ptr::null(),
                0,
                RawSlice::from_bytes(b"null"),
                &mut out_json,
                &mut out_callbacks,
            )
        };
        assert_eq!(code, 0);

        // SAFETY: the callback record is dropped exactly once here.
        unsafe { drop_fn(callback.user_data) };
    }

    #[test]
    fn manifest_async_and_apply_async_callback_cover_all_paths() {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::Waker;

        struct AsyncDemo;
        impl AsyncComponent for AsyncDemo {
            fn name(&self) -> Option<&str> {
                Some("async-demo")
            }
            fn inject(&self) -> Inject {
                Inject::required(&["db"])
            }
            fn provides(&self) -> Vec<String> {
                vec!["svc".into()]
            }
            fn apply(
                &self,
                _: Context,
                config: Value,
            ) -> Pin<Box<dyn Future<Output = ComponentResult> + Send>> {
                if config["start_panic"].as_bool() == Some(true) {
                    panic!("start panic");
                }
                let fail = config["fail"].as_bool() == Some(true);
                let poll_panic = config["poll_panic"].as_bool() == Some(true);
                Box::pin(async move {
                    if poll_panic {
                        panic!("poll panic");
                    }
                    if fail {
                        Err(ComponentError::new("async fail"))
                    } else {
                        Ok(())
                    }
                })
            }
        }
        static ASYNC_DEMO: AsyncDemo = AsyncDemo;

        let raw = __manifest_async(&ASYNC_DEMO);
        let doc = buffer_to_json(raw).expect("manifest json");
        free_buffer(raw);
        assert_eq!(doc["name"], "async-demo");
        assert_eq!(doc["inject"]["required"], json!(["db"]));
        assert_eq!(doc["provides"], json!(["svc"]));

        let cb = __apply_async_callback(&ASYNC_DEMO);
        let waker = Waker::noop();
        let run = |cfg: &[u8]| {
            let fut = unsafe {
                (cb.start_fn.unwrap())(cb.user_data, std::ptr::null(), 0, RawSlice::from_bytes(cfg))
            };
            let mut out = RawBuffer::EMPTY;
            let mut cbs = RawCallbacks::EMPTY;
            let code = unsafe {
                (fut.poll_fn.unwrap())(fut.data, raw_waker_from_std(waker), &mut out, &mut cbs)
            };
            unsafe { (fut.drop_fn.unwrap())(fut.data) };
            (code, out)
        };

        let (code, _) = run(b"");
        assert_eq!(code, POLL_READY_OK);
        let (code, out) = run(br#"{"fail":true}"#);
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(buffer_to_string(out), "async fail");
        free_buffer(out);
        let (code, out) = run(br#"{"start_panic":true}"#);
        assert_eq!(code, POLL_READY_ERR);
        assert_eq!(buffer_to_string(out), "async component apply panicked");
        free_buffer(out);
        let (code, _) = run(br#"{"poll_panic":true}"#);
        assert_eq!(code, POLL_PANIC);

        unsafe { (cb.drop_fn.unwrap())(cb.user_data) };
    }

    #[test]
    fn apply_trampoline_static_handles_errors_panics_and_null_out() {
        #[derive(Debug)]
        struct PanicDisplay;
        impl std::fmt::Display for PanicDisplay {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("display boom");
            }
        }
        impl std::error::Error for PanicDisplay {}

        struct EdgeComponent;
        impl Component for EdgeComponent {
            fn apply(&self, _: &Context, config: &Value) -> ComponentResult {
                if config["panic"].as_bool() == Some(true) {
                    panic!("sync boom");
                }
                if config["panic_display"].as_bool() == Some(true) {
                    return Err(ComponentError::new(PanicDisplay));
                }
                if config["err"].as_bool() == Some(true) {
                    return Err(ComponentError::new("sync err"));
                }
                Ok(())
            }
        }
        static EDGE: EdgeComponent = EdgeComponent;
        let cb = __apply_callback(&EDGE);
        let invoke = cb.invoke.unwrap();

        let mut out = RawBuffer::EMPTY;
        let mut cbs = RawCallbacks::EMPTY;
        assert_eq!(
            unsafe {
                invoke(
                    cb.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::from_bytes(br#"{"err":true}"#),
                    &mut out,
                    &mut cbs,
                )
            },
            3
        );
        assert_eq!(buffer_to_string(out), "sync err");
        free_buffer(out);

        assert_eq!(
            unsafe {
                invoke(
                    cb.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::from_bytes(br#"{"err":true}"#),
                    std::ptr::null_mut(),
                    &mut cbs,
                )
            },
            3
        );
        assert_eq!(
            unsafe {
                invoke(
                    cb.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::from_bytes(br#"{"panic":true}"#),
                    &mut out,
                    &mut cbs,
                )
            },
            CODE_PANIC
        );
        assert_eq!(
            unsafe {
                invoke(
                    cb.user_data,
                    std::ptr::null(),
                    0,
                    RawSlice::from_bytes(br#"{"panic_display":true}"#),
                    &mut out,
                    &mut cbs,
                )
            },
            CODE_PANIC
        );
        unsafe { (cb.drop_fn.unwrap())(cb.user_data) };
    }
}
