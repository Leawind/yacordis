//! A component that creates, opens, hands over, releases and reads blobs:
//! the component half of the blob integration test.
//!
//! The listeners below answer one event each, so the host can drive a
//! scenario at a time and check what became of every reference. Work units
//! use the token as their context: `WorkToken::blob` allocates the result,
//! `WorkToken::open` reads a blob the host published.

use std::thread;
use std::time::Duration;

use yacordis_component_api::prelude::*;

struct BlobComponent;

impl Component for BlobComponent {
    fn name(&self) -> Option<&str> {
        Some("blob-demo")
    }

    fn inject(&self) -> Inject {
        Inject::required(&["blob-dep"])
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        // Create and return: the host adopts the reference.
        ctx.on("blob/make", |ctx, args| {
            let blob = fill(ctx, args)?;
            Some(json!({ "len": blob.len(), "pixels": blob }))
        })
        .map_err(ComponentError::new)?;

        // Open a reference the host published, read it, and hand the
        // reader's own reference back.
        ctx.on("blob/echo", |ctx, args| {
            let blob = ctx.open(&args["pixels"])?;
            Some(json!({
                "len": blob.len(),
                "sum": sum(blob.as_slice()),
                "pixels": blob,
            }))
        })
        .map_err(ComponentError::new)?;

        // Publish a reference through an event, then open it again: the
        // host's listener only shares the bytes, so the reference is still
        // there.
        ctx.on("blob/emit-share", |ctx, args| {
            let blob = fill(ctx, args)?;
            let value = json!({ "pixels": blob });
            ctx.emit("blob/shared", &value);
            // Serialization published the reference, so the creator reads
            // its own bytes and the reopened reference is read-only.
            let reopened = ctx.open(&value["pixels"])?;
            Some(json!({
                "created": sum(blob.as_slice()),
                "len": reopened.len(),
                "reopened": sum(reopened.as_slice()),
            }))
        })
        .map_err(ComponentError::new)?;

        // Create a blob, read it, and leave it to the end of the callback.
        ctx.on("blob/discard", |ctx, args| {
            let blob = fill(ctx, args)?;
            assert_eq!(blob.len(), blob.as_slice().len());
            None
        })
        .map_err(ComponentError::new)?;

        // Release the reference, then return a value that still names it.
        ctx.on("blob/release", |ctx, args| {
            let blob = fill(ctx, args)?;
            let reply = json!({ "pixels": blob });
            blob.release();
            Some(reply)
        })
        .map_err(ComponentError::new)?;

        // Read what a nested listener returned, and pass the reference on.
        ctx.on("blob/relay", |ctx, args| {
            let made = ctx.bail("blob/make", args)?;
            let blob = ctx.open(&made["pixels"])?;
            Some(json!({ "len": blob.len(), "pixels": blob }))
        })
        .map_err(ComponentError::new)?;

        // Hold a reference and panic.
        ctx.on("blob/panic-alloc", |ctx, args| {
            let mut blob = fill(ctx, args)?;
            blob.as_mut_slice().fill(0xAA);
            panic!("the component panicked while holding a blob");
        })
        .map_err(ComponentError::new)?;

        // Write to a reference that was opened: it is read-only from the
        // start.
        ctx.on("blob/write-opened", |ctx, args| {
            let mut blob = ctx.open(&args["pixels"])?;
            blob.as_mut_slice()[0] = 0x55;
            None
        })
        .map_err(ComponentError::new)?;

        // Write to a reference that was serialized: publishing ended the
        // writable phase.
        ctx.on("blob/write-published", |ctx, args| {
            let mut blob = fill(ctx, args)?;
            let reply = json!({ "pixels": blob });
            blob.as_mut_slice()[0] = 0x55;
            Some(reply)
        })
        .map_err(ComponentError::new)?;

        // Open one reference twice: both readers see the same bytes.
        ctx.on("blob/open-twice", |ctx, args| {
            let first = ctx.open(&args["pixels"])?;
            let second = ctx.open(&args["pixels"])?;
            Some(json!({
                "first": sum(first.as_slice()),
                "len": first.len(),
                "second": sum(second.as_slice()),
            }))
        })
        .map_err(ComponentError::new)?;

        // Read a reference without carrying it out: the reader adopts it.
        ctx.on("blob/read-only", |ctx, args| {
            let blob = ctx.open(&args["pixels"])?;
            Some(json!({ "len": blob.len(), "sum": sum(blob.as_slice()) }))
        })
        .map_err(ComponentError::new)?;

        // A reference that is gone resolves to nothing.
        ctx.on("blob/open-missing", |ctx, args| {
            let missing = ctx.open(&json!({ "$blob": u64::MAX - 1 })).is_some();
            let given = ctx.open(&args["pixels"]).is_some();
            Some(json!({ "given": given, "missing": missing }))
        })
        .map_err(ComponentError::new)?;

        // An empty blob is a blob: allocate, touch, return.
        ctx.on("blob/empty", |ctx, _args| {
            let mut blob = ctx.blob(0)?;
            let empty = blob.as_mut_slice().is_empty();
            Some(json!({ "empty": empty, "len": blob.len(), "pixels": blob }))
        })
        .map_err(ComponentError::new)?;

        // A work unit allocates its result; the completion callback reads
        // it back through `Context::open`.
        ctx.on("blob/work-write", |ctx, args| {
            let len = length(args)?;
            let byte = byte(args)?;
            ctx.run_blocking(
                "blob/work-write",
                move |token| {
                    let mut blob = token.blob(len).ok_or_else(|| "no blob".to_owned())?;
                    blob.as_mut_slice().fill(byte);
                    Ok(json!({ "pixels": blob }))
                },
                move |ctx, outcome| {
                    if let WorkOutcome::Done(value) = outcome {
                        if let Some(blob) = ctx.open(&value["pixels"]) {
                            ctx.emit(
                                "blob/work-write-done",
                                &json!({ "len": blob.len(), "sum": sum(blob.as_slice()) }),
                            );
                        }
                    }
                },
            )
            .map_err(ComponentError::new)
            .ok()?;
            None
        })
        .map_err(ComponentError::new)?;

        // A work unit reads a reference the host published, without a copy.
        ctx.on("blob/work-read", |ctx, args| {
            let reference = args["pixels"].clone();
            ctx.run_blocking(
                "blob/work-read",
                move |token| {
                    let blob = token.open(&reference).ok_or_else(|| "no blob".to_owned())?;
                    Ok(json!({ "len": blob.len(), "sum": sum(blob.as_slice()) }))
                },
                move |ctx, outcome| {
                    if let WorkOutcome::Done(value) = outcome {
                        ctx.emit("blob/work-read-done", &value);
                    }
                },
            )
            .map_err(ComponentError::new)
            .ok()?;
            None
        })
        .map_err(ComponentError::new)?;

        // A work unit that allocates a blob and then fails.
        ctx.on("blob/work-fail", |ctx, args| {
            let len = length(args)?;
            ctx.run_blocking(
                "blob/work-fail",
                move |token| {
                    let mut blob = token.blob(len).ok_or_else(|| "no blob".to_owned())?;
                    blob.as_mut_slice().fill(0xFF);
                    Err("the work unit failed after allocating a blob".to_owned())
                },
                move |ctx, outcome| {
                    if matches!(outcome, WorkOutcome::Failed(_)) {
                        ctx.emit("blob/work-failed", &json!({ "failed": true }));
                    }
                },
            )
            .map_err(ComponentError::new)
            .ok()?;
            None
        })
        .map_err(ComponentError::new)?;

        // A work unit that allocates a blob and waits until the host
        // cancels it; the listener answers with the work handle so the
        // host can cancel.
        ctx.on("blob/work-cancel-wait", |ctx, args| {
            let len = length(args)?;
            let handle = ctx
                .run_blocking(
                    "blob/work-cancel-wait",
                    move |token| {
                        let mut blob = token.blob(len).ok_or_else(|| "no blob".to_owned())?;
                        let mut round: u8 = 0;
                        while !token.is_cancelled() {
                            blob.as_mut_slice().fill(round);
                            round = round.wrapping_add(1);
                            thread::sleep(Duration::from_millis(1));
                        }
                        // The result names no blob: the allocated blob ends
                        // with this work callback.
                        Ok(json!({ "stopped": true }))
                    },
                    move |ctx, outcome| {
                        let tag = match outcome {
                            WorkOutcome::Done(_) => "done",
                            WorkOutcome::Cancelled => "cancelled",
                            WorkOutcome::Failed(_) => "failed",
                            WorkOutcome::Panicked(_) => "panicked",
                        };
                        ctx.emit("blob/work-cancel-done", &json!({ "tag": tag }));
                    },
                )
                .map_err(ComponentError::new)
                .ok()?;
            Some(json!({ "handle": handle }))
        })
        .map_err(ComponentError::new)?;

        // Cancel a work unit the host names by handle.
        ctx.on("blob/cancel", |ctx, args| {
            let handle = args["handle"].as_u64()?;
            ctx.cancel_work(handle).ok()?;
            Some(json!({ "cancelled": true }))
        })
        .map_err(ComponentError::new)?;

        // A work unit that keeps writing its own blob until it is
        // cancelled; the host disposes the fiber while it runs.
        ctx.on("blob/work-busy", |ctx, args| {
            let len = length(args)?;
            let byte = byte(args)?;
            ctx.run_blocking(
                "blob/work-busy",
                move |token| {
                    let mut blob = token.blob(len).ok_or_else(|| "no blob".to_owned())?;
                    while !token.is_cancelled() {
                        blob.as_mut_slice().fill(byte);
                        thread::sleep(Duration::from_millis(1));
                    }
                    Ok(json!({ "stopped": true }))
                },
                |_ctx, _outcome| {},
            )
            .map_err(ComponentError::new)
            .ok()?;
            None
        })
        .map_err(ComponentError::new)?;

        // A listener whose state mints a reference when the host frees it:
        // the drop runs component code inside the frame the host opens for
        // it, so the reference ends there.
        let minter = Minter(*ctx);
        ctx.on("blob/minter", move |_, _| {
            let _ = minter.handle();
            None
        })
        .map_err(ComponentError::new)?;

        Ok(())
    }
}

/// Mints a reference when its owner is dropped — that is, when the host
/// frees the callback state that holds it. The context is a copy, so the
/// drop can still allocate long after the callback that made it returned.
struct Minter(Context);

// SAFETY: the state is dropped on whichever thread the host releases the
// callback on, and the drop only calls into the host vtable, which is
// thread-safe.
unsafe impl Send for Minter {}
unsafe impl Sync for Minter {}

impl Minter {
    /// Reach the context through the whole value: a listener that reads the
    /// field directly would capture the field instead and lose the `Send`
    /// and `Sync` above.
    fn handle(&self) -> u64 {
        self.0.handle()
    }
}

impl Drop for Minter {
    fn drop(&mut self) {
        if let Some(mut blob) = self.0.blob(16) {
            blob.as_mut_slice().fill(0x5A);
        }
    }
}

/// A blob of the requested length with every byte set to the requested
/// fill.
fn fill<'a>(ctx: &'a Context, request: &Value) -> Option<Blob<'a>> {
    let len = length(request)?;
    let byte = byte(request)?;
    let mut blob = ctx.blob(len)?;
    blob.as_mut_slice().fill(byte);
    Some(blob)
}

fn length(request: &Value) -> Option<usize> {
    usize::try_from(request["len"].as_u64()?).ok()
}

fn byte(request: &Value) -> Option<u8> {
    u8::try_from(request["fill"].as_u64()?).ok()
}

fn sum(bytes: &[u8]) -> u64 {
    bytes.iter().map(|&byte| u64::from(byte)).sum()
}

register_component!(BlobComponent);
