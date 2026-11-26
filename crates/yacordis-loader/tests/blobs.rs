//! Blobs cross the C ABI by reference, and every reference is reclaimed.
//!
//! The blob table is process-global, so the scenarios run one after another
//! inside a single test of a binary of their own: the count of live
//! references stays deterministic against sibling test binaries. Every
//! scenario ends by checking that the count came back to the baseline it
//! started from.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::blobs::{self, HostBlob};
use yacordis_loader::{BuildOptions, Loader, live_blobs};

const WAIT: Duration = Duration::from_secs(5);

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/blob-component")
}

fn build_options() -> BuildOptions {
    BuildOptions {
        offline: true,
        lint: false,
        target_dir: Some(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../target/blob-integration"),
        ),
    }
}

/// The service the blob component injects, provided by a fiber of its own
/// so the test can withdraw it.
struct Dependency;

impl Component for Dependency {
    fn name(&self) -> Option<&str> {
        Some("blob-dependency")
    }

    fn inject(&self) -> Inject {
        Inject::none()
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        ctx.provide("blob-dep", Arc::new(json!({ "ready": true })))
            .map_err(|error| ComponentError::new(error.to_string()))?;
        Ok(())
    }
}

/// Wait until `done` holds, panicking once the timeout passes.
#[track_caller]
fn wait_for(done: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done() {
        assert!(
            Instant::now() < deadline,
            "condition not reached within {WAIT:?}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Wait until the table holds `expected` references, then return.
#[track_caller]
fn expect_live(expected: usize) {
    let deadline = Instant::now() + WAIT;
    loop {
        let live = live_blobs();
        if live == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the blob table holds {live} references, expected {expected}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// What the native listener of the shared event saw: the length it read,
/// the bytes it read, and how many references the table held mid-dispatch.
type SharedObservation = Option<(usize, Vec<u8>, usize)>;

/// Where that listener leaves its observation for the test.
type SharedSlot = Arc<Mutex<SharedObservation>>;

/// What native listeners reported, in arrival order.
#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<(String, Value)>>>);

impl Reports {
    /// Record every dispatch of `event`.
    fn watch(&self, ctx: &Context, event: &str) {
        let reports = Arc::clone(&self.0);
        let key = event.to_owned();
        ctx.on(event, move |_, args| {
            reports.lock().unwrap().push((key.clone(), args.clone()));
            None
        })
        .expect("register a report listener");
    }

    /// The first report for `event`, waiting for the work unit that emits
    /// it.
    #[track_caller]
    fn await_report(&self, event: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        loop {
            let found = self
                .0
                .lock()
                .unwrap()
                .iter()
                .find(|(name, _)| name == event)
                .map(|(_, value)| value.clone());
            if let Some(value) = found {
                return value;
            }
            assert!(
                Instant::now() < deadline,
                "no `{event}` report within {WAIT:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().map(|&byte| u64::from(byte)).sum()
}

#[test]
fn blobs_cross_the_boundary_and_every_reference_is_reclaimed() {
    let component =
        Loader::build_and_load(fixture_dir(), &build_options()).expect("build and load");
    assert_eq!(component.manifest.name.as_deref(), Some("blob-demo"));
    assert_eq!(component.manifest.required, ["blob-dep"]);

    let ctx = Context::new();
    ctx.set_logger(Arc::new(DiscardLogger));
    let dependency = ctx
        .component(Dependency, json!({}))
        .expect("install the dependency fiber");
    assert!(dependency.is_active());

    let handle = component
        .install(&ctx, json!({}))
        .expect("install component");
    assert!(handle.is_active(), "the required service gates activation");

    let base = live_blobs();

    let reports = Reports::default();
    for event in [
        "blob/work-write-done",
        "blob/work-read-done",
        "blob/work-failed",
        "blob/work-cancel-done",
    ] {
        reports.watch(&ctx, event);
    }

    // What the listener for the shared event saw.
    let shared: SharedSlot = Arc::new(Mutex::new(None));
    {
        let shared = Arc::clone(&shared);
        ctx.on("blob/shared", move |_, args| {
            let peeked = blobs::peek(&args["pixels"]).expect("a readable reference");
            let taken = blobs::take(&args["pixels"]).expect("take shares the bytes");
            *shared.lock().unwrap() = Some((peeked.len(), taken.as_slice().to_vec(), live_blobs()));
            None
        })
        .expect("register the shared listener");
    }

    // A component creates a blob and returns it; the first reader adopts it.
    let reply = ctx
        .bail("blob/make", &json!({ "len": 4096, "fill": 7 }))
        .expect("a reply");
    assert_eq!(reply["len"], 4096);
    assert_eq!(
        live_blobs(),
        base + 1,
        "a returned reference waits for its reader"
    );
    let pixels = blobs::take(&reply["pixels"]).expect("take adopts the returned blob");
    assert_eq!(pixels.len(), 4096);
    assert!(pixels.as_slice().iter().all(|&byte| byte == 7));
    expect_live(base);
    assert!(
        blobs::take(&reply["pixels"]).is_none(),
        "a reference is adopted once"
    );

    // The host publishes bytes, the component opens and reads them, and
    // hands its own reference back.
    let bytes: Vec<u8> = (0..300u32).map(|i| i as u8).collect();
    let host = HostBlob::new(&ctx, bytes.clone()).expect("publish on the root context");
    assert_eq!(live_blobs(), base + 1);
    let reply = ctx
        .bail("blob/echo", &json!({ "pixels": host.reference() }))
        .expect("the echo");
    assert_eq!(reply["sum"], checksum(&bytes));
    assert_eq!(reply["len"], 300);
    assert_eq!(
        live_blobs(),
        base + 2,
        "the host's reference and the one the component returned"
    );
    let echoed = blobs::take(&reply["pixels"]).expect("the echoed reference");
    assert_eq!(echoed.as_slice(), bytes.as_slice());
    drop(host);
    expect_live(base);

    // An empty blob is a blob, from either side.
    let reply = ctx.bail("blob/empty", &json!({})).expect("an empty blob");
    assert_eq!(reply["empty"], true);
    assert_eq!(reply["len"], 0);
    let empty = blobs::take(&reply["pixels"]).expect("take an empty blob");
    assert_eq!(empty.len(), 0);
    assert!(empty.is_empty());
    expect_live(base);

    let empty_host = HostBlob::new(&ctx, Vec::new()).expect("publish an empty blob");
    assert!(empty_host.is_empty());
    let reply = ctx
        .bail("blob/echo", &json!({ "pixels": empty_host.reference() }))
        .expect("the empty echo");
    assert_eq!(reply["sum"], 0);
    assert_eq!(reply["len"], 0);
    let echoed = blobs::take(&reply["pixels"]).expect("the empty echo reference");
    assert_eq!(echoed.len(), 0);
    assert!(echoed.as_slice().is_empty());
    drop(empty_host);
    expect_live(base);

    // A reference nobody holds any more resolves to nothing.
    let gone = HostBlob::new(&ctx, vec![1, 2, 3]).expect("publish on the root context");
    let stale = gone.reference();
    drop(gone);
    assert!(
        blobs::take(&stale).is_none(),
        "a released reference is stale"
    );
    assert!(blobs::peek(&stale).is_none());
    expect_live(base);
    assert!(
        ctx.bail("blob/echo", &json!({ "pixels": stale })).is_none(),
        "the component cannot open a stale reference either"
    );
    let reply = ctx
        .bail("blob/open-missing", &json!({ "pixels": stale }))
        .expect("the report");
    assert_eq!(reply["missing"], false, "an unknown handle opens nothing");
    assert_eq!(reply["given"], false);
    expect_live(base);

    // An event carries a reference; the native listener only shares it.
    let reply = ctx
        .bail("blob/emit-share", &json!({ "len": 512, "fill": 9 }))
        .expect("the report");
    assert_eq!(reply["created"], 512 * 9);
    assert_eq!(
        reply["len"], 512,
        "the component reopened its own reference"
    );
    assert_eq!(reply["reopened"], 512 * 9);
    let (len, peeked, live) = shared
        .lock()
        .unwrap()
        .take()
        .expect("the native listener ran");
    assert_eq!(len, 512);
    assert!(peeked.iter().all(|&byte| byte == 9));
    assert_eq!(
        live,
        base + 1,
        "take and peek share the bytes; the table entry stays"
    );
    expect_live(base);

    // A callback that creates a reference and drops it ends it.
    assert!(
        ctx.bail("blob/discard", &json!({ "len": 64, "fill": 3 }))
            .is_none()
    );
    expect_live(base);

    // `release` ends the reference although the value still names it.
    let released = ctx
        .bail("blob/release", &json!({ "len": 64, "fill": 3 }))
        .expect("the reply");
    assert!(
        blobs::take(&released["pixels"]).is_none(),
        "a released reference resolves to nothing"
    );
    expect_live(base);

    // A listener bails a nested one and passes its reference on.
    let relayed = ctx
        .bail("blob/relay", &json!({ "len": 1024, "fill": 5 }))
        .expect("the reply");
    assert_eq!(relayed["len"], 1024);
    let data = blobs::take(&relayed["pixels"]).expect("the relayed reference");
    assert!(data.as_slice().iter().all(|&byte| byte == 5));
    expect_live(base);

    // A panic ends the callback, so it also ends what it allocated. The
    // panic is caught at the boundary (the component's own panic hook
    // still prints it).
    assert!(
        ctx.bail("blob/panic-alloc", &json!({ "len": 64, "fill": 3 }))
            .is_none(),
        "a panicking callback has no reply"
    );
    expect_live(base);

    // A reference from `open` is read-only: writing to it panics, and the
    // host's bytes stay as they were.
    let host = HostBlob::new(&ctx, vec![1, 2, 3, 4]).expect("publish on the root context");
    let reference = host.reference();
    assert!(
        ctx.bail("blob/write-opened", &json!({ "pixels": reference.clone() }))
            .is_none()
    );
    let unchanged = blobs::peek(&reference).expect("the host's reference");
    assert_eq!(unchanged.as_slice(), [1, 2, 3, 4]);
    drop(host);
    expect_live(base);

    // Serialization publishes: writing afterwards panics.
    assert!(
        ctx.bail("blob/write-published", &json!({ "len": 64, "fill": 3 }))
            .is_none()
    );
    expect_live(base);

    // Two references opened from one message read the same bytes.
    let host = HostBlob::new(&ctx, vec![9; 40]).expect("publish on the root context");
    let reply = ctx
        .bail("blob/open-twice", &json!({ "pixels": host.reference() }))
        .expect("the report");
    assert_eq!(reply["first"], 40 * 9);
    assert_eq!(reply["second"], 40 * 9);
    assert_eq!(reply["len"], 40);
    drop(host);
    expect_live(base);

    // The first reader of a returned reference adopts it.
    let made = ctx
        .bail("blob/make", &json!({ "len": 256, "fill": 6 }))
        .expect("the reply");
    assert_eq!(
        live_blobs(),
        base + 1,
        "the returned reference waits for a reader"
    );
    let peeked = blobs::peek(&made["pixels"]).expect("peek reads a returned reference");
    assert_eq!(checksum(peeked.as_slice()), 256 * 6);
    assert_eq!(
        live_blobs(),
        base + 1,
        "peek shares the bytes and leaves the reference in place"
    );
    let read = ctx
        .bail(
            "blob/read-only",
            &json!({ "pixels": made["pixels"].clone() }),
        )
        .expect("the reader's report");
    assert_eq!(read["sum"], 256 * 6);
    assert_eq!(read["len"], 256);
    expect_live(base);
    assert!(
        blobs::take(&made["pixels"]).is_none(),
        "the adopting callback ended and the root frame released the reference"
    );

    // A work unit allocates its result; the completion callback reads it
    // back through `Context::open`.
    assert!(
        ctx.bail("blob/work-write", &json!({ "len": 2048, "fill": 4 }))
            .is_none()
    );
    let report = reports.await_report("blob/work-write-done");
    assert_eq!(report["len"], 2048);
    assert_eq!(report["sum"], 2048 * 4);
    expect_live(base);

    // A work unit reads a published blob through `WorkToken::open`.
    let host = HostBlob::new(&ctx, bytes.clone()).expect("publish on the root context");
    assert!(
        ctx.bail("blob/work-read", &json!({ "pixels": host.reference() }))
            .is_none()
    );
    let report = reports.await_report("blob/work-read-done");
    assert_eq!(report["len"], 300);
    assert_eq!(report["sum"], checksum(&bytes));
    drop(host);
    expect_live(base);

    // A work unit that fails after allocating releases the reference.
    assert!(
        ctx.bail("blob/work-fail", &json!({ "len": 1024 }))
            .is_none()
    );
    let report = reports.await_report("blob/work-failed");
    assert_eq!(report["failed"], true);
    expect_live(base);

    // Cancelling a running work unit releases what it allocated.
    let started = ctx
        .bail("blob/work-cancel-wait", &json!({ "len": 4096 }))
        .expect("the work handle");
    let work = started["handle"].as_u64().expect("a work handle");
    wait_for(|| live_blobs() > base);
    let cancelled = ctx
        .bail("blob/cancel", &json!({ "handle": work }))
        .expect("the cancel");
    assert_eq!(cancelled["cancelled"], true);
    let report = reports.await_report("blob/work-cancel-done");
    assert_eq!(report["tag"], "cancelled");
    expect_live(base);

    // Bytes a component produced are republished without a copy.
    let reply = ctx
        .bail("blob/make", &json!({ "len": 1024 * 1024, "fill": 3 }))
        .expect("the reply");
    let data = blobs::take(&reply["pixels"]).expect("the 1 MiB blob");
    assert_eq!(data.len(), 1024 * 1024);
    assert!(data.as_slice().iter().all(|&byte| byte == 3));
    let host = HostBlob::from_shared(&ctx, Arc::clone(&data)).expect("republish the bytes");
    let published = blobs::peek(&host.reference()).expect("the republished reference");
    assert!(
        Arc::ptr_eq(&published, &data),
        "from_shared shares the region"
    );
    let reply = ctx
        .bail("blob/echo", &json!({ "pixels": host.reference() }))
        .expect("the read-back");
    assert_eq!(reply["sum"], (1024u64 * 1024) * 3);
    assert_eq!(reply["len"], 1024 * 1024);
    let roundtrip = blobs::take(&reply["pixels"]).expect("the returned reference");
    assert!(
        Arc::ptr_eq(&roundtrip, &data),
        "the round trip shares the same bytes"
    );
    assert_eq!(roundtrip.as_slice(), data.as_slice());
    drop(host);
    expect_live(base);

    // A keep-alive reload keeps a reference the fiber returned; disposing
    // the fiber reclaims it.
    let reloaded = ctx
        .bail("blob/make", &json!({ "len": 32, "fill": 2 }))
        .expect("the reply");
    assert_eq!(live_blobs(), base + 1, "the returned reference is unread");
    handle.update(json!({})).expect("reload the fiber in place");
    assert_eq!(
        live_blobs(),
        base + 1,
        "a keep-alive reload keeps the reference"
    );
    assert!(handle.dispose(), "dispose the first fiber");
    expect_live(base);
    assert!(
        blobs::take(&reloaded["pixels"]).is_none(),
        "the disposed fiber reclaimed it"
    );

    // An unread returned reference is reclaimed when its fiber is disposed.
    let fiber = component.install(&ctx, json!({})).expect("install again");
    let reply = ctx
        .bail("blob/make", &json!({ "len": 16, "fill": 1 }))
        .expect("the reply");
    assert_eq!(live_blobs(), base + 1);
    assert!(fiber.dispose(), "dispose the fiber");
    assert_eq!(
        live_blobs(),
        base,
        "disposal reclaimed the unread reference"
    );
    assert!(blobs::take(&reply["pixels"]).is_none());

    // Disposing a fiber while a work unit keeps writing its own blob is
    // safe, and the reference is reclaimed.
    let fiber = component.install(&ctx, json!({})).expect("install again");
    assert!(
        ctx.bail("blob/work-busy", &json!({ "len": 65536, "fill": 8 }))
            .is_none()
    );
    wait_for(|| live_blobs() > base);
    std::thread::sleep(Duration::from_millis(30));
    assert!(fiber.dispose(), "dispose the fiber under the running unit");
    expect_live(base);

    // A listener whose state mints a reference when the host frees it: that
    // drop runs component code inside a frame, so the reference is settled
    // when the frame ends instead of waiting for a sweep. No audit hook is
    // involved.
    let fiber = component.install(&ctx, json!({})).expect("install again");
    assert!(fiber.dispose(), "dispose the fiber and free its callbacks");
    expect_live(base);

    // A component that is deactivated and then disposed without running
    // another callback leaves its unread returned reference behind: it is
    // settled at the end of the next component callback, or by a later
    // sweep when no callback runs.
    let fiber = component.install(&ctx, json!({})).expect("install again");
    let reply = ctx
        .bail("blob/make", &json!({ "len": 32, "fill": 2 }))
        .expect("the reply");
    assert_eq!(live_blobs(), base + 1);
    assert!(dependency.dispose(), "withdraw the injected service");
    assert_eq!(
        fiber.state(),
        FiberState::Pending,
        "the component waits for its service"
    );
    assert!(fiber.dispose(), "dispose the deactivated fiber");
    assert_eq!(
        live_blobs(),
        base + 1,
        "no callback ran between the disposal and this check"
    );

    // The next component callback settles it: providing the service again
    // and reinstalling the component runs its body.
    let dependency = ctx
        .component(Dependency, json!({}))
        .expect("provide the service again");
    let fiber = component.install(&ctx, json!({})).expect("install again");
    assert!(fiber.is_active());
    assert_eq!(
        live_blobs(),
        base,
        "the re-run body reclaimed the reference of the disposed fiber"
    );
    assert!(
        blobs::take(&reply["pixels"]).is_none(),
        "a reclaimed reference resolves to nothing"
    );

    // The same residue again, this time reclaimed by the unload sweep.
    let reply = ctx
        .bail("blob/make", &json!({ "len": 32, "fill": 2 }))
        .expect("the reply");
    assert_eq!(live_blobs(), base + 1);
    assert!(dependency.dispose(), "withdraw the injected service");
    assert_eq!(
        fiber.state(),
        FiberState::Pending,
        "the component waits for its service"
    );
    assert!(fiber.dispose(), "dispose the deactivated fiber");
    assert_eq!(
        live_blobs(),
        base + 1,
        "the reference outlives its fiber until a callback or a sweep"
    );
    component.unload().expect("unload the library");
    assert_eq!(live_blobs(), base, "unload swept the residue");
    assert!(blobs::take(&reply["pixels"]).is_none());
}
