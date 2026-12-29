//! Lifecycle residue: a dropped runtime, a disposed fiber and a retired
//! cascade entry must not stay alive behind the caller's back.
//!
//! The lifecycle this pins down:
//!
//! - `Context::new()` + drop: the runtime released its root, so the core
//!   is collectable (a `Context` stored on the fiber would make
//!   `Core -> Fiber -> Context -> Core` an uncollectable cycle);
//! - `component_dyn` + `dispose`: the fiber is released, and the parent's
//!   cascade entry retires with it instead of accumulating one spent
//!   effect per install.

use std::sync::{Arc, Mutex};

static SERIAL: Mutex<()> = Mutex::new(());

use serde_json::{Value, json};
use yacordis::prelude::*;

struct Native;

impl Component for Native {
    fn name(&self) -> Option<&str> {
        Some("native")
    }

    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }
}

#[test]
fn the_lifecycle_returns_to_its_baseline() {
    let _serial = SERIAL.lock().unwrap();
    // Warm up: first-use allocations (lazy registries, thread-locals) are
    // not residue.
    for _ in 0..10 {
        let ctx = Context::new();
        let handle = ctx
            .component_dyn(Arc::new(Native), json!({}))
            .expect("warm-up install");
        handle.dispose();
    }

    let ctx = Context::new();
    let (cores, fibers) = yacordis::test_support::live_objects();

    for _ in 0..500 {
        let dropped = Context::new();
        let _active = dropped.component(Native, Value::Null).unwrap();
        let _pending = dropped
            .inject(Inject::required(&["missing"]), |_| Ok(()))
            .unwrap();
        std::hint::black_box(&dropped);
    }
    assert_eq!(
        yacordis::test_support::live_objects(),
        (cores, fibers),
        "dropping the runtime releases the root, active and pending fibers without explicit disposal"
    );

    for _ in 0..500 {
        let handle = ctx
            .component_dyn(Arc::new(Native), json!({}))
            .expect("install");
        handle.dispose();
    }
    assert_eq!(
        yacordis::test_support::live_objects(),
        (cores, fibers),
        "a disposed fiber is released"
    );
    assert!(
        yacordis::test_support::effect_batches(&ctx) <= 1,
        "a disposed child retires its cascade entry on the parent"
    );
}

#[test]
fn completed_work_and_dropped_pending_future_leave_no_residue() {
    let _serial = SERIAL.lock().unwrap();
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let ctx = Context::new();
    let slot: Arc<Mutex<Option<Context>>> = Arc::default();
    let slot_for_body = slot.clone();
    let handle = ctx
        .component(
            move |ctx: &Context, _: &Value| -> ComponentResult {
                *slot_for_body.lock().unwrap() = Some(ctx.clone());
                Ok(())
            },
            json!(null),
        )
        .expect("install worker host");
    let worker_ctx = slot.lock().unwrap().clone().expect("worker ctx");

    for _ in 0..50 {
        let (tx, rx) = mpsc::channel();
        worker_ctx
            .run_blocking(
                "short",
                |_| Ok(json!(1)),
                move |_, _| {
                    let _ = tx.send(());
                },
            )
            .expect("run_blocking");
        rx.recv_timeout(Duration::from_secs(2))
            .expect("blocking done");
    }
    for _ in 0..50 {
        let (tx, rx) = mpsc::channel();
        worker_ctx
            .spawn_future("short-fut", async { Ok(json!(1)) }, move |_, _| {
                let _ = tx.send(());
            })
            .expect("spawn_future");
        rx.recv_timeout(Duration::from_secs(2))
            .expect("future done");
    }

    // Give the last completion callback a moment to retire its batch/work entry.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (batches, works) = yacordis::test_support::fiber_residue(&handle);
        if works == 0 && batches <= 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "completed work left residue on fiber: batches={batches}, works={works}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(worker_ctx);
    handle.dispose();
    drop(ctx);

    let (cores_before, _) = yacordis::test_support::live_objects();
    let parked_ctx = Context::new();
    parked_ctx
        .spawn_future(
            "parked",
            std::future::pending::<Result<Value, ComponentError>>(),
            |_, _| {},
        )
        .expect("spawn pending future");
    drop(parked_ctx);

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if yacordis::test_support::live_objects().0 == cores_before {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "dropped runtime with pending future leaked its Core"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}
