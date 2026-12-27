use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};
use yacordis::{Context, Event};

static SER_COUNT: AtomicUsize = AtomicUsize::new(0);
static DE_COUNT: AtomicUsize = AtomicUsize::new(0);
static RET_SER_COUNT: AtomicUsize = AtomicUsize::new(0);
static RET_DE_COUNT: AtomicUsize = AtomicUsize::new(0);

// Tests share global atomic counters, so serialize them with a mutex.
static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn reset_counters() {
    SER_COUNT.store(0, Ordering::SeqCst);
    DE_COUNT.store(0, Ordering::SeqCst);
    RET_SER_COUNT.store(0, Ordering::SeqCst);
    RET_DE_COUNT.store(0, Ordering::SeqCst);
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CountedArgs {
    value: i64,
}

impl Serialize for CountedArgs {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SER_COUNT.fetch_add(1, Ordering::SeqCst);
        self.value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CountedArgs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        DE_COUNT.fetch_add(1, Ordering::SeqCst);
        let value = i64::deserialize(deserializer)?;
        Ok(Self { value })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CountedRet {
    result: i64,
}

impl Serialize for CountedRet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        RET_SER_COUNT.fetch_add(1, Ordering::SeqCst);
        self.result.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CountedRet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        RET_DE_COUNT.fetch_add(1, Ordering::SeqCst);
        let result = i64::deserialize(deserializer)?;
        Ok(Self { result })
    }
}

struct CountedEvent;
impl Event for CountedEvent {
    const NAME: &'static str = "typed/counted";
    type Args = CountedArgs;
    type Ret = CountedRet;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct AltArgs(i64);

struct AltEvent;
impl Event for AltEvent {
    const NAME: &'static str = "typed/counted";
    type Args = AltArgs;
    type Ret = i64;
}

#[test]
fn emit_event_to_typed_listeners_does_zero_serde() {
    let _guard = TEST_LOCK.lock().unwrap();
    reset_counters();
    let ctx = Context::new();
    let seen = Arc::new(AtomicUsize::new(0));

    for _ in 0..3 {
        let seen = Arc::clone(&seen);
        ctx.on_event::<CountedEvent>(move |_, args| {
            assert_eq!(args.value, 7);
            seen.fetch_add(1, Ordering::SeqCst);
            None
        })
        .unwrap();
    }

    ctx.emit_event::<CountedEvent>(&CountedArgs { value: 7 });
    assert_eq!(seen.load(Ordering::SeqCst), 3);
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 0);
}

#[test]
fn emit_event_to_mixed_listeners_serializes_once() {
    let _guard = TEST_LOCK.lock().unwrap();
    reset_counters();
    let ctx = Context::new();
    let typed_seen = Arc::new(AtomicUsize::new(0));
    let raw_seen = Arc::new(AtomicUsize::new(0));

    for _ in 0..2 {
        let typed_seen = Arc::clone(&typed_seen);
        ctx.on_event::<CountedEvent>(move |_, args| {
            assert_eq!(args.value, 11);
            typed_seen.fetch_add(1, Ordering::SeqCst);
            None
        })
        .unwrap();
    }
    for _ in 0..2 {
        let raw_seen = Arc::clone(&raw_seen);
        ctx.on(CountedEvent::NAME, move |_, raw| {
            assert_eq!(*raw, json!(11));
            raw_seen.fetch_add(1, Ordering::SeqCst);
            None
        })
        .unwrap();
    }

    ctx.emit_event::<CountedEvent>(&CountedArgs { value: 11 });
    assert_eq!(typed_seen.load(Ordering::SeqCst), 2);
    assert_eq!(raw_seen.load(Ordering::SeqCst), 2);
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 1);
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 0);
}

#[test]
fn raw_emit_to_multiple_typed_listeners_deserializes_once() {
    let _guard = TEST_LOCK.lock().unwrap();
    reset_counters();
    let ctx = Context::new();
    let seen = Arc::new(AtomicUsize::new(0));

    for _ in 0..3 {
        let seen = Arc::clone(&seen);
        ctx.on_event::<CountedEvent>(move |_, args| {
            assert_eq!(args.value, 99);
            seen.fetch_add(1, Ordering::SeqCst);
            None
        })
        .unwrap();
    }

    ctx.emit(CountedEvent::NAME, &json!(99));
    assert_eq!(seen.load(Ordering::SeqCst), 3);
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 1);
}

#[test]
fn bail_event_zero_serde_and_cross_interop() {
    let _guard = TEST_LOCK.lock().unwrap();
    reset_counters();
    let ctx = Context::new();

    ctx.on_event::<CountedEvent>(|_, args| {
        Some(CountedRet {
            result: args.value * 2,
        })
    })
    .unwrap();

    // Native -> native: zero serialization/deserialization on both Args and Ret.
    let ret = ctx
        .bail_event::<CountedEvent>(&CountedArgs { value: 21 })
        .expect("typed bail reply");
    assert_eq!(ret, CountedRet { result: 42 });
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(RET_SER_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(RET_DE_COUNT.load(Ordering::SeqCst), 0);

    // Raw JSON bail -> typed listener: deserializes Args once, serializes Ret once.
    let raw_ret = ctx.bail(CountedEvent::NAME, &json!(5)).expect("raw bail");
    assert_eq!(raw_ret, json!(10));
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 1);
    assert_eq!(RET_SER_COUNT.load(Ordering::SeqCst), 1);

    // Distinct typed event sharing the same name falls back via JSON.
    let alt_ret = ctx
        .bail_event::<AltEvent>(&AltArgs(8))
        .expect("cross-type bail");
    assert_eq!(alt_ret, 16);

    // bail_event -> raw JSON listener works.
    let raw_ctx = Context::new();
    raw_ctx
        .on(CountedEvent::NAME, |_, raw| Some(json!(raw.as_i64()? + 1)))
        .unwrap();
    reset_counters();
    let typed_from_raw = raw_ctx
        .bail_event::<CountedEvent>(&CountedArgs { value: 41 })
        .expect("typed bail from raw listener");
    assert_eq!(typed_from_raw, CountedRet { result: 42 });
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 1);
    assert_eq!(RET_DE_COUNT.load(Ordering::SeqCst), 1);
}

#[test]
fn reentrant_emit_and_once_event_keep_zero_serde() {
    let _guard = TEST_LOCK.lock().unwrap();
    reset_counters();
    let ctx = Context::new();
    let outer_seen = Arc::new(AtomicUsize::new(0));
    let once_seen = Arc::new(AtomicUsize::new(0));

    let once_seen_clone = Arc::clone(&once_seen);
    ctx.once_event::<CountedEvent>(move |ctx, args| {
        once_seen_clone.fetch_add(1, Ordering::SeqCst);
        if args.value == 1 {
            ctx.emit_event::<CountedEvent>(&CountedArgs { value: 2 });
        }
        None
    })
    .unwrap();

    let outer_seen_clone = Arc::clone(&outer_seen);
    ctx.on_event::<CountedEvent>(move |_, args| {
        assert!(args.value == 1 || args.value == 2);
        outer_seen_clone.fetch_add(1, Ordering::SeqCst);
        None
    })
    .unwrap();

    ctx.emit_event::<CountedEvent>(&CountedArgs { value: 1 });
    assert_eq!(once_seen.load(Ordering::SeqCst), 1);
    assert_eq!(outer_seen.load(Ordering::SeqCst), 2);
    assert_eq!(SER_COUNT.load(Ordering::SeqCst), 0);
    assert_eq!(DE_COUNT.load(Ordering::SeqCst), 0);

    // Ensure raw emit still works cleanly across non-overlapping values.
    let _: Option<Value> = ctx.bail(CountedEvent::NAME, &json!(3));
}
