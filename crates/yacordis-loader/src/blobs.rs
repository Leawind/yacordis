//! Host side of blobs: the reference table, what reclaims a reference, and
//! the host's own access to blob bytes.
//!
//! A reference ends when the root callback that minted it returns (unless
//! the return value carries it), when its holder releases it, and when the
//! fiber that owns it is disposed.
//!
//! A reference a callback creates or opens keeps its bytes alive until that
//! root callback returns, whatever happens to the table in between: the
//! frame pins the bytes, and the borrow checker keeps a component's `Blob`
//! inside the callback, so the pin is lifted when the bytes can no longer
//! be touched.

use std::cell::UnsafeCell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use serde_json::Value;
use yacordis::{Context, EffectOutcome};
use yacordis_component_api::BLOB_KEY;

use crate::frames;

/// The bytes of a blob, shared by every reference to it and dropped with
/// the last one.
///
/// The bytes are interior-mutable, and every reference aliases the same
/// bytes: a component writes through the address the vtable handed it, and
/// the host reads through [`BlobData::as_slice`]. The component API allows
/// a write only from the creating callback and only until its reference is
/// serialized; a reference from `Context::open` is read-only from the start,
/// so a writer never overlaps a reader.
pub struct BlobData {
    bytes: Box<UnsafeCell<[u8]>>,
}

// SAFETY: `Box<UnsafeCell<[u8]>>` is `Send` on its own (`u8` is `Send`), and
// std gives every `UnsafeCell` a negative `Sync` impl, so sharing
// `&BlobData` across threads rests on the aliasing contract above: a
// reference is writable only in the creating callback before serialization,
// and read-only afterwards or when obtained from `Context::open`, so a
// reader on another thread never overlaps a writer.
unsafe impl Sync for BlobData {}

impl BlobData {
    fn boxed(bytes: Box<[u8]>) -> Self {
        let raw = Box::into_raw(bytes) as *mut UnsafeCell<[u8]>;
        // SAFETY: `UnsafeCell<[u8]>` has the same layout and alignment as
        // `[u8]`, so the allocation stays valid under the new type.
        Self {
            bytes: unsafe { Box::from_raw(raw) },
        }
    }

    pub(crate) fn zeroed(len: usize) -> Option<Self> {
        let mut bytes: Vec<u8> = Vec::new();
        bytes.try_reserve_exact(len).ok()?;
        bytes.resize(len, 0);
        Some(Self::boxed(bytes.into_boxed_slice()))
    }

    /// Wrap bytes the host produced, ready to hand to components.
    #[must_use]
    pub(crate) fn from_vec(bytes: Vec<u8>) -> Self {
        Self::boxed(bytes.into_boxed_slice())
    }

    /// Length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        // The slice's length never changes; only its bytes are written.
        self.bytes.get().len()
    }

    /// Whether there are no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The bytes, as the producing component left them.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the whole slice is initialized, and the protocol rules
        // out a writer while the host reads.
        unsafe { &*self.bytes.get() }
    }

    /// The address a component writes through. Non-null and aligned even
    /// for an empty blob, so it never indexes into the slice.
    fn as_mut_ptr(&self) -> *mut u8 {
        self.bytes.get().cast::<u8>()
    }
}

/// References a root callback minted, each with the bytes that keep it
/// readable until that callback returns.
pub(crate) type Minted = Vec<(u64, Arc<BlobData>)>;

/// One reference to a blob.
struct Entry {
    data: Arc<BlobData>,
    /// The fiber whose disposal reclaims the reference if nothing else does.
    owner: Context,
    /// The owner's fiber id at insert time; it stays usable for audits
    /// after the fiber object is gone.
    owner_id: Option<u64>,
    /// The reference left a callback in a returned value and no reader owns
    /// it yet.
    returned: bool,
}

impl Entry {
    /// A reference owned by `owner`, ready to insert.
    fn new(owner: &Context, data: Arc<BlobData>) -> Self {
        Self {
            data,
            owner_id: owner.fiber().id(),
            owner: owner.clone(),
            returned: false,
        }
    }

    /// Whether the owner can no longer read the reference. A keep-alive
    /// reload disposes the effects but leaves the fiber installed, so it
    /// keeps them.
    fn stale(&self) -> bool {
        !owner_installed(&self.owner)
    }
}

/// Whether `ctx` can own a reference: the root context always can, an
/// installed fiber can, and a fiber that is disposed or gone cannot. A
/// reference published on behalf of such a fiber could never be read.
fn owner_installed(ctx: &Context) -> bool {
    ctx.is_root() || (ctx.fiber_alive() && !ctx.fiber().is_disposed())
}

struct State {
    entries: HashMap<u64, Entry>,
    /// Fibers with a disposal effect registered; fiber ids are never
    /// reused.
    registered: HashSet<u64>,
    /// Fibers that still own references without a registered disposal
    /// effect: a keep-alive reload disposes the registration while the
    /// fiber lives on. The end of the next callback re-arms it, or reclaims
    /// what a fiber that is gone left behind.
    unregistered: HashSet<u64>,
    /// Table size at which the next sweep of dead-owner references runs.
    sweep_at: usize,
}

impl State {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            registered: HashSet::new(),
            unregistered: HashSet::new(),
            sweep_at: SWEEP_FLOOR,
        }
    }
}

/// Below this size a sweep costs more than the stale references it frees.
const SWEEP_FLOOR: usize = 256;

fn next_sweep_at(len: usize) -> usize {
    (len * 2).max(SWEEP_FLOOR)
}

pub(crate) struct BlobTable {
    state: Mutex<State>,
}

pub(crate) fn blobs() -> &'static BlobTable {
    static BLOBS: OnceLock<BlobTable> = OnceLock::new();
    BLOBS.get_or_init(|| BlobTable {
        state: Mutex::new(State::new()),
    })
}

/// Insert `entry`, first sweeping dead references when the table reached
/// the next threshold. The swept entries are handed back so the caller
/// drops them once the lock is released.
fn insert(state: &mut State, entry: Entry) -> (u64, Vec<Entry>) {
    let removed = sweep_if_due_locked(state);
    let id = crate::vtable::handles().next_id();
    state.entries.insert(id, entry);
    (id, removed)
}

/// Remove entry `id`, forgetting its owner's pending registration once that
/// owner has no reference left: `unregistered` otherwise keeps every fiber
/// that was ever reloaded. Runs only when something is pending.
fn remove_locked(state: &mut State, id: u64) -> Option<Entry> {
    let entry = state.entries.remove(&id)?;
    if let Some(owner_id) = entry.owner_id {
        // Only an owner with a pending registration can leave the set.
        if state.unregistered.contains(&owner_id)
            && !state
                .entries
                .values()
                .any(|other| other.owner_id == Some(owner_id))
        {
            state.unregistered.remove(&owner_id);
        }
    }
    Some(entry)
}

/// Remove the entries `drop_it` accepts, so the caller can drop them after
/// releasing the lock: an `Entry` pins a `Context`, and its destruction cost
/// — up to the core's own teardown — does not belong in the table's critical
/// section.
fn remove_matching(state: &mut State, mut drop_it: impl FnMut(&Entry) -> bool) -> Vec<Entry> {
    let ids: Vec<u64> = state
        .entries
        .iter()
        .filter_map(|(id, entry)| drop_it(entry).then_some(*id))
        .collect();
    ids.into_iter()
        .filter_map(|id| remove_locked(state, id))
        .collect()
}

/// The entry `id` names while its owner is installed; a stale entry moves
/// to `removed` for disposal after the lock is released.
fn live<'a>(state: &'a mut State, id: u64, removed: &mut Vec<Entry>) -> Option<&'a mut Entry> {
    let stale = state.entries.get(&id).is_some_and(Entry::stale);
    if stale {
        removed.extend(remove_locked(state, id));
        return None;
    }
    state.entries.get_mut(&id)
}

/// Drop the references whose owner is gone. Call with the lock held and
/// drop the result after releasing it.
fn sweep_locked(state: &mut State) -> Vec<Entry> {
    let removed = remove_matching(state, Entry::stale);
    state.sweep_at = next_sweep_at(state.entries.len());
    removed
}

/// Split the fibers that lost their disposal registration into what the
/// caller must do with them once the lock is released: a fiber still
/// installed gets its effect back, while one that is disposed or gone hands
/// over the references it left — they are stale, so nothing can read them.
///
/// Call with the lock held and drop the returned entries after releasing
/// it.
fn unregistered_owners(state: &mut State) -> (Vec<Context>, Vec<Entry>) {
    if state.unregistered.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let ids = std::mem::take(&mut state.unregistered);
    let mut owners = Vec::new();
    let mut removed = Vec::new();
    for id in ids {
        let mine = |entry: &Entry| entry.owner_id == Some(id);
        match state
            .entries
            .values()
            .find(|entry| mine(entry) && !entry.stale())
        {
            Some(entry) => owners.push(entry.owner.clone()),
            None => {
                let left: Vec<u64> = state
                    .entries
                    .iter()
                    .filter_map(|(entry_id, entry)| {
                        (mine(entry) && entry.stale()).then_some(*entry_id)
                    })
                    .collect();
                for entry_id in left {
                    removed.extend(remove_locked(state, entry_id));
                }
            }
        }
    }
    (owners, removed)
}

fn sweep_if_due_locked(state: &mut State) -> Vec<Entry> {
    if state.entries.len() >= state.sweep_at {
        sweep_locked(state)
    } else {
        Vec::new()
    }
}

impl BlobTable {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Number of references in the table.
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// A component created a blob: its handle and bytes, with a reference
    /// owned by its fiber and pinned by the running root callback.
    pub(crate) fn allocate(&self, len: usize, owner: &Context) -> Option<(u64, *mut u8, usize)> {
        if !owner_installed(owner) {
            return None;
        }
        let data = Arc::new(BlobData::zeroed(len)?);
        let bytes = (data.as_mut_ptr(), data.len());
        let mut state = self.lock();
        let (id, removed) = insert(&mut state, Entry::new(owner, Arc::clone(&data)));
        drop(state);
        drop(removed);
        frames::minted(id, &data);
        Some((id, bytes.0, bytes.1))
    }

    /// Insert host-copied bytes owned by `owner`'s fiber and pinned by the
    /// running root frame. Used by external loaders that share this table.
    pub(crate) fn insert_bytes(&self, bytes: Vec<u8>, owner: &Context) -> Option<(u64, usize)> {
        if !owner_installed(owner) {
            return None;
        }
        let len = bytes.len();
        let data = Arc::new(BlobData::from_vec(bytes));
        let mut state = self.lock();
        let (id, removed) = insert(&mut state, Entry::new(owner, Arc::clone(&data)));
        drop(state);
        drop(removed);
        frames::minted(id, &data);
        Some((id, len))
    }

    /// A component opened a reference: its bytes and a reference of the
    /// reader's own. A returned reference is claimed instead of copied.
    pub(crate) fn open(&self, id: u64, reader: &Context) -> Option<(u64, *mut u8, usize)> {
        let (minted, data) = self.open_shared(id, reader)?;
        Some((minted, data.as_mut_ptr(), data.len()))
    }

    /// Open a reference and return the minted reference id paired with a
    /// shared handle to the bytes. A returned reference is claimed instead
    /// of duplicated.
    pub(crate) fn open_shared(&self, id: u64, reader: &Context) -> Option<(u64, Arc<BlobData>)> {
        if !owner_installed(reader) {
            return None;
        }
        let mut state = self.lock();
        let mut removed = Vec::new();
        let (data, returned) = match live(&mut state, id, &mut removed) {
            Some(entry) => (Arc::clone(&entry.data), entry.returned),
            None => {
                drop(state);
                drop(removed);
                return None;
            }
        };
        let minted = if returned {
            if let Some(entry) = state.entries.get_mut(&id) {
                entry.owner = reader.clone();
                entry.owner_id = reader.fiber().id();
                entry.returned = false;
            }
            id
        } else {
            let (minted, swept) = insert(&mut state, Entry::new(reader, Arc::clone(&data)));
            removed.extend(swept);
            minted
        };
        drop(state);
        drop(removed);
        frames::minted(minted, &data);
        Some((minted, data))
    }

    pub(crate) fn release(&self, id: u64) -> bool {
        let mut state = self.lock();
        let Some(entry) = remove_locked(&mut state, id) else {
            return false;
        };
        drop(state);
        drop(entry);
        true
    }

    /// A root callback ended: release what it minted, except what its
    /// return value carries, and settle the fibers that lost their disposal
    /// registration. The pinned bytes of the minted references are dropped
    /// with `minted`, and the reclaimed entries with `removed`, after the
    /// lock.
    pub(crate) fn frame_exit(&self, minted: Minted, returned: &[u64]) {
        let (owners, removed) = {
            let mut state = self.lock();
            let mut removed = Vec::new();
            for (id, _data) in &minted {
                if returned.contains(id) {
                    if let Some(entry) = state.entries.get_mut(id) {
                        entry.returned = true;
                    }
                } else {
                    removed.extend(remove_locked(&mut state, *id));
                }
            }
            let (owners, reclaimed) = unregistered_owners(&mut state);
            removed.extend(reclaimed);
            drop(state);
            (owners, removed)
        };
        drop(removed);
        drop(minted);
        for owner in owners {
            self.watch(&owner);
        }
    }

    /// Drop the references whose owner is gone, once the table reached its
    /// next threshold.
    pub(crate) fn sweep_if_due(&self) {
        let mut state = self.lock();
        let removed = sweep_if_due_locked(&mut state);
        drop(state);
        drop(removed);
    }

    /// Drop every reference whose owner is gone.
    pub(crate) fn sweep(&self) {
        let mut state = self.lock();
        let removed = sweep_locked(&mut state);
        drop(state);
        drop(removed);
    }

    /// Drop the references `fiber_id` owned once its disposal is visible.
    /// The audit runs inside the dispose call, so a fiber that is only
    /// reloading still reads as installed and keeps them.
    pub(crate) fn audit_fiber(&self, fiber_id: u64) {
        let mut state = self.lock();
        let removed = remove_matching(&mut state, |entry| {
            entry.owner_id == Some(fiber_id) && entry.stale()
        });
        state.sweep_at = next_sweep_at(state.entries.len());
        drop(state);
        drop(removed);
    }

    /// Register, once per fiber, the effect that drops every reference the
    /// fiber of `ctx` owns and forgets its registration.
    ///
    /// Must run without the table lock: `Context::effect` runs its setup
    /// immediately and enters the core. A registration made inside a
    /// component body joins that body's effect batch, so rollback or reload
    /// disposes it; the fiber is then remembered as unregistered, and the
    /// end of the next callback installs the effect again — or reclaims
    /// what a fiber that is already gone left behind.
    pub(crate) fn watch(&self, ctx: &Context) {
        if ctx.is_root() || !ctx.fiber_alive() {
            return;
        }
        let Some(fiber_id) = ctx.fiber().id() else {
            return;
        };
        let newly_registered = {
            let mut state = self.lock();
            state.registered.insert(fiber_id)
        };
        if !newly_registered {
            return;
        }
        let registered = ctx.effect("yacordis-loader/blobs", move |_| {
            let disposer = move || blobs().fiber_disposed(fiber_id);
            Ok(EffectOutcome::One(Box::new(disposer) as yacordis::Disposer))
        });
        // An effect can be installed and reverted at once when the fiber
        // starts unloading in between: the disposer then already ran and put
        // the fiber in `unregistered`, so only a live handle says the
        // registration stands.
        let watched = registered.is_ok_and(|handle| handle.is_alive());
        let mut state = self.lock();
        if watched {
            state.unregistered.remove(&fiber_id);
        } else {
            state.registered.remove(&fiber_id);
            if state
                .entries
                .values()
                .any(|entry| entry.owner_id == Some(fiber_id))
            {
                state.unregistered.insert(fiber_id);
            }
        }
    }

    /// The effect disposer: forget the registration of `fiber_id`, and drop
    /// the references it owned only once its disposal is visible.
    ///
    /// The disposer also runs for a keep-alive reload, for a rolled-back
    /// body and for a re-run of the effect batch it joined; the fiber then
    /// lives on and keeps its references. Its registration precedes the end
    /// of the fiber, so a surviving owner is watched again.
    fn fiber_disposed(&self, fiber_id: u64) {
        let mut state = self.lock();
        let owned: Vec<u64> = state
            .entries
            .iter()
            .filter_map(|(id, entry)| (entry.owner_id == Some(fiber_id)).then_some(*id))
            .collect();
        let stale = owned
            .iter()
            .any(|id| state.entries.get(id).is_some_and(Entry::stale));
        let mut removed: Vec<Entry> = Vec::new();
        if stale {
            for id in owned {
                removed.extend(remove_locked(&mut state, id));
            }
        }
        let owner = state
            .entries
            .values()
            .find(|entry| entry.owner_id == Some(fiber_id))
            .map(|entry| entry.owner.clone());
        state.registered.remove(&fiber_id);
        if owner.is_some() {
            state.unregistered.insert(fiber_id);
        } else {
            state.unregistered.remove(&fiber_id);
        }
        state.sweep_at = next_sweep_at(state.entries.len());
        drop(state);
        drop(removed);
        if let Some(owner) = owner {
            self.watch(&owner);
        }
    }
}

/// Scoped guard representing one outermost component callback for external
/// loaders that share this blob table.
///
/// References minted via [`mint`] or [`open`] while a `BlobFrame` is active
/// remain pinned until the outermost frame drops, and are released then unless
/// marked via [`BlobFrame::keep_returned`] so a receiver can adopt them with
/// [`take`].
pub struct BlobFrame(frames::RootFrame);

impl BlobFrame {
    /// Enter a blob callback frame on the current thread.
    #[must_use]
    pub fn enter() -> Self {
        Self(frames::RootFrame::enter())
    }

    /// Keep every `$blob` reference carried by `value` alive for the
    /// receiver when this frame exits.
    pub fn keep_returned(&mut self, value: Option<&Value>) {
        self.0.returned(value);
    }
}

/// Format a blob reference object: `{"$blob": id, "len": len}`.
fn reference_value(id: u64, len: usize) -> Value {
    let mut reference = serde_json::Map::new();
    reference.insert(BLOB_KEY.to_owned(), Value::from(id));
    reference.insert(
        "len".to_owned(),
        Value::from(u64::try_from(len).unwrap_or(u64::MAX)),
    );
    Value::Object(reference)
}

/// Mint a blob owned by `ctx`'s fiber from `bytes`, returning its JSON
/// reference (`{"$blob": id, "len": len}`).
///
/// Returns `None` when `ctx`'s fiber is disposed or gone. Inside a
/// [`BlobFrame`], the reference is pinned until the frame exits and released
/// then unless carried in [`BlobFrame::keep_returned`].
#[must_use]
pub fn mint(ctx: &Context, bytes: Vec<u8>) -> Option<Value> {
    let (id, len) = blobs().insert_bytes(bytes, ctx)?;
    blobs().watch(ctx);
    Some(reference_value(id, len))
}

/// Open the `$blob` reference in `value` on behalf of `ctx`'s fiber.
///
/// Claims a returned reference instead of duplicating it, returning the
/// minted reference handle and shared bytes. Call [`release`] when done
/// reading (or let the enclosing [`BlobFrame`] settle it on drop).
#[must_use]
pub fn open(ctx: &Context, value: &Value) -> Option<(u64, Arc<BlobData>)> {
    let id = value.get(BLOB_KEY)?.as_u64()?;
    let result = blobs().open_shared(id, ctx)?;
    blobs().watch(ctx);
    Some(result)
}

/// Release a blob reference handle previously returned by [`open`] or
/// extracted from [`mint`]. Returns `true` if the entry existed and was
/// removed.
pub fn release(handle: u64) -> bool {
    blobs().release(handle)
}

/// Settle blob handles minted during an async invocation that cannot hold a
/// thread-local [`BlobFrame`] across `.await` points: entries referenced by
/// `returned` are marked returned for adoption via [`take`], while all other
/// handles in `minted_ids` are released immediately.
pub fn settle_minted(minted_ids: &[u64], returned: Option<&Value>) {
    if minted_ids.is_empty() {
        return;
    }
    let mut returned_ids = Vec::new();
    if let Some(value) = returned {
        yacordis_component_api::visit_blobs(value, &mut |id| returned_ids.push(id));
    }
    let (owners, removed) = {
        let mut state = blobs().lock();
        let mut removed = Vec::new();
        for &id in minted_ids {
            if returned_ids.contains(&id) {
                if let Some(entry) = state.entries.get_mut(&id) {
                    entry.returned = true;
                }
            } else {
                removed.extend(remove_locked(&mut state, id));
            }
        }
        let (owners, reclaimed) = unregistered_owners(&mut state);
        removed.extend(reclaimed);
        (owners, removed)
    };
    drop(removed);
    for owner in owners {
        blobs().watch(&owner);
    }
}

/// Sweep every blob reference whose owning fiber is no longer installed.
pub fn sweep() {
    blobs().sweep();
}

/// Adopt the blob `value` refers to: a returned reference moves out of the
/// table, any other reference just yields a share of it.
///
/// For a blob a component returned this is what keeps it alive: unread
/// returned references are reclaimed with the producing fiber.
#[must_use]
pub fn take(value: &Value) -> Option<Arc<BlobData>> {
    let id = value.get(BLOB_KEY)?.as_u64()?;
    let mut state = blobs().lock();
    let mut removed = Vec::new();
    let (data, returned) = match live(&mut state, id, &mut removed) {
        Some(entry) => (Arc::clone(&entry.data), entry.returned),
        None => {
            drop(state);
            drop(removed);
            return None;
        }
    };
    if returned {
        removed.extend(remove_locked(&mut state, id));
    }
    drop(state);
    drop(removed);
    Some(data)
}

/// A share of the blob `value` refers to, leaving every reference as it is.
#[must_use]
pub fn peek(value: &Value) -> Option<Arc<BlobData>> {
    let id = value.get(BLOB_KEY)?.as_u64()?;
    let mut state = blobs().lock();
    let mut removed = Vec::new();
    let data = live(&mut state, id, &mut removed).map(|entry| Arc::clone(&entry.data));
    drop(state);
    drop(removed);
    data
}

/// A blob the host hands to components. Its reference ends with the guard,
/// or earlier with the fiber that owns it; the constructors refuse a fiber
/// that can no longer read what it publishes.
pub struct HostBlob {
    id: u64,
    len: usize,
}

impl HostBlob {
    /// Hold `bytes` on `ctx`'s fiber, ready to hand to components.
    ///
    /// `None` when the fiber of `ctx` is disposed or gone: such a fiber
    /// could never read the reference. The root context always publishes.
    pub fn new(ctx: &Context, bytes: Vec<u8>) -> Option<Self> {
        Self::publish(ctx, Arc::new(BlobData::from_vec(bytes)))
    }

    /// Publish bytes the table already holds — the `BlobData` from [`take`]
    /// — as a reference on `ctx`'s fiber, sharing the region instead of
    /// copying it.
    ///
    /// The component side reads these bytes as published data, so the host
    /// treats its `Arc` as read-only from here on.
    ///
    /// `None` under the same conditions as [`HostBlob::new`].
    pub fn from_shared(ctx: &Context, data: Arc<BlobData>) -> Option<Self> {
        Self::publish(ctx, data)
    }

    /// Insert `data` under `ctx`'s fiber and register its reclaim; shared by
    /// both constructors.
    fn publish(ctx: &Context, data: Arc<BlobData>) -> Option<Self> {
        if !owner_installed(ctx) {
            return None;
        }
        let len = data.len();
        let mut state = blobs().lock();
        let (id, removed) = insert(&mut state, Entry::new(ctx, data));
        drop(state);
        drop(removed);
        blobs().watch(ctx);
        Some(Self { id, len })
    }

    /// Length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The reference to put into a message.
    #[must_use]
    pub fn reference(&self) -> Value {
        reference_value(self.id, self.len)
    }
}

impl Drop for HostBlob {
    fn drop(&mut self) {
        blobs().release(self.id);
    }
}

/// Root callback exits can reclaim or re-register entries anywhere in the
/// process-wide table, even when that callback allocated no blobs.
#[cfg(test)]
pub(crate) fn serial_blob_tests() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use serde_json::{Value, json};
    use yacordis::{Component, ComponentResult, Context, Inject};

    use super::{HostBlob, blobs, peek, serial_blob_tests};
    use crate::frames::RootFrame;

    #[test]
    fn a_callback_reference_keeps_its_bytes_until_the_frame_ends() {
        let _serial = serial_blob_tests();
        let ctx = Context::new();
        let frame = RootFrame::enter();
        let (id, ptr, len) = blobs().allocate(4, &ctx).expect("allocate a blob");
        // SAFETY: `allocate` just handed out `len` writable bytes.
        unsafe { std::ptr::copy_nonoverlapping(b"pins".as_ptr(), ptr, len) };
        let pinned = {
            let data = peek(&json!({ "$blob": id })).expect("the new reference");
            Arc::downgrade(&data)
        };
        assert_eq!(
            pinned.strong_count(),
            2,
            "the table and the frame hold the bytes"
        );
        assert!(blobs().release(id), "the holder releases its reference");
        assert_eq!(
            pinned.strong_count(),
            1,
            "the frame alone keeps the bytes after the entry is gone"
        );
        // SAFETY: the frame still pins the allocation this reads.
        assert_eq!(unsafe { std::slice::from_raw_parts(ptr, len) }, b"pins");
        drop(frame);
        assert_eq!(pinned.strong_count(), 0, "the pin ends with the frame");
        assert_eq!(blobs().len(), 0, "the table is empty again");
    }

    /// A component body that hands its context to the test.
    struct Publisher(Arc<Mutex<Option<Context>>>);

    impl Component for Publisher {
        fn inject(&self) -> Inject {
            Inject::none()
        }

        fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
            *self.0.lock().unwrap() = Some(ctx.clone());
            Ok(())
        }
    }

    #[test]
    fn a_keep_alive_reload_keeps_the_references_of_a_live_fiber() {
        let _serial = serial_blob_tests();
        let root = Context::new();
        let seen: Arc<Mutex<Option<Context>>> = Arc::new(Mutex::new(None));
        let handle = root
            .component(Publisher(Arc::clone(&seen)), json!({}))
            .expect("install the publisher");
        let ctx = seen.lock().unwrap().clone().expect("the body ran");
        let blob = HostBlob::new(&ctx, vec![1, 2, 3]).expect("publish on the fiber");
        assert_eq!(crate::live_blobs(), 1, "the host holds one reference");
        handle.update(json!({})).expect("restart the fiber");
        assert_eq!(
            crate::live_blobs(),
            1,
            "a keep-alive reload reverts the effects, not the host's reference"
        );
        // The reloaded body is a component callback of its own; its frame
        // ends here, which is where a lost disposal registration is
        // installed again.
        drop(RootFrame::enter());
        assert!(handle.dispose(), "dispose the fiber");
        assert_eq!(crate::live_blobs(), 0, "disposal reclaims the reference");
        drop(blob);
    }

    #[test]
    fn a_host_reference_ends_with_the_guard_of_a_disposed_fiber() {
        let _serial = serial_blob_tests();
        let root = Context::new();
        let seen: Arc<Mutex<Option<Context>>> = Arc::new(Mutex::new(None));
        let handle = root
            .component(Publisher(Arc::clone(&seen)), json!({}))
            .expect("install the publisher");
        let fiber_id = handle.id().expect("a fiber id");
        let ctx = seen.lock().unwrap().clone().expect("the body ran");
        let blob = HostBlob::new(&ctx, vec![1]).expect("publish on the fiber");
        handle.update(json!({})).expect("restart the fiber");
        assert_eq!(crate::live_blobs(), 1, "a keep-alive reload keeps it");
        assert!(handle.dispose(), "dispose the fiber without a callback");
        assert_eq!(
            crate::live_blobs(),
            1,
            "no disposer is left to reclaim the reference"
        );
        assert!(
            blobs().lock().unregistered.contains(&fiber_id),
            "the fiber is remembered as unregistered"
        );
        drop(blob);
        assert_eq!(
            crate::live_blobs(),
            0,
            "the guard ends the reference after all"
        );
        assert!(
            blobs().lock().unregistered.is_empty(),
            "the guard also forgot the fiber"
        );
    }

    #[test]
    fn blob_frame_mint_open_release_and_take_interop() {
        let _serial = serial_blob_tests();
        let root = Context::new();
        let seen: Arc<Mutex<Option<Context>>> = Arc::new(Mutex::new(None));
        let handle = root
            .component(Publisher(Arc::clone(&seen)), json!({}))
            .expect("install the publisher");
        let ctx = seen.lock().unwrap().clone().expect("the body ran");

        // Returned blob survives frame exit and is adopted by `take`.
        let returned_ref = {
            let mut frame = super::BlobFrame::enter();
            let reference = super::mint(&ctx, b"hello ipc".to_vec()).expect("mint blob");
            assert_eq!(crate::live_blobs(), 1);
            frame.keep_returned(Some(&reference));
            reference
        };
        assert_eq!(crate::live_blobs(), 1, "returned reference stays alive");
        let adopted = super::take(&returned_ref).expect("adopt returned blob");
        assert_eq!(adopted.as_slice(), b"hello ipc");
        assert_eq!(crate::live_blobs(), 0, "take removed returned reference");

        // Unreturned blob is released when the frame drops.
        {
            let _frame = super::BlobFrame::enter();
            let _ephemeral = super::mint(&ctx, b"temp".to_vec()).expect("mint temp blob");
            assert_eq!(crate::live_blobs(), 1);
        }
        assert_eq!(crate::live_blobs(), 0, "frame exit releases unreturned");

        // HostBlob opened by external loader shares bytes and cleans up.
        let host = HostBlob::new(&root, b"from host".to_vec()).expect("publish host blob");
        assert_eq!(crate::live_blobs(), 1);
        {
            let _frame = super::BlobFrame::enter();
            let (minted_id, data) = super::open(&ctx, &host.reference()).expect("open host blob");
            assert_eq!(data.as_slice(), b"from host");
            assert_eq!(crate::live_blobs(), 2);
            assert!(super::release(minted_id));
            assert_eq!(crate::live_blobs(), 1);
        }
        assert!(handle.dispose());
        drop(host);
        super::sweep();
        assert_eq!(crate::live_blobs(), 0);
    }

    #[test]
    fn mint_rejects_disposed_fiber() {
        let _serial = serial_blob_tests();
        let root = Context::new();
        let seen: Arc<Mutex<Option<Context>>> = Arc::new(Mutex::new(None));
        let handle = root
            .component(Publisher(Arc::clone(&seen)), json!({}))
            .expect("install the publisher");
        let ctx = seen.lock().unwrap().clone().expect("the body ran");
        let host = HostBlob::new(&root, b"abc".to_vec()).expect("host blob");
        assert!(handle.dispose());
        assert!(super::mint(&ctx, vec![1, 2, 3]).is_none());
        assert!(blobs().allocate(8, &ctx).is_none());
        assert!(super::open(&ctx, &host.reference()).is_none());
        drop(host);
        assert_eq!(crate::live_blobs(), 0);
    }

    #[test]
    fn settle_minted_keeps_returned_blobs_and_releases_unreturned() {
        let _serial = serial_blob_tests();
        let root = Context::new();
        let keep_ref = super::mint(&root, b"keep".to_vec()).expect("keep");
        let drop_ref = super::mint(&root, b"drop".to_vec()).expect("drop");
        let keep_id = keep_ref["$blob"].as_u64().unwrap();
        let drop_id = drop_ref["$blob"].as_u64().unwrap();
        assert_eq!(crate::live_blobs(), 2);

        super::settle_minted(&[keep_id, drop_id], Some(&keep_ref));
        assert_eq!(crate::live_blobs(), 1);
        assert!(super::peek(&drop_ref).is_none());
        let adopted = super::take(&keep_ref).expect("returned blob kept for take");
        assert_eq!(adopted.as_slice(), b"keep");
        assert_eq!(crate::live_blobs(), 0);
    }
}
