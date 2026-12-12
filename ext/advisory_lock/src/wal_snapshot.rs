//! The WAL lock snapshot store: a [`StateStore`] over the WAL C ABI.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::mem::{offset_of, size_of};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use uuid::Uuid;

use crate::locks::{Lease, StateSnapshot};
use crate::state::StateStore;

/// The record size, bytes: exactly one cache line, layout-exact with
/// [`WalRecord`].
pub const RECORD_SIZE: usize = 64;

const DEFAULT_CAPACITY: u32 = 1024;

/// The capacity argument that selects [`DEFAULT_CAPACITY`] at the engine.
const DEFAULT_CAPACITY_MARKER: u32 = 0;

const NS_PER_MS: u64 = 1_000_000;

// The ABI's errno-style result codes (wal_c.zig).
const OK: i32 = 0;
const EAGAIN: i32 = -11;
const EIO: i32 = -5;
const EINVAL: i32 = -22;
const ENOSPC: i32 = -28;
const ENOBUFS: i32 = -105;

enum WalHandleRaw {}

/// The ABI's status record (wal_c.zig `WalStreamStatus`), C-ABI layout mirrored.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WalStreamStatusRaw {
    completed_generations: u64,
    completed_records: u64,
    refusals: u64,
    in_flight: u32,
}

/// The ABI's status record (wal_c.zig `WalStatus`), C-ABI layout mirrored:
/// one row per stream plus the last completion's wall timestamp.
#[repr(C)]
struct WalStatusRaw {
    ephemeral: WalStreamStatusRaw,
    durable: WalStreamStatusRaw,
    last_completed_unix_ns: u64,
}

unsafe extern "C" {
    /// Open (create or open, never truncate) the fixed-size WAL file;
    /// null on refusal (a bad path, a wrong-size file, a busy file,
    /// corrupt content at open, a refused config).
    fn wal_open(path: *const core::ffi::c_char, capacity: u32) -> *mut WalHandleRaw;

    /// Close the handle. No fsync — the shutdown flush belongs to
    /// `wal_flush_sync`, called before this.
    fn wal_close(handle: *mut WalHandleRaw);

    /// Submit one serialized ephemeral generation (a nonzero multiple of
    /// 64 bytes).
    fn wal_submit(handle: *mut WalHandleRaw, buf: *const u8, len: usize) -> i32;

    /// Submit one serialized durable generation (a nonzero multiple of
    /// 768-byte fat frames, validated engine-side).
    fn wal_durable_submit(handle: *mut WalHandleRaw, frames: *const u8, len: usize) -> i32;

    /// Drain completions non-blocking (Linux; a no-op success elsewhere).
    fn wal_pump(handle: *mut WalHandleRaw) -> i32;

    /// The ring's eventfd, or -1 where there is no ring.
    fn wal_event_fd(handle: *mut WalHandleRaw) -> i32;

    /// The shutdown generation: the caller's full live sets written
    /// forward and fsynced exactly once, blocking, reconciled per stream
    /// against the engine's mirrors.
    fn wal_flush_sync(
        handle: *mut WalHandleRaw,
        buf: *const u8,
        len: usize,
        dur_buf: *const u8,
        dur_len: usize,
    ) -> i32;

    /// The boot read, ephemeral stream: 0 = the live set copied into
    /// `buf`, 1 = none, negative = unexpected.
    fn wal_load(handle: *mut WalHandleRaw, buf: *mut u8, len: usize, out_len: *mut usize) -> i32;

    /// The boot read, durable stream: the same classes over the durable
    /// live set's fat frames.
    fn wal_load_durable(
        handle: *mut WalHandleRaw,
        buf: *mut u8,
        len: usize,
        out_len: *mut usize,
    ) -> i32;

    /// The counters, per stream.
    fn wal_status(handle: *mut WalHandleRaw, out: *mut WalStatusRaw) -> i32;

    /// Encode one record through the engine's own codec — the struct in,
    /// the 64-byte on-disk form out, the checksum stamped engine-side.
    /// Refusals are negative codes.
    fn wal_record_encode(out: *mut u8, out_cap: usize, record: *const WalRecord) -> i32;

    /// Decode one on-disk record through the engine's own codec — the
    /// checksum verified engine-side. Refusals are negative codes.
    fn wal_record_decode(out: *mut WalRecord, buf: *const u8, len: usize) -> i32;

    /// Encode one durable fat frame through the engine's own codec: the
    /// header fields plus the caller's name and tag bytes and the
    /// counters, the 768-byte on-disk form out, stamped engine-side.
    fn wal_frame_encode(
        out: *mut u8,
        out_cap: usize,
        record: *const WalRecord,
        name: *const u8,
        name_len: usize,
        taken_at_ms: u64,
        renew_count: u32,
        tag_bytes: *const u8,
        tag_len: usize,
    ) -> i32;

    /// Decode one on-disk fat frame through the engine's own codec — both
    /// integrity layers verified engine-side, the mirror struct out.
    fn wal_frame_decode(out: *mut FatFrame, bytes: *const u8, len: usize) -> i32;
}

impl From<&WalStatusRaw> for crate::state::StoreStatus {
    fn from(raw: &WalStatusRaw) -> Self {
        fn counters(raw: &WalStreamStatusRaw) -> crate::state::StreamCounters {
            crate::state::StreamCounters {
                completed_generations: raw.completed_generations,
                completed_records: raw.completed_records,
                refusals: raw.refusals,
                in_flight: raw.in_flight,
            }
        }
        Self {
            ephemeral: counters(&raw.ephemeral),
            durable: counters(&raw.durable),
            last_completed_unix_ns: raw.last_completed_unix_ns,
        }
    }
}

/// The record kind, encoded in the tag's low nibble.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    /// A live record: acquire/renew.
    Live,
    /// A tombstone: the release record.
    Tombstone,
}

/// The record kind's ABI code (the engine's `Kind` enum values), pinned
/// behaviourally by the round-trip tests, not a compile-time assert.
const KIND_LIVE: u32 = 1;
const KIND_TOMBSTONE: u32 = 2;

/// The engine's record struct, shared with the C ABI and byte-exact with
/// the engine's on-disk layout (64 bytes, zero padding); layout pinned by
/// [`RECORD_LAYOUT`].
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalRecord {
    pub stamp: u64,
    pub expiry: u64,
    pub lock_id: u64,
    pub lease_id: u64,
    pub holder: [u8; 16],
    pub lease_ms: u64,
    pub tag: u32,
    pub checksum: u32,
}

/// The record's binding layout, asserted at compile time on every build.
const RECORD_LAYOUT: () = assert!(
    size_of::<WalRecord>() == RECORD_SIZE
        && size_of::<WalRecord>() == 64
        && offset_of!(WalRecord, stamp) == 0
        && offset_of!(WalRecord, expiry) == 8
        && offset_of!(WalRecord, lock_id) == 16
        && offset_of!(WalRecord, lease_id) == 24
        && offset_of!(WalRecord, holder) == 32
        && offset_of!(WalRecord, lease_ms) == 48
        && offset_of!(WalRecord, tag) == 56
        && offset_of!(WalRecord, checksum) == 60
);

/// The record's layout-exact byte image. Sound because [`RECORD_LAYOUT`]
/// pins the struct to exactly 64 bytes of plain little-endian fields with
/// no padding, and the pin is demanded here on every build.
pub fn record_as_bytes(record: &WalRecord) -> &[u8; RECORD_SIZE] {
    const _: () = RECORD_LAYOUT;
    unsafe { &*(record as *const WalRecord as *const [u8; RECORD_SIZE]) }
}

fn kind_code(kind: RecordKind) -> u32 {
    match kind {
        RecordKind::Live => KIND_LIVE,
        RecordKind::Tombstone => KIND_TOMBSTONE,
    }
}

fn kind_from_code(tag: u32) -> Option<RecordKind> {
    match tag {
        KIND_LIVE => Some(RecordKind::Live),
        KIND_TOMBSTONE => Some(RecordKind::Tombstone),
        _ => None,
    }
}

/// Encode one record into its 64-byte on-disk form through the ABI — the
/// engine's own codec stamps the checksum. `None` is a content refusal.
pub fn record_encode(record: &Record) -> Option<[u8; RECORD_SIZE]> {
    let fields = WalRecord {
        stamp: record.stamp,
        expiry: record.expiry,
        lock_id: record.lock_id,
        lease_id: record.lease_id,
        holder: record.holder,
        lease_ms: record.lease_ms,
        tag: kind_code(record.kind),
        checksum: 0,
    };
    let mut bytes = [0u8; RECORD_SIZE];
    let rc = unsafe { wal_record_encode(bytes.as_mut_ptr(), bytes.len(), &fields) };
    (rc == OK).then_some(bytes)
}

/// The record the 64 bytes carry, or `None` when the engine's codec
/// refuses them. Every refusal is a content refusal.
pub fn record_decode(bytes: &[u8; RECORD_SIZE]) -> Option<Record> {
    let mut fields = WalRecord {
        stamp: 0,
        expiry: 0,
        lock_id: 0,
        lease_id: 0,
        holder: [0; 16],
        lease_ms: 0,
        tag: 0,
        checksum: 0,
    };
    let rc = unsafe { wal_record_decode(&mut fields, bytes.as_ptr(), bytes.len()) };
    if rc != OK {
        return None;
    }
    Some(Record {
        stamp: fields.stamp,
        expiry: fields.expiry,
        lock_id: fields.lock_id,
        lease_id: fields.lease_id,
        kind: kind_from_code(fields.tag)?,
        holder: fields.holder,
        lease_ms: fields.lease_ms,
    })
}

/// The fat frame size, bytes: exactly 12 cache lines.
pub const FAT_FRAME_SIZE: usize = 768;

// The frame's fixed offsets, the engine's own (data-area offsets are
// frame offsets; the mirror's `data` starts after the 64-byte header).
pub const FAT_NAME_LEN_OFFSET: usize = 64;
pub const FAT_NAME_OFFSET: usize = 66;
pub const FAT_TAKEN_AT_OFFSET: usize = 384;
pub const FAT_RENEW_COUNT_OFFSET: usize = 392;
pub const FAT_TAG_LEN_OFFSET: usize = 396;
pub const FAT_TAG_BYTES_OFFSET: usize = 398;

/// The durable record kind, encoded in the header tag's low nibble.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableKind {
    /// A live durable lock: acquire/create.
    Live,
    /// Released but not destroyed: the record stands with its identity.
    Kept,
    /// The destruction: the durable kind's real tombstone; nothing in
    /// this release writes one.
    Delete,
}

/// The durable kind's ABI code (the engine's `DurableKind` enum values),
/// pinned behaviourally by the round-trip tests, not a compile-time assert.
const DKIND_LIVE: u32 = 1;
const DKIND_KEPT: u32 = 2;
const DKIND_DELETE: u32 = 3;

/// The engine's fat frame struct, shared with the C ABI and byte-exact
/// with the engine's on-disk layout (768 bytes, zero padding); layout
/// pinned by [`FAT_FRAME_LAYOUT`].
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FatFrame {
    /// CL0: the same record header, its tag a durable kind.
    pub header: WalRecord,
    /// CL1-11: the name area, the counters and tag bytes, the
    /// consistency area — read through the accessors below.
    pub data: [u8; FAT_FRAME_SIZE - RECORD_SIZE],
}

/// The fat frame's binding layout, asserted at compile time on every
/// build; public for downstream reuse.
pub const FAT_FRAME_LAYOUT: () = assert!(
    size_of::<FatFrame>() == FAT_FRAME_SIZE
        && size_of::<FatFrame>() == 768
        && offset_of!(FatFrame, header) == 0
        && offset_of!(FatFrame, data) == RECORD_SIZE
        && size_of::<[u8; FAT_FRAME_SIZE - RECORD_SIZE]>() == 704
);

impl FatFrame {
    /// The name bytes (the u16 length's span). Empty = no name.
    pub fn name(&self) -> &[u8] {
        let len = u16::from_le_bytes(
            self.data[FAT_NAME_LEN_OFFSET - RECORD_SIZE..][..2]
                .try_into()
                .expect("the name length reads"),
        ) as usize;
        &self.data[FAT_NAME_OFFSET - RECORD_SIZE..][..len]
    }

    /// The counters' taken-at wall clock, milliseconds.
    pub fn taken_at_ms(&self) -> u64 {
        u64::from_le_bytes(
            self.data[FAT_TAKEN_AT_OFFSET - RECORD_SIZE..][..8]
                .try_into()
                .expect("the taken-at counter reads"),
        )
    }

    /// The renew counter: same-holder renewals since the current holder
    /// took the lock.
    pub fn renew_count(&self) -> u32 {
        u32::from_le_bytes(
            self.data[FAT_RENEW_COUNT_OFFSET - RECORD_SIZE..][..4]
                .try_into()
                .expect("the renew counter reads"),
        )
    }

    /// The tag bytes (the u16 length's span).
    pub fn tag_bytes(&self) -> &[u8] {
        let len = u16::from_le_bytes(
            self.data[FAT_TAG_LEN_OFFSET - RECORD_SIZE..][..2]
                .try_into()
                .expect("the tag length reads"),
        ) as usize;
        &self.data[FAT_TAG_BYTES_OFFSET - RECORD_SIZE..][..len]
    }
}

/// The frame's layout-exact byte image. Sound because [`FAT_FRAME_LAYOUT`]
/// pins the struct to exactly 768 bytes of plain little-endian fields with
/// no padding, and the pin is demanded here on every build.
pub fn frame_as_bytes(frame: &FatFrame) -> &[u8; FAT_FRAME_SIZE] {
    const _: () = FAT_FRAME_LAYOUT;
    unsafe { &*(frame as *const FatFrame as *const [u8; FAT_FRAME_SIZE]) }
}

fn durable_kind_code(kind: DurableKind) -> u32 {
    match kind {
        DurableKind::Live => DKIND_LIVE,
        DurableKind::Kept => DKIND_KEPT,
        DurableKind::Delete => DKIND_DELETE,
    }
}

fn durable_kind_from_code(tag: u32) -> Option<DurableKind> {
    match tag {
        DKIND_LIVE => Some(DurableKind::Live),
        DKIND_KEPT => Some(DurableKind::Kept),
        DKIND_DELETE => Some(DurableKind::Delete),
        _ => None,
    }
}

/// The durable lock's fields, decoded: the header's identity plus the
/// frame's name, counters and tag bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableFrame {
    pub stamp: u64,
    pub expiry: u64,
    pub lock_id: u64,
    pub lease_id: u64,
    pub kind: DurableKind,
    pub holder: [u8; 16],
    pub lease_ms: u64,
    pub name: Vec<u8>,
    pub taken_at_ms: u64,
    pub renew_count: u32,
    pub tag_bytes: Vec<u8>,
}

impl DurableFrame {
    /// The labels the tag bytes carry: joined by a single `\n` byte each
    /// (admission validation guarantees a label never contains `\n`).
    pub fn labels(&self) -> Vec<String> {
        self.tag_bytes
            .split(|&b| b == b'\n')
            .map(|label| String::from_utf8_lossy(label).into_owned())
            .collect()
    }
}

/// One durable lock's serializable content: the frame areas' fields.
/// `name_bytes` is the validated path's UTF-8 bytes; `tag_bytes` the
/// labels joined per [`DurableFrame::labels`]' convention.
#[derive(Clone)]
pub struct DurableChange {
    pub lock_id: u64,
    pub lease_id: u64,
    pub holder: [u8; 16],
    /// The lease expiry, engine units (nanoseconds).
    pub expiry_ns: u64,
    /// The granted window, milliseconds.
    pub lease_ms: u64,
    pub kind: DurableKind,
    pub name_bytes: Vec<u8>,
    pub taken_at_ms: u64,
    pub renew_count: u32,
    pub tag_bytes: Vec<u8>,
}

/// Encode one durable frame into its 768-byte on-disk form through the
/// ABI — the engine's own codec stamps the sha and the frame checksum.
/// `None` is a content refusal.
pub fn frame_encode(stamp: u64, change: &DurableChange) -> Option<[u8; FAT_FRAME_SIZE]> {
    let fields = WalRecord {
        stamp,
        expiry: change.expiry_ns,
        lock_id: change.lock_id,
        lease_id: change.lease_id,
        holder: change.holder,
        lease_ms: change.lease_ms,
        tag: durable_kind_code(change.kind),
        checksum: 0,
    };
    let mut bytes = [0u8; FAT_FRAME_SIZE];
    let rc = unsafe {
        wal_frame_encode(
            bytes.as_mut_ptr(),
            bytes.len(),
            &fields,
            change.name_bytes.as_ptr(),
            change.name_bytes.len(),
            change.taken_at_ms,
            change.renew_count,
            change.tag_bytes.as_ptr(),
            change.tag_bytes.len(),
        )
    };
    (rc == OK).then_some(bytes)
}

/// The frame the 768 bytes carry, or `None` when the engine's codec
/// refuses them. Every refusal is a content refusal.
pub fn frame_decode(bytes: &[u8; FAT_FRAME_SIZE]) -> Option<DurableFrame> {
    let mut mirror = FatFrame {
        header: WalRecord {
            stamp: 0,
            expiry: 0,
            lock_id: 0,
            lease_id: 0,
            holder: [0; 16],
            lease_ms: 0,
            tag: 0,
            checksum: 0,
        },
        data: [0; FAT_FRAME_SIZE - RECORD_SIZE],
    };
    let rc = unsafe { wal_frame_decode(&mut mirror, bytes.as_ptr(), bytes.len()) };
    if rc != OK {
        return None;
    }
    Some(DurableFrame {
        stamp: mirror.header.stamp,
        expiry: mirror.header.expiry,
        lock_id: mirror.header.lock_id,
        lease_id: mirror.header.lease_id,
        kind: durable_kind_from_code(mirror.header.tag)?,
        holder: mirror.header.holder,
        lease_ms: mirror.header.lease_ms,
        name: mirror.name().to_vec(),
        taken_at_ms: mirror.taken_at_ms(),
        renew_count: mirror.renew_count(),
        tag_bytes: mirror.tag_bytes().to_vec(),
    })
}

/// The labels joined to the tag bytes: one `\n` byte between labels —
/// the convention [`DurableFrame::labels`] reads back.
pub fn labels_to_tag_bytes(labels: &[String]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(label.as_bytes());
    }
    bytes
}

fn encode_into(records: &mut Vec<u8>, record: &Record) -> io::Result<()> {
    let bytes = record_encode(record)
        .ok_or_else(|| wal_error(EINVAL, "the engine refused a record's fields"))?;
    records.extend_from_slice(&bytes);
    Ok(())
}

/// One lock-table change: the identity fields the record carries and
/// nothing more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// The ns write stamp (the shutdown flush re-stamps with its own
    /// write time).
    pub stamp: u64,
    /// Absolute, in the engine's clock (nanoseconds).
    pub expiry: u64,
    pub lock_id: u64,
    pub lease_id: u64,
    pub kind: RecordKind,
    /// The holder's uuid bytes.
    pub holder: [u8; 16],
    /// The granted window in milliseconds (`lease_ms`).
    pub lease_ms: u64,
}

impl Record {
    /// A live record: acquire/renew.
    pub fn live(
        stamp: u64,
        expiry: u64,
        lock_id: u64,
        lease_id: u64,
        holder: [u8; 16],
        lease_ms: u64,
    ) -> Self {
        Self {
            stamp,
            expiry,
            lock_id,
            lease_id,
            kind: RecordKind::Live,
            holder,
            lease_ms,
        }
    }

    /// A tombstone: the release record. `lease_id` rides when the caller
    /// knows it.
    pub fn tombstone(stamp: u64, lock_id: u64, lease_id: u64) -> Self {
        Self {
            stamp,
            expiry: 0,
            lock_id,
            lease_id,
            kind: RecordKind::Tombstone,
            holder: [0; 16],
            lease_ms: 0,
        }
    }
}

fn expiry_to_ns(expiry_ms: u64) -> u64 {
    expiry_ms.saturating_mul(NS_PER_MS)
}

fn expiry_to_ms(expiry_ns: u64) -> u64 {
    expiry_ns / NS_PER_MS
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64)
}

/// One durable lock's last-known identity, the wrapper's own bookkeeping:
/// the fields a released durable lock's kept frame must carry once the
/// table has dropped the lease.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DurableEntry {
    name: String,
    labels: Vec<String>,
    taken_at_ms: u64,
    renew_count: u32,
    /// The fencing token the kept frame retains.
    lease_id: u64,
    /// Released: the identity stands, no holder, no expiry.
    kept: bool,
}

/// The store: one open WAL handle plus the changed set the tick path
/// carries; the single-thread contract is the ABI's (see the SAFETY note
/// on the `Send`/`Sync` impls).
pub struct WalSnapshotStore {
    handle: *mut WalHandleRaw,
    path: PathBuf,
    /// The effective capacity (records per ring) the engine opened with —
    /// the load buffer's size.
    capacity: u32,
    /// Lock ids changed since the last completed submit. Cleared on a
    /// clean submit; a refusal keeps it so the tick retries.
    changed: BTreeSet<u64>,
    /// The durable class's last-known identities, keyed by lock id.
    durable: BTreeMap<u64, DurableEntry>,
    /// A forgotten store whose reopen refused: every write-path call
    /// reports EIO until the store is dropped.
    dead: bool,
}

// SAFETY: the raw handle is only ever driven from the thread that opened
// it — the node's loop thread, per the ABI's own single-thread contract
// and the IO ruling above. The crate never moves the store across threads
// except where the trait demands it (`Send + Sync` for the boxed store),
// and no Rust state here is touched except through `&mut self` on that
// one thread. The mount site owns the contract; the store cannot enforce
// what the C ABI itself does not.
unsafe impl Send for WalSnapshotStore {}
unsafe impl Sync for WalSnapshotStore {}

impl WalSnapshotStore {
    /// Open the WAL at `path` with the default capacity
    /// ([`DEFAULT_CAPACITY`]); a refusal is an `Err`.
    pub fn new(path: &Path) -> io::Result<Self> {
        Self::new_with_capacity(path, DEFAULT_CAPACITY_MARKER)
    }

    /// [`WalSnapshotStore::new`] with an explicit capacity (records per
    /// ring); 0 selects the default.
    pub fn new_with_capacity(path: &Path, capacity: u32) -> io::Result<Self> {
        Ok(Self {
            handle: Self::open_handle(path, capacity)?,
            path: path.to_path_buf(),
            capacity: if capacity == DEFAULT_CAPACITY_MARKER {
                DEFAULT_CAPACITY
            } else {
                capacity
            },
            changed: BTreeSet::new(),
            durable: BTreeMap::new(),
            dead: false,
        })
    }

    /// Open (create or open, never truncate) the pre-laid-out file at
    /// `path`, or the refusal. The one place the handle is ever opened.
    fn open_handle(path: &Path, capacity: u32) -> io::Result<*mut WalHandleRaw> {
        let cpath = std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "wal snapshot path contains a NUL byte",
            )
        })?;
        let handle = unsafe { wal_open(cpath.as_ptr(), capacity) };
        if handle.is_null() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("wal snapshot refused to open at {}", path.display()),
            ));
        }
        Ok(handle)
    }

    /// Record a changed lock; the next [`WalSnapshotStore::submit`]
    /// carries it.
    pub fn note(&mut self, lock_id: u64) {
        crate::invariant!(lock_id != 0, "wal snapshot: lock id 0 is not a lock");
        self.changed.insert(lock_id);
    }

    /// The steady tick's write: every noted lock, serialized as one
    /// generation per stream and submitted forward. A refusal keeps the
    /// changed set so the next tick retries.
    pub fn submit(&mut self, snap: &StateSnapshot) -> io::Result<usize> {
        if self.changed.is_empty() {
            return Ok(0);
        }
        if self.dead {
            return Err(wal_error(
                EIO,
                "the store forgot its artefact and could not reopen",
            ));
        }
        let stamp = unix_ns();
        let mut records = Vec::with_capacity(self.changed.len() * RECORD_SIZE);
        let mut frames = Vec::with_capacity(self.changed.len() * FAT_FRAME_SIZE);
        for &lock_id in &self.changed {
            match snap.locks.get(&lock_id) {
                Some(lease) if lease.name.is_some() => {
                    let kept = lease.expiry == 0;
                    self.durable.insert(
                        lock_id,
                        DurableEntry {
                            name: lease.name.clone().expect("the durable lock's name"),
                            labels: lease.labels.clone().unwrap_or_default(),
                            taken_at_ms: lease.taken_at_ms,
                            renew_count: lease.renew_count,
                            lease_id: lease.lease_id,
                            kept,
                        },
                    );
                    frames.extend_from_slice(&if kept {
                        self.durable_frame_kept_from_lease(stamp, lock_id, lease)?
                    } else {
                        self.durable_frame_live(stamp, lock_id, lease)?
                    });
                }
                Some(lease) => encode_into(
                    &mut records,
                    &Record::live(
                        stamp,
                        expiry_to_ns(lease.expiry),
                        lock_id,
                        lease.lease_id,
                        *lease.holder.as_bytes(),
                        lease.lease_ms,
                    ),
                )?,
                None => match self.durable.get_mut(&lock_id) {
                    Some(entry) => {
                        if entry.kept {
                            continue;
                        }
                        entry.kept = true;
                        frames.extend_from_slice(&self.durable_frame_kept(stamp, lock_id)?);
                    }
                    None => encode_into(&mut records, &Record::tombstone(stamp, lock_id, 0))?,
                },
            }
        }

        if !records.is_empty() {
            let rc = unsafe { wal_submit(self.handle, records.as_ptr(), records.len()) };
            match rc {
                OK => {}
                EAGAIN => return Err(wal_error(rc, "a previous batch is still outstanding")),
                ENOSPC => {
                    return Err(wal_error(
                        rc,
                        "the ephemeral ring cannot take the generation",
                    ));
                }
                EINVAL => Err(wal_error(rc, "the engine refused a record"))?,
                EIO => Err(wal_error(rc, "backend IO failure"))?,
                other => Err(wal_error(other, "unexpected wal_submit result"))?,
            }
        }
        if !frames.is_empty() {
            let rc = unsafe { wal_durable_submit(self.handle, frames.as_ptr(), frames.len()) };
            match rc {
                OK => {}
                EAGAIN => return Err(wal_error(rc, "a previous batch is still outstanding")),
                ENOSPC => return Err(wal_error(rc, "the durable ring cannot take the generation")),
                EINVAL => Err(wal_error(rc, "the engine refused a frame"))?,
                EIO => Err(wal_error(rc, "backend IO failure"))?,
                other => Err(wal_error(other, "unexpected wal_durable_submit result"))?,
            }
        }
        self.changed.clear();
        Ok(records.len() / RECORD_SIZE + frames.len() / FAT_FRAME_SIZE)
    }

    fn durable_frame_live(
        &self,
        stamp: u64,
        lock_id: u64,
        lease: &Lease,
    ) -> io::Result<[u8; FAT_FRAME_SIZE]> {
        let change = DurableChange {
            lock_id,
            lease_id: lease.lease_id,
            holder: *lease.holder.as_bytes(),
            expiry_ns: expiry_to_ns(lease.expiry),
            lease_ms: lease.lease_ms,
            kind: DurableKind::Live,
            name_bytes: lease
                .name
                .as_ref()
                .expect("the durable lock's name")
                .as_bytes()
                .to_vec(),
            taken_at_ms: lease.taken_at_ms,
            renew_count: lease.renew_count,
            tag_bytes: labels_to_tag_bytes(&lease.labels.clone().unwrap_or_default()),
        };
        frame_encode(stamp, &change).ok_or_else(|| {
            wal_error(
                EINVAL,
                "the engine refused a durable lock's fields (a bug named loudly)",
            )
        })
    }

    fn durable_frame_kept(&self, stamp: u64, lock_id: u64) -> io::Result<[u8; FAT_FRAME_SIZE]> {
        let entry = self.durable.get(&lock_id).expect("the durable entry");
        let change = DurableChange {
            lock_id,
            lease_id: entry.lease_id,
            holder: [0; 16],
            expiry_ns: 0,
            lease_ms: 0,
            kind: DurableKind::Kept,
            name_bytes: entry.name.as_bytes().to_vec(),
            taken_at_ms: entry.taken_at_ms,
            renew_count: entry.renew_count,
            tag_bytes: labels_to_tag_bytes(&entry.labels),
        };
        frame_encode(stamp, &change).ok_or_else(|| {
            wal_error(
                EINVAL,
                "the engine refused a kept lock's fields (a bug named loudly)",
            )
        })
    }

    /// Drain completions non-blocking; a no-op success on the
    /// inline-completion platforms (darwin). Call this on the eventfd
    /// wake and before the next submit.
    pub fn pump(&mut self) -> io::Result<()> {
        if self.dead {
            return Err(wal_error(
                EIO,
                "the store forgot its artefact and could not reopen",
            ));
        }
        let rc = unsafe { wal_pump(self.handle) };
        match rc {
            OK => Ok(()),
            EIO => Err(wal_error(rc, "backend IO failure")),
            other => Err(wal_error(other, "unexpected wal_pump result")),
        }
    }

    /// The dirty boot's forget: close the handle, remove the artefact
    /// (a fallback nothing vouches for), and reopen the pre-laid-out
    /// empty file — the engine's mirrors start empty and the tick path
    /// rebuilds them from every lock the replica stream re-commits.
    pub fn forget_artifact(&mut self) {
        if self.dead {
            return;
        }
        unsafe { wal_close(self.handle) };
        self.handle = std::ptr::null_mut();
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                self.dead = true;
                eprintln!(
                    "lunet-advisory-lock: the WAL snapshot store could not \
                     forget its artefact at {} ({error}); the store is dead — \
                     the flush at stop will refuse loudly",
                    self.path.display()
                );
                return;
            }
        }
        // The reopen, with a transient belt: the forget runs at boot,
        // off the serving path, so a refusal under load is transient —
        // three attempts over ~50 ms; a persistent one kills the store
        // loudly below.
        let mut opened = None;
        for attempt in 0..3 {
            match Self::open_handle(&self.path, DEFAULT_CAPACITY_MARKER) {
                Ok(handle) => {
                    opened = Some(handle);
                    break;
                }
                Err(error) => {
                    if attempt == 2 {
                        self.dead = true;
                        eprintln!(
                            "lunet-advisory-lock: the WAL snapshot store \
                             could not reopen after forgetting its artefact \
                             at {} ({error}); the store is dead — the flush \
                             at stop will refuse loudly",
                            self.path.display()
                        );
                    } else {
                        std::thread::sleep(std::time::Duration::from_millis(25));
                    }
                }
            }
        }
        if let Some(handle) = opened {
            self.handle = handle;
            self.changed = BTreeSet::new();
            self.durable = BTreeMap::new();
        }
    }

    /// The ring's eventfd to poll (Linux), or `None` where there is no
    /// ring (darwin completes inline).
    pub fn event_fd(&self) -> Option<i32> {
        let fd = unsafe { wal_event_fd(self.handle) };
        (fd >= 0).then_some(fd)
    }

    /// The counters, the seam's record: one row per stream plus the last
    /// completion's wall timestamp. `Err` only when the store is dead
    /// (see [`WalSnapshotStore::forget_artifact`]).
    pub fn status(&self) -> io::Result<crate::state::StoreStatus> {
        if self.dead {
            return Err(wal_error(
                EIO,
                "the store forgot its artefact and could not reopen",
            ));
        }
        let mut raw = WalStatusRaw {
            ephemeral: WalStreamStatusRaw::default(),
            durable: WalStreamStatusRaw::default(),
            last_completed_unix_ns: 0,
        };
        let rc = unsafe { wal_status(self.handle, &mut raw) };
        match rc {
            OK => Ok(crate::state::StoreStatus::from(&raw)),
            other => Err(wal_error(other, "unexpected wal_status result")),
        }
    }

    /// The ephemeral stream's live set decoded; a tombstone or a refused
    /// record is `None` — the cold-start answer.
    fn decode_records(records: &[u8]) -> Option<StateSnapshot> {
        let mut locks = std::collections::BTreeMap::new();
        for chunk in records.chunks_exact(RECORD_SIZE) {
            let bytes: &[u8; RECORD_SIZE] = chunk.try_into().ok()?;
            let record = record_decode(bytes)?;
            match record.kind {
                RecordKind::Tombstone => return None,
                RecordKind::Live => {}
            }
            locks.insert(
                record.lock_id,
                Lease {
                    lease_id: record.lease_id,
                    holder: Uuid::from_bytes(record.holder),
                    expiry: expiry_to_ms(record.expiry),
                    lease_ms: record.lease_ms,
                    name: None,
                    labels: None,
                    taken_at_ms: 0,
                    renew_count: 0,
                },
            );
        }
        let generations = locks
            .iter()
            .map(|(&lock_id, lease)| (lock_id, lease.lease_id))
            .collect();
        Some(StateSnapshot { locks, generations })
    }

    /// The durable stream's live set decoded; a delete kind or a refused
    /// frame is `None` — the cold-start answer.
    fn decode_frames(frames: &[u8]) -> Option<StateSnapshot> {
        let mut locks = std::collections::BTreeMap::new();
        for chunk in frames.chunks_exact(FAT_FRAME_SIZE) {
            let bytes: &[u8; FAT_FRAME_SIZE] = chunk.try_into().ok()?;
            let frame = frame_decode(bytes)?;
            if frame.kind == DurableKind::Delete {
                return None;
            }
            let name = String::from_utf8(frame.name.clone()).ok()?;
            let labels = if frame.tag_bytes.is_empty() {
                None
            } else {
                Some(frame.labels())
            };
            locks.insert(
                frame.lock_id,
                Lease {
                    lease_id: frame.lease_id,
                    holder: Uuid::from_bytes(frame.holder),
                    expiry: expiry_to_ms(frame.expiry),
                    lease_ms: frame.lease_ms,
                    name: Some(name),
                    labels,
                    taken_at_ms: frame.taken_at_ms,
                    renew_count: frame.renew_count,
                },
            );
        }
        let generations = locks
            .iter()
            .map(|(&lock_id, lease)| (lock_id, lease.lease_id))
            .collect();
        Some(StateSnapshot { locks, generations })
    }

    fn durable_frame_kept_from_lease(
        &self,
        stamp: u64,
        lock_id: u64,
        lease: &Lease,
    ) -> io::Result<[u8; FAT_FRAME_SIZE]> {
        let change = DurableChange {
            lock_id,
            lease_id: lease.lease_id,
            holder: [0; 16],
            expiry_ns: 0,
            lease_ms: 0,
            kind: DurableKind::Kept,
            name_bytes: lease
                .name
                .as_ref()
                .expect("the durable lock's name")
                .as_bytes()
                .to_vec(),
            taken_at_ms: lease.taken_at_ms,
            renew_count: lease.renew_count,
            tag_bytes: labels_to_tag_bytes(&lease.labels.clone().unwrap_or_default()),
        };
        frame_encode(stamp, &change).ok_or_else(|| {
            wal_error(
                EINVAL,
                "the engine refused a kept lock's fields (a bug named loudly)",
            )
        })
    }
}

impl StateStore for WalSnapshotStore {
    fn note(&mut self, lock_id: u64) {
        self.note(lock_id)
    }

    fn tick(&mut self, snap: &StateSnapshot) -> io::Result<usize> {
        self.submit(snap)
    }

    fn pump(&mut self) -> io::Result<()> {
        self.pump()
    }

    fn forget(&mut self) {
        self.forget_artifact()
    }

    fn state_status(&self) -> Option<crate::state::StoreStatus> {
        self.status().ok()
    }

    fn flush(&mut self, snap: &StateSnapshot) -> io::Result<()> {
        if self.dead {
            return Err(wal_error(
                EIO,
                "the store forgot its artefact and could not reopen",
            ));
        }
        let stamp = unix_ns();
        let mut records = Vec::with_capacity(snap.locks.len() * RECORD_SIZE);
        let mut frames = Vec::with_capacity(snap.locks.len() * FAT_FRAME_SIZE);

        for (&lock_id, lease) in &snap.locks {
            crate::invariant!(lock_id != 0, "wal snapshot: lock id 0 is not a lock");
            if lease.name.is_some() {
                let kept = lease.expiry == 0;
                frames.extend_from_slice(&if kept {
                    self.durable_frame_kept_from_lease(stamp, lock_id, lease)?
                } else {
                    self.durable_frame_live(stamp, lock_id, lease)?
                });
                self.durable.insert(
                    lock_id,
                    DurableEntry {
                        name: lease.name.clone().expect("the durable lock's name"),
                        labels: lease.labels.clone().unwrap_or_default(),
                        taken_at_ms: lease.taken_at_ms,
                        renew_count: lease.renew_count,
                        lease_id: lease.lease_id,
                        kept,
                    },
                );
            } else {
                encode_into(
                    &mut records,
                    &Record::live(
                        stamp,
                        expiry_to_ns(lease.expiry),
                        lock_id,
                        lease.lease_id,
                        *lease.holder.as_bytes(),
                        lease.lease_ms,
                    ),
                )?;
            }
        }

        for (&lock_id, entry) in self.durable.iter_mut() {
            if snap
                .locks
                .get(&lock_id)
                .is_some_and(|lease| lease.name.is_some())
            {
                continue;
            }
            entry.kept = true;
        }
        let named_in_snap = |lock_id: &u64| {
            snap.locks
                .get(lock_id)
                .is_some_and(|lease| lease.name.is_some())
        };
        let kept_ids: Vec<u64> = self
            .durable
            .iter()
            .filter(|(lock_id, entry)| entry.kept && !named_in_snap(lock_id))
            .map(|(&lock_id, _)| lock_id)
            .collect();
        for lock_id in kept_ids {
            frames.extend_from_slice(&self.durable_frame_kept(stamp, lock_id)?);
        }

        let rc = unsafe {
            wal_flush_sync(
                self.handle,
                records.as_ptr(),
                records.len(),
                frames.as_ptr(),
                frames.len(),
            )
        };
        match rc {
            OK => Ok(()),
            ENOSPC => Err(wal_error(
                rc,
                "a live set overruns its pair's remaining room",
            )),
            EINVAL => Err(wal_error(
                rc,
                &format!(
                    "a live set diverges from the engine's mirror \
                     (caller: {} ephemeral records, {} durable frames, \
                     {} durable identities tracked) — the stop's tick did \
                     not catch the mirror up, or a content refusal refused \
                     a member",
                    records.len() / RECORD_SIZE,
                    frames.len() / FAT_FRAME_SIZE,
                    self.durable.len(),
                ),
            )),
            EIO => Err(wal_error(rc, "backend IO failure")),
            other => Err(wal_error(other, "unexpected wal_flush_sync result")),
        }
    }

    /// The lazy load: both streams' live sets decoded into one snapshot;
    /// `Ok(None)` is the cold-start answer for "nothing trustworthy
    /// here" — a content refusal never blocks a boot.
    fn load(&self) -> io::Result<Option<StateSnapshot>> {
        if self.dead {
            // A dead store holds no handle and no artefact: the
            // cold-start answer, never a call into a closed handle.
            return Ok(None);
        }
        let mut buf = vec![0u8; self.capacity as usize * RECORD_SIZE];
        let mut out_len: usize = 0;
        let rc = unsafe { wal_load(self.handle, buf.as_mut_ptr(), buf.len(), &mut out_len) };
        let ephemeral_found = rc == OK;
        let ephemeral = match rc {
            OK => {
                if out_len > buf.len() {
                    return Err(wal_error(ENOBUFS, "the engine copied past the load buffer"));
                }
                Self::decode_records(&buf[..out_len])
            }
            1 => Some(StateSnapshot::default()),
            ENOBUFS => {
                return Err(wal_error(
                    rc,
                    "the load buffer is smaller than the live set (a sizing bug)",
                ));
            }
            EIO => return Err(wal_error(rc, "backend IO failure")),
            other => return Err(wal_error(other, "unexpected wal_load result")),
        };

        let mut durable_buf = vec![0u8; self.capacity as usize * FAT_FRAME_SIZE];
        let mut durable_len: usize = 0;
        let rc = unsafe {
            wal_load_durable(
                self.handle,
                durable_buf.as_mut_ptr(),
                durable_buf.len(),
                &mut durable_len,
            )
        };
        let durable_found = rc == OK;
        let durable = match rc {
            OK => {
                if durable_len > durable_buf.len() {
                    return Err(wal_error(ENOBUFS, "the engine copied past the load buffer"));
                }
                Self::decode_frames(&durable_buf[..durable_len])
            }
            1 => Some(StateSnapshot::default()),
            ENOBUFS => {
                return Err(wal_error(
                    rc,
                    "the durable load buffer is smaller than the live set (a sizing bug)",
                ));
            }
            EIO => return Err(wal_error(rc, "backend IO failure")),
            other => return Err(wal_error(other, "unexpected wal_load_durable result")),
        };

        let (Some(ephemeral), Some(durable)) = (ephemeral, durable) else {
            return Ok(None);
        };
        if !ephemeral_found && !durable_found {
            return Ok(None);
        }
        let mut ephemeral = ephemeral;
        let mut durable = durable;
        // The streams' id spaces are separated by design; an id in both
        // is content nothing vouches for.
        for lock_id in ephemeral.locks.keys() {
            if durable.locks.contains_key(lock_id) {
                return Ok(None);
            }
        }
        ephemeral.locks.append(&mut durable.locks);
        ephemeral.generations.append(&mut durable.generations);
        Ok(Some(ephemeral))
    }

    /// The artefact's own last-write time: the `.wal` file's, metadata
    /// and never content — the boot gate's freshness probe reads no
    /// byte of the live sets, and the open itself never writes.
    fn artefact_write_time(&self) -> Option<SystemTime> {
        std::fs::metadata(&self.path).ok()?.modified().ok()
    }
}

impl Drop for WalSnapshotStore {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { wal_close(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

/// The error an ABI result code maps to: the kind carries the discipline
/// (`StorageFull`, `WouldBlock`), the message names the path; `EIO` and
/// any code this build does not know are one class, `Other`.
fn wal_error(code: i32, what: &str) -> io::Error {
    let kind = match code {
        EINVAL => io::ErrorKind::InvalidInput,
        EAGAIN => io::ErrorKind::WouldBlock,
        ENOSPC => io::ErrorKind::StorageFull,
        ENOBUFS => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, format!("wal snapshot: {what} (code {code})"))
}
