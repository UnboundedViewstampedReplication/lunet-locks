//! The lifecycle store over the marker record: four tear-proof copies
//! carrying the host's cluster number, host identifier and opaque
//! 128-bit identity. Boot only reads. The clean-stop path alone commits
//! the stopping and flushed rounds, with the sink drain between them.
//!
//! THE BOOT-READ SAFETY LAW: a checksum failure on any readable copy is a
//! loud refusal, never cleared, repaired or fallen back. The operator's
//! reset tool is the recovery path.

use std::io;
#[cfg(unix)]
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use vrr::ids::NodeId;
use vrr::lifecycle::{CopyState, LifecycleStore, Marker, SuperblockCopies};

use crate::ffi::{JournalSink, ViewRecord, read_view_record};

#[cfg(not(target_os = "windows"))]
use tbio::marker;

/// The durable marker coordinates, independent of the platform backend.
/// Both seats at full identity width: the cluster names the cluster and
/// the host identifier names the host, matching the wire (`HostId` is
/// `NonZeroU128`-backed) and the marker record's `u128` seats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MarkerConfig {
    cluster: u128,
    host_identifier: u128,
}

impl MarkerConfig {
    pub(crate) const fn new(cluster: u128, host_identifier: u128) -> Self {
        Self {
            cluster,
            host_identifier,
        }
    }

    pub(crate) const fn cluster_number(self) -> u128 {
        self.cluster
    }

    pub(crate) const fn host_identifier(self) -> u128 {
        self.host_identifier
    }
}

/// The shared door to the committed-transition sink.
pub(crate) type SinkDoor = Arc<Mutex<Option<JournalSink>>>;

/// Locks the sink door. A poisoned lock is unlocked: the sink's state is
/// a queue plus flags, not an invariant.
pub(crate) fn sink_guard(door: &SinkDoor) -> MutexGuard<'_, Option<JournalSink>> {
    door.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Drains the committed-transition sink to quiescence. A disabled sink
/// (`None`) has nothing to drain.
pub(crate) fn drain_sink(sink: &mut Option<JournalSink>) -> io::Result<()> {
    match sink {
        Some(JournalSink::Aof(writer)) => writer.drain(),
        Some(JournalSink::Blocking(journal)) => journal.flush(),
        None => Ok(()),
    }
}

/// THE BOOT-READ SAFETY LAW's refusal: a readable marker copy failed its
/// checksum. The store is never cleared, repaired or fallen back.
#[cfg(not(target_os = "windows"))]
fn boot_read_checksum_refusal(superblock: &Path, what: &str) -> io::Error {
    io::Error::other(format!(
        "BOOT-READ SAFETY LAW: {what} of {} found a bad marker checksum; \
         the marker store is never cleared, never repaired, never fallen back — \
         use the operator's reset tool to seed a fresh record",
        superblock.display(),
    ))
}

/// The lifecycle state codes shared by the Windows single-file record and
/// the Zig marker: `0` is unflushed, `1` stopped, `2` flushed. One
/// bidirectional table: every marker-to-code-to-state conversion in this
/// module derives from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum WindowsMarkerState {
    Unflushed = 0,
    Stopped = 1,
    Flushed = 2,
}

impl WindowsMarkerState {
    /// The table's own code — the discriminant cast. The single-record
    /// codec's surface (Windows record and host tests); the unix write
    /// path hands tbio its own state codes.
    #[cfg(any(target_os = "windows", test))]
    const fn code(self) -> u8 {
        self as u8
    }
}

/// The single-record code an engine marker writes: Restarting and Joining
/// both write unflushed, Stopping writes stopped, Stopped writes flushed.
impl From<Marker> for WindowsMarkerState {
    fn from(marker: Marker) -> Self {
        match marker {
            Marker::Stopping => Self::Stopped,
            Marker::Stopped => Self::Flushed,
            Marker::Restarting | Marker::Joining => Self::Unflushed,
        }
    }
}

/// The resolved engine state a single-record code reads as: unflushed
/// reads as Joining, stopped as Stopping, flushed as Stopped.
impl From<WindowsMarkerState> for Marker {
    fn from(state: WindowsMarkerState) -> Self {
        match state {
            WindowsMarkerState::Unflushed => Marker::Joining,
            WindowsMarkerState::Stopped => Marker::Stopping,
            WindowsMarkerState::Flushed => Marker::Stopped,
        }
    }
}

/// The only codes the single record accepts; every other byte refuses.
impl TryFrom<u8> for WindowsMarkerState {
    type Error = u8;

    fn try_from(code: u8) -> Result<Self, u8> {
        match code {
            0 => Ok(Self::Unflushed),
            1 => Ok(Self::Stopped),
            2 => Ok(Self::Flushed),
            unknown => Err(unknown),
        }
    }
}

/// The Zig marker's on-disk state for the same lifecycle state — the two
/// tables share their codes by construction.
#[cfg(not(target_os = "windows"))]
impl From<WindowsMarkerState> for marker::MarkerState {
    fn from(state: WindowsMarkerState) -> Self {
        match state {
            WindowsMarkerState::Unflushed => Self::Unflushed,
            WindowsMarkerState::Stopped => Self::Stopped,
            WindowsMarkerState::Flushed => Self::Flushed,
        }
    }
}

/// The lifecycle state a resolved Zig state names.
#[cfg(not(target_os = "windows"))]
impl From<marker::MarkerState> for WindowsMarkerState {
    fn from(state: marker::MarkerState) -> Self {
        match state {
            marker::MarkerState::Unflushed => Self::Unflushed,
            marker::MarkerState::Stopped => Self::Stopped,
            marker::MarkerState::Flushed => Self::Flushed,
        }
    }
}

/// The engine marker's on-disk Zig state, through the shared table.
#[cfg(not(target_os = "windows"))]
fn zig_state(marker: Marker) -> marker::MarkerState {
    WindowsMarkerState::from(marker).into()
}

/// The engine marker a resolved Zig state reads as, through the shared
/// table.
#[cfg(not(target_os = "windows"))]
fn engine_marker(state: marker::MarkerState) -> Marker {
    WindowsMarkerState::from(state).into()
}

/// Four uniform copies: the store's read resolved one verdict.
fn uniform(identity: NodeId, marker: Marker) -> SuperblockCopies {
    SuperblockCopies {
        copies: [CopyState { identity, marker }; 4],
    }
}

/// The superblock-copies file for a state path — the reset tool's dump
/// target and every boot's read, shared through the crate front door.
#[cfg(not(target_os = "windows"))]
pub fn superblock_path(state: &Path) -> PathBuf {
    let mut os = state.as_os_str().to_os_string();
    os.push(".superblock");
    PathBuf::from(os)
}

/// The marker record's own write time, when it can be named: the
/// voucher's freshness. The clean stop's flushed round is the newest
/// write the record ever takes, and it lands strictly after the state
/// flush it vouches for, so a state artefact written strictly after
/// the record is a later life's — unvouched. `None` when there is no
/// record file to name (the boot's marker came from another backend);
/// the marker's verdict then stands on its own.
pub(crate) fn record_write_time(state: &Path) -> Option<SystemTime> {
    #[cfg(not(target_os = "windows"))]
    let record = superblock_path(state);
    #[cfg(target_os = "windows")]
    let record = state.to_path_buf();
    std::fs::metadata(record).ok()?.modified().ok()
}

/// The engine marker's name on the bench store RPC.
#[cfg(unix)]
fn marker_word(marker: Marker) -> &'static str {
    match marker {
        Marker::Stopping => "stopping",
        Marker::Stopped => "stopped",
        Marker::Restarting => "restarting",
        Marker::Joining => "joining",
    }
}

/// The engine marker a bench read reply names.
#[cfg(unix)]
fn word_marker(word: &str) -> Option<Marker> {
    match word {
        "joining" | "restarting" => Some(Marker::Joining),
        "stopping" => Some(Marker::Stopping),
        "stopped" => Some(Marker::Stopped),
        _ => None,
    }
}

/// The bench backend's end of the store RPC: synchronous NDJSON over the
/// harness driver's unix socket, one request one reply.
#[cfg(unix)]
struct MemBackend {
    socket: std::sync::Mutex<(UnixStream, BufReader<UnixStream>)>,
}

#[cfg(unix)]
impl MemBackend {
    fn connect(path: &Path) -> io::Result<MemBackend> {
        let writer = UnixStream::connect(path)?;
        let reader = BufReader::new(writer.try_clone()?);
        Ok(MemBackend {
            socket: std::sync::Mutex::new((writer, reader)),
        })
    }

    fn rpc(&self, request: &serde_json::Value) -> io::Result<serde_json::Value> {
        let mut line = request.to_string();
        line.push('\n');
        let mut socket = self.socket.lock().unwrap_or_else(PoisonError::into_inner);
        socket.0.write_all(line.as_bytes())?;
        socket.0.flush()?;
        let mut reply = String::new();
        let read = socket.1.read_line(&mut reply)?;
        if read == 0 {
            return Err(io::Error::other(
                "the bench store driver closed the control socket",
            ));
        }
        serde_json::from_str(reply.trim_end()).map_err(|error| {
            io::Error::other(format!("the bench store reply did not parse: {error}"))
        })
    }

    fn ack(reply: &serde_json::Value) -> io::Result<()> {
        if reply.get("ok").and_then(|ok| ok.as_bool()) == Some(true) {
            return Ok(());
        }
        let reason = reply
            .get("error")
            .and_then(|error| error.as_str())
            .unwrap_or("no reason given");
        Err(io::Error::other(format!(
            "the bench store driver refused: {reason}"
        )))
    }
}

/// The store backend: the application's durable record, the bench
/// harness's force-feed, or the embedder's mounted fence.
#[cfg(unix)]
enum Backend {
    Disk {
        state: PathBuf,
        config: MarkerConfig,
        artefact: Option<SystemTime>,
    },
    Mem(MemBackend),
    Mounted(MountedFence),
}

/// The durable-only backend: non-unix builds carry no bench.
#[cfg(not(unix))]
enum Backend {
    Disk {
        state: PathBuf,
        config: MarkerConfig,
        artefact: Option<SystemTime>,
    },
    Mounted(MountedFence),
}

/// The mounted fence, in both builds.
type MountedFence = Mutex<Box<dyn LifecycleStore<Error = io::Error> + Send + Sync>>;

/// Locks the mounted fence. A poisoned lock is unlocked.
fn fence_guard(
    fence: &MountedFence,
) -> MutexGuard<'_, Box<dyn LifecycleStore<Error = io::Error> + Send + Sync>> {
    fence.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The host's durable mechanics for the boot gate. `ops` records every
/// stop round and drain in write order; boot performs no commit.
pub(crate) struct GateStore {
    backend: Backend,
    sink: SinkDoor,
    ops: Arc<Mutex<Vec<String>>>,
}

impl GateStore {
    /// The `artefact` parameter is the state store's artefact write time,
    /// probed by the caller at boot: the recency law's freshness input
    /// (see [`crashed_by_recency`]). `None` names no artefact — the
    /// record's verdict stands on its own.
    pub(crate) fn new(
        state: &Path,
        sink: SinkDoor,
        cluster: u128,
        system: u128,
        ops: Arc<Mutex<Vec<String>>>,
        artefact: Option<SystemTime>,
    ) -> GateStore {
        GateStore {
            backend: Backend::Disk {
                state: state.to_path_buf(),
                config: MarkerConfig::new(cluster, system),
                artefact,
            },
            sink,
            ops,
        }
    }

    /// The mounted fence: the embedder's own lifecycle store.
    pub(crate) fn over(
        fence: Box<dyn LifecycleStore<Error = io::Error> + Send + Sync>,
        sink: SinkDoor,
        ops: Arc<Mutex<Vec<String>>>,
    ) -> GateStore {
        GateStore {
            backend: Backend::Mounted(Mutex::new(fence)),
            sink,
            ops,
        }
    }

    /// The bench-harness store: every engine call is an RPC to the
    /// harness driver.
    #[cfg(unix)]
    pub(crate) fn mem(
        ctl: &Path,
        sink: SinkDoor,
        ops: Arc<Mutex<Vec<String>>>,
    ) -> io::Result<GateStore> {
        Ok(GateStore {
            backend: Backend::Mem(MemBackend::connect(ctl)?),
            sink,
            ops,
        })
    }

    /// The clean classification's view record.
    #[cfg(unix)]
    pub(crate) fn view_record(&self) -> io::Result<Option<ViewRecord>> {
        match &self.backend {
            Backend::Disk { state, .. } => read_view_record(state),
            Backend::Mem(_) | Backend::Mounted(_) => Ok(None),
        }
    }

    #[cfg(not(unix))]
    pub(crate) fn view_record(&self) -> io::Result<Option<ViewRecord>> {
        match &self.backend {
            Backend::Disk { state, .. } => read_view_record(state),
            Backend::Mounted(_) => Ok(None),
        }
    }
}

/// The durable read: absent is the first life; otherwise the record's
/// working quorum decides clean against dirty and supplies the identity.
/// The recency law rides the read — a flushed verdict whose state
/// artefact post-dates the record is demoted to the crashed verdict —
/// so the boot's classification never vouches for a life the record
/// never did.
fn read_copies_disk(
    state: &Path,
    config: MarkerConfig,
    artefact: Option<SystemTime>,
) -> io::Result<Option<SuperblockCopies>> {
    #[cfg(not(target_os = "windows"))]
    let copies = read_copies_disk_zig(
        &superblock_path(state),
        marker::MarkerConfig::new(config.cluster_number(), config.host_identifier()),
    );
    #[cfg(target_os = "windows")]
    let copies = read_copies_disk_windows(state, config);
    Ok(copies?.map(|copies| crashed_by_recency(state, copies, artefact)))
}

/// THE RECENCY LAW'S IDENTITY HALF: the marker record's clean-stop
/// verdict vouches only for the state beneath it — the clean stop
/// flushes the lock table strictly before it writes the record, so the
/// record's write time is the upper bound of the state it vouches for.
/// A state artefact written strictly after the record belongs to a
/// later life under the recorded identity, a life that never reached
/// its stop path (the record was never rewritten), so the recorded
/// identity is dead with it: the read demotes the flushed verdict to
/// the crashed verdict and the boot mints the fresh identity,
/// announcing the reincarnation with the old. The demoted artefact is
/// refused exactly as every crashed boot refuses it — forgotten, never
/// read, the table rebuilt from the replica stream. A store that cannot
/// name its artefact's write time, or a record that cannot be named, is
/// never newer: the record's verdict stands alone. Boot only reads —
/// the demotion writes nothing.
fn crashed_by_recency(
    state: &Path,
    copies: SuperblockCopies,
    artefact: Option<SystemTime>,
) -> SuperblockCopies {
    let copy = copies.copies[0];
    if copy.marker == Marker::Stopped
        && crate::state::artefact_newer_than(artefact, record_write_time(state))
    {
        crate::trace_line!("marker.read.recency-crash");
        return uniform(copy.identity, Marker::Joining);
    }
    copies
}

/// The Zig quorum read behind the platform-independent disk dispatch.
#[cfg(not(target_os = "windows"))]
fn read_copies_disk_zig(
    superblock: &Path,
    config: marker::MarkerConfig,
) -> io::Result<Option<SuperblockCopies>> {
    if !superblock.exists() {
        crate::trace_line!("marker.read.absent");
        return Ok(None);
    }
    let classified = marker::classify(superblock, config).map_err(|code| {
        if code == marker::CORRUPT {
            crate::trace_line!("marker.read.refused");
            return boot_read_checksum_refusal(superblock, "the quorum read");
        }
        // The record carries no format version and no read refuses on one
        // (the versionless law): the guard is the host coordinate pair,
        // refused as CORRUPT above.
        crate::trace_line!("marker.read.failed");
        io::Error::other(format!("the marker quorum read failed (FFI code {code})"))
    })?;
    crate::trace_line!("marker.read.quorum");
    Ok(Some(uniform(
        NodeId::new(u128::from_le_bytes(classified.identity.to_bytes())),
        engine_marker(classified.state),
    )))
}

/// One durable stop round: the platform's forced-I/O write.
fn commit_disk(state: &Path, config: MarkerConfig, copy: CopyState) -> io::Result<()> {
    #[cfg(not(target_os = "windows"))]
    {
        let config = marker::MarkerConfig::new(config.cluster_number(), config.host_identifier());
        commit_disk_zig(state, config, copy)
    }
    #[cfg(target_os = "windows")]
    {
        commit_disk_windows(state, config, copy)
    }
}

/// One durable stop round: the four-copy write with forced I/O.
#[cfg(not(target_os = "windows"))]
fn commit_disk_zig(state: &Path, config: marker::MarkerConfig, copy: CopyState) -> io::Result<()> {
    let superblock = superblock_path(state);
    marker::write(
        &superblock,
        config,
        marker::NodeIdentity::new(copy.identity.0.to_le_bytes()),
        zig_state(copy.marker),
    )
    .map_err(|code| {
        if code == marker::CORRUPT {
            crate::trace_line!("marker.write.refused");
            return boot_read_checksum_refusal(&superblock, "the stop write");
        }
        io::Error::other(format!("the marker quorum write failed (FFI code {code})"))
    })
}

/// The durable read: the Windows single-file record. The repo's
/// documented Windows exception uses this one durable file instead of
/// the Zig four-copy store; it is never a projection or a fallback.
#[cfg(target_os = "windows")]
fn read_copies_disk_windows(
    state: &Path,
    config: MarkerConfig,
) -> io::Result<Option<SuperblockCopies>> {
    use crate::disk::Disk;

    if !crate::disk::std_disk().exists(state) {
        crate::trace_line!("marker.read.absent");
        return Ok(None);
    }
    let bytes = crate::disk::std_disk().read(state)?;
    let (identity, state) = decode_windows_marker(&bytes, config)?;
    crate::trace_line!("marker.read.windows-single-file");
    Ok(Some(uniform(identity, state)))
}

/// One durable Windows stop round. The previous record, when present,
/// must be valid before it is replaced; a corrupt record is never
/// repaired and a different cluster/system is never overwritten.
#[cfg(target_os = "windows")]
fn commit_disk_windows(state: &Path, config: MarkerConfig, copy: CopyState) -> io::Result<()> {
    if crate::disk::std_disk().exists(state) {
        let before = crate::disk::std_disk().read(state)?;
        decode_windows_marker(&before, config)?;
    }
    let bytes = encode_windows_marker(config, copy.identity.0.to_le_bytes(), copy.marker);
    write_windows_marker_atomic(state, &bytes)
}

/// Windows' durable-file write: temp file in the same directory,
/// `write_all`, `sync_all`, replace-existing/write-through rename, then
/// the parent-sync call. Windows treats directory fsync as unsupported;
/// `MoveFileExW` supplies the write-through replacement barrier.
#[cfg(target_os = "windows")]
fn write_windows_marker_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::ffi::OsString;
    use std::io::Write;

    use crate::disk::{Disk, DiskFile, std_disk};

    let disk = std_disk();
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let base = path.file_name().unwrap_or_default();
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let mut temporary = OsString::from(".");
    temporary.push(base);
    temporary.push(format!(".marker-tmp-{}-{unique}", std::process::id()));
    let temporary = parent.join(temporary);
    let result = (|| {
        let mut file: DiskFile = disk.create_new_write(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        disk.rename(&temporary, path)?;
        crate::ffi::sync_parent(&*disk, path)
    })();
    if result.is_err() {
        let _ = disk.remove_file(&temporary);
    }
    result
}

/// The Windows single-file record layout (57 bytes, big-endian):
/// magic `"LWM3"` (0..4), cluster u128 (4..20), system u128
/// (20..36), opaque identity [u8; 16] (36..52), state u8 (52), CRC-32
/// IEEE u32 (53..57) over bytes 0..53. The identity is copied verbatim;
/// no system/crash interpretation or format conversion is involved. The
/// system seat rides at the same full identity width as the cluster and
/// the widened wire's `HostId`; the version-three magic names this
/// layout, and a version-two file (the u16 system seat) refuses at the
/// magic — loudly, never converted, the operator's reset tool the only
/// recovery.
///
/// This codec is cfg-independent so its state-table discipline can be
/// tested on the host; only the Windows disk backend calls it.
#[cfg(any(target_os = "windows", test))]
fn encode_windows_marker(config: MarkerConfig, identity: [u8; 16], marker: Marker) -> [u8; 57] {
    use crate::journal::crc32_ieee;

    let mut bytes = [0u8; 57];
    bytes[0..4].copy_from_slice(b"LWM3");
    bytes[4..20].copy_from_slice(&config.cluster_number().to_be_bytes());
    bytes[20..36].copy_from_slice(&config.host_identifier().to_be_bytes());
    bytes[36..52].copy_from_slice(&identity);
    bytes[52] = WindowsMarkerState::from(marker).code();
    let checksum = crc32_ieee(&bytes[..53]);
    bytes[53..57].copy_from_slice(&checksum.to_be_bytes());
    bytes
}

/// Decode the one Windows record, refusing every content mismatch.
/// Only an absent file is `None`; every readable malformed record is an
/// error, and no caller repairs it or selects another store. Kept
/// cfg-independent with the encoder for host codec tests.
#[cfg(any(target_os = "windows", test))]
fn decode_windows_marker(bytes: &[u8], config: MarkerConfig) -> io::Result<(NodeId, Marker)> {
    use crate::journal::crc32_ieee;

    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Windows marker: checksum, layout, state, cluster or system mismatch; \
             the marker is never repaired or converted",
        )
    };
    if bytes.len() != 57 || &bytes[0..4] != b"LWM3" {
        return Err(invalid());
    }
    let stored = u32::from_be_bytes(bytes[53..57].try_into().map_err(|_| invalid())?);
    if stored != crc32_ieee(&bytes[..53]) {
        return Err(invalid());
    }
    let cluster = u128::from_be_bytes(bytes[4..20].try_into().map_err(|_| invalid())?);
    let system = u128::from_be_bytes(bytes[20..36].try_into().map_err(|_| invalid())?);
    if cluster != config.cluster_number() || system != config.host_identifier() {
        return Err(invalid());
    }
    let mut identity = [0u8; 16];
    identity.copy_from_slice(&bytes[36..52]);
    let state = WindowsMarkerState::try_from(bytes[52]).map_err(|_| invalid())?;
    Ok((
        NodeId::new(u128::from_le_bytes(identity)),
        Marker::from(state),
    ))
}

impl LifecycleStore for GateStore {
    type Error = io::Error;

    #[cfg(unix)]
    fn read_copies(&mut self) -> Result<Option<SuperblockCopies>, Self::Error> {
        match &mut self.backend {
            Backend::Disk {
                state,
                config,
                artefact,
            } => read_copies_disk(state, *config, *artefact),
            Backend::Mounted(fence) => fence_guard(fence).read_copies(),
            Backend::Mem(mem) => {
                let reply = mem.rpc(&serde_json::json!({"op": "read"}))?;
                match reply.get("verdict").and_then(|v| v.as_str()) {
                    Some("none") => Ok(None),
                    Some(word) => {
                        let marker = word_marker(word).ok_or_else(|| {
                            io::Error::other(format!(
                                "the bench store read named an unknown verdict '{word}'"
                            ))
                        })?;
                        let identity = reply
                            .get("identity")
                            .and_then(|identity| identity.as_str())
                            .and_then(|identity| u128::from_str_radix(identity, 16).ok())
                            .ok_or_else(|| {
                                io::Error::other(
                                    "the bench store read reply carried no 128-bit identity",
                                )
                            })?;
                        Ok(Some(uniform(NodeId::new(identity), marker)))
                    }
                    None => Err(io::Error::other(
                        "the bench store read reply carried no verdict",
                    )),
                }
            }
        }
    }

    #[cfg(not(unix))]
    fn read_copies(&mut self) -> Result<Option<SuperblockCopies>, Self::Error> {
        match &mut self.backend {
            Backend::Disk {
                state,
                config,
                artefact,
            } => read_copies_disk(state, *config, *artefact),
            Backend::Mounted(fence) => fence_guard(fence).read_copies(),
        }
    }

    fn commit(&mut self, copies: &SuperblockCopies) -> Result<(), Self::Error> {
        let copy = copies.copies[0];
        assert!(
            copies.copies.iter().all(|one| *one == copy),
            "the stop rounds are uniform 4x"
        );
        let result = match &mut self.backend {
            Backend::Disk { state, config, .. } => commit_disk(state, *config, copy),
            #[cfg(unix)]
            Backend::Mem(mem) => {
                let reply = mem.rpc(&serde_json::json!({
                    "op": "commit",
                    "identity": format!("{:032x}", copy.identity.0),
                    "marker": marker_word(copy.marker),
                }))?;
                MemBackend::ack(&reply)
            }
            Backend::Mounted(fence) => fence_guard(fence).commit(copies),
        };
        if result.is_ok() {
            self.ops
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!(
                    "commit:{}@{}",
                    marker_word_for_log(copy.marker),
                    copy.identity.0
                ));
        }
        result
    }

    fn drain(&mut self) -> Result<(), Self::Error> {
        let result =
            drain_sink(&mut sink_guard(&self.sink)).and_then(|()| match &mut self.backend {
                Backend::Disk { .. } => Ok(()),
                Backend::Mounted(fence) => fence_guard(fence).drain(),
                #[cfg(unix)]
                Backend::Mem(mem) => {
                    let reply = mem.rpc(&serde_json::json!({"op": "drain"}))?;
                    MemBackend::ack(&reply)
                }
            });
        if result.is_ok() {
            self.ops
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push("drain".to_string());
        }
        result
    }
}

/// The stop log's marker vocabulary, shared by every backend.
fn marker_word_for_log(marker: Marker) -> &'static str {
    match marker {
        Marker::Stopping => "Stopping",
        Marker::Stopped => "Stopped",
        Marker::Restarting => "Restarting",
        Marker::Joining => "Joining",
    }
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    #[cfg(all(test, not(target_os = "windows")))]
    #[test]
    fn the_codec_matches_the_zig_state_table() {
        for (marker, zig) in [
            (Marker::Stopping, tbio::marker::MarkerState::Stopped),
            (Marker::Stopped, tbio::marker::MarkerState::Flushed),
            (Marker::Restarting, tbio::marker::MarkerState::Unflushed),
            (Marker::Joining, tbio::marker::MarkerState::Unflushed),
        ] {
            assert_eq!(
                marker::MarkerState::from(WindowsMarkerState::from(marker)),
                zig
            );
            assert_eq!(
                engine_marker(zig),
                Marker::from(WindowsMarkerState::from(marker))
            );
        }
    }

    #[test]
    fn the_single_record_roundtrips_every_marker_state() {
        // Both coordinate seats at full identity width — the sign-extension
        // pair the estate's flip detector rides on: a codec that narrows
        // or swaps either seat fails here.
        let config = MarkerConfig::new(
            0xfedc_ba98_7654_3210_0123_4567_89ab_cdef,
            0x8000_0000_0000_0000_0000_0000_0000_0001,
        );
        let identity = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        for (marker, state) in [
            (Marker::Stopping, WindowsMarkerState::Stopped),
            (Marker::Stopped, WindowsMarkerState::Flushed),
            (Marker::Restarting, WindowsMarkerState::Unflushed),
            (Marker::Joining, WindowsMarkerState::Unflushed),
        ] {
            let encoded = encode_windows_marker(config, identity, marker);
            assert_eq!(encoded.len(), 57);
            assert_eq!(encoded[52], state.code());
            assert_eq!(&encoded[36..52], &identity);
            let decoded = decode_windows_marker(&encoded, config).unwrap();
            assert_eq!(decoded.0.0.to_le_bytes(), identity);
            assert_eq!(decoded.1, Marker::from(state));
        }
    }

    #[test]
    fn every_layout_state_and_checksum_mismatch_refuses() {
        let config = MarkerConfig::new(7, 42);
        let valid = encode_windows_marker(config, [0x5a; 16], Marker::Stopped);
        let mut bad_state = valid;
        bad_state[52] = 0xff;
        let mut bad_checksum = valid;
        bad_checksum[36] ^= 1;
        let mut bad_magic = valid;
        bad_magic[3] = b'1';
        for bytes in [
            b"garbage".to_vec(),
            valid[..52].to_vec(),
            bad_state.to_vec(),
            bad_checksum.to_vec(),
            bad_magic.to_vec(),
        ] {
            assert!(decode_windows_marker(&bytes, config).is_err());
        }
    }

    // The store's own superblock path derivation, pinned to the suffix
    // append every boot read and every clean-stop write depends on. The
    // reset tool's copy is pinned on its own side; the two must agree.
    #[cfg(not(target_os = "windows"))]
    #[test]
    fn the_store_superblock_path_appends_the_suffix_verbatim() {
        assert_eq!(
            superblock_path(Path::new("node.nonce")),
            PathBuf::from("node.nonce.superblock")
        );
    }

    // The state table's own refusal arm: an unknown state byte is refused
    // even when the checksum is recomputed to vouch for it. (The checksum
    // gate alone never reaches this arm — only a checksum-consistent
    // mangled state does.)
    #[test]
    fn an_unknown_state_byte_refuses_even_behind_a_valid_checksum() {
        let config = MarkerConfig::new(7, 42);
        let mut bytes = encode_windows_marker(config, [0x5a; 16], Marker::Stopped);
        bytes[52] = 0xff;
        let checksum = crate::journal::crc32_ieee(&bytes[..53]);
        bytes[53..57].copy_from_slice(&checksum.to_be_bytes());
        assert_eq!(
            WindowsMarkerState::try_from(0),
            Ok(WindowsMarkerState::Unflushed)
        );
        assert_eq!(
            WindowsMarkerState::try_from(1),
            Ok(WindowsMarkerState::Stopped)
        );
        assert_eq!(
            WindowsMarkerState::try_from(2),
            Ok(WindowsMarkerState::Flushed)
        );
        assert_eq!(
            WindowsMarkerState::try_from(255),
            Err(255),
            "the unknown state byte refuses the table"
        );
        assert!(
            decode_windows_marker(&bytes, config).is_err(),
            "the unknown state byte refuses the whole record"
        );
    }

    #[test]
    fn wrong_cluster_or_system_refuses() {
        let bytes = encode_windows_marker(MarkerConfig::new(7, 42), [0x5a; 16], Marker::Stopped);
        assert!(decode_windows_marker(&bytes, MarkerConfig::new(8, 42)).is_err());
        assert!(decode_windows_marker(&bytes, MarkerConfig::new(7, 43)).is_err());
    }
}

#[cfg(target_os = "windows")]
mod windows_tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn scratch(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/marker-store-windows-test");
        let dir = root.join(format!(
            "{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(&dir).expect("the scratch dir creates");
        dir
    }

    fn store(state: &Path, cluster: u128, system: u128) -> GateStore {
        GateStore::new(
            state,
            Arc::new(Mutex::new(None)),
            cluster,
            system,
            Arc::new(Mutex::new(Vec::new())),
            None,
        )
    }

    #[test]
    fn every_valid_state_roundtrips_through_the_store() {
        let state = scratch("roundtrip").join("state");
        let identity = NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        let mut store = store(&state, 7, 42);
        assert_eq!(LifecycleStore::read_copies(&mut store).unwrap(), None);
        for marker in [
            Marker::Stopping,
            Marker::Stopped,
            Marker::Restarting,
            Marker::Joining,
        ] {
            LifecycleStore::commit(&mut store, &uniform(identity, marker)).unwrap();
            let copies = LifecycleStore::read_copies(&mut store).unwrap().unwrap();
            assert!(copies.copies.iter().all(|copy| copy.identity == identity
                && copy.marker == Marker::from(WindowsMarkerState::from(marker))));
        }
    }

    #[test]
    fn corrupt_or_mismatched_records_are_refused_without_rewrite() {
        let valid = encode_windows_marker(MarkerConfig::new(7, 42), [0x5a; 16], Marker::Stopped);
        let mut bad_state = valid;
        bad_state[38] = 0xff;
        let mut bad_checksum = valid;
        bad_checksum[22] ^= 1;
        for bytes in [
            b"garbage".to_vec(),
            valid[..38].to_vec(),
            bad_state.to_vec(),
            bad_checksum.to_vec(),
        ] {
            let state = scratch("corrupt").join("state");
            fs::write(&state, &bytes).unwrap();
            let mut store = store(&state, 7, 42);
            assert!(LifecycleStore::read_copies(&mut store).is_err());
            assert!(
                LifecycleStore::commit(&mut store, &uniform(NodeId::new(1), Marker::Stopped),)
                    .is_err()
            );
            assert_eq!(
                fs::read(&state).unwrap(),
                bytes,
                "the refusal never repairs"
            );
        }
    }

    #[test]
    fn wrong_cluster_or_system_never_rewrites() {
        for (cluster, system) in [(8, 42), (7, 43)] {
            let state = scratch("coordinates").join("state");
            let bytes =
                encode_windows_marker(MarkerConfig::new(7, 42), [0x5a; 16], Marker::Stopped);
            fs::write(&state, &bytes).unwrap();
            let mut store = store(&state, cluster, system);
            assert!(LifecycleStore::read_copies(&mut store).is_err());
            assert!(
                LifecycleStore::commit(&mut store, &uniform(NodeId::new(1), Marker::Stopped),)
                    .is_err()
            );
            assert_eq!(fs::read(&state).unwrap(), bytes);
        }
    }
}

#[cfg(all(test, not(target_os = "windows")))]
mod unix_tests {
    use super::*;
    use std::fs;

    fn scratch(name: &str) -> PathBuf {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/marker-store-test");
        let dir = root.join(format!(
            "{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        fs::create_dir_all(&dir).expect("the scratch dir creates");
        dir
    }

    fn door() -> SinkDoor {
        Arc::new(Mutex::new(None))
    }

    fn store(state: &Path, cluster: u128, system: u128) -> GateStore {
        GateStore::new(
            state,
            door(),
            cluster,
            system,
            Arc::new(Mutex::new(Vec::new())),
            None,
        )
    }

    #[test]
    fn a_flushed_record_with_a_newer_artefact_reads_dead() {
        let state = scratch("recency").join("state");
        let identity = NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        marker::write(
            &superblock_path(&state),
            marker::MarkerConfig::new(0, 42),
            marker::NodeIdentity::new(identity.0.to_le_bytes()),
            marker::MarkerState::Flushed,
        )
        .unwrap();
        let record = record_write_time(&state).expect("the written record names its write time");

        // The killed life's ticks wrote a newer artefact over the
        // clean-stop one: the flushed verdict demotes to the crashed
        // one, the recorded identity carried with it.
        let mut killed = GateStore::new(
            &state,
            door(),
            0,
            42,
            Arc::new(Mutex::new(Vec::new())),
            Some(record + std::time::Duration::from_secs(1)),
        );
        let copies = LifecycleStore::read_copies(&mut killed).unwrap().unwrap();
        assert!(
            copies
                .copies
                .iter()
                .all(|copy| copy.identity == identity && copy.marker == Marker::Joining),
            "the recency law demotes the flushed verdict to the crashed one"
        );

        // The control: an artefact the record vouches for (written at
        // or before the record) leaves the flushed verdict standing.
        for artefact in [
            None,
            Some(record),
            Some(record - std::time::Duration::from_secs(1)),
        ] {
            let mut clean = GateStore::new(
                &state,
                door(),
                0,
                42,
                Arc::new(Mutex::new(Vec::new())),
                artefact,
            );
            let copies = LifecycleStore::read_copies(&mut clean).unwrap().unwrap();
            assert!(
                copies
                    .copies
                    .iter()
                    .all(|copy| copy.identity == identity && copy.marker == Marker::Stopped),
                "the vouched flushed verdict stands"
            );
        }
    }

    #[test]
    fn the_first_life_has_no_copies() {
        let state = scratch("first-life").join("state");
        let mut store = store(&state, 0, 42);
        assert_eq!(LifecycleStore::read_copies(&mut store).unwrap(), None);
    }

    #[test]
    fn a_stop_round_preserves_the_128_bit_identity() {
        let state = scratch("stop-round").join("state");
        let identity = NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff);
        let mut store = store(&state, 0, 42);
        LifecycleStore::commit(
            &mut store,
            &SuperblockCopies {
                copies: [CopyState {
                    identity,
                    marker: Marker::Stopped,
                }; 4],
            },
        )
        .unwrap();
        let copies = LifecycleStore::read_copies(&mut store).unwrap().unwrap();
        assert!(
            copies
                .copies
                .iter()
                .all(|copy| copy.identity == identity && copy.marker == Marker::Stopped)
        );
    }

    #[test]
    fn wrong_cluster_and_wrong_system_refuse_the_read() {
        for (cluster, system) in [(1, 42), (0, 9)] {
            let state = scratch("wrong-coordinates").join("state");
            marker::write(
                &superblock_path(&state),
                marker::MarkerConfig::new(cluster, system),
                marker::NodeIdentity::new(
                    (0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128).to_le_bytes(),
                ),
                marker::MarkerState::Flushed,
            )
            .unwrap();
            let mut store = store(&state, 0, 42);
            assert!(LifecycleStore::read_copies(&mut store).is_err());
        }
    }

    #[test]
    fn a_corrupt_superblock_refuses_the_boot_without_repair() {
        let state = scratch("corrupt").join("state");
        let superblock = superblock_path(&state);
        fs::write(&superblock, b"garbage that no quorum copy survives\n").unwrap();
        let before = fs::read(&superblock).unwrap();
        let mut store = store(&state, 0, 42);
        assert!(LifecycleStore::read_copies(&mut store).is_err());
        assert_eq!(
            fs::read(&superblock).unwrap(),
            before,
            "the read never repairs"
        );
    }
}
