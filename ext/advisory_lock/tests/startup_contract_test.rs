//! The public startup contract: a dirty boot writes nothing and names a
//! fresh 128-bit identity, a clean boot reuses the saved identity/era/view,
//! the marker coordinates guard adoption, and only clean stop writes.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lunet_advisory_lock::spi::{
    CommitHook, Disk, FileStateStore, ForwardDisk, LifecycleStore, StateStore, StdDisk,
};
use lunet_advisory_lock::superblock_path;
use lunet_advisory_lock::{CONFIG, Node, OK, PRIMARY_TIMEOUT_MS, census_paths};
use vrr::ids::Slot;
use vrr::lifecycle::{CopyState, Marker, SuperblockCopies};

const CLUSTER: u128 = 0;
/// The full-width host coordinate: the sign-extension pair's high-bit
/// value, so the widened marker seat's every byte is load-bearing
/// through the whole startup contract.
const SYSTEM: u128 = 0x8000_0000_0000_0000_0000_0000_0000_0001;
// The own member's system seat rides at the suite's full-width SYSTEM
// constant (high-bit + 1): every marker the node writes on its own boot
// path carries the widened host coordinate, and the suite's direct marker
// writes against the node's record must name the same value.
const MEMBERS: &str = concat!(
    "1:1:170141183460469231731687303715884105729:a",
    "\0",
    "2:2:2:b",
    "\0",
    "3:3:3:c"
);

/// The suite's staging-write tape: every `create_new_*` call the
/// forwarding disk stages lands here, in arrival order.
type WriteTape = Arc<Mutex<Vec<PathBuf>>>;

/// The suite's observing disk: the forwarding disk over the standard
/// one, recording the three staging creates on the shared tape.
fn counting_disk(tape: &WriteTape) -> ForwardDisk<StdDisk> {
    let sink = Arc::clone(tape);
    ForwardDisk::recording_creates(
        StdDisk,
        Arc::new(move |path| {
            sink.lock().unwrap().push(path.to_path_buf());
        }),
    )
}

/// The tape's own length: the count of staged creates.
fn writes(tape: &WriteTape) -> usize {
    tape.lock().unwrap().len()
}

#[derive(Clone)]
struct CountingFence {
    copies: Arc<Mutex<Option<SuperblockCopies>>>,
    tape: Arc<Mutex<Vec<&'static str>>>,
}

impl CountingFence {
    fn new() -> Self {
        Self {
            copies: Arc::new(Mutex::new(None)),
            tape: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn save(&mut self, identity: u128, marker: Marker) {
        *self.copies.lock().unwrap() = Some(SuperblockCopies {
            copies: [CopyState {
                identity: vrr::ids::NodeId::new(identity),
                marker,
            }; 4],
        });
    }

    fn final_copies(&self) -> SuperblockCopies {
        self.copies
            .lock()
            .unwrap()
            .expect("the fence holds a committed round")
    }

    fn commits(&self) -> usize {
        self.tape
            .lock()
            .unwrap()
            .iter()
            .filter(|line| **line == "commit")
            .count()
    }
}

impl LifecycleStore for CountingFence {
    type Error = io::Error;

    fn read_copies(&mut self) -> io::Result<Option<SuperblockCopies>> {
        self.tape.lock().unwrap().push("read");
        Ok(*self.copies.lock().unwrap())
    }

    fn commit(&mut self, copies: &SuperblockCopies) -> io::Result<()> {
        assert!(
            copies.copies.iter().all(|copy| *copy == copies.copies[0]),
            "the store writes a uniform round"
        );
        *self.copies.lock().unwrap() = Some(*copies);
        self.tape.lock().unwrap().push("commit");
        Ok(())
    }

    fn drain(&mut self) -> io::Result<()> {
        self.tape.lock().unwrap().push("drain");
        Ok(())
    }
}

struct CountingStore {
    inner: FileStateStore,
    flushes: Arc<Mutex<usize>>,
    forgets: Arc<Mutex<usize>>,
    /// The order tape this store's flush lands on, when the test wires
    /// one: the flush's POSITION between the stop's rounds is part of
    /// the contract, so the flush rides the same tape the fence's
    /// rounds do.
    tape: Option<Arc<Mutex<Vec<&'static str>>>>,
}

impl CountingStore {
    fn new(state: &Path) -> Self {
        Self {
            inner: FileStateStore::new(state),
            flushes: Arc::new(Mutex::new(0)),
            forgets: Arc::new(Mutex::new(0)),
            tape: None,
        }
    }

    /// Wire this store's flush onto an order tape.
    fn taped(mut self, tape: Arc<Mutex<Vec<&'static str>>>) -> Self {
        self.tape = Some(tape);
        self
    }

    fn flushes(&self) -> usize {
        *self.flushes.lock().unwrap()
    }

    fn forgets(&self) -> usize {
        *self.forgets.lock().unwrap()
    }
}

impl Clone for CountingStore {
    fn clone(&self) -> Self {
        let path = self.inner.path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a UTF-8 state path");
        let base = name
            .strip_suffix(".state")
            .expect("the state store path has its suffix");
        Self {
            inner: FileStateStore::new(
                &path
                    .parent()
                    .expect("the state path has a parent")
                    .join(base),
            ),
            flushes: Arc::clone(&self.flushes),
            forgets: Arc::clone(&self.forgets),
            tape: self.tape.clone(),
        }
    }
}

impl StateStore for CountingStore {
    fn flush(&mut self, snapshot: &lunet_advisory_lock::locks::StateSnapshot) -> io::Result<()> {
        *self.flushes.lock().unwrap() += 1;
        if let Some(tape) = &self.tape {
            tape.lock().unwrap().push("flush");
        }
        self.inner.flush(snapshot)
    }

    fn load(&self) -> io::Result<Option<lunet_advisory_lock::locks::StateSnapshot>> {
        self.inner.load()
    }

    fn artefact_write_time(&self) -> Option<std::time::SystemTime> {
        self.inner.artefact_write_time()
    }

    fn forget(&mut self) {
        *self.forgets.lock().unwrap() += 1;
    }
}

struct NoOpHook;

impl CommitHook for NoOpHook {
    fn on_commit(&mut self, _slot: Slot) {}
}

fn scratch(name: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/startup-contract");
    fs::create_dir_all(&root).expect("the scratch root creates");
    let dir = root.join(format!(
        "{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).expect("the case directory creates");
    dir
}

/// The seams' open, stated once: this suite's members buffer, own name
/// and cluster are constants, the journal is off, and the no-op commit
/// hook is the suite's own. The fence decides the fenced boot against
/// the boot on the disk's own record.
fn open_node(
    state: &Path,
    disk: Arc<dyn Disk>,
    store: CountingStore,
    fence: Option<CountingFence>,
) -> Result<Node, i32> {
    let fence = fence
        .map(|fence| Box::new(fence) as Box<dyn LifecycleStore<Error = io::Error> + Send + Sync>);
    Node::open_with_seams(
        MEMBERS,
        "a",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        PRIMARY_TIMEOUT_MS,
        disk,
        Box::new(store),
        Arc::new(Mutex::new(NoOpHook)),
        fence,
    )
}

fn view_record(state: &Path) -> (u32, u32) {
    let mut path = state.as_os_str().to_os_string();
    path.push(".view");
    let text = fs::read_to_string(PathBuf::from(path)).expect("the view record reads");
    let mut fields = text.split_whitespace();
    (
        fields.next().expect("era").parse().expect("numeric era"),
        fields.next().expect("view").parse().expect("numeric view"),
    )
}

/// The fenced boot: the mounted fence carries the marker verdicts.
fn boot(
    state: &Path,
    disk: Arc<dyn Disk>,
    fence: CountingFence,
    store: CountingStore,
) -> Result<Node, i32> {
    open_node(state, disk, store, Some(fence))
}

/// The boot over the disk's own marker record (no mounted fence), so
/// the gate's freshness law sees the record file the clean stop wrote.
fn boot_on_disk(state: &Path, disk: Arc<dyn Disk>, store: CountingStore) -> Result<Node, i32> {
    open_node(state, disk, store, None)
}

#[test]
fn two_dirty_boots_mint_distinct_128_bit_identities_without_marker_writes() {
    let dir = scratch("dirty");
    let state = dir.join("state");
    let tape = WriteTape::default();
    let disk = counting_disk(&tape);
    let mut fence = CountingFence::new();
    fence.save(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff, Marker::Joining);
    let mut first = boot(
        &state,
        Arc::new(disk.clone()),
        fence.clone(),
        CountingStore::new(&state),
    )
    .expect("the first dirty boot succeeds");
    let mut second = boot(
        &state,
        Arc::new(disk.clone()),
        fence.clone(),
        CountingStore::new(&state),
    )
    .expect("the second dirty boot succeeds");
    let first_identity = u128::from_be_bytes(first.own_id_bytes());
    let second_identity = u128::from_be_bytes(second.own_id_bytes());
    assert!(first_identity != 0 && second_identity != 0);
    assert_ne!(first_identity, second_identity, "each dirty life is fresh");
    assert_eq!(writes(&tape), 0, "dirty boots perform no marker writes");
    assert_eq!(fence.commits(), 0, "dirty boots perform no marker commits");
    assert!(
        first.next_output().is_none(),
        "the first boot emits nothing"
    );
    assert!(
        second.next_output().is_none(),
        "the second boot emits nothing"
    );
}

#[test]
fn clean_boot_reuses_identity_era_and_view_without_startup_writes() {
    let dir = scratch("clean");
    let state = dir.join("state");
    let tape = WriteTape::default();
    let disk = counting_disk(&tape);
    let mut fence = CountingFence::new();
    fence.save(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff, Marker::Stopped);
    let identity = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128;
    let mut node = boot(
        &state,
        Arc::new(disk.clone()),
        fence.clone(),
        CountingStore::new(&state),
    )
    .expect("the clean boot succeeds");
    assert_eq!(node.own_id_bytes(), identity.to_be_bytes());
    assert_eq!(writes(&tape), 0, "clean boot performs no disk writes");
    assert_eq!(fence.commits(), 0, "clean boot performs no marker commits");
    assert_eq!(
        node.force_view(node.status().era, 7),
        OK,
        "the view advances"
    );
    assert_eq!(node.status().view, 7);
}

#[test]
fn wrong_cluster_and_wrong_system_refuse_before_any_protocol_output() {
    let dir = scratch("guards");
    let identity = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128;
    for (name, cluster, system) in [
        ("cluster", CLUSTER + 1, SYSTEM),
        ("system", CLUSTER, SYSTEM + 1),
    ] {
        let state = dir.join(name);
        let tape = WriteTape::default();
        let disk = counting_disk(&tape);
        let record = tbio::marker::NodeIdentity::new(identity.to_be_bytes());
        tbio::marker::write(
            &superblock_path(&state),
            tbio::marker::MarkerConfig::new(cluster, system),
            record,
            tbio::marker::MarkerState::Flushed,
        )
        .expect("the seed record writes");
        let writes_before = writes(&tape);
        let error = match open_node(
            &state,
            Arc::new(disk.clone()),
            CountingStore::new(&state),
            None,
        ) {
            Ok(_) => panic!("a foreign record refuses boot"),
            Err(error) => error,
        };
        assert_eq!(
            error, CONFIG,
            "the {name} mismatch is a configuration refusal"
        );
        assert_eq!(
            writes(&tape),
            writes_before,
            "the refused boot writes nothing"
        );
        let foreign_members = format!("{MEMBERS}\01:d");
        assert!(
            Node::open(
                &foreign_members,
                "d",
                CLUSTER,
                state.to_str().expect("the state path is UTF-8"),
                None,
                0,
                PRIMARY_TIMEOUT_MS,
            )
            .is_err(),
            "the wrong system descriptor also refuses"
        );
    }
}

#[test]
fn clean_stop_writes_the_record_and_flushes_the_lock_table() {
    let dir = scratch("stop");
    let state = dir.join("state");
    let tape = WriteTape::default();
    let disk = counting_disk(&tape);
    let fence = CountingFence::new();
    let store = CountingStore::new(&state).taped(Arc::clone(&fence.tape));
    let mut node =
        boot(&state, Arc::new(disk.clone()), fence.clone(), store.clone()).expect("the node boots");
    let identity = node.own_id_bytes();
    let ballot = node.status();
    assert_eq!(writes(&tape), 0, "startup writes nothing");
    tape.lock().unwrap().clear();
    fence.tape.lock().unwrap().clear();
    assert_eq!(node.stop(), OK);
    assert_eq!(store.flushes(), 1, "clean stop flushes the lock table once");
    assert_eq!(fence.commits(), 2, "clean stop writes both marker rounds");
    assert_eq!(
        &*fence.tape.lock().unwrap(),
        &vec!["commit", "drain", "flush", "commit"],
        "the stop's writes land in order: the Stopping round, the sink \
         drain, the state flush, the Stopped round — a flush moved \
         before the first round fails here"
    );
    let copies = fence.final_copies();
    assert!(
        copies
            .copies
            .iter()
            .all(|copy| copy.marker == Marker::Stopped)
    );
    assert!(
        copies
            .copies
            .iter()
            .all(|copy| copy.identity.0 == u128::from_be_bytes(identity))
    );
    assert_eq!(view_record(&state), (ballot.era, ballot.view));
    let loaded = store
        .inner
        .load()
        .expect("the lock table reads")
        .expect("the lock table was flushed");
    assert!(loaded.locks.is_empty());
}

#[test]
fn a_stopped_life_reopens_clean_and_a_crashed_life_mints_again() {
    let dir = scratch("roundtrip");
    let state = dir.join("state");
    let mut first = Node::open(
        MEMBERS,
        "a",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        PRIMARY_TIMEOUT_MS,
    )
    .expect("the first life boots");
    let first_identity = first.own_id_bytes();
    let first_ballot = first.status();
    assert_eq!(first.stop(), OK);
    drop(first);

    let _ = census_paths();
    let clean = Node::open(
        MEMBERS,
        "a",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        PRIMARY_TIMEOUT_MS,
    )
    .expect("the clean life boots");
    assert_eq!(clean.own_id_bytes(), first_identity);
    assert_eq!(
        (clean.status().era, clean.status().view),
        (first_ballot.era, first_ballot.view)
    );
    assert!(census_paths().contains(&"boot.clean"));
    drop(clean);
    tbio::marker::write(
        &superblock_path(&state),
        tbio::marker::MarkerConfig::new(CLUSTER, SYSTEM),
        tbio::marker::NodeIdentity::new(first_identity),
        tbio::marker::MarkerState::Unflushed,
    )
    .expect("the crashed marker is written");

    let crashed = Node::open(
        MEMBERS,
        "a",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        PRIMARY_TIMEOUT_MS,
    )
    .expect("the crashed life boots");
    assert_ne!(crashed.own_id_bytes(), first_identity);
    let _ = census_paths();
}

#[test]
fn the_next_boot_treats_a_state_artefact_newer_than_the_record_as_a_crash() {
    let dir = scratch("artefact-freshness");
    let state = dir.join("state");
    let tape = WriteTape::default();
    let disk = counting_disk(&tape);
    let store = CountingStore::new(&state);
    // Life one: the first life stops cleanly, so the marker record and
    // the state artefact it vouches for land beside each other — the
    // artefact's flush strictly before the record's flushed round.
    let mut first =
        boot_on_disk(&state, Arc::new(disk.clone()), store.clone()).expect("the first life boots");
    let identity = first.own_id_bytes();
    let ballot = first.status();
    assert_eq!(first.stop(), OK);
    drop(first);
    // The first life's own boot was not a clean one (no marker existed
    // yet), so it forgot the artefact once; every later count is
    // against that baseline.
    let forgets_after_first = store.forgets();
    tape.lock().unwrap().clear();

    // The clean restart: the record vouches for the artefact beneath
    // it, so the boot resumes the recorded identity and era/view and
    // trusts the artefact.
    let _ = census_paths();
    let second =
        boot_on_disk(&state, Arc::new(disk.clone()), store.clone()).expect("the clean life boots");
    assert_eq!(second.own_id_bytes(), identity);
    assert_eq!(
        (second.status().era, second.status().view),
        (ballot.era, ballot.view),
        "the clean-stop resume is untouched"
    );
    let clean_census = census_paths();
    assert!(clean_census.contains(&"boot.clean"));
    assert!(
        !clean_census.contains(&"marker.read.recency-crash"),
        "the vouched artefact is trusted"
    );
    assert!(
        !clean_census.contains(&"boot.crashed"),
        "the record's own clean verdict classifies the resume"
    );
    assert_eq!(
        store.forgets(),
        forgets_after_first,
        "the clean boot forgets nothing"
    );
    assert_eq!(writes(&tape), 0, "the clean boot writes nothing");
    // The kill: the life ends mid-flight — no stop, no marker round —
    // so the marker still carries the clean stop's flushed verdict.
    drop(second);

    // The killed life's state ticks flushed a newer artefact over the
    // clean-stop one: the same seam write the steady tick performs,
    // landed strictly after the record was written.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let mut killed_ticks = store.clone();
    killed_ticks
        .flush(&lunet_advisory_lock::locks::StateSnapshot::default())
        .expect("the killed life's tick writes the artefact");

    // The next boot: the marker alone still says clean, but the record
    // vouches only for the state beneath it. The newer artefact names a
    // later life under the recorded identity — a life that never reached
    // its stop path, since the record was never rewritten — so the
    // recorded identity is dead with it: the boot classifies crashed,
    // mints the fresh identity, and announces the reincarnation with the
    // old identity. The artefact is forgotten, never read, and the table
    // rebuilds from the replica stream.
    let _ = census_paths();
    let third =
        boot_on_disk(&state, Arc::new(disk.clone()), store.clone()).expect("the next boot starts");
    assert_ne!(
        third.own_id_bytes(),
        identity,
        "the recorded identity died with the later life: the boot mints fresh"
    );
    let crashed_census = census_paths();
    assert!(
        crashed_census.contains(&"marker.read.recency-crash"),
        "the recency law demotes the record's flushed verdict"
    );
    assert!(
        crashed_census.contains(&"boot.crashed"),
        "the boot classifies crashed"
    );
    assert!(
        crashed_census.contains(&"boot.reincarnate"),
        "the reincarnation is announced with the old identity"
    );
    assert!(
        !crashed_census.contains(&"boot.clean"),
        "no clean verdict survives an artefact newer than the record"
    );
    assert_eq!(
        store.forgets(),
        forgets_after_first + 1,
        "the unvouched artefact is forgotten"
    );
    assert_eq!(writes(&tape), 0, "the refusal adds no startup write");
}

// The counting disk is the suite's observing seam: every method must
// forward to the standard disk unchanged, and only the three create_new_*
// calls record a write. A fold of the hand-forwarded impls into one
// forwarding shape must keep both facts.
#[test]
fn the_counting_disk_forwards_faithfully_and_counts_only_creates() {
    let dir = scratch("counting-disk-faithful");
    let tape = WriteTape::default();
    let counting = counting_disk(&tape);
    let file = dir.join("payload.txt");

    // The recording: only the create_new_* family lands on the tape.
    assert_eq!(writes(&tape), 0, "a fresh counting disk is empty");
    let mut handle = counting
        .create_new_write(&file)
        .expect("the counting disk creates");
    handle.write_all(b"payload").expect("the write lands");
    handle.flush().expect("the flush lands");
    handle.sync_all().expect("the sync lands");
    drop(handle);
    assert_eq!(writes(&tape), 1, "exactly one create is recorded");
    counting
        .open_or_create_write(&file)
        .expect("the open-or-create path forwards")
        .write_all(b"!")
        .expect("the append lands");
    assert_eq!(
        writes(&tape),
        1,
        "an open-or-create is not a create: the tape records creates only"
    );

    // The faithfulness: every forwarded method answers as the standard
    // disk does, on the same tree.
    let plain = StdDisk;
    assert_eq!(counting.exists(&file), plain.exists(&file));
    assert_eq!(
        counting.read(&file).expect("the counting disk reads"),
        plain.read(&file).expect("the standard disk reads"),
        "the forwarded read returns the standard disk's bytes"
    );
    assert_eq!(
        counting.read_to_string(&file).unwrap(),
        plain.read_to_string(&file).unwrap(),
        "the forwarded read_to_string agrees"
    );
    assert_eq!(
        counting.file_len(&file).expect("the length forwards"),
        plain.file_len(&file).expect("the standard length"),
    );
    counting
        .create_dir_all(&dir.join("nested/inner"))
        .expect("the mkdir forwards");
    assert!(plain.exists(&dir.join("nested/inner")));
    let entries = counting.read_dir(&dir).expect("the read_dir forwards");
    assert!(
        entries
            .iter()
            .any(|entry| entry.path().file_name().map(|name| name == "payload.txt") == Some(true)),
        "the forwarded read_dir sees the file"
    );
    counting
        .rename(&file, &dir.join("renamed.txt"))
        .expect("the rename forwards");
    assert!(!plain.exists(&file), "the rename moved the file");
    assert!(plain.exists(&dir.join("renamed.txt")));
    counting
        .remove_file(&dir.join("renamed.txt"))
        .expect("the remove forwards");
    assert!(!plain.exists(&dir.join("renamed.txt")));
    counting
        .remove_dir_all(&dir.join("nested"))
        .expect("the rmdir forwards");
    assert!(!plain.exists(&dir.join("nested")));
    counting.sync_path(&dir).expect("the path sync forwards");
    // The open_* family must hand back the standard disk's refusals too:
    // an absent file's open is an error, exactly as the plain disk answers.
    assert!(counting.open_read(&dir.join("absent.txt")).is_err());
}

// The seams' own-name grammar: the own member is matched BY NAME across
// the membership buffer, and the short grammar's identity mint supplies
// the node's opaque id. A seam-carrier fold that transposes the
// members/own arguments breaks this pin.
#[test]
fn the_seams_bind_the_own_member_by_name() {
    let dir = scratch("own-name-bind");
    let state = dir.join("b.marker");
    let node = Node::open_with_seams(
        MEMBERS,
        "b",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        PRIMARY_TIMEOUT_MS,
        Arc::new(ForwardDisk::new(StdDisk)),
        Box::new(FileStateStore::new(&state)),
        Arc::new(Mutex::new(NoOpHook)),
        None,
    )
    .expect("the node boots on its own name");
    assert_eq!(
        node.own_id().0,
        2,
        "the short grammar mints the own member's identity from its transport row"
    );
}
