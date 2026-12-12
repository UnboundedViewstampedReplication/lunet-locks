//! The public startup contract: a dirty boot writes nothing and names a
//! fresh 128-bit identity, a clean boot reuses the saved identity/era/view,
//! the marker coordinates guard adoption, and only clean stop writes.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lunet_advisory_lock::spi::{
    CommitHook, Disk, DiskDirEntry, DiskFile, FileStateStore, LifecycleStore, StateStore, StdDisk,
};
use lunet_advisory_lock::{CONFIG, Node, OK, PRIMARY_TIMEOUT_MS, census_paths};
use vrr::ids::Slot;
use vrr::lifecycle::{CopyState, Marker, SuperblockCopies};

const CLUSTER: u128 = 0;
const SYSTEM: u16 = 1;
const MEMBERS: &str = concat!("1:1:a", "\0", "2:2:b", "\0", "3:3:c");

#[derive(Clone)]
struct CountingDisk {
    inner: StdDisk,
    writes: Arc<Mutex<Vec<PathBuf>>>,
}

impl CountingDisk {
    fn new() -> Self {
        Self {
            inner: StdDisk,
            writes: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn writes(&self) -> usize {
        self.writes.lock().unwrap().len()
    }
}

impl Disk for CountingDisk {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read(path)
    }

    fn read_to_string(&self, path: &Path) -> io::Result<String> {
        self.inner.read_to_string(path)
    }

    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }

    fn file_len(&self, path: &Path) -> io::Result<u64> {
        self.inner.file_len(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskDirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_path(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_path(path)
    }

    fn open_read(&self, path: &Path) -> io::Result<DiskFile> {
        self.inner.open_read(path)
    }

    fn open_read_write(&self, path: &Path) -> io::Result<DiskFile> {
        self.inner.open_read_write(path)
    }

    fn open_read_append(&self, path: &Path) -> io::Result<DiskFile> {
        self.inner.open_read_append(path)
    }

    fn open_or_create_write(&self, path: &Path) -> io::Result<DiskFile> {
        self.inner.open_or_create_write(path)
    }

    fn open_or_create_append(&self, path: &Path) -> io::Result<DiskFile> {
        self.inner.open_or_create_append(path)
    }

    fn create_new_write(&self, path: &Path) -> io::Result<DiskFile> {
        self.writes.lock().unwrap().push(path.to_path_buf());
        self.inner.create_new_write(path)
    }

    fn create_new_append(&self, path: &Path) -> io::Result<DiskFile> {
        self.writes.lock().unwrap().push(path.to_path_buf());
        self.inner.create_new_append(path)
    }

    fn create_new_read_write(&self, path: &Path) -> io::Result<DiskFile> {
        self.writes.lock().unwrap().push(path.to_path_buf());
        self.inner.create_new_read_write(path)
    }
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
}

impl CountingStore {
    fn new(state: &Path) -> Self {
        Self {
            inner: FileStateStore::new(state),
            flushes: Arc::new(Mutex::new(0)),
            forgets: Arc::new(Mutex::new(0)),
        }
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
        }
    }
}

impl StateStore for CountingStore {
    fn flush(&mut self, snapshot: &lunet_advisory_lock::locks::StateSnapshot) -> io::Result<()> {
        *self.flushes.lock().unwrap() += 1;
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

fn boot(
    state: &Path,
    disk: Arc<dyn Disk>,
    fence: CountingFence,
    store: CountingStore,
) -> Result<Node, i32> {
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
        Some(Box::new(fence)),
    )
}

fn superblock_path(state: &Path) -> PathBuf {
    let mut path = state.as_os_str().to_os_string();
    path.push(".superblock");
    PathBuf::from(path)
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

/// The boot over the disk's own marker record (no mounted fence), so
/// the gate's freshness law sees the record file the clean stop wrote.
fn boot_on_disk(state: &Path, disk: Arc<dyn Disk>, store: CountingStore) -> Result<Node, i32> {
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
        None,
    )
}

#[test]
fn two_dirty_boots_mint_distinct_128_bit_identities_without_marker_writes() {
    let dir = scratch("dirty");
    let state = dir.join("state");
    let disk = CountingDisk::new();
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
    assert_eq!(disk.writes(), 0, "dirty boots perform no marker writes");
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
    let disk = CountingDisk::new();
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
    assert_eq!(disk.writes(), 0, "clean boot performs no disk writes");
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
        let disk = CountingDisk::new();
        let record = tbio::marker::NodeIdentity::new(identity.to_be_bytes());
        tbio::marker::write(
            &superblock_path(&state),
            tbio::marker::MarkerConfig::new(cluster, system),
            record,
            tbio::marker::MarkerState::Flushed,
        )
        .expect("the seed record writes");
        let writes_before = disk.writes();
        let error = match Node::open_with_seams(
            MEMBERS,
            "a",
            CLUSTER,
            state.to_str().expect("the state path is UTF-8"),
            None,
            0,
            PRIMARY_TIMEOUT_MS,
            Arc::new(disk.clone()),
            Box::new(CountingStore::new(&state)),
            Arc::new(Mutex::new(NoOpHook)),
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
            disk.writes(),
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
    let disk = CountingDisk::new();
    let fence = CountingFence::new();
    let store = CountingStore::new(&state);
    let mut node =
        boot(&state, Arc::new(disk.clone()), fence.clone(), store.clone()).expect("the node boots");
    let identity = node.own_id_bytes();
    let ballot = node.status();
    assert_eq!(disk.writes(), 0, "startup writes nothing");
    disk.writes.lock().unwrap().clear();
    fence.tape.lock().unwrap().clear();
    assert_eq!(node.stop(), OK);
    assert_eq!(store.flushes(), 1, "clean stop flushes the lock table once");
    assert_eq!(fence.commits(), 2, "clean stop writes both marker rounds");
    assert_eq!(
        &*fence.tape.lock().unwrap(),
        &vec!["commit", "drain", "commit"]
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
fn the_next_boot_refuses_a_state_artefact_newer_than_the_record() {
    let dir = scratch("artefact-freshness");
    let state = dir.join("state");
    let disk = CountingDisk::new();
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
    disk.writes.lock().unwrap().clear();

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
        !clean_census.contains(&"boot.state-unvouched"),
        "the vouched artefact is trusted"
    );
    assert_eq!(
        store.forgets(),
        forgets_after_first,
        "the clean boot forgets nothing"
    );
    assert_eq!(disk.writes(), 0, "the clean boot writes nothing");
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
    // vouches only for the state beneath it. The newer artefact is
    // unvouched — refused exactly as a crashed boot refuses it: the
    // artefact is forgotten, never read, and the table rebuilds from
    // the replica stream.
    let _ = census_paths();
    let third =
        boot_on_disk(&state, Arc::new(disk.clone()), store.clone()).expect("the next boot starts");
    assert_eq!(
        third.own_id_bytes(),
        identity,
        "the record's identity resume stands"
    );
    let dirty_census = census_paths();
    assert!(
        dirty_census.contains(&"boot.clean"),
        "the marker's own verdict is still clean"
    );
    assert!(
        dirty_census.contains(&"boot.state-unvouched"),
        "the artefact newer than the record is refused"
    );
    assert_eq!(
        store.forgets(),
        forgets_after_first + 1,
        "the unvouched artefact is forgotten"
    );
    assert_eq!(disk.writes(), 0, "the refusal adds no startup write");
}
