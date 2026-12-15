#![cfg(not(target_os = "windows"))]

use std::ffi::c_void;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use lunet_advisory_lock::spi::StateStore;
use lunet_advisory_lock::wal_snapshot::WalSnapshotStore;
use lunet_advisory_lock::{
    OUTPUT_REPLY, OUTPUT_SEND, StateStatusRaw, census_paths, superblock_path,
};

unsafe extern "C" {
    fn lunet_lock_node_new(
        members_len: usize,
        members_data: *const u8,
        own_len: usize,
        own_data: *const u8,
        cluster_w0: u32,
        cluster_w1: u32,
        cluster_w2: u32,
        cluster_w3: u32,
        state_len: usize,
        state_data: *const u8,
        journal_dir_len: usize,
        journal_dir_data: *const u8,
        roll_bytes: u32,
        out: *mut *mut c_void,
    ) -> i32;
    fn lunet_lock_node_new_aof(
        members_len: usize,
        members_data: *const u8,
        own_len: usize,
        own_data: *const u8,
        cluster_w0: u32,
        cluster_w1: u32,
        cluster_w2: u32,
        cluster_w3: u32,
        state_len: usize,
        state_data: *const u8,
        aof_dir_len: usize,
        aof_dir_data: *const u8,
        flush_ms: u64,
        out: *mut *mut c_void,
    ) -> i32;
    fn lunet_lock_node_free(node: *mut c_void);
    fn lunet_lock_node_own_id(node: *mut c_void, out_id: *mut u32) -> i32;
    fn lunet_lock_node_request(node: *mut c_void, json_len: usize, json: *const u8) -> i32;
    fn lunet_lock_node_receive(node: *mut c_void, from: u32, len: usize, data: *const u8) -> i32;
    fn lunet_lock_node_idle(node: *mut c_void) -> i32;
    fn lunet_lock_node_status(
        node: *mut c_void,
        out_status: *mut u32,
        out_leader: *mut u32,
        out_leader_known: *mut u32,
        out_era: *mut u32,
        out_view: *mut u32,
    ) -> i32;
    fn lunet_lock_node_state_tick(node: *mut c_void) -> i32;
    fn lunet_lock_node_state_status(node: *mut c_void, out_status: *mut StateStatusRaw) -> i32;
    fn lunet_lock_node_stop(node: *mut c_void) -> i32;
    fn lunet_lock_node_next(
        node: *mut c_void,
        out_kind: *mut u32,
        out_to: *mut u32,
        out_era: *mut u32,
        out_view: *mut u32,
        out_slot_hi: *mut u32,
        out_slot_lo: *mut u32,
        out_message_id: *mut u8,
        capacity: usize,
        out_len: *mut usize,
        out_data: *mut u8,
    ) -> i32;
}

const DATAGRAM: usize = 65507;

fn scratch(name: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/wal-node");
    fs::create_dir_all(&root).expect("the scratch root creates");
    let dir = root.join(format!(
        "{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).expect("the case directory creates");
    dir
}

fn members() -> String {
    [1u32, 2, 3]
        .iter()
        .map(|system| {
            format!(
                "{}:{}:{}:{}\0",
                *system,
                0x0011_2233_4455_6677_8899_aabb_ccdd_ee00u128 + u128::from(*system),
                system,
                (b'a' + (*system - 1) as u8) as char
            )
        })
        .collect::<String>()
        .trim_end_matches('\0')
        .to_string()
}

struct AbiNode {
    handle: *mut c_void,
    id: u32,
}

impl AbiNode {
    fn new(root: &Path, name: &str) -> AbiNode {
        unsafe {
            let state = root.join(format!("{name}.nonce"));
            let state_text = state.to_str().expect("the scratch path is UTF-8");
            let members = members();
            let mut out: *mut c_void = std::ptr::null_mut();
            let rc = lunet_lock_node_new(
                members.len(),
                members.as_ptr(),
                name.len(),
                name.as_ptr(),
                0,
                0,
                0,
                0,
                state_text.len(),
                state_text.as_ptr(),
                0,
                b"".as_ptr(),
                0,
                &mut out,
            );
            assert_eq!(rc, 0, "the node constructs ({rc})");
            let mut id = 0u32;
            assert_eq!(lunet_lock_node_own_id(out, &mut id), 0);
            AbiNode { handle: out, id }
        }
    }

    fn new_aof(root: &Path, name: &str, aof_dir: &Path) -> AbiNode {
        unsafe {
            let state = root.join(format!("{name}.nonce"));
            let state_text = state.to_str().expect("the scratch path is UTF-8");
            let members = members();
            let dir_text = aof_dir.to_str().expect("the scratch path is UTF-8");
            let mut out: *mut c_void = std::ptr::null_mut();
            let rc = lunet_lock_node_new_aof(
                members.len(),
                members.as_ptr(),
                name.len(),
                name.as_ptr(),
                0,
                0,
                0,
                0,
                state_text.len(),
                state_text.as_ptr(),
                dir_text.len(),
                dir_text.as_ptr(),
                0,
                &mut out,
            );
            assert_eq!(rc, 0, "the AOF node constructs ({rc})");
            let mut id = 0u32;
            assert_eq!(lunet_lock_node_own_id(out, &mut id), 0);
            AbiNode { handle: out, id }
        }
    }

    fn idle(&self) -> i32 {
        unsafe { lunet_lock_node_idle(self.handle) }
    }

    fn receive(&self, from: u32, bytes: &[u8]) -> i32 {
        unsafe { lunet_lock_node_receive(self.handle, from, bytes.len(), bytes.as_ptr()) }
    }

    fn request(&self, json: &str) -> i32 {
        unsafe { lunet_lock_node_request(self.handle, json.len(), json.as_ptr()) }
    }

    fn state_tick(&self) -> i32 {
        unsafe { lunet_lock_node_state_tick(self.handle) }
    }

    fn state_status(&self) -> StateStatusRaw {
        unsafe {
            let mut status = StateStatusRaw::default();
            assert_eq!(lunet_lock_node_state_status(self.handle, &mut status), 0);
            status
        }
    }

    fn stop(&self) -> i32 {
        unsafe { lunet_lock_node_stop(self.handle) }
    }

    fn leader(&self) -> u32 {
        unsafe {
            let mut status = 0u32;
            let mut leader = 0u32;
            let mut leader_known = 0u32;
            let mut era = 0u32;
            let mut view = 0u32;
            assert_eq!(
                lunet_lock_node_status(
                    self.handle,
                    &mut status,
                    &mut leader,
                    &mut leader_known,
                    &mut era,
                    &mut view,
                ),
                0
            );
            leader
        }
    }

    fn outputs(&self, buf: &mut [u8]) -> Vec<(u32, u32, Vec<u8>)> {
        unsafe {
            let mut outputs = Vec::new();
            loop {
                let mut kind = 0u32;
                let mut to = 0u32;
                let mut era = 0u32;
                let mut view = 0u32;
                let mut slot_hi = 0u32;
                let mut slot_lo = 0u32;
                let mut message_id = [0u8; 16];
                let mut len = 0usize;
                let rc = lunet_lock_node_next(
                    self.handle,
                    &mut kind,
                    &mut to,
                    &mut era,
                    &mut view,
                    &mut slot_hi,
                    &mut slot_lo,
                    message_id.as_mut_ptr(),
                    buf.len(),
                    &mut len,
                    buf.as_mut_ptr(),
                );
                assert!(rc >= 0, "the output queue drives clean here ({rc})");
                if rc == 0 {
                    return outputs;
                }
                outputs.push((kind, to, buf[..len].to_vec()));
            }
        }
    }
}

impl Drop for AbiNode {
    fn drop(&mut self) {
        unsafe { lunet_lock_node_free(self.handle) };
    }
}

fn round(rig: &mut [AbiNode], buf: &mut [u8]) -> Vec<Vec<u8>> {
    let mut replies = Vec::new();
    let mut deliveries: Vec<(u32, u32, Vec<u8>)> = Vec::new();
    for node in rig.iter_mut() {
        node.idle();
    }
    for node in rig.iter() {
        let outputs = node.outputs(buf);
        for (kind, to, bytes) in outputs {
            if kind == OUTPUT_REPLY {
                replies.push(bytes);
                continue;
            }
            assert_eq!(kind, OUTPUT_SEND, "the queue carries send and reply only");
            deliveries.push((node.id, to, bytes));
        }
    }
    for (from, to, bytes) in deliveries {
        let target = rig
            .iter_mut()
            .find(|node| node.id == to)
            .expect("every send names a known peer id");
        target.receive(from, &bytes);
    }
    replies
}

fn elect(rig: &mut [AbiNode], buf: &mut [u8]) -> usize {
    for _ in 0..64 {
        round(rig, buf);
        for (index, node) in rig.iter().enumerate() {
            if node.leader() == node.id {
                return index;
            }
        }
    }
    panic!("no leader emerged in 64 rounds");
}

fn take_lock(rig: &mut [AbiNode], leader: usize, json: &str, buf: &mut [u8]) -> Vec<u8> {
    assert_eq!(rig[leader].request(json), 0, "the leader proposes the lock");
    for _ in 0..64 {
        let replies = round(rig, buf);
        if let Some(reply) = replies.into_iter().find(|bytes| contains(bytes, GRANTED)) {
            return reply;
        }
    }
    panic!("the lock never committed in 64 rounds");
}

/// A proposal over a RESUMED cluster: the restored view's primary must
/// re-establish before it can propose, so the request rides round by
/// round until the node that claims leadership accepts it (a refused
/// proposal executes nothing; the exactly-once seat is never taken).
fn propose_lock(rig: &mut [AbiNode], json: &str, buf: &mut [u8]) -> Vec<u8> {
    for _ in 0..64 {
        let leader = rig.iter().position(|node| node.leader() == node.id);
        if let Some(leader) = leader
            && rig[leader].request(json) == 0
        {
            for _ in 0..64 {
                let replies = round(rig, buf);
                if let Some(reply) = replies.into_iter().find(|bytes| contains(bytes, GRANTED)) {
                    return reply;
                }
            }
            panic!("the lock never committed in 64 rounds");
        }
        round(rig, buf);
    }
    panic!("no leader accepted the proposal in 64 rounds");
}

const GRANTED: &[u8] = b"\"granted\":true";

fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|window| window == needle)
}

fn set_json(message_id: &str, lock_id: u64, lease_id: u64, holder: &str) -> String {
    format!(
        "{{\"op\":\"set\",\"message_id\":\"{message_id}\",\"client_id\":1,\"request_num\":1,\
\"lock_id\":{lock_id},\"lease\":{{\"lease_id\":{lease_id},\"holder\":\"{holder}\",\
\"lease_ms\":30000}}}}"
    )
}

#[test]
fn the_wal_store_mounts_ticks_and_stops_through_the_ffi() {
    let root = scratch("mount-tick-stop");
    let mut buf = vec![0u8; DATAGRAM];
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();

    // The mount: a fresh boot's counters are zero and the store
    // reports itself present.
    let status = rig[0].state_status();
    assert_eq!(status.present, 1, "the WAL store is mounted");
    assert_eq!(status.eph_completed_generations, 0);
    assert_eq!(status.eph_completed_records, 0);
    assert_eq!(status.eph_refusals, 0);
    assert_eq!(status.dur_completed_generations, 0);
    assert_eq!(status.dur_completed_records, 0);

    // The artefact sits pre-laid-out: 8 MiB, the design doc's layout.
    let wal = root.join("a.nonce.wal");
    assert_eq!(
        fs::metadata(&wal).expect("the artefact exists").len(),
        8 * 1024 * 1024,
        "the WAL artefact is pre-laid-out at its fixed size"
    );

    // A tick with nothing changed is a no-op success.
    assert_eq!(rig[0].state_tick(), 0);

    // The leader takes a lock; the commit notes it; the tick submits
    // it; the ephemeral counters move through the FFI.
    let leader = elect(&mut rig, &mut buf);
    let holder = "11111111-1111-1111-1111-111111111111";
    let reply = take_lock(
        &mut rig,
        leader,
        &set_json("00000000-0000-4000-8000-000000000001", 9001, 1, holder),
        &mut buf,
    );
    assert!(contains(&reply, GRANTED), "the lock grants");
    // The steady loop's cadence, compressed. On the linux ring the
    // tick SUBMITS the generation and the completion lands on a LATER
    // pump — "the submit cadence is the drain point", the IO ruling's
    // own words — while the darwin backend completes synchronously
    // inside the one call. The test drives the loop the way
    // production does: a beat, real time, a beat — bounded at four
    // seconds against an observed ~200 ms landing.
    let mut status = rig[leader].state_status();
    for _ in 0..40 {
        if status.eph_completed_records == 1 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        rig[leader].state_tick();
        status = rig[leader].state_status();
    }
    assert_eq!(
        status.eph_completed_records, 1,
        "the committed lock's live record landed"
    );
    assert!(status.eph_completed_generations >= 1);
    assert!(
        status.last_completed_unix_ns > 0,
        "the completion is stamped"
    );
    assert_eq!(status.dur_completed_records, 0, "the lock is unnamed");

    // The stop: the tick-before-flush seat, on the census tape, and a
    // clean completion — the flush reconciled against the caught-up
    // mirror.
    let _ = census_paths();
    assert_eq!(rig[leader].stop(), 0, "the stop is clean");
    let tape = census_paths();
    let at = |name: &str| {
        tape.iter()
            .position(|line| *line == name)
            .unwrap_or_else(|| panic!("the tape carries {name}: {tape:?}"))
    };
    assert!(
        at("stop.drain-window.open") < at("state.tick") && at("state.tick") < at("state.flush"),
        "the tick sits between the drain window's open and the eager flush: {tape:?}"
    );
}

#[test]
fn the_stop_takes_the_load_it_owes_the_flush() {
    let root = scratch("stop-before-demand");
    let wal = root.join("a.nonce.wal");
    let mut buf = vec![0u8; DATAGRAM];
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();

    // First life: one lock, ticked.
    let leader = elect(&mut rig, &mut buf);
    let holder = "33333333-3333-3333-3333-333333333333";
    let reply = take_lock(
        &mut rig,
        leader,
        &set_json("00000000-0000-4000-8000-000000000003", 9003, 3, holder),
        &mut buf,
    );
    assert!(contains(&reply, GRANTED), "the lock grants");
    assert_eq!(rig[leader].state_tick(), 0);
    // The trio stops cleanly. The rig drops first: the engine holds
    // its artefacts exclusively (a busy file refuses open), exactly
    // like a dead process's replacement booting after it.
    let _ = census_paths();
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the first life's stop is clean");
    }
    drop(rig);
    let held = {
        let store = WalSnapshotStore::new(&wal).expect("the artefact reopens");
        store.load().expect("the load reads")
    };
    assert!(held.is_some(), "the clean stop's artefact carries the lock");

    // Second life: the clean resume, no demand, straight to stop. The
    // stop takes the load it owes the flush; the flush reconciles
    // against the caught-up mirror; the artefact survives the round
    // trip with the same table.
    let rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the stop before any demand is clean");
    }
    drop(rig);
    let reheld = {
        let store = WalSnapshotStore::new(&wal).expect("the artefact reopens");
        store.load().expect("the load reads")
    };
    assert_eq!(
        reheld, held,
        "the stop-before-demand rewrote the artefact with the same table"
    );
}

/// The recency law composed over the default store pair — the real WAL
/// snapshot store beside the real marker record on disk, end to end
/// through the C ABI. The killed life's steady ticks write the WAL
/// strictly past the record, and the next boot must demote the flushed
/// verdict: forget the artefact, mint the fresh identity, announce the
/// reincarnation. The named mutant: an engine change that makes the
/// WAL's OPEN touch the file's write time demotes every clean boot —
/// fresh identities forever — and the clean-resume leg fails here.
#[test]
fn the_recency_law_rides_the_composed_default_store_pair() {
    let root = scratch("recency-composed");
    let record = superblock_path(&root.join("a.nonce"));
    let wal = root.join("a.nonce.wal");
    let config = tbio::marker::MarkerConfig::new(0, 1);
    let mut buf = vec![0u8; DATAGRAM];

    // Life one: a lock commits, its live record lands in the WAL, and
    // the trio stops cleanly — the flush strictly before the record's
    // rounds, so the record vouches for the artefact beneath it.
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();
    let leader = elect(&mut rig, &mut buf);
    let reply = take_lock(
        &mut rig,
        leader,
        &set_json(
            "00000000-0000-4000-8000-000000000011",
            9011,
            11,
            "22222222-2222-2222-2222-222222222222",
        ),
        &mut buf,
    );
    assert!(contains(&reply, GRANTED), "the lock grants");
    let mut status = rig[leader].state_status();
    for _ in 0..40 {
        if status.eph_completed_records == 1 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        rig[leader].state_tick();
        status = rig[leader].state_status();
    }
    assert_eq!(
        status.eph_completed_records, 1,
        "the committed lock's live record landed in the WAL"
    );
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the first life's stop is clean");
    }
    drop(rig);
    let first =
        tbio::marker::classify(&record, config).expect("the clean stop's record classifies");
    assert_eq!(first.state, tbio::marker::MarkerState::Flushed);

    // One full second: coarse-mtime filesystems round to the second,
    // and the later life's ticks must land strictly after the record.
    std::thread::sleep(std::time::Duration::from_millis(1100));

    // Life two: the clean resume over the composed pair. The record
    // vouches for the artefact, so the boot resumes the recorded
    // identity — the freshness probe reads the WAL file's metadata at
    // the gate, and the open must not have touched it.
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let resume = census_paths();
    assert!(
        resume.contains(&"boot.clean"),
        "the vouched artefact resumes clean: {resume:?}"
    );
    assert!(
        !resume.contains(&"marker.read.recency-crash"),
        "no recency demotion on a clean resume: {resume:?}"
    );

    // The killed life's steady ticks: one more lock commits, every
    // replica's apply notes it, and the tick submits it into node a's
    // WAL — the file's write time moves strictly past the record's.
    let reply = propose_lock(
        &mut rig,
        "{\"op\":\"set\",\"message_id\":\"00000000-0000-4000-8000-000000000012\",\"client_id\":1,\"request_num\":2,\"lock_id\":9012,\"lease\":{\"lease_id\":12,\"holder\":\"44444444-4444-4444-4444-444444444444\",\"lease_ms\":30000}}",
        &mut buf,
    );
    assert!(contains(&reply, GRANTED), "the second lock grants");
    let record_time = fs::metadata(&record)
        .expect("the record exists")
        .modified()
        .expect("the record names its write time");
    let mut ticked = false;
    let mut killed_write = None;
    for _ in 0..40 {
        rig[0].state_tick();
        let wal_time = fs::metadata(&wal)
            .expect("the artefact exists")
            .modified()
            .expect("the artefact names its write time");
        if wal_time > record_time {
            ticked = true;
            killed_write = Some(wal_time);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        ticked,
        "the killed life's steady ticks wrote the WAL strictly past the record"
    );
    let killed_write = killed_write.expect("the loop named the killed life's write");

    // The kill: no stop, no marker round — the record still carries
    // the clean stop's flushed verdict while the artefact names the
    // later life. One full second: coarse-mtime filesystems round to
    // the second, and the crashed boot's re-laid-out artefact must land
    // strictly after the killed life's last tick.
    drop(rig);
    std::thread::sleep(std::time::Duration::from_millis(1100));

    // Life three: the record alone still says clean; the recency law
    // demotes it — the boot classifies crashed, forgets the artefact,
    // mints the fresh identity, and announces the reincarnation.
    let third = AbiNode::new(&root, "a");
    let demoted = census_paths();
    assert!(
        demoted.contains(&"marker.read.recency-crash"),
        "the recency law demotes the flushed verdict: {demoted:?}"
    );
    assert!(
        demoted.contains(&"boot.crashed"),
        "the boot classifies crashed: {demoted:?}"
    );
    assert!(
        demoted.contains(&"boot.reincarnate"),
        "the boot announces the reincarnation: {demoted:?}"
    );
    assert!(
        !demoted.contains(&"boot.clean"),
        "no clean verdict survives an artefact newer than the record: {demoted:?}"
    );
    assert_eq!(third.stop(), 0, "the demoted life's stop is clean");
    drop(third);

    // The mint, pinned on the record the stopped life wrote: the fresh
    // identity, never the dead life's.
    let minted =
        tbio::marker::classify(&record, config).expect("the stopped life's record classifies");
    assert_ne!(
        minted.identity.to_bytes(),
        first.identity.to_bytes(),
        "the recorded identity died with the killed life: the boot minted fresh"
    );

    // The forget, pinned on the file's own clock: the crashed boot
    // deleted the artefact and re-laid-out a fresh one, so the file's
    // write time post-dates the killed life's last tick. A skipped
    // forget leaves the artefact carrying the killed life's write time
    // and fails here. (The inode is no witness: a delete-and-recreate
    // may legally reuse the freed inode number, and Linux allocators
    // do.)
    let relaid = fs::metadata(&wal)
        .expect("the re-laid-out artefact exists")
        .modified()
        .expect("the re-laid-out artefact names its write time");
    assert!(
        relaid > killed_write,
        "the crashed boot deleted and re-laid-out the unvouched artefact"
    );
    let forgotten = {
        let store = WalSnapshotStore::new(&wal).expect("the re-laid-out artefact reopens");
        store.load().expect("the load reads")
    };
    assert_eq!(
        forgotten, None,
        "the re-laid-out artefact carries no lock of the killed life"
    );
}

#[test]
fn the_aof_mount_serves_stops_and_leaves_the_series() {
    let root = scratch("aof-mount");
    let aof_dir = root.join("a.aof");
    let mut buf = vec![0u8; DATAGRAM];

    // The refusal: the AOF directory is required — an empty one is an
    // INVALID call, never a silent journal fallback.
    unsafe {
        let members = members();
        let state_text = root.join("x.nonce").to_str().unwrap().to_string();
        let mut out: *mut c_void = std::ptr::null_mut();
        let rc = lunet_lock_node_new_aof(
            members.len(),
            members.as_ptr(),
            1,
            b"a".as_ptr(),
            0,
            0,
            0,
            0,
            state_text.len(),
            state_text.as_ptr(),
            0,
            std::ptr::null(),
            0,
            &mut out,
        );
        assert_eq!(rc, -1, "an empty aof_dir is refused");
        assert!(out.is_null(), "no handle escapes a refused mount");
    }

    // The mount: the same WAL state surface the blocking creator rides
    // (the counters are present), and the AOF series directory created.
    let mut rig = vec![
        AbiNode::new_aof(&root, "a", &aof_dir),
        AbiNode::new_aof(&root, "b", &aof_dir),
        AbiNode::new_aof(&root, "c", &aof_dir),
    ];
    let _ = census_paths();
    let status = rig[0].state_status();
    assert_eq!(status.present, 1, "the WAL state store is mounted");

    // The node remains a full node: it elects and serves locks.
    let leader = elect(&mut rig, &mut buf);
    let holder = "44444444-4444-4444-4444-444444444444";
    let reply = take_lock(
        &mut rig,
        leader,
        &set_json("00000000-0000-4000-8000-000000000004", 9004, 4, holder),
        &mut buf,
    );
    assert!(
        contains(&reply, GRANTED),
        "the AOF-mounted node serves locks"
    );

    // The clean stop: the write-behind series is on disk.
    let _ = census_paths();
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the AOF node's stop is clean");
    }
    drop(rig);
    let series: Vec<_> = fs::read_dir(&aof_dir)
        .expect("the AOF series directory exists")
        .filter_map(|entry| entry.ok())
        .collect();
    assert!(
        !series.is_empty(),
        "the clean stop leaves the write-behind series on disk"
    );
}

#[test]
fn the_sweeper_reaps_an_expired_lease_at_the_heartbeat() {
    let root = scratch("sweeper");
    let mut buf = vec![0u8; DATAGRAM];
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();

    // The leader takes one lock that dies in 1 ms and one that lives
    // for 30 s.
    let leader = elect(&mut rig, &mut buf);
    let holder = "55555555-5555-5555-5555-555555555555";
    let dead_json = format!(
        "{{\"op\":\"set\",\"message_id\":\"00000000-0000-4000-8000-000000000005\",\
\"client_id\":1,\"request_num\":1,\"lock_id\":9005,\"lease\":{{\"lease_id\":1,\
\"holder\":\"{holder}\",\"lease_ms\":1}}}}"
    );
    assert_eq!(rig[leader].request(&dead_json), 0);
    let mut granted = false;
    for _ in 0..64 {
        let replies = round(&mut rig, &mut buf);
        if replies.iter().any(|bytes| contains(bytes, GRANTED)) {
            granted = true;
            break;
        }
    }
    assert!(granted, "the doomed lock grants");
    let _ = census_paths();
    let live_json = set_json("00000000-0000-4000-8000-000000000006", 9006, 1, holder);
    let reply = take_lock(&mut rig, leader, &live_json, &mut buf);
    assert!(contains(&reply, GRANTED), "the live lock grants");
    let baseline = rig[leader].state_status().eph_completed_generations;

    // The beats: the leader heartbeats on its own cadence; the sweeper
    // rides each beat. The expired lease's break is a committed
    // operation — the generation counter advances past the baseline —
    // while the live lease's table row is never broken.
    let mut swept = false;
    for _ in 0..40 {
        std::thread::sleep(std::time::Duration::from_millis(100));
        rig[leader].state_tick();
        let _ = round(&mut rig, &mut buf);
        let now = rig[leader].state_status().eph_completed_generations;
        if now > baseline + 1 {
            swept = true;
            break;
        }
        if now > baseline {
            // The grant's completion landed (the tick submitted it);
            // the sweep's break is the next advance.
            continue;
        }
    }
    assert!(swept, "the expired lease's break never committed");

    // The live lease still stands: a get answers it, and the
    // sweeper's beats did not touch it.
    let get_json = "{\"op\":\"get\",\"message_id\":\"00000000-0000-4000-8000-000000000007\",\
\"client_id\":1,\"request_num\":2,\"lock_id\":9006}"
        .to_string();
    assert_eq!(rig[leader].request(&get_json), 0);
    let mut answered = false;
    for _ in 0..64 {
        let replies = round(&mut rig, &mut buf);
        if replies
            .iter()
            .any(|bytes| contains(bytes, b"\"lock_id\":9006") && contains(bytes, b"\"lease\":{"))
        {
            answered = true;
            break;
        }
    }
    assert!(answered, "the live lease survives the sweeper's beats");
    let _ = census_paths();
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the stop is clean");
    }
}

#[test]
fn a_refused_wal_mount_boots_without_the_artefact() {
    let root = scratch("mount-refused");
    // A wrong-size artefact is the simplest open refusal: the file is
    // fixed-size, pre-laid-out, and 10 bytes is not 8 MiB.
    fs::write(root.join("a.nonce.wal"), [0xFFu8; 10]).expect("the corrupt artefact writes");

    let mut buf = vec![0u8; DATAGRAM];
    let mut rig = vec![
        AbiNode::new(&root, "a"),
        AbiNode::new(&root, "b"),
        AbiNode::new(&root, "c"),
    ];
    let _ = census_paths();

    // The boot did not block: the node constructs, and its store is the
    // fallback (no counters to report).
    let status = rig[0].state_status();
    assert_eq!(status.present, 0, "the fallback store reports no counters");
    assert_eq!(rig[0].state_tick(), 0, "the tick is a no-op");

    // The node remains correct: it elects, serves, and stops clean.
    let leader = elect(&mut rig, &mut buf);
    let holder = "22222222-2222-2222-2222-222222222222";
    let reply = take_lock(
        &mut rig,
        leader,
        &set_json("00000000-0000-4000-8000-000000000002", 9002, 2, holder),
        &mut buf,
    );
    assert!(contains(&reply, GRANTED), "the fallback node serves locks");
    let _ = census_paths();
    for node in rig.iter() {
        assert_eq!(node.stop(), 0, "the stop is clean");
    }
}

// The cluster-word composition, pinned across both C-ABI creators: the
// blocking creator and the AOF creator must compose the SAME u128 from
// the same four words, or the marker's cluster coordinate refuses the
// cross-creator resume. A composition that swapped or dropped a limb
// composes a different u128 and fails the resume below.
#[test]
fn the_cluster_words_compose_identically_across_both_creators() {
    let root = scratch("cluster-words-agreement");
    let words = [0x0000_0001u32, 0x1234_5678, 0x9abc_def0, 0xdead_beef];
    let state_text = root.join("a.nonce");
    let state_text = state_text.to_str().expect("the scratch path is UTF-8");
    let members = members();
    let mut out: *mut c_void = std::ptr::null_mut();

    // First life: the blocking creator with every limb non-zero, stopped
    // clean so the marker records the composed cluster.
    unsafe {
        let rc = lunet_lock_node_new(
            members.len(),
            members.as_ptr(),
            1,
            b"a".as_ptr(),
            words[0],
            words[1],
            words[2],
            words[3],
            state_text.len(),
            state_text.as_ptr(),
            0,
            b"".as_ptr(),
            0,
            &mut out,
        );
        assert_eq!(rc, 0, "the first life constructs ({rc})");
        assert_eq!(lunet_lock_node_stop(out), 0, "the first life stops clean");
        lunet_lock_node_free(out);
    }

    // The pin: the AOF creator, given the SAME words, must agree with the
    // marker the blocking creator left — a clean resume, not a refusal.
    let aof_dir = root.join("a.aof");
    let dir_text = aof_dir.to_str().expect("the scratch path is UTF-8");
    unsafe {
        out = std::ptr::null_mut();
        let rc = lunet_lock_node_new_aof(
            members.len(),
            members.as_ptr(),
            1,
            b"a".as_ptr(),
            words[0],
            words[1],
            words[2],
            words[3],
            state_text.len(),
            state_text.as_ptr(),
            dir_text.len(),
            dir_text.as_ptr(),
            0,
            &mut out,
        );
        assert_eq!(
            rc, 0,
            "the AOF creator composes the same cluster as the blocking creator ({rc})"
        );
        lunet_lock_node_free(out);
    }

    // The negative control: different words on the same marker are a
    // different cluster coordinate, and the boot-read gate refuses them
    // instead of adopting the record.
    let wrong = [words[0] + 1, words[1], words[2], words[3]];
    unsafe {
        out = std::ptr::null_mut();
        let rc = lunet_lock_node_new(
            members.len(),
            members.as_ptr(),
            1,
            b"a".as_ptr(),
            wrong[0],
            wrong[1],
            wrong[2],
            wrong[3],
            state_text.len(),
            state_text.as_ptr(),
            0,
            b"".as_ptr(),
            0,
            &mut out,
        );
        assert_ne!(rc, 0, "a different cluster must refuse the resume");
        assert!(out.is_null(), "no handle escapes a refused resume");
    }
}
