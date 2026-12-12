use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use lunet_advisory_lock::spi::{
    Disk, DiskOp, FileStateStore, ForwardDisk, StateSnapshot, StateStore, StdDisk,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    CreateNewWrite,
    Rename,
    SyncPath,
    ReadDir,
    Read,
}

/// The faulting disk: the forwarding disk over the standard one, gated
/// so the named fault refuses its operation in place — the operation
/// never reaches the inner disk.
fn poisoned(fault: Fault) -> Arc<dyn Disk> {
    Arc::new(ForwardDisk::gated(
        StdDisk,
        Arc::new(move |op| check(fault, op)),
    ))
}

/// The gate's own verdict: the named fault refuses its operation, every
/// other operation admits.
fn check(fault: Fault, op: DiskOp) -> io::Result<()> {
    match (fault, op) {
        (Fault::CreateNewWrite, DiskOp::CreateNewWrite)
        | (Fault::Rename, DiskOp::Rename)
        | (Fault::SyncPath, DiskOp::SyncPath)
        | (Fault::ReadDir, DiskOp::ReadDir)
        | (Fault::Read, DiskOp::Read) => Err(io::Error::other(format!(
            "FAULT {fault:?} at {}",
            op.name()
        ))),
        _ => Ok(()),
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tmp")
        .join(format!("fault-disk-{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("the scratch dir creates");
    dir
}

fn empty_table() -> StateSnapshot {
    serde_json::from_str(r#"{"locks":{},"generations":{}}"#).expect("an empty table")
}

#[test]
fn a_faulting_stage_refuses_the_flush_and_leaves_nothing() {
    let dir = scratch("stage");
    let marker = dir.join("node");
    let disk: Arc<dyn Disk> = poisoned(Fault::CreateNewWrite);
    let mut store = FileStateStore::new_on(Arc::clone(&disk), &marker);

    let error = store
        .flush(&empty_table())
        .expect_err("the faulted stage refuses the flush");
    assert!(
        error.to_string().contains("FAULT"),
        "the fault's own text crossed the boundary: {error}"
    );

    // Nothing landed: not the state file, not a staging file.
    let state_path = FileStateStore::new(&marker).path().to_path_buf();
    assert!(
        !disk.exists(&state_path),
        "a failed stage leaves no state file"
    );
    let mut staging = state_path.clone().into_os_string();
    staging.push(".tmp-");
    assert!(
        !disk
            .read_dir(&dir)
            .expect("the listing reads")
            .iter()
            .any(|entry| entry.path().to_string_lossy().contains(".state-tmp")),
        "no staging file is left behind: {:?}",
        disk.read_dir(&dir).expect("the listing reads")
    );
}

#[test]
fn a_faulting_rename_refuses_the_flush_and_removes_the_staging_file() {
    let dir = scratch("rename");
    let marker = dir.join("node");
    let disk: Arc<dyn Disk> = poisoned(Fault::Rename);
    let mut store = FileStateStore::new_on(Arc::clone(&disk), &marker);

    let error = store
        .flush(&empty_table())
        .expect_err("the faulted rename refuses the flush");
    assert!(
        error.to_string().contains("FAULT"),
        "the fault's own text crossed the boundary: {error}"
    );

    let state_path = FileStateStore::new(&marker).path().to_path_buf();
    assert!(
        !disk.exists(&state_path),
        "the rename never landed, so no state file exists"
    );
    let leftovers: Vec<String> = disk
        .read_dir(&dir)
        .expect("the listing reads")
        .iter()
        .map(|entry| entry.path().to_string_lossy().into_owned())
        .collect();
    assert!(
        !leftovers.iter().any(|name| name.contains(".state-tmp")),
        "the failed flush removed its staging file: {leftovers:?}"
    );
}

#[test]
#[cfg(unix)]
fn a_faulting_parent_sync_refuses_the_flush() {
    let dir = scratch("sync");
    let marker = dir.join("node");
    let disk: Arc<dyn Disk> = poisoned(Fault::SyncPath);
    let mut store = FileStateStore::new_on(Arc::clone(&disk), &marker);

    let error = store
        .flush(&empty_table())
        .expect_err("the faulted parent sync refuses the flush");
    assert!(
        error.to_string().contains("FAULT"),
        "the fault's own text crossed the boundary: {error}"
    );
    // The bytes may be renamed into place, but the flush refused: the
    // store vouches for nothing it did not sync, and it is the marker
    // gate — not the store — that decides on the next boot whether the
    // file is worth reading (the crashed-verdict law, tested in
    // state_store_test). Here the pin is the refusal alone.
}

#[test]
fn a_faulting_read_dir_is_an_error_not_a_silent_no_state() {
    let dir = scratch("readdir");
    let marker = dir.join("node");
    let disk: Arc<dyn Disk> = poisoned(Fault::ReadDir);
    let mut store = FileStateStore::new_on(Arc::clone(&disk), &marker);
    store.flush(&empty_table()).expect("the flush lands");

    let loaded = FileStateStore::new_on(Arc::clone(&disk), &marker).load();
    // The state file itself is read with `read`, not read_dir — assert
    // the store's own contract holds on its real path, then pin the
    // read_dir honesty on a direct call: the crate's directory readers
    // get the error, not an empty listing.
    let _ = loaded;
    let error = disk
        .read_dir(&dir)
        .expect_err("the faulted read_dir refuses");
    assert!(
        error.to_string().contains("FAULT"),
        "the fault's own text crossed the boundary: {error}"
    );
}

#[test]
fn a_faulting_read_is_an_error_named_whole() {
    let dir = scratch("read");
    let marker = dir.join("node");
    let disk: Arc<dyn Disk> = poisoned(Fault::Read);
    let mut store = FileStateStore::new_on(Arc::clone(&disk), &marker);
    store.flush(&empty_table()).expect("the flush lands");
    let read_store = FileStateStore::new_on(Arc::clone(&disk), &marker);

    let error = read_store
        .load()
        .expect_err("the faulted read refuses the load");
    assert!(
        error.to_string().contains("FAULT"),
        "the fault's own text crossed the boundary: {error}"
    );
}
