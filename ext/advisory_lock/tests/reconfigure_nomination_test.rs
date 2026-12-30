//! The reconfiguration boundary at the current pin: a weight change is
//! accepted through the ordinary view change, never refused for a
//! nomination. The transition's target view is the plan's — the planner
//! this service does not run — so the service arms no pivot it cannot
//! name a view for, and the stop-the-world fallback carries the
//! operation (a latency outcome, never an error).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use lunet_advisory_lock::spi::{Disk, FileStateStore, NoOpHook, StdDisk};
use lunet_advisory_lock::{Node, OK, RECONFIGURE_INCREMENT};

const CLUSTER: u128 = 0;
/// The full-width host coordinate, the suite-standard system seat.
const SYSTEM: u128 = 0x8000_0000_0000_0000_0000_0000_0000_0001;
const MEMBERS: &str = concat!(
    "1:1:170141183460469231731687303715884105729:a",
    "\0",
    "2:2:2:b",
    "\0",
    "3:3:3:c"
);

fn scratch(name: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/reconfigure-nomination");
    fs::create_dir_all(&root).expect("the scratch root creates");
    let dir = root.join(format!(
        "{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).expect("the case directory creates");
    dir
}

/// The suite's mount: the genesis membership's own primary ("a"), the
/// journal off, the state on the scratch disk, and the primary-timeout
/// window shrunk to the test's own tick cadence so the bootstrap's
/// self-promotion lands in a handful of election ticks.
fn mount(state: &Path) -> Node {
    let disk: Arc<dyn Disk> = Arc::new(StdDisk);
    let store = FileStateStore::new_on(Arc::clone(&disk), state);
    Node::open_with_seams(
        MEMBERS,
        "a",
        CLUSTER,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        25,
        disk,
        Box::new(store),
        Arc::new(Mutex::new(NoOpHook)),
        None,
    )
    .expect("the node provisions on the scratch state")
}

#[test]
fn a_weight_change_is_accepted_not_refused_for_a_nomination() {
    let state = scratch("weight-change");
    let mut node = mount(&state);
    let own = vrr::ids::NodeId::new(1);

    // The genesis primary promotes itself through the tick-driven
    // bootstrap; the timeout window is the test's own knob, so a short
    // election cadence suffices.
    let mut normal = false;
    for _ in 0..400 {
        node.leader_timeout();
        thread::sleep(Duration::from_millis(5));
        if node.status().state_name() == "normal" {
            normal = true;
            break;
        }
    }
    assert!(normal, "the genesis primary adopts view 0 and runs normal");

    // The weight change itself: accepted through the ordinary view
    // change, never refused for a nomination this service cannot lawfully
    // supply (the plan's view is the planner's, and this service runs no
    // planner).
    let code = node.reconfigure(RECONFIGURE_INCREMENT, own, SYSTEM, 0);
    assert_eq!(code, OK, "the weight change is accepted, not refused");
}
