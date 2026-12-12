//! A dirty restart routes protocol traffic by the replacement identity
//! committed under the same system identifier, not by the descriptor's
//! genesis identity.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lunet_advisory_lock::spi::{FileStateStore, NoOpHook, StdDisk};
use lunet_advisory_lock::{Node, OK, OUTPUT_REPLY, OUTPUT_SEND};
use uuid::Uuid;
use vrr::ids::NodeId;
use vrr::message::{Body, Message};
use vrr::wire::{Tag, Unpack};

const MEMBERS: &str = concat!(
    "1:0x00112233445566778899aabbccddee00:1:a",
    "\0",
    "2:0x00112233445566778899aabbccddee01:2:b",
    "\0",
    "3:0x00112233445566778899aabbccddee02:3:c"
);

fn scratch(name: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.tmp/identity-routing");
    fs::create_dir_all(&root).expect("the scratch root creates");
    let dir = root.join(format!(
        "{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).expect("the case directory creates");
    dir
}

fn open(dir: &Path, name: &str) -> Node {
    let state = dir.join(format!("{name}.marker"));
    Node::open_with_seams(
        MEMBERS,
        name,
        0,
        state.to_str().expect("the state path is UTF-8"),
        None,
        0,
        25,
        Arc::new(StdDisk),
        Box::new(FileStateStore::new(&state)),
        Arc::new(Mutex::new(NoOpHook)),
        None,
    )
    .expect("the node boots")
}

struct Cluster {
    nodes: Vec<Node>,
    route_by_identity: HashMap<NodeId, usize>,
}

impl Cluster {
    fn pump(&mut self) {
        let ids = self.route_by_identity.clone();
        let live: Vec<_> = self.nodes.iter().map(|node| node.own_id()).collect();
        let mut inboxes: [Vec<(NodeId, Vec<u8>)>; 3] = [Vec::new(), Vec::new(), Vec::new()];
        let mut replies = Vec::new();
        let mut announcements = Vec::new();
        for (index, node) in self.nodes.iter_mut().enumerate() {
            assert_eq!(node.recover(), OK, "the fenced-boot drive succeeds");
            while let Some(output) = node.next_output() {
                if output.kind == OUTPUT_SEND {
                    let target = *ids
                        .get(&output.to)
                        .unwrap_or_else(|| panic!("send names a live identity: {}", output.to.0));
                    let bytes = output.bytes;
                    if let Ok(message) = Message::unpack_from(&bytes)
                        && message.header.tag == Tag::Reincarnation
                        && let Body::Reincarnation { new, .. } = message.body
                    {
                        self.route_by_identity.insert(new, index);
                    }
                    announcements.push((index, target, bytes));
                } else if output.kind == OUTPUT_REPLY {
                    replies.push(output.bytes);
                }
            }
        }
        for (from, to, bytes) in announcements {
            inboxes[to].push((live[from], bytes));
        }
        for (index, node) in self.nodes.iter_mut().enumerate() {
            for (from, bytes) in inboxes[index].drain(..) {
                if let Ok(message) = Message::unpack_from(&bytes)
                    && message.header.tag == Tag::Reincarnation
                    && let Body::Reincarnation { new, .. } = message.body
                {
                    let sender = live
                        .iter()
                        .position(|identity| *identity == from)
                        .expect("the sender is a live identity");
                    self.route_by_identity.insert(new, sender);
                }
                assert_eq!(node.receive(from, &bytes), OK, "the peer input succeeds");
            }
        }
        assert!(replies.is_empty(), "no client request has been proposed");
    }

    fn drive_until(&mut self, until: impl Fn(&mut Self) -> bool, rounds: usize) {
        for _ in 0..rounds {
            self.pump();
            std::thread::sleep(std::time::Duration::from_millis(2));
            if until(self) {
                return;
            }
        }
        panic!(
            "the cluster never reached the driven shape: {:?}",
            self.nodes
                .iter()
                .map(|node| node.status())
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn peers_route_to_the_replacement_identity_committed_for_the_system() {
    let first_dir = scratch("first");
    let old_routes = [
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee00),
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee01),
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee02),
    ];
    let route_by_identity = old_routes
        .iter()
        .enumerate()
        .map(|(index, identity)| (*identity, index))
        .collect();
    let mut first = Cluster {
        route_by_identity,
        nodes: vec![
            open(&first_dir, "a"),
            open(&first_dir, "b"),
            open(&first_dir, "c"),
        ],
    };
    first.drive_until(
        |cluster| cluster.nodes.iter().all(|node| node.status().state == 0),
        400,
    );
    let old = first.nodes[0].own_id();
    assert!(
        first.nodes.iter().all(|node| node.status().state == 0),
        "the first cluster is serving"
    );
    let Cluster {
        nodes,
        route_by_identity,
    } = first;
    let mut nodes = nodes.into_iter();
    let crashed = nodes.next().expect("the first node exists");
    let peers = nodes.collect::<Vec<_>>();
    drop(crashed);

    let second_dir = scratch("second");
    let state = second_dir.join("a.marker");
    let mut superblock = state.as_os_str().to_os_string();
    superblock.push(".superblock");
    tbio::marker::write(
        Path::new(&superblock),
        tbio::marker::MarkerConfig::new(0, 1),
        tbio::marker::NodeIdentity::new(old.0.to_le_bytes()),
        tbio::marker::MarkerState::Unflushed,
    )
    .expect("the interrupted record writes");

    let mut second = Cluster {
        route_by_identity,
        nodes: vec![open(&second_dir, "a")]
            .into_iter()
            .chain(peers)
            .collect(),
    };
    assert_ne!(second.nodes[0].own_id(), old, "the dirty boot is fresh");
    // The fenced nodes' silence baseline is their construction time. Let the
    // host's real election interval elapse before driving the replacement.
    std::thread::sleep(std::time::Duration::from_millis(30));
    second.drive_until(
        |cluster| {
            let status = cluster.nodes[0].status();
            status.config_era >= 3
                && status.state == 0
                && status.leader.is_some()
                && cluster
                    .nodes
                    .iter()
                    .all(|peer| peer.status().leader == status.leader)
        },
        800,
    );

    let replacement = second.nodes[0].own_id();
    for node in &second.nodes {
        let (members, weights) = node.membership().expect("the membership is committed");
        assert!(
            members.contains(&replacement)
                && members
                    .iter()
                    .zip(&weights)
                    .all(|(member, weight)| { *member != old || *weight == 0 }),
            "the committed membership seats the replacement and evicts the old voter: {members:?} {weights:?}"
        );
    }
    let message_id = Uuid::new_v4();
    let request = serde_json::json!({
        "op": "set",
        "message_id": message_id.to_string(),
        "client_id": 1,
        "request_num": 1,
        "lock_id": 99,
        "lease": {
            "lease_id": 99,
            "holder": "11111111-1111-4111-8111-111111111111",
            "lease_ms": 30_000,
        },
    });
    let leader = second
        .nodes
        .iter()
        .position(|node| node.status().leader == Some(node.own_id()))
        .expect("a leader is seated");
    assert_eq!(
        second.nodes[leader].bind_member(
            4,
            4,
            NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee03)
        ),
        OK,
        "a host-only member binding succeeds"
    );
    assert_eq!(
        second.nodes[leader].bind_member(
            4,
            4,
            NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee03)
        ),
        OK,
        "a repeated host binding is idempotent"
    );
    assert_eq!(
        second.nodes[leader].bind_member(
            4,
            4,
            NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee04),
        ),
        -1,
        "a conflicting host binding refuses"
    );
    assert_eq!(
        second.nodes[leader].bind_member(5, 5, NodeId::new(0)),
        -1,
        "a zero identity refuses"
    );
    assert_eq!(
        second.nodes[leader].unbind_member(4),
        OK,
        "the binding drops"
    );
    assert_eq!(
        second.nodes[leader].request(&serde_json::to_vec(&request).unwrap()),
        OK,
        "the replacement cluster's leader proposes"
    );
    second.drive_until(
        |cluster| {
            cluster.nodes.iter_mut().any(|node| {
                node.next_output()
                    .is_some_and(|output| output.kind == OUTPUT_REPLY)
            })
        },
        400,
    );
}

/// The wire's own shape: every datagram arrives attributed by its
/// sender's transport row, whose binding predates the crash — the
/// leader's row map still names the superseded identity when the
/// replacement's announcement lands. The addressing notice (the one
/// VRR body the adapter decodes) must rebind the row before
/// attribution, so the leader arms the forced sequence and the
/// committed membership seats the replacement. Without the notice the
/// announcement reads as a forgery from the dead identity and the
/// seating never happens — the wire wedge, pinned here.
struct Wire {
    nodes: Vec<Node>,
    /// A sender identity's transport row: the wire's stable addressing.
    rows: HashMap<NodeId, u32>,
    /// A live identity's node index: where a send output lands.
    route_by_identity: HashMap<NodeId, usize>,
}

impl Wire {
    fn pump(&mut self) {
        let rows = self.rows.clone();
        let live: Vec<_> = self.nodes.iter().map(|node| node.own_id()).collect();
        let mut inboxes: Vec<Vec<(u32, Vec<u8>)>> = vec![Vec::new(); self.nodes.len()];
        for (index, node) in self.nodes.iter_mut().enumerate() {
            assert_eq!(node.recover(), OK, "the fenced-boot drive succeeds");
            while let Some(output) = node.next_output() {
                if output.kind == OUTPUT_SEND {
                    let target = *self
                        .route_by_identity
                        .get(&output.to)
                        .unwrap_or_else(|| panic!("send names a live identity: {}", output.to.0));
                    let sender_row = *rows
                        .get(&live[index])
                        .expect("the sender's identity owns a transport row");
                    inboxes[target].push((sender_row, output.bytes));
                }
            }
        }
        for (index, node) in self.nodes.iter_mut().enumerate() {
            for (row, bytes) in inboxes[index].drain(..) {
                assert_eq!(
                    node.receive_via_transport(row, &bytes),
                    OK,
                    "the transport-attributed peer input succeeds"
                );
            }
        }
    }

    fn drive_until(&mut self, until: impl Fn(&mut Self) -> bool, rounds: usize) {
        for _ in 0..rounds {
            self.pump();
            std::thread::sleep(std::time::Duration::from_millis(2));
            if until(self) {
                return;
            }
        }
        panic!(
            "the cluster never reached the driven shape: {:?}",
            self.nodes
                .iter()
                .map(|node| node.status())
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn the_reincarnation_notice_rebinds_the_wire_row_before_attribution() {
    let first_dir = scratch("wire-first");
    let genesis = [
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee00),
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee01),
        NodeId::new(0x0011_2233_4455_6677_8899_aabb_ccdd_ee02),
    ];
    let mut wire = Wire {
        nodes: vec![
            open(&first_dir, "a"),
            open(&first_dir, "b"),
            open(&first_dir, "c"),
        ],
        rows: genesis
            .iter()
            .enumerate()
            .map(|(index, identity)| (*identity, index as u32 + 1))
            .collect(),
        route_by_identity: genesis
            .iter()
            .enumerate()
            .map(|(index, identity)| (*identity, index))
            .collect(),
    };
    wire.drive_until(
        |wire| wire.nodes.iter().all(|node| node.status().state == 0),
        400,
    );
    let old = wire.nodes[0].own_id();
    assert_eq!(
        old, genesis[0],
        "the first life runs the descriptor identity"
    );
    let peers = wire.nodes.drain(1..).collect::<Vec<_>>();
    drop(wire);

    // The crash: the record left unflushed, the replacement minting fresh.
    let second_dir = scratch("wire-second");
    let state = second_dir.join("a.marker");
    let mut superblock = state.as_os_str().to_os_string();
    superblock.push(".superblock");
    tbio::marker::write(
        Path::new(&superblock),
        tbio::marker::MarkerConfig::new(0, 1),
        tbio::marker::NodeIdentity::new(old.0.to_le_bytes()),
        tbio::marker::MarkerState::Unflushed,
    )
    .expect("the interrupted record writes");
    let nodes = vec![open(&second_dir, "a")]
        .into_iter()
        .chain(peers)
        .collect::<Vec<_>>();
    let replacement = nodes[0].own_id();
    assert_ne!(replacement, old, "the dirty boot mints fresh");
    let mut wire = Wire {
        rows: {
            let mut rows = HashMap::new();
            rows.insert(replacement, 1);
            rows.insert(genesis[1], 2);
            rows.insert(genesis[2], 3);
            rows
        },
        route_by_identity: {
            // The superseded identity's datagrams ride its row to the
            // replacement's endpoint, exactly as the wire routes them.
            let mut routes = HashMap::new();
            routes.insert(replacement, 0);
            routes.insert(old, 0);
            routes.insert(genesis[1], 1);
            routes.insert(genesis[2], 2);
            routes
        },
        nodes,
    };

    // The peers' row maps still bind the row to the superseded identity
    // (no committed membership has moved it); every announcement and
    // every protocol datagram arrives through those stale rows.
    std::thread::sleep(std::time::Duration::from_millis(30));
    wire.drive_until(
        |wire| {
            let status = wire.nodes[0].status();
            status.config_era >= 3
                && status.state == 0
                && status.leader.is_some()
                && wire
                    .nodes
                    .iter()
                    .all(|peer| peer.status().leader == status.leader)
        },
        800,
    );
    for node in &wire.nodes {
        let (members, weights) = node.membership().expect("the membership is committed");
        assert!(
            members.contains(&replacement)
                && members
                    .iter()
                    .zip(&weights)
                    .all(|(member, weight)| { *member != old || *weight == 0 }),
            "the notice rebinds the row and the committed membership seats the replacement: {members:?} {weights:?}"
        );
    }
}
