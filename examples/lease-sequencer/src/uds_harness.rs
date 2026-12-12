use crate::client_gate::{self, Mode};
use crate::embedded_client::{Action, Config as ContenderConfig, Contender};
use crate::timeouts::{self, Rng};
use lunet_advisory_lock::{NOT_LEADER, Node, NodeStatus, OK};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::Child;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;
use vrr::ids::NodeId;

const OUTPUT_SEND: u32 = 1;
const OUTPUT_REPLY: u32 = 2;
const STATE_NORMAL: u32 = 0;
const STATE_RECOVERING: u32 = 2;
const VRR_COMMIT_TAG: u32 = 4;
pub const HEARTBEAT_LOCK_ID: u64 = 0x0DDBA11;
pub const HEARTBEAT_CLIENT_BASE: u64 = 0x0BEEF000;

pub const CHAN_IDENT: u8 = 0;
pub const CHAN_VRR: u8 = 1;
pub const CHAN_APP: u8 = 2;
pub const CHAN_CLIENT: u8 = 3;
pub const CHAN_CLIENT_OP: u8 = 4;
pub const FORWARD_REQUEST: u8 = 0x01;
pub const FORWARD_RESPONSE: u8 = 0x02;
pub const FORWARD_NOT_LEADER: u8 = 0x03;

pub fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_millis() as u64
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The harness's identity mint: the descriptor's transport id is the
/// member's identity, so the driver's u32 addressing and the protocol's
/// opaque identities coincide by construction (clean boots only).
fn member_identity(transport: u32) -> NodeId {
    NodeId::from(u128::from(transport))
}

/// The ballot's own-leader predicate, stated once: the status names THIS
/// member as the leader under the harness's identity mint. Every
/// leader-dependent step — the forward, the timeout watch, the
/// heartbeat, the election wait, the commit stamp — asks this one
/// question.
fn own_leader(status: &NodeStatus, own_id: u32) -> bool {
    status.leader == Some(member_identity(own_id))
}

/// The leader's log spelling: the leader's identity, "-" when the
/// ballot names no leader. The note lines' one format.
fn leader_text(status: &NodeStatus) -> String {
    status
        .leader
        .map(|leader| leader.to_string())
        .unwrap_or_else(|| "-".to_string())
}

fn header_fields(front: &[u8]) -> Option<(u32, u32, u32, u64)> {
    if front.len() < 20 {
        return None;
    }
    Some((
        u32::from_be_bytes(front[0..4].try_into().expect("4 bytes")),
        u32::from_be_bytes(front[4..8].try_into().expect("4 bytes")),
        u32::from_be_bytes(front[8..12].try_into().expect("4 bytes")),
        u64::from_be_bytes(front[12..20].try_into().expect("8 bytes")),
    ))
}

fn payload_json(chan: u8, rest: &[u8], received_at_ms: u64) -> String {
    match chan {
        CHAN_VRR => match header_fields(rest) {
            Some((tag, era, view, slot)) => format!(
                "{{\"chan\":\"vrr\",\"tag\":{tag},\"era\":{era},\"view\":{view},\
                 \"slot\":{slot},\"received_at_ms\":{received_at_ms},\"len\":{},\"hex\":\"{}\"}}",
                rest.len(),
                hex(rest)
            ),
            None => format!(
                "{{\"chan\":\"vrr\",\"received_at_ms\":{received_at_ms},\"len\":{},\"hex\":\"{}\"}}",
                rest.len(),
                hex(rest)
            ),
        },
        CHAN_APP if !rest.is_empty() => {
            let kind = match rest[0] {
                FORWARD_REQUEST => "forward_request",
                FORWARD_RESPONSE => "forward_response",
                FORWARD_NOT_LEADER => "forward_not_leader",
                _ => "forward_unknown",
            };
            let op = if rest.len() > 17 && rest[0] == FORWARD_REQUEST {
                String::from_utf8_lossy(&rest[17..]).into_owned()
            } else {
                String::new()
            };
            format!(
                "{{\"chan\":\"app\",\"kind\":\"{kind}\",\"received_at_ms\":{received_at_ms},\
                 \"len\":{},\"hex\":\"{}\",\"op\":{}}}",
                rest.len(),
                hex(rest),
                if op.is_empty() {
                    "null".to_string()
                } else {
                    op
                }
            )
        }
        _ => String::from_utf8_lossy(rest).into_owned(),
    }
}

struct OutBuf {
    bytes: Vec<u8>,
    pos: usize,
}

impl OutBuf {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            pos: 0,
        }
    }

    fn enqueue(&mut self, body: &[u8]) -> std::io::Result<()> {
        let mut head = [0u8; 4];
        head.copy_from_slice(&(body.len() as u32).to_be_bytes());
        self.bytes.extend_from_slice(&head);
        self.bytes.extend_from_slice(body);
        if self.pos >= self.bytes.len() {
            self.bytes.clear();
            self.pos = 0;
        }
        Ok(())
    }

    fn flush(&mut self, stream: &mut UnixStream) -> (usize, bool) {
        let mut written = 0;
        while self.pos < self.bytes.len() {
            match stream.write(&self.bytes[self.pos..]) {
                Ok(n) => {
                    self.pos += n;
                    written += n;
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::Interrupted =>
                {
                    break;
                }
                Err(_) => break,
            }
        }
        if self.pos >= self.bytes.len() && !self.bytes.is_empty() {
            self.bytes.clear();
            self.pos = 0;
        }
        (written, self.pos < self.bytes.len())
    }
}

struct FrameBuf {
    buf: Vec<u8>,
}

impl FrameBuf {
    fn new() -> Self {
        Self { buf: Vec::new() }
    }

    fn poll(&mut self, stream: &mut UnixStream) -> std::io::Result<Vec<Vec<u8>>> {
        let mut chunk = [0u8; 16384];
        let mut frames = Vec::new();
        loop {
            match stream.read(&mut chunk) {
                Ok(0) => return Err(std::io::Error::other("peer closed")),
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::Interrupted =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
            if self.buf.len() > 8 << 20 {
                return Err(std::io::Error::other("frame buffer overflow"));
            }
        }
        loop {
            if self.buf.len() < 4 {
                break;
            }
            let head: [u8; 4] = self.buf[..4].try_into().expect("4 bytes");
            let len = u32::from_be_bytes(head) as usize;
            if self.buf.len() < 4 + len {
                break;
            }
            let frame: Vec<u8> = self.buf[4..4 + len].to_vec();
            self.buf.drain(..4 + len);
            frames.push(frame);
        }
        Ok(frames)
    }
}

fn frame_body(peer: u32, chan: u8, rest: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(5 + rest.len());
    body.extend_from_slice(&peer.to_be_bytes());
    body.push(chan);
    body.extend_from_slice(rest);
    body
}

fn frame_peer(payload: &[u8]) -> u32 {
    u32::from_be_bytes(payload[0..4].try_into().expect("4 bytes"))
}

fn frame_chan(payload: &[u8]) -> u8 {
    payload[4]
}

fn frame_rest(payload: &[u8]) -> &[u8] {
    &payload[5..]
}

fn message_id_of(text: &str) -> Option<[u8; 16]> {
    let value: Value = serde_json::from_str(text).ok()?;
    let text = value.get("message_id")?.as_str()?;
    uuid_bytes(text)
}

fn uuid_bytes(text: &str) -> Option<[u8; 16]> {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        return None;
    }
    let mut bytes = [0u8; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

pub struct NodeOptions {
    pub name: String,
    pub members: Vec<(u32, String)>,
    pub state: PathBuf,
    pub request_path: PathBuf,
    pub driver_path: PathBuf,
    pub log_path: Option<PathBuf>,
    pub heartbeat_ms: u64,
    pub election_ms: u64,
    pub recovery_ms: u64,
    pub leader_timeout_min_ms: u64,
    pub leader_timeout_max_ms: u64,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self {
            name: String::new(),
            members: Vec::new(),
            state: PathBuf::new(),
            request_path: PathBuf::new(),
            driver_path: PathBuf::new(),
            log_path: None,
            heartbeat_ms: 10,
            election_ms: 1000,
            recovery_ms: 1000,
            leader_timeout_min_ms: 500,
            leader_timeout_max_ms: 1000,
        }
    }
}

pub struct NodeHost {
    node: Node,
    own_id: u32,
    own_name: String,
    listener: UnixListener,
    request: Option<(UnixStream, FrameBuf)>,
    driver: Option<(UnixStream, OutBuf)>,
    driver_path: PathBuf,
    log: Option<File>,
    heartbeat_ms: u64,
    recovery_ms: u64,
    leader_timeout: timeouts::LeaderTimeout,
    rng: Rng,
    last_heartbeat: u64,
    leader_since: u64,
    last_recovery: u64,
    last_status_note: u64,
    last_seen_leader: u32,
    last_leader_commit_ms: u64,
    heartbeat_request_num: u64,
    detected_key: Option<(u32, u32)>,
    election_wait_armed: u64,
}

impl NodeHost {
    pub fn bind(options: NodeOptions) -> std::io::Result<NodeHost> {
        if let Some(parent) = options.state.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let members = options
            .members
            .iter()
            // The v2 descriptor grammar's short form `<identity>:<system>:<name>`:
            // the harness pins system 1 and mints each member's identity as
            // its transport id, so the driver's u32 addressing and the
            // protocol's opaque identities coincide by construction for the
            // node's life (the harness runs clean boots only).
            .map(|(id, name)| format!("{id}:1:{name}"))
            .collect::<Vec<_>>()
            .join("\0");
        let node = Node::open(
            &members,
            &options.name,
            0,
            options.state.to_str().expect("state path"),
            None,
            0,
            lunet_advisory_lock::PRIMARY_TIMEOUT_MS,
        )
        .unwrap_or_else(|code| panic!("harness node boot failed with code {code}"));
        let own_id = node.own_id();
        // The harness's own transport id: the descriptor row named for this
        // node, the u32 the driver routes by (the identity's low word by the
        // mint above).
        let own_transport = options
            .members
            .iter()
            .find(|(_, name)| *name == options.name)
            .map(|(id, _)| *id)
            .unwrap_or_else(|| {
                u32::try_from(own_id.0).expect("the own identity is a transport id")
            });
        let _ = std::fs::remove_file(&options.request_path);
        let listener = UnixListener::bind(&options.request_path)?;
        listener.set_nonblocking(true)?;
        let log = options.log_path.as_ref().map(|path| {
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .expect("node log open")
        });
        Ok(NodeHost {
            leader_timeout: timeouts::LeaderTimeout::new(
                options.leader_timeout_min_ms,
                options.leader_timeout_max_ms,
            ),
            rng: Rng::new(millis() ^ (own_transport as u64) ^ (std::process::id() as u64)),
            node,
            own_id: own_transport,
            own_name: options.name.clone(),
            listener,
            request: None,
            driver: None,
            driver_path: options.driver_path.clone(),
            log,
            heartbeat_ms: options.heartbeat_ms,
            recovery_ms: options.recovery_ms,
            last_heartbeat: 0,
            leader_since: 0,
            last_recovery: 0,
            last_status_note: 0,
            last_seen_leader: u32::MAX,
            last_leader_commit_ms: 0,
            heartbeat_request_num: 0,
            detected_key: None,
            election_wait_armed: options.election_ms,
        })
    }

    pub fn own_id(&self) -> u32 {
        self.own_id
    }

    fn note(&mut self, body: &str) {
        if let Some(log) = self.log.as_mut() {
            let _ = writeln!(log, "{} ts={}", body, millis());
        }
    }

    pub fn step(&mut self, now: u64) {
        self.accept_request();
        self.ensure_driver();
        self.pump_request(now);
        self.timers(now);
        self.flush_outputs(now);
    }

    pub fn run(&mut self, stop: &Arc<AtomicBool>) {
        while !stop.load(Ordering::Relaxed) {
            self.step(millis());
            std::thread::sleep(Duration::from_micros(500));
        }
        self.note("stop: clean exit");
        let code = self.node.stop();
        if code != OK {
            self.note(&format!("stop: node stop failed with code {code}"));
        }
    }

    fn accept_request(&mut self) {
        if self.request.is_some() {
            return;
        }
        if let Ok((stream, _)) = self.listener.accept() {
            let _ = stream.set_nonblocking(true);
            self.request = Some((stream, FrameBuf::new()));
            self.note("request channel connected");
        }
    }

    fn ensure_driver(&mut self) {
        if self.driver.is_some() {
            return;
        }
        if let Ok(mut stream) = UnixStream::connect(&self.driver_path) {
            let _ = stream.set_nonblocking(true);
            let ident = frame_body(self.own_id, CHAN_IDENT, &[]);
            let mut out = OutBuf::new();
            let _ = out.enqueue(&ident);
            let (_, pending) = out.flush(&mut stream);
            if pending {
                return;
            }
            self.driver = Some((stream, out));
            self.note("driver channel connected");
        }
    }

    fn pump_request(&mut self, now: u64) {
        let Some((stream, buf)) = self.request.as_mut() else {
            return;
        };
        let frames = match buf.poll(stream) {
            Ok(frames) => frames,
            Err(_) => {
                self.request = None;
                return;
            }
        };
        for payload in frames {
            if payload.len() < 5 {
                continue;
            }
            let from = frame_peer(&payload);
            let chan = frame_chan(&payload);
            let rest = frame_rest(&payload).to_vec();
            self.handle_request(from, chan, &rest, now);
        }
    }

    fn handle_request(&mut self, from: u32, chan: u8, rest: &[u8], now: u64) {
        match chan {
            CHAN_VRR => {
                self.on_leader_commit(from, rest, now);
                if self.node.status().leader == Some(member_identity(from)) {
                    self.leader_since = now;
                }
                let _ = self.node.receive(member_identity(from), rest);
                self.flush_outputs(now);
            }
            CHAN_APP if !rest.is_empty() => match rest[0] {
                FORWARD_REQUEST if rest.len() > 17 => {
                    let json = String::from_utf8_lossy(&rest[17..]).into_owned();
                    let rc = self.node.request(json.as_bytes());
                    self.flush_outputs(now);
                    if rc != OK {
                        self.send_not_leader_notch(&rest[1..17], now);
                    }
                }
                _ => {}
            },
            CHAN_CLIENT => {
                let rc = self.node.request(rest);
                self.flush_outputs(now);
                if rc == OK {
                    return;
                }
                let status = self.node.status();
                let mid = message_id_of(&String::from_utf8_lossy(rest));
                if rc == NOT_LEADER
                    && let Some(mid) = mid
                    && let Some(leader) = status.leader
                    && !own_leader(&status, self.own_id)
                    && let Some(leader_transport) = u32::try_from(leader.0).ok()
                {
                    let mut payload = vec![FORWARD_REQUEST];
                    payload.extend_from_slice(&mid);
                    payload.extend_from_slice(rest);
                    self.send_driver(leader_transport, CHAN_APP, &payload);
                    return;
                }
                if let Some(mid) = mid {
                    self.send_not_leader_notch(&mid, now);
                }
            }
            _ => {}
        }
    }

    fn send_not_leader_notch(&mut self, mid: &[u8], now: u64) {
        let status = self.node.status();
        let mut notch = vec![FORWARD_NOT_LEADER];
        notch.extend_from_slice(mid);
        notch.extend_from_slice(&status.era.to_be_bytes());
        notch.extend_from_slice(&status.view.to_be_bytes());
        self.send_driver(0, CHAN_APP, &notch);
        self.flush_outputs(now);
    }

    fn election_wait(&self) -> u64 {
        self.election_wait_armed
    }

    fn rearm_election_wait(&mut self, _now: u64) {
        let (min_ms, max_ms) = (self.leader_timeout.min_ms(), self.leader_timeout.max_ms());
        let wait = timeouts::random_wait_ms(min_ms, max_ms, self.rng.unit());
        if wait != self.election_wait_armed {
            self.election_wait_armed = wait;
            let status = self.node.status();
            self.note(&format!(
                "timeout-wait leader={} next_wait={wait}",
                leader_text(&status)
            ));
        }
    }

    fn leader_timeout_step(&mut self, now: u64) {
        let status = self.node.status();
        if status.config_era != status.era {
            return;
        }
        if own_leader(&status, self.own_id) || status.leader.is_none() {
            return;
        }
        // The watch key's second word is the leader's transport id under the
        // harness's identity mint (the identity's low word).
        let watched = (
            status.config_era,
            status
                .leader
                .and_then(|leader| u32::try_from(leader.0).ok())
                .unwrap_or(u32::MAX),
        );
        if self.leader_timeout.watched() != Some(watched) {
            self.leader_timeout.watch(watched, now, self.rng.unit());
        }
        if !self.leader_timeout.due(now) {
            return;
        }
        let silence = now.saturating_sub(self.leader_timeout.last_evidence_ms());
        let fence_floor_ms = self.leader_timeout.min_ms().max(self.heartbeat_ms);
        let latched = self.detected_key == Some(watched) && status.state == STATE_NORMAL;
        if latched || silence < fence_floor_ms {
            return;
        }
        self.detected_key = Some(watched);
        self.note(&format!(
            "leader-timeout-detect node={} era={} leader={} silence={silence} deadline={} addr=uds",
            self.own_name,
            status.config_era,
            leader_text(&status),
            self.leader_timeout.deadline_ms()
        ));
        let drives = self.node.voting_weight().is_some_and(|weight| weight > 0);
        if drives {
            let forced = self.node.force_view(status.era, status.view + 1);
            if forced != 0 {
                let _ = self.node.leader_timeout();
            }
        }
        self.flush_outputs(now);
    }

    fn on_leader_commit(&mut self, from: u32, rest: &[u8], now: u64) {
        if rest.len() < 21
            || u32::from_be_bytes(rest[0..4].try_into().expect("4 bytes")) != VRR_COMMIT_TAG
            || self.node.status().leader != Some(member_identity(from))
        {
            return;
        }
        self.leader_timeout.rearm(now, self.rng.unit());
    }

    fn heartbeat_op(&mut self, now: u64) {
        let status = self.node.status();
        if status.state != STATE_NORMAL
            || !own_leader(&status, self.own_id)
            || status.config_era != status.era
            || now.saturating_sub(self.last_leader_commit_ms) < self.heartbeat_ms
        {
            return;
        }
        self.heartbeat_request_num += 1;
        let mid = Uuid::new_v4();
        let json = format!(
            "{{\"op\":\"get\",\"message_id\":\"{mid}\",\"client_id\":{},\"request_num\":{},\
             \"lock_id\":{HEARTBEAT_LOCK_ID}}}",
            HEARTBEAT_CLIENT_BASE + self.own_id as u64,
            self.heartbeat_request_num
        );
        self.send_driver(self.own_id, CHAN_CLIENT_OP, json.as_bytes());
    }

    fn timers(&mut self, now: u64) {
        let status = self.node.status();
        let seen_leader = status
            .leader
            .and_then(|leader| u32::try_from(leader.0).ok())
            .unwrap_or(u32::MAX);
        if seen_leader != self.last_seen_leader {
            self.last_seen_leader = seen_leader;
            self.note(&format!(
                "leader leader={} era={} view={}",
                leader_text(&status),
                status.era,
                status.view
            ));
            self.rearm_election_wait(now);
        }
        if now.saturating_sub(self.last_heartbeat) >= self.heartbeat_ms {
            self.last_heartbeat = now;
            let _ = self.node.idle();
            self.flush_outputs(now);
            self.heartbeat_op(now);
        }
        self.leader_timeout_step(now);
        if status.state == STATE_NORMAL && own_leader(&status, self.own_id) {
            self.leader_since = now;
        } else {
            let wait = self.election_wait();
            if now.saturating_sub(self.leader_since) >= wait {
                self.leader_since = now;
                let _ = self.node.leader_timeout();
                self.flush_outputs(now);
            }
        }
        if status.state == STATE_RECOVERING
            && now.saturating_sub(self.last_recovery) >= self.recovery_ms
        {
            self.last_recovery = now;
            let _ = self.node.recover();
            self.flush_outputs(now);
        }
        if now.saturating_sub(self.last_status_note) >= 2000 {
            self.last_status_note = now;
            let voting = u32::from(self.node.voting_weight().unwrap_or(0) > 0);
            self.note(&format!(
                "status state={} leader={} era={} view={} config_era={} voting={voting}",
                lunet_advisory_lock::replication_state_name(status.state),
                leader_text(&status),
                status.era,
                status.view,
                status.config_era
            ));
        }
    }

    fn flush_outputs(&mut self, now: u64) {
        while let Some(out) = self.node.next_output() {
            if out.kind == OUTPUT_SEND {
                let status = self.node.status();
                let payload = if status.state == STATE_NORMAL
                    && own_leader(&status, self.own_id)
                    && out.bytes.len() >= 21
                    && u32::from_be_bytes(out.bytes[0..4].try_into().expect("4 bytes"))
                        == VRR_COMMIT_TAG
                {
                    self.last_leader_commit_ms = now;
                    out.bytes.clone()
                } else {
                    out.bytes.clone()
                };
                self.send_driver(
                    u32::try_from(out.to.0)
                        .expect("harness identities are the descriptor transport ids"),
                    CHAN_VRR,
                    &payload,
                );
            } else if out.kind == OUTPUT_REPLY {
                self.send_driver(0, CHAN_CLIENT, &out.bytes);
            }
        }
    }

    fn send_driver(&mut self, peer: u32, chan: u8, rest: &[u8]) {
        if self.driver.is_none() {
            self.ensure_driver();
        }
        if let Some((stream, out)) = self.driver.as_mut() {
            let body = frame_body(peer, chan, rest);
            let _ = out.enqueue(&body);
            let (_, pending) = out.flush(stream);
            let _ = pending;
        }
    }
}

#[derive(Clone)]
pub struct ClusterConfig {
    pub run_dir: PathBuf,
    pub members: Vec<(u32, String)>,
    pub boot: Vec<u32>,
    pub clients: Vec<(String, u32)>,
    pub node_bin: Option<PathBuf>,
    pub heartbeat_ms: u64,
    pub election_ms: u64,
    pub leader_timeout_min_ms: u64,
    pub leader_timeout_max_ms: u64,
    pub lock_id: u64,
    pub lease_ms: u64,
    pub probe_floor_ms: u64,
    pub renew_fraction: f64,
    pub client_id_base: u64,
    pub op_deadline_ms: u64,
}

impl ClusterConfig {
    pub fn new(run_dir: PathBuf, members: Vec<(u32, String)>, boot: Vec<u32>) -> Self {
        Self {
            run_dir,
            members,
            boot,
            clients: Vec::new(),
            node_bin: None,
            heartbeat_ms: 10,
            election_ms: 1000,
            leader_timeout_min_ms: 3000,
            leader_timeout_max_ms: 5000,
            lock_id: 0x0DDBA12,
            lease_ms: 500,
            probe_floor_ms: 1000,
            renew_fraction: 0.5,
            client_id_base: 800_000,
            op_deadline_ms: 1000,
        }
    }

    pub fn with_clients(mut self, clients: Vec<(String, u32)>) -> Self {
        self.clients = clients;
        self
    }

    pub fn with_node_bin(mut self, bin: PathBuf) -> Self {
        self.node_bin = Some(bin);
        self
    }
}

struct ClientState {
    name: String,
    node: u32,
    contender: Option<Contender>,
    pending: Option<([u8; 16], Option<Action>, u64)>,
    raw_replies: Vec<(Value, u64)>,
    running: bool,
    ops: Vec<String>,
    error_replies: u64,
}

struct NodeSlot {
    request_path: PathBuf,
    request: Option<(UnixStream, OutBuf)>,
    out: Option<(UnixStream, FrameBuf)>,
    child: Option<Child>,
}

pub struct Cluster {
    pub config: ClusterConfig,
    trace: File,
    pub lines: Vec<String>,
    nodes: HashMap<u32, NodeSlot>,
    names: HashMap<u32, String>,
    threads: Vec<std::thread::JoinHandle<()>>,
    listener: UnixListener,
    incoming: Vec<(UnixStream, FrameBuf)>,
    clients: HashMap<String, ClientState>,
    stops: Vec<Arc<AtomicBool>>,
    pub rtt_violations: Vec<String>,
    pub max_driver_hop_us: u128,
    pub max_hop_detail: String,
    pub hops_total: u64,
    pub hops_over_budget: u64,
    closed: bool,
}

impl Cluster {
    fn record(&mut self, from: &str, to: &str, payload: &str) {
        let line = format!("{from},{to},{payload}");
        let _ = writeln!(self.trace, "{line}");
        let _ = self.trace.flush();
        self.lines.push(line);
    }

    fn node_tag(&self, id: u32) -> String {
        self.names
            .get(&id)
            .cloned()
            .unwrap_or_else(|| format!("node{id}"))
    }

    fn marker(&mut self, event: &str, fields: &str) {
        self.record(
            "driver",
            "driver",
            &format!("{{\"event\":\"{event}\",\"ts_ms\":{}{fields}}}", millis()),
        );
    }

    pub fn launch(config: ClusterConfig) -> std::io::Result<Cluster> {
        std::fs::create_dir_all(&config.run_dir)?;
        let trace = OpenOptions::new()
            .create(true)
            .append(true)
            .open(config.run_dir.join("trace.aof"))?;
        let listener_path = config.run_dir.join("driver.ud");
        let _ = std::fs::remove_file(&listener_path);
        let listener = UnixListener::bind(&listener_path)?;
        listener.set_nonblocking(true)?;
        let mut nodes = HashMap::new();
        let mut stops = Vec::new();
        let mut threads = Vec::new();
        for id in &config.boot {
            let request_path = config.run_dir.join(format!("node{id}.ud"));
            let options = NodeOptions {
                name: node_name(&config, *id),
                members: config.members.clone(),
                state: config.run_dir.join(format!("node{id}.state")),
                request_path: request_path.clone(),
                driver_path: listener_path.clone(),
                log_path: Some(config.run_dir.join(format!("node{id}.log"))),
                heartbeat_ms: config.heartbeat_ms,
                election_ms: config.election_ms,
                recovery_ms: 1000,
                leader_timeout_min_ms: config.leader_timeout_min_ms,
                leader_timeout_max_ms: config.leader_timeout_max_ms,
            };
            let slot = match &config.node_bin {
                None => {
                    let mut host = NodeHost::bind(options)?;
                    let stop = Arc::new(AtomicBool::new(false));
                    let stop_loop = Arc::clone(&stop);
                    let handle = std::thread::spawn(move || host.run(&stop_loop));
                    threads.push(handle);
                    stops.push(stop);
                    NodeSlot {
                        request_path,
                        request: None,
                        out: None,
                        child: None,
                    }
                }
                Some(bin) => {
                    let child = std::process::Command::new(bin)
                        .arg("--name")
                        .arg(node_name(&config, *id))
                        .arg("--members")
                        .arg(
                            config
                                .members
                                .iter()
                                .map(|(id, name)| format!("{id}:{name}"))
                                .collect::<Vec<_>>()
                                .join(","),
                        )
                        .arg("--request")
                        .arg(&request_path)
                        .arg("--driver")
                        .arg(&listener_path)
                        .arg("--state")
                        .arg(config.run_dir.join(format!("node{id}.state")))
                        .arg("--log")
                        .arg(config.run_dir.join(format!("node{id}.log")))
                        .arg("--heartbeat-ms")
                        .arg(config.heartbeat_ms.to_string())
                        .arg("--election-ms")
                        .arg(config.election_ms.to_string())
                        .spawn()
                        .map_err(|e| {
                            std::io::Error::other(format!("node{id} spawn failed: {e}"))
                        })?;
                    NodeSlot {
                        request_path,
                        request: None,
                        out: None,
                        child: Some(child),
                    }
                }
            };
            nodes.insert(*id, slot);
        }
        let mut clients = HashMap::new();
        for (index, (name, node)) in config.clients.iter().enumerate() {
            let contender = (!name.starts_with("probe")).then(|| {
                Contender::new(
                    ContenderConfig {
                        lock_id: config.lock_id,
                        client_id: config.client_id_base + (index as u64 + 1) * 2,
                        lease_ms: config.lease_ms,
                        renew_fraction: config.renew_fraction,
                        probe_floor_ms: config.probe_floor_ms,
                    },
                    millis() ^ ((index as u64 + 1) * 0x9E3779B9) ^ 0x5EED,
                )
            });
            clients.insert(
                name.clone(),
                ClientState {
                    name: name.clone(),
                    node: *node,
                    contender,
                    pending: None,
                    raw_replies: Vec::new(),
                    running: false,
                    ops: Vec::new(),
                    error_replies: 0,
                },
            );
        }
        let names: HashMap<u32, String> = config.members.iter().cloned().collect();
        Ok(Cluster {
            config,
            trace,
            lines: Vec::new(),
            nodes,
            names,
            threads,
            listener,
            incoming: Vec::new(),
            clients,
            stops,
            rtt_violations: Vec::new(),
            max_driver_hop_us: 0,
            max_hop_detail: String::new(),
            hops_total: 0,
            hops_over_budget: 0,
            closed: false,
        })
    }

    pub fn poll(&mut self, now: u64) {
        self.accept_out();
        self.connect_all_requests();
        self.drain_out(now);
        self.tick_clients(now);
    }

    fn connect_all_requests(&mut self) {
        let ids: Vec<u32> = self.nodes.keys().copied().collect();
        for id in ids {
            let Some(slot) = self.nodes.get_mut(&id) else {
                continue;
            };
            if slot.request.is_some() || !slot.request_path.exists() {
                continue;
            }
            if let Ok(stream) = UnixStream::connect(&slot.request_path) {
                let _ = stream.set_nonblocking(true);
                slot.request = Some((stream, OutBuf::new()));
            }
        }
    }

    fn accept_out(&mut self) {
        while let Ok((stream, _)) = self.listener.accept() {
            let _ = stream.set_nonblocking(true);
            self.incoming.push((stream, FrameBuf::new()));
        }
        let mut identified: Vec<(u32, Vec<Vec<u8>>, UnixStream, FrameBuf)> = Vec::new();
        let mut remaining: Vec<(UnixStream, FrameBuf)> = Vec::new();
        for (mut stream, mut buf) in self.incoming.drain(..) {
            let mut ident = None;
            let mut rest_frames = Vec::new();
            match buf.poll(&mut stream) {
                Ok(frames) => {
                    for frame in frames {
                        if frame.len() >= 5 && frame_chan(&frame) == CHAN_IDENT {
                            ident = Some(frame_peer(&frame));
                        } else {
                            rest_frames.push(frame);
                        }
                    }
                }
                Err(_) => continue,
            }
            match ident {
                Some(id) => identified.push((id, rest_frames, stream, buf)),
                None => remaining.push((stream, buf)),
            }
        }
        self.incoming = remaining;
        for (id, frames, stream, buf) in identified {
            if let Some(slot) = self.nodes.get_mut(&id) {
                slot.out = Some((stream, buf));
            }
            for payload in frames {
                if payload.len() < 5 {
                    continue;
                }
                let peer = frame_peer(&payload);
                let chan = frame_chan(&payload);
                let rest = frame_rest(&payload).to_vec();
                self.handle_node_frame(id, peer, chan, &rest, millis());
            }
        }
    }

    fn drain_out(&mut self, now: u64) {
        let ids: Vec<u32> = self.nodes.keys().copied().collect();
        for id in ids {
            let frames = {
                let Some(slot) = self.nodes.get_mut(&id) else {
                    continue;
                };
                let Some((stream, buf)) = slot.out.as_mut() else {
                    continue;
                };
                match buf.poll(stream) {
                    Ok(frames) => frames,
                    Err(_) => {
                        slot.out = None;
                        continue;
                    }
                }
            };
            for payload in frames {
                if payload.len() < 5 {
                    continue;
                }
                let peer = frame_peer(&payload);
                let chan = frame_chan(&payload);
                let rest = frame_rest(&payload).to_vec();
                self.handle_node_frame(id, peer, chan, &rest, now);
            }
        }
    }

    fn handle_node_frame(&mut self, from: u32, peer: u32, chan: u8, rest: &[u8], now: u64) {
        let started = std::time::Instant::now();
        match chan {
            CHAN_VRR | CHAN_APP => {
                let payload = payload_json(chan, rest, now);
                let from_name = self.node_tag(from);
                let to_name = self.node_tag(peer);
                self.record(&from_name, &to_name, &payload);
                if chan == CHAN_APP && !rest.is_empty() && rest[0] == FORWARD_NOT_LEADER {
                    self.deliver_not_leader(from, rest, now);
                } else {
                    let body = frame_body(from, chan, rest);
                    if let Some(slot) = self.nodes.get_mut(&peer) {
                        if let Some((stream, out)) = slot.request.as_mut() {
                            let _ = out.enqueue(&body);
                            let _ = out.flush(stream);
                        }
                    } else {
                        self.record(
                            "driver",
                            "driver",
                            &format!("{{\"event\":\"drop\",\"to\":\"{}\"}}", self.node_tag(peer)),
                        );
                    }
                }
            }
            CHAN_CLIENT => {
                let text = String::from_utf8_lossy(rest).into_owned();
                self.deliver_client_reply(from, &text, now);
            }
            CHAN_CLIENT_OP => {
                let text = String::from_utf8_lossy(rest).into_owned();
                let cid = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("client_id").and_then(|v| v.as_u64()))
                    .unwrap_or(0);
                self.record(&format!("beef-{cid}"), &self.node_tag(from), &text);
                let body = frame_body(from, CHAN_CLIENT, rest);
                if let Some(slot) = self.nodes.get_mut(&from)
                    && let Some((stream, out)) = slot.request.as_mut()
                {
                    let _ = out.enqueue(&body);
                    let _ = out.flush(stream);
                }
            }
            _ => {}
        }
        let elapsed = started.elapsed().as_micros();
        self.hops_total += 1;
        if elapsed > 1000 {
            self.hops_over_budget += 1;
        }
        if elapsed > self.max_driver_hop_us {
            self.max_driver_hop_us = elapsed;
            self.max_hop_detail = format!("chan={chan} peer={peer} len={}", rest.len());
        }
    }

    fn deliver_not_leader(&mut self, from: u32, rest: &[u8], now: u64) {
        if rest.len() < 17 {
            return;
        }
        let mut mid = [0u8; 16];
        mid.copy_from_slice(&rest[1..17]);
        let text = "{\"error\":\"not_leader\"}";
        let Some((client, action, issued)) = self.take_pending(mid) else {
            self.record(
                &self.node_tag(from),
                "driver",
                "{\"event\":\"unclaimed_not_leader\"}",
            );
            return;
        };
        self.record(&self.node_tag(from), &client, text);
        let rtt = now.saturating_sub(issued);
        if rtt > 10 {
            self.rtt_violations
                .push(format!("client={client} op=not_leader rtt_ms={rtt}"));
        }
        if let Some(state) = self.clients.get_mut(&client) {
            state.error_replies += 1;
            if let (Some(action), Some(contender)) = (action, state.contender.as_mut()) {
                let follow = contender.absorb(now, &action, Some(&json!({"error": "not_leader"})));
                if let Some(next) = follow {
                    self.issue_action(&client, next, now);
                }
            }
        }
    }

    fn take_pending(&mut self, mid: [u8; 16]) -> Option<(String, Option<Action>, u64)> {
        let mut found = None;
        for (name, state) in self.clients.iter_mut() {
            if let Some((pending_mid, action, issued)) = &state.pending
                && *pending_mid == mid
            {
                found = Some((name.clone(), action.clone(), *issued));
                break;
            }
        }
        if found.is_some() {
            for state in self.clients.values_mut() {
                if let Some((pending_mid, _, _)) = &state.pending
                    && *pending_mid == mid
                {
                    state.pending = None;
                    break;
                }
            }
        }
        found
    }

    fn deliver_client_reply(&mut self, from: u32, text: &str, now: u64) {
        let reply: Value = serde_json::from_str(text).unwrap_or(Value::Null);
        let mid = reply
            .get("message_id")
            .and_then(|v| v.as_str())
            .and_then(uuid_bytes);
        let Some(mid) = mid else {
            self.record(
                &self.node_tag(from),
                "driver",
                "{\"event\":\"reply_without_message_id\"}",
            );
            return;
        };
        let Some((client, action, issued)) = self.take_pending(mid) else {
            let cid = reply.get("client_id").and_then(|v| v.as_u64()).unwrap_or(0);
            self.record(&self.node_tag(from), &format!("beef-{cid}"), text);
            return;
        };
        self.record(&self.node_tag(from), &client, text);
        let rtt = now.saturating_sub(issued);
        if rtt > 10 {
            self.rtt_violations.push(format!(
                "client={client} op={} rtt_ms={rtt} mid={}",
                action.as_ref().map(|a| a.op).unwrap_or("raw"),
                Uuid::from_bytes(mid)
            ));
        }
        let mut follow = None;
        if let Some(state) = self.clients.get_mut(&client) {
            if reply.get("error").is_some() {
                state.error_replies += 1;
            }
            match (&action, &mut state.contender) {
                (Some(action), Some(contender)) => {
                    follow = contender.absorb(now, action, Some(&reply));
                }
                _ => state.raw_replies.push((reply.clone(), rtt)),
            }
        }
        if let Some(next) = follow {
            self.issue_action(&client, next, now);
        }
    }

    fn issue_action(&mut self, client: &str, action: Action, now: u64) {
        let (node, text, mid, op, body) = {
            let Some(state) = self.clients.get_mut(client) else {
                return;
            };
            let body = frame_body(0, CHAN_CLIENT, action.request.as_bytes());
            (
                state.node,
                action.request.clone(),
                action.message_id,
                action.op.to_string(),
                body,
            )
        };
        self.record(client, &self.node_tag(node), &text);
        if let Some(state) = self.clients.get_mut(client) {
            state.ops.push(op);
            state.pending = Some((mid, Some(action), now));
        }
        if let Some(slot) = self.nodes.get_mut(&node)
            && let Some((stream, out)) = slot.request.as_mut()
        {
            let _ = out.enqueue(&body);
            let _ = out.flush(stream);
        }
    }

    pub fn raw_issue(&mut self, client: &str, json_text: &str) -> Result<(), String> {
        let now = millis();
        let (node, mid, body) = {
            let Some(state) = self.clients.get_mut(client) else {
                return Err(format!("no client {client}"));
            };
            let mid = message_id_of(json_text).ok_or("verb without message_id")?;
            (
                state.node,
                mid,
                frame_body(0, CHAN_CLIENT, json_text.as_bytes()),
            )
        };
        self.record(client, &self.node_tag(node), json_text);
        if let Some(state) = self.clients.get_mut(client) {
            state.pending = Some((mid, None, now));
        }
        if let Some(slot) = self.nodes.get_mut(&node)
            && let Some((stream, out)) = slot.request.as_mut()
        {
            let _ = out.enqueue(&body);
            let _ = out.flush(stream);
        }
        Ok(())
    }

    pub fn raw_replies(&mut self, client: &str) -> Vec<(Value, u64)> {
        self.clients
            .get_mut(client)
            .map(|s| std::mem::take(&mut s.raw_replies))
            .unwrap_or_default()
    }

    fn tick_clients(&mut self, now: u64) {
        let names: Vec<String> = self.clients.keys().cloned().collect();
        for name in names {
            let mut action = None;
            {
                let state = self.clients.get_mut(&name).expect("client state");
                let Some(contender) = state.contender.as_mut() else {
                    continue;
                };
                if state.running != (contender.mode() == Mode::On) {
                    let gate = contender.gate();
                    if state.running {
                        client_gate::start(gate, now);
                    } else {
                        client_gate::stop(gate, now);
                    }
                }
                let overdue = state.pending.as_ref().is_some_and(|(_, _, issued)| {
                    now.saturating_sub(*issued) >= self.config.op_deadline_ms
                });
                if overdue {
                    let (_, pending_action, _) = state.pending.take().expect("overdue pending");
                    if let Some(pending_action) = pending_action {
                        let follow = contender.absorb(now, &pending_action, None);
                        action = follow;
                    }
                }
                if action.is_none() && state.pending.is_none() {
                    action = contender.next_action(now);
                }
            }
            if let Some(action) = action {
                self.issue_action(&name, action, now);
            }
        }
    }

    pub fn client_start(&mut self, client: &str) {
        self.marker("start", &format!(",\"client\":\"{client}\""));
        if let Some(state) = self.clients.get_mut(client) {
            state.running = true;
        }
    }

    pub fn client_pause(&mut self, client: &str) {
        self.marker("pause", &format!(",\"client\":\"{client}\""));
        if let Some(state) = self.clients.get_mut(client) {
            state.running = false;
            if let Some(contender) = state.contender.as_mut() {
                client_gate::stop(contender.gate(), millis());
            }
        }
        for state in self.clients.values_mut() {
            if state.name == client {
                state.pending = None;
            }
        }
    }

    pub fn client_holder(&self, client: &str) -> Option<String> {
        self.clients
            .get(client)
            .and_then(|s| s.contender.as_ref())
            .map(|c| c.holder().to_string())
    }

    pub fn client_ops(&self, client: &str) -> &[String] {
        self.clients
            .get(client)
            .map(|s| s.ops.as_slice())
            .unwrap_or(&[])
    }

    pub fn wait_until(&mut self, timeout_ms: u64, predicate: impl Fn(&[String]) -> bool) -> bool {
        let deadline = millis() + timeout_ms;
        loop {
            self.poll(millis());
            if predicate(&self.lines) {
                return true;
            }
            if millis() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn trace_tail(&self, count: usize) -> String {
        self.lines
            .iter()
            .rev()
            .take(count)
            .rev()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn node_name(config: &ClusterConfig, id: u32) -> String {
    config
        .members
        .iter()
        .find(|(mid, _)| *mid == id)
        .map(|(_, name)| name.clone())
        .unwrap_or_else(|| format!("node{id}"))
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        for stop in &self.stops {
            stop.store(true, Ordering::Relaxed);
        }
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
        for (_, mut slot) in self.nodes.drain() {
            if let Some(child) = slot.child.as_mut() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

pub struct Verdict {
    pub name: String,
    pub pass: bool,
    pub detail: String,
}

fn verdict(name: &str, pass: bool, detail: String) -> Verdict {
    Verdict {
        name: name.to_string(),
        pass,
        detail,
    }
}

pub fn print_verdicts(verdicts: &[Verdict]) -> bool {
    let mut all = true;
    for v in verdicts {
        println!(
            "[{}] {} — {}",
            if v.pass { "pass" } else { "fail" },
            v.name,
            v.detail
        );
        all &= v.pass;
    }
    all
}

pub struct TraceLine<'a> {
    pub from: &'a str,
    pub to: &'a str,
    pub json: Value,
}

pub fn parse_line(line: &str) -> Option<TraceLine<'_>> {
    let mut parts = line.splitn(3, ',');
    let from = parts.next()?;
    let to = parts.next()?;
    let json: Value = serde_json::from_str(parts.next()?).ok()?;
    Some(TraceLine { from, to, json })
}

fn grants(lines: &[String], to: &str) -> Vec<(u64, String)> {
    lines
        .iter()
        .filter_map(|line| parse_line(line))
        .filter(|l| l.to == to)
        .filter(|l| l.json.get("op").and_then(|v| v.as_str()) == Some("set"))
        .filter(|l| l.json.get("granted").and_then(|v| v.as_bool()) == Some(true))
        .filter_map(|l| {
            let executed = l.json.get("executed_at").and_then(|v| v.as_u64())?;
            let holder = l
                .json
                .get("lease")
                .and_then(|lease| lease.get("holder"))
                .and_then(|v| v.as_str())?
                .to_string();
            Some((executed, holder))
        })
        .collect()
}

fn get_replies(lines: &[String], to: &str) -> Vec<u64> {
    lines
        .iter()
        .filter_map(|line| parse_line(line))
        .filter(|l| l.to == to)
        .filter(|l| l.json.get("op").and_then(|v| v.as_str()) == Some("get"))
        .filter_map(|l| l.json.get("executed_at").and_then(|v| v.as_u64()))
        .collect()
}

fn view_change_count(lines: &[String]) -> usize {
    lines
        .iter()
        .filter_map(|line| parse_line(line))
        .filter(|l| l.from.starts_with("node") && l.to.starts_with("node"))
        .filter(|l| matches!(l.json.get("tag").and_then(|v| v.as_u64()), Some(5..=7)))
        .count()
}

fn leader_view_window(lines: &[String]) -> bool {
    let views: Vec<u64> = lines
        .iter()
        .filter_map(|line| parse_line(line))
        .filter(|l| l.from.starts_with("node") && l.to.starts_with("node"))
        .filter(|l| l.json.get("tag").and_then(|v| v.as_u64()) == Some(4))
        .filter_map(|l| l.json.get("view").and_then(|v| v.as_u64()))
        .collect();
    match (views.first(), views.last()) {
        (Some(first), Some(last)) => last <= first,
        _ => true,
    }
}

fn max_commit_gap(lines: &[String]) -> Option<u64> {
    let mut stamps: Vec<u64> = lines
        .iter()
        .filter_map(|line| parse_line(line))
        .filter(|l| l.json.get("tag").and_then(|v| v.as_u64()) == Some(4))
        .filter_map(|l| l.json.get("received_at_ms").and_then(|v| v.as_u64()))
        .collect();
    if stamps.is_empty() {
        return None;
    }
    stamps.sort_unstable();
    stamps.dedup();
    let mut max_gap = 0;
    for pair in stamps.windows(2) {
        max_gap = max_gap.max(pair[1] - pair[0]);
    }
    Some(max_gap)
}

pub fn stage1(mut cluster: Cluster) -> Vec<Verdict> {
    let mut out = Vec::new();
    let ready = cluster.wait_until(5000, |lines| {
        lines.iter().any(|l| l.starts_with("node44,beef-"))
    });
    out.push(verdict(
        "stage1: node boots and serves over UDS",
        ready,
        if ready {
            "heartbeat GET loop observed".into()
        } else {
            "no heartbeat GET reply within 5s; tail:\n".to_string() + &cluster.trace_tail(8)
        },
    ));

    let mid = Uuid::new_v4();
    let get = format!(
        "{{\"op\":\"get\",\"message_id\":\"{mid}\",\"client_id\":900001,\"request_num\":1,\
         \"lock_id\":14531090}}"
    );
    let _ = cluster.raw_issue("probe1", &get);
    let got = cluster.wait_until(1000, |lines| {
        lines.iter().any(|l| l.starts_with("node44,probe1,{"))
    });
    let replies = cluster.raw_replies("probe1");
    let get_reply = replies.first().map(|(v, _)| v.clone());
    let shape_ok = got
        && get_reply.as_ref().is_some_and(|r| {
            r.get("op").and_then(|v| v.as_str()) == Some("get")
                && r.get("executed_at").and_then(|v| v.as_u64()).is_some()
                && r.get("lease").map(|l| l.is_null()).unwrap_or(false)
        });
    let rtt = replies.first().map(|(_, rtt)| *rtt).unwrap_or(u64::MAX);
    out.push(verdict(
        "stage1: GET reply shape",
        shape_ok,
        format!("reply={get_reply:?} rtt_ms={rtt}"),
    ));
    out.push(verdict(
        "stage1: GET inside the 10 ms bucket",
        rtt <= 10,
        format!("rtt_ms={rtt}"),
    ));

    let holder = Uuid::new_v4();
    let mid = Uuid::new_v4();
    let set = format!(
        "{{\"op\":\"set\",\"message_id\":\"{mid}\",\"client_id\":900001,\"request_num\":2,\
         \"lock_id\":14531090,\"lease\":{{\"lease_id\":1,\"holder\":\"{holder}\",\
         \"lease_ms\":500}}}}"
    );
    let _ = cluster.raw_issue("probe1", &set);
    let got = cluster.wait_until(1000, |lines| cluster_lines_granted(lines, "probe1"));
    let replies = cluster.raw_replies("probe1");
    let set_reply = replies.first().map(|(v, _)| v.clone());
    let set_ok = got
        && set_reply.as_ref().is_some_and(|r| {
            r.get("granted").and_then(|v| v.as_bool()) == Some(true)
                && r.get("lease")
                    .and_then(|lease| lease.get("holder"))
                    .and_then(|v| v.as_str())
                    == Some(holder.to_string().as_str())
        });
    out.push(verdict(
        "stage1: SET granted and echoed",
        set_ok,
        format!("reply={set_reply:?}"),
    ));

    let mut bad = 0;
    for line in &cluster.lines {
        if parse_line(line).is_none() {
            bad += 1;
        }
    }
    out.push(verdict(
        "stage1: trace line shape from,to,json",
        bad == 0 && !cluster.lines.is_empty(),
        format!("lines={} malformed={bad}", cluster.lines.len()),
    ));
    out
}

fn cluster_lines_granted(lines: &[String], to: &str) -> bool {
    !grants(lines, to).is_empty()
}

pub fn stage2(mut cluster: Cluster) -> Vec<Verdict> {
    let mut out = Vec::new();
    let ready = cluster.wait_until(8000, |lines| {
        lines.iter().filter_map(|l| parse_line(l)).any(|l| {
            l.from.starts_with("node")
                && l.to.starts_with("node")
                && l.json.get("tag").and_then(|v| v.as_u64()) == Some(4)
        })
    });
    out.push(verdict(
        "stage2: two-node quorum stabilizes",
        ready,
        if ready {
            "leader Commit stream observed".into()
        } else {
            "no Commit within 8s; tail:\n".to_string() + &cluster.trace_tail(8)
        },
    ));
    if !ready {
        return out;
    }
    cluster.max_driver_hop_us = 0;
    cluster.max_hop_detail.clear();
    let settle_at = millis();
    while millis() < settle_at + 300 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }

    cluster.client_start("client1");
    let held = cluster.wait_until(3000, |lines| !grants(lines, "client1").is_empty());
    let holder = cluster.client_holder("client1");
    out.push(verdict(
        "stage2: polite contender acquires the lock",
        held && holder.is_some(),
        format!("holder={holder:?} tail:\n{}", cluster.trace_tail(6)),
    ));
    let held_at = millis();
    while millis() < held_at + 700 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let renewals = grants(&cluster.lines, "client1").len();
    out.push(verdict(
        "stage2: holder renews on the ~250 ms cadence",
        renewals >= 2,
        format!("granted_sets={renewals} in 700ms window"),
    ));

    let before = cluster.lines.len();
    cluster.client_start("client2");
    let probe_at = millis();
    while millis() < probe_at + 2000 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let window: Vec<String> = cluster.lines[before..].to_vec();
    let client2_gets = get_replies(&window, "client2");
    let client2_grants = grants(&window, "client2");
    let gaps: Vec<u64> = client2_gets.windows(2).map(|w| w[1] - w[0]).collect();
    let min_gap = gaps.iter().copied().min().unwrap_or(u64::MAX);
    let errors = window
        .iter()
        .filter_map(|l| parse_line(l))
        .filter(|l| l.to == "client2")
        .filter(|l| l.json.get("error").is_some())
        .count();
    out.push(verdict(
        "stage2: third client probes politely (gap >= 900 ms)",
        !client2_gets.is_empty() && min_gap >= 900,
        format!("gets={} min_gap_ms={min_gap}", client2_gets.len()),
    ));
    out.push(verdict(
        "stage2: third client never steals nor errors",
        client2_grants.is_empty() && errors == 0,
        format!("grants={} errors={errors}", client2_grants.len()),
    ));
    let stripped = |text: &Option<String>| {
        text.as_ref()
            .map(|h| h.replace('-', ""))
            .unwrap_or_default()
    };
    let holder_after = grants(&cluster.lines, "client1")
        .last()
        .map(|(_, holder)| holder.clone());
    out.push(verdict(
        "stage2: holder unchanged across the join",
        stripped(&holder_after) == stripped(&holder),
        format!("holder={holder_after:?}"),
    ));
    let storms = view_change_count(&window);
    out.push(verdict(
        "stage2: no silence storms (zero view-change fences)",
        storms == 0,
        format!("view_change_frames={storms}"),
    ));
    let over_pct = 100 * cluster.hops_over_budget / cluster.hops_total.max(1);
    out.push(verdict(
        "stage2: driver hop budget <= 1 ms at p99",
        over_pct <= 1,
        format!(
            "hops={} over_1ms={} ({over_pct}%) max_hop_us={} detail={}",
            cluster.hops_total,
            cluster.hops_over_budget,
            cluster.max_driver_hop_us,
            cluster.max_hop_detail
        ),
    ));
    out
}

pub fn stage3(mut cluster: Cluster) -> Vec<Verdict> {
    let mut out = Vec::new();
    let ready = cluster.wait_until(8000, |lines| {
        lines.iter().filter_map(|l| parse_line(l)).any(|l| {
            l.from.starts_with("node")
                && l.to.starts_with("node")
                && l.json.get("tag").and_then(|v| v.as_u64()) == Some(4)
        })
    });
    out.push(verdict(
        "stage3: three-node quorum stabilizes",
        ready,
        if ready {
            "leader Commit stream observed".into()
        } else {
            "no Commit within 8s; tail:\n".to_string() + &cluster.trace_tail(8)
        },
    ));
    if !ready {
        return out;
    }
    cluster.max_driver_hop_us = 0;
    cluster.max_hop_detail.clear();
    cluster.client_start("client1");
    let held = cluster.wait_until(3000, |lines| !grants(lines, "client1").is_empty());
    let holder1 = cluster.client_holder("client1");
    out.push(verdict(
        "stage3: first contender acquires",
        held && holder1.is_some(),
        format!("holder={holder1:?}"),
    ));
    let held_at = millis();
    while millis() < held_at + 700 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    cluster.client_start("client2");
    cluster.client_start("client3");
    let probe_at = millis();
    while millis() < probe_at + 1500 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let others_held = !grants(&cluster.lines, "client2").is_empty()
        || !grants(&cluster.lines, "client3").is_empty();
    out.push(verdict(
        "stage3: followers probe politely, holder stands",
        !others_held,
        format!(
            "client2_grants={} client3_grants={}",
            grants(&cluster.lines, "client2").len(),
            grants(&cluster.lines, "client3").len()
        ),
    ));

    let anchor = millis();
    cluster.client_pause("client1");
    let successors: Vec<&str> = vec!["client2", "client3"];
    let took = cluster.wait_until(3000, |lines| {
        successors.iter().any(|c| !grants(lines, c).is_empty())
    });
    let mut takeover_ms: Option<u64> = None;
    let mut successor_holder: Option<String> = None;
    for client in &successors {
        if let Some((executed, holder)) = grants(&cluster.lines, client).last() {
            takeover_ms = Some(executed.saturating_sub(anchor));
            successor_holder = Some(holder.clone());
            break;
        }
    }
    let takeover_ok = took
        && takeover_ms.is_some_and(|ms| (300..=2500).contains(&ms))
        && successor_holder
            .as_ref()
            .is_some_and(|h| holder1.as_deref() != Some(h.replace('-', "").as_str()));
    out.push(verdict(
        "stage3: PAUSE-holder takeover (successor acquires)",
        takeover_ok,
        format!(
            "takeover_ms={takeover_ms:?} successor={successor_holder:?} \
             bound=[300,2500] tail:\n{}",
            cluster.trace_tail(6)
        ),
    ));

    let before = cluster.lines.len();
    let ops_before = cluster.client_ops("client1").len();
    cluster.client_start("client1");
    let reenter_at = millis();
    while millis() < reenter_at + 1500 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let reentered = cluster.lines.len();
    let ops = cluster.client_ops("client1");
    let first_after = ops.get(ops_before).map(|s| s.as_str());
    let re_grants = grants(&cluster.lines[before..], "client1");
    out.push(verdict(
        "stage3: re-entry probes first, never blind-BUMPs",
        first_after == Some("get"),
        format!("first_op_after_resume={first_after:?}"),
    ));
    out.push(verdict(
        "stage3: re-entered contender does not steal",
        re_grants.is_empty(),
        format!("grants_after_resume={}", re_grants.len()),
    ));

    out.push(verdict(
        "stage3: RTT bucket respected (violations <= 5 of the 10 ms bucket)",
        cluster.rtt_violations.len() <= 5,
        format!("violations={:?}", cluster.rtt_violations),
    ));
    let over_pct = 100 * cluster.hops_over_budget / cluster.hops_total.max(1);
    out.push(verdict(
        "stage3: driver hop budget <= 1 ms at p99",
        over_pct <= 1,
        format!(
            "hops={} over_1ms={} ({over_pct}%) max_hop_us={} detail={}",
            cluster.hops_total,
            cluster.hops_over_budget,
            cluster.max_driver_hop_us,
            cluster.max_hop_detail
        ),
    ));
    let storms_window = &cluster.lines[reentered..];
    let storms = view_change_count(storms_window);
    let leader_slots = leader_view_window(storms_window);
    out.push(verdict(
        "stage3: no silence storms (zero view-change fences after re-entry settles)",
        storms == 0 && leader_slots,
        format!(
            "view_change_frames={storms} leader_stable={leader_slots} window_lines={}",
            storms_window.len()
        ),
    ));
    let gap = max_commit_gap(&cluster.lines);
    out.push(verdict(
        "stage3: heartbeat noise floor continuous",
        gap.is_some_and(|g| g <= 5 * cluster.config.heartbeat_ms),
        format!(
            "max_commit_gap_ms={gap:?} heartbeat_ms={} clock=received_at_ms",
            cluster.config.heartbeat_ms
        ),
    ));
    out
}

pub fn stage4(mut cluster: Cluster) -> Vec<Verdict> {
    let mut out = Vec::new();
    let ready = cluster.wait_until(8000, |lines| {
        lines.iter().filter_map(|l| parse_line(l)).any(|l| {
            l.from.starts_with("node")
                && l.to.starts_with("node")
                && l.json.get("tag").and_then(|v| v.as_u64()) == Some(4)
        })
    });
    out.push(verdict(
        "stage4: three-node quorum stabilizes",
        ready,
        if ready {
            "leader Commit stream observed".into()
        } else {
            "no Commit within 8s; tail:\n".to_string() + &cluster.trace_tail(8)
        },
    ));
    if !ready {
        return out;
    }
    cluster.max_driver_hop_us = 0;
    cluster.max_hop_detail.clear();

    for client in ["client1", "client2", "client3"] {
        cluster.client_start(client);
    }
    let raced = cluster.wait_until(4000, |lines| {
        ["client1", "client2", "client3"]
            .iter()
            .any(|client| !grants(lines, client).is_empty())
    });
    let winner = ["client1", "client2", "client3"]
        .iter()
        .find(|client| !grants(&cluster.lines, client).is_empty())
        .map(|client| client.to_string());
    out.push(verdict(
        "stage4: the simultaneous race installs a holder",
        raced && winner.is_some(),
        format!("winner={winner:?} tail:\n{}", cluster.trace_tail(6)),
    ));
    let Some(winner) = winner else {
        return out;
    };
    let losers: Vec<String> = ["client1", "client2", "client3"]
        .iter()
        .filter(|client| **client != winner)
        .map(|client| client.to_string())
        .collect();

    let observe_at = millis();
    while millis() < observe_at + 4000 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }

    let first_set_denied = |lines: &[String], client: &str| {
        lines
            .iter()
            .filter_map(|l| parse_line(l))
            .filter(|l| l.to == client)
            .filter(|l| l.json.get("op").and_then(|v| v.as_str()) == Some("set"))
            .filter_map(|l| l.json.get("granted").and_then(|v| v.as_bool()))
            .next()
            == Some(false)
    };
    for loser in &losers {
        out.push(verdict(
            "stage4: the lost race is denied (granted:false, the incumbent echoed)",
            first_set_denied(&cluster.lines, loser),
            format!("client={loser} ops={:?}", cluster.client_ops(loser)),
        ));
    }

    let extended_then_probed = |client: &str| {
        let ops = cluster.client_ops(client);
        ops.iter()
            .position(|op| op == "extend")
            .is_some_and(|at| ops[at + 1..].iter().any(|op| op == "get"))
    };
    for loser in &losers {
        out.push(verdict(
            "stage4: the denied contender returns to the probe cadence",
            extended_then_probed(loser),
            format!(
                "client={loser} ops={:?} (a get after an extension: the stake withdrawn, the chase re-entered as a probe)",
                cluster.client_ops(loser)
            ),
        ));
    }

    let sustain_before = cluster.lines.len();
    let sustain_at = millis();
    while millis() < sustain_at + 2000 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let sustain_lines = &cluster.lines[sustain_before..];
    let winner_granted_sets = grants(sustain_lines, &winner).len();
    let others_granted_sets: usize = losers
        .iter()
        .map(|loser| grants(sustain_lines, loser).len())
        .sum();
    out.push(verdict(
        "stage4: the holder sustains (renewals only, no rotation)",
        winner_granted_sets >= 2 && others_granted_sets == 0,
        format!(
            "winner_granted_sets={winner_granted_sets} others_granted_sets={others_granted_sets} \
             (a holder that discards its own renewals rotates every window)"
        ),
    ));

    let anchor = millis();
    cluster.client_pause(&winner);
    let successors: Vec<String> = losers.clone();
    let took = cluster.wait_until(20000, |lines| {
        successors
            .iter()
            .any(|client| !grants(lines, client).is_empty())
    });
    let successor = successors
        .iter()
        .find(|client| !grants(&cluster.lines, client).is_empty())
        .map(|client| client.to_string());
    let sets_of = |client: &str| {
        cluster
            .client_ops(client)
            .iter()
            .filter(|op| *op == "set")
            .count()
    };
    let takeover_ms = millis() - anchor;
    out.push(verdict(
        "stage4: a paused holder's lease is taken through the probe-race path",
        took && successor.is_some()
            && successor
                .as_ref()
                .is_some_and(|client| sets_of(client) >= 2),
        format!(
            "successor={successor:?} takeover_ms={takeover_ms} sets={:?}",
            successor.as_deref().map(sets_of)
        ),
    ));
    if successor.is_none() {
        return out;
    }

    let lines_before = cluster.lines.len();
    let ops_before = cluster.client_ops(&winner).len();
    cluster.client_start(&winner);
    let reenter_at = millis();
    while millis() < reenter_at + 1500 {
        cluster.poll(millis());
        std::thread::sleep(Duration::from_millis(1));
    }
    let ops = cluster.client_ops(&winner);
    let first_after = ops.get(ops_before).map(|op| op.as_str());
    let re_grants = grants(&cluster.lines[lines_before..], &winner).len();
    out.push(verdict(
        "stage4: the re-entered contender probes first and does not steal",
        first_after == Some("get") && re_grants == 0,
        format!(
            "first_op_after_resume={first_after:?} grants_after_resume={re_grants} ops_tail={:?}",
            &ops[ops_before.min(ops.len())..]
        ),
    ));
    out
}

// The harness's identity mint, pinned: the descriptor's transport id IS
// the member's opaque identity (clean boots only), and the mint
// round-trips through the u32 view the driver's addressing and the
// leader-watch key both rely on. The five hand-repeated
// `status.leader == Some(member_identity(self.own_id))` comparisons and
// the leader-format fallbacks all stand on this coincidence-by-
// construction; a consolidated own-leader predicate must keep it.
#[cfg(test)]
mod member_identity_tests {
    use super::member_identity;

    #[test]
    fn the_mint_makes_the_transport_id_the_opaque_identity() {
        for transport in [1u32, 7, 0xFFFF_FFFF] {
            let identity = member_identity(transport);
            assert_eq!(
                u128::from(transport),
                identity.0,
                "the identity is the transport id widened, with no high bits"
            );
            // The leader-watch key and the driver's addressing read the
            // identity's low word back out; the mint must survive that
            // round trip for every id the descriptor can carry.
            assert_eq!(
                u32::try_from(identity.0).expect("the minted identity fits u32"),
                transport
            );
        }
    }

    #[test]
    fn two_transports_never_share_a_minted_identity() {
        assert_ne!(member_identity(1), member_identity(2));
        assert_ne!(member_identity(0), member_identity(1));
    }
}
