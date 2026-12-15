# Architecture and operations

This service is an advisory-lock application built on
[`uvr-core`](https://github.com/UnboundedViewstampedReplication/uvr-core) (package `vrr-core`),
a sans-IO Viewstamped-Replication-Revisited core. The core is one total
function, `tick + message + state -> state + list(messages)`; the host owns
time, transport, storage, packetization, threading, and naming. The service
deliberately keeps the application protocol separate from replication:
the core orders requests; the local adapter executes only committed lock
commands and correlates their JSON replies.

## Components

```mermaid
flowchart LR
    C[Client\nTCP NDJSON] --> R1[Replica n2\nTeal/Lunet]
    R1 <-->|LAL Peer Protocol\nraw UDP| R2[Replica n1\nTeal/Lunet]
    R1 <-->|LAL Peer Protocol\nraw UDP| R3[Replica n3\nTeal/Lunet]
    R1 <--> A[Rust advisory-lock adapter]
    A <--> V[uvr-core Replica]
    A --> L[Committed lock state machine]
    A -.->|append-only binary journal| J[Event journal files]
    J --> LF[lock-feed\nREST + WebSocket]
    LF --> SPA[Console SPA]
```

The **LAL Peer Protocol** is this service's UDP framing and forwarding layer.
It is not a replacement for VRR and it does not define replication state.
Its jobs are to guard the deployment at the transport boundary and to carry
service-specific forwarding, membership-administration, membership-snapshot,
and reincarnation packets alongside opaque VRR datagrams.

The Rust adapter retains the lock state machine, the tick clock, exactly-once
reply correlation, and the durable identity marker. Teal owns sockets, TCP
framing, peer source validation, forwarding, and deterministic draining of
native output buffers. The Teal wrapper never retains a borrowed Rust pointer;
`close()` is idempotent and its LuaJIT finalizer is only a fallback.

## The deployment descriptor

A replica boots with two command-line facts: the mandatory numeric
`--cluster N`, the deployment's environment selector — written into the
marker when its state file is first created and checked against the
record on every boot — and `--descriptor PATH`, the JSONL deployment
descriptor. Each descriptor line is one flattened JSON object
`{"id":N,"system":N,"identity":"N","name":"...","host":"...",
"port":N,"genesis":true|false}`, so the file diffs and greps like a log.
Each entry's `id` is that replica's transport/address id: an
admin-assigned, sparse, never-recycled u32 naming the descriptor's
addressing row, never the protocol identity. `system` is the
sysadmin-assigned non-zero 128-bit host identifier, checked against the
marker on every boot; `identity` is the genesis life's non-zero 128-bit
protocol identity in canonical decimal-string form, shared identically by
every replica's descriptor — a recycled transport id, host identifier,
or identity would alias a superseded life or a superseded addressing row.
The descriptor lists at
least three genesis members; the genesis lines, in
line order, are the founding membership and the genesis succession sequence
(`primary(v) = order[v mod N]` in the core). A member that joined a live
cluster is appended after the genesis lines with `"genesis":false`, so the
descriptor relation between processes is a superset with the new member
appended and identical line order for shared members. Running processes
never reload the file.

## The adapter

The adapter instantiates the concrete core `Replica<SegmentedLog,
WeightedMajority>` running `Stability::Volatile`, provisioned over an empty
journal with the descriptor's genesis lines as the founding configuration.
Every input is wrapped in a `TimedInput` whose tick the adapter
stamps, planned against an atomic journal view, and published; the inert
effects the core releases are drained in the same call. A `Send { to, era,
message }` effect is encoded with the core's binary codec and queued as one
unicast datagram per destination — the core materializes fan-out as one send
per member, and the adapter routes each by its member's live identity. An `Apply { slot,
operation_id, payload }` effect is executed against the lock service, and the
adapter feeds the resulting `Input::Applied { slot }` acknowledgement back
into the core until it goes quiet.

Identity and addressing are deliberately separate. The protocol identity
is the opaque 128-bit value the core carries — the descriptor's genesis
identity for a founding member's first life, a freshly minted random
identity for every later one — and it never leaves Rust through the C ABI.
The native member buffer carries NUL-separated
`<id>:<identity>:<system>:<name>` entries in descriptor line order, with
post-genesis entries suffixed `:j`; the genesis order is the genesis
succession sequence, and the transport id is the ABI's peer address
(`receive`'s `from`, send outputs' `to`, and the leader outs all carry
transport ids; `lunet_lock_node_own_id` reports the node's own transport
id). The adapter maps each transport id to the live identity behind it —
the descriptor's identity until a committed membership says otherwise,
the replacement identity after a reincarnation or a join — and routes in
both directions. The host maps transport id to endpoint through the live
addressing tables it grows from the descriptor; a live join's system and
identity are bound to the joining member's transport row before the core
commits it, so the peers can address the new member from its first
datagram. Operation identity is the client request's 16-byte
`message_id`: the first 8 bytes become the operation id's most-significant
word and the last 8 its least-significant word, both big-endian. The operation
payload is the client JSON bytes unchanged.

Exactly-once semantics are host-side. The core never deduplicates and never
answers a proposal, so the adapter caches each executed reply by `message_id`
and replays the cached bytes for a duplicate request or a duplicated committed
operation, without re-executing the lock service. A reply output is queued
only for an operation this node proposed and still holds locally pending.

The core carries operation payloads opaque and validates none of them, so the
adapter re-checks every peer-carried operation entry — in Prepare,
DoViewChange, StartView, and NewState messages — against the
lock service before the message reaches the core. An entry whose payload does
not decode as a valid service request, or whose embedded `message_id` does not
match the operation identity the entry claims, condemns the whole datagram.

A panic anywhere in the adapter poisons the node: pending outputs are
discarded and every subsequent call reports the poisoned state until the
process restarts. The same poison applies if the core ever surfaces a
durability handshake this host does not implement, or an application-state
shortfall it cannot repair — the adapter never fabricates state or a
durability outcome.

## Live reconfiguration

Membership changes are ordinary replicated operations. Four admin verbs —
`join`, `increment`, `decrement`, and `leave` — arrive over the same TCP
NDJSON client channel as the lock operations. They are operator-trusted at
exactly the same level: the TCP client channel has no separate
authentication, and any client that can acquire locks can propose membership
changes to the leader.

A non-leader replica forwards a verb through the ordinary
forward/redirect machinery. Before the drive, the leader applies the
deployment's voting floor over its own membership model: a `decrement` or
`leave` of a voter that would leave fewer than three voting members is
refused at admission, on the host's own authority — the adapter is never
asked and nothing enters the log. The adapter holds the same floor at its
reconfigure gate, so a lagging leader model cannot drive a floor-crossing
change past the core. The leader then drives the reconfiguration through
the native ABI (`Input::Reconfigure` with the operation the verb names —
`Join` at weight 0, `Increment`, `Decrement`, or `Leave`), deriving the
non-stop overlap pivot with the core's own `construct_pivot` against the
current configuration and the configuration the operation would fold. When
no legal pivot exists for that leader, the reconfiguration drives with no
pivot and takes the stop-the-world fallback — a latency outcome, never an
error. The era advances exactly at the establishing operation's commit;
every refusal leaves the log untouched. See
[the client protocol](client-protocol.md)
for the verb wire shapes, the four acknowledgment shapes, and the operator's
join/increment/decrement/leave sequences.

Endpoint addressing moves with two of the verbs. A `join` adds the joining
member's addressing row on every replica: the leader binds the joiner's
transport row to its host identifier and 128-bit identity before driving
the reconfiguration, and broadcasts an application-level `ADMIN` packet at
proposal time carrying the transport id, the host identifier, the
identity's sixteen bytes, the name, and the endpoint (additive and
idempotent at the peers, safe before the commit because the core sends
nothing to a pre-commit non-member; every peer binds the same row the same
way). A `leave`
broadcasts after the commit, and the peers remove the departed transport
id's rows —
never at proposal time, so a proposal that dies cannot strand a streaming
member. `increment` and `decrement` move no endpoint and broadcast nothing:
the peers learn weight changes from the replication stream.

A joining replica boots the joiner way: its descriptor line is appended as
non-genesis, and the process reopens over the deployment's genesis — the
one history every member holds — fenced until a committed `Join` admits it.
The committed Join folds the new era at every incumbent; the era's stream
then reaches the weight-0 joiner, which folds its admitting era and catches
up, still unable to influence quorums while its weight is 0. Authority
arrives only at the committed `Increment`.

## Client path

TCP is exclusively client-facing. A connection carries one newline-delimited
UTF-8 JSON request at a time; it can carry more requests sequentially after a
response. Partial reads and multiple frames in one read are retained
correctly. Each request must fit within the UDP datagram-sized service limit
because a non-primary may need to forward it unchanged; the adapter refuses a
request whose worst-case replicated Prepare encoding would exceed one
datagram before proposing it.

```mermaid
sequenceDiagram
    participant C as TCP client
    participant F as n2 backup
    participant L as n1 primary
    participant V as uvr-core quorum
    C->>F: NDJSON request (message_id)
    F->>L: UDP forward-request (same JSON, message_id)
    L->>V: propose operation
    V-->>L: committed operation
    L->>L: execute lock state machine
    L-->>F: UDP forward-response (message_id, JSON reply)
    F-->>C: NDJSON reply
```

A primary submits a client request locally. A non-primary forwards it to the
primary it currently knows. The forwarding node retains the original JSON and
canonical 16-byte `message_id` until the matching response arrives. Duplicate
client retries attach to that in-flight correlation rather than submit a new
operation. The normal client deadline is 30 seconds; on expiry the service
closes the TCP connection, and the client retries the *unchanged* envelope.

One outstanding request per connection, a second refused by name and never
queued, is [the client protocol's](client-protocol.md) rule. See
[the client topology](client-topology.md) for the
uuid-to-socket nexus, the two-nodes-per-datacentre deployment in front of a
cloud L4 load balancer, and the load-balancer failover behaviours that topology
depends on.

## LAL Peer Protocol

All cluster-internal traffic uses raw UDP between descriptor endpoints.
Before a UDP payload is handled, the receiver verifies that the source IP and
port exactly match a descriptor endpoint. It then decodes this outer envelope:

```text
\0LUNET_ADVISORY_LOCK_PEER\0 | kind | membership fingerprint | payload
```

`kind` is either opaque VRR traffic, a service application packet, or a
membership snapshot. The
fingerprint is the first 16 lowercase hexadecimal characters of SHA-256 over a
domain-separated, length-delimited encoding of the **genesis** membership in
descriptor line order (transport id, host identifier, identity, name,
IPv4 endpoint, and port). The deployment's
identity is its founding membership, so the same fingerprint is stable across
live superset growth — a joining member's descriptor never quarantines the
peers it joins — and across reincarnations. The value is logged at startup as:

```text
advisory-lock membership fingerprint=<fingerprint> encoding=lunet-advisory-lock/membership scope=genesis
```

The service wraps *every* native outbound VRR datagram and every application
packet in this envelope. It unwraps and compares the fingerprint before either
passing a packet to the core or routing it as an application message. This
guards against accidentally connecting differently configured development,
test, or production clusters.

If a configured peer sends a valid envelope with a different fingerprint, the
replica becomes **dirty**. It logs the configured and received fingerprints to
both stdout and stderr, closes its TCP listener and active client work, and
continues its peer loops. It does not exit: this avoids a local crash
loop while TCP readiness correctly reports it unavailable. Operators must fix
the deployment descriptor and restart the replica.

## Wire format

Inside the peer envelope, VRR payloads are the core's normative binary codec:
a 20-byte big-endian header `(tag: u32, era: u32, view: u32, slot: u64)`
followed by a one-byte body discriminant and fixed-width big-endian body
fields. There are no varints and no JSON on the wire. The core owns no size
limit; the host owns packetization, bounding every datagram to one IPv4/IPv6
UDP payload (65,507 bytes). The adapter reports each queued send's era, view,
and slot from the encoded message's header so the host never has to decode
it. The one VRR body the host does decode is
`Reincarnation { system, old }`: the host identifier keys the
reincarnation and `old` names the superseded identity — the restarted
replica's addressing notice, described under Reincarnation below.

## Leadership changes and forwarding

Forwarding packets have distinct application tags inside the peer envelope:

- `forward-request`: canonical message ID plus the original JSON request;
- `forward-response`: canonical message ID plus the JSON reply;
- `not-leader`: canonical message ID plus the responder's current era and
  view, each an unsigned 32-bit big-endian value;
- `ADMIN`: a membership change (a join's transport id, host identifier,
  128-bit identity, name, and endpoint, or a
  leave's transport id), length-delimited and strictly shaped; a payload that does
  not decode is dropped, never partially applied.

A `not-leader` reply does not include a leader identity: every replica maps
the supplied era-and-view pair to its primary through its local adapter, via
the core's folded configuration history.

```mermaid
sequenceDiagram
    participant F as forwarding n2
    participant O as old primary n1
    participant N as primary for (era, view)
    F->>O: UDP forward-request (message_id)
    Note over O: Leadership changed
    O-->>F: UDP not-leader (message_id, era, view)
    F->>F: leader_for_view(era, view)
    F->>N: UDP forward-request (unchanged JSON)
    N-->>F: UDP forward-response (message_id, reply)
```

Only the replica to which a request was most recently forwarded may redirect
that request. An unknown primary simply leaves the request pending until
normal discovery/retry succeeds; the adapter reports "primary unknown" for
an era outside the core's three-era retention window or a booting cluster. A node
that is not primary never executes the forwarded application command.

## Membership snapshots

A node whose configuration knowledge is stale — including one booting on
the genesis descriptor while the live cluster has reconfigured — learns
the live membership through era-qualified membership snapshots, the
third LAL peer kind. See [membership snapshots](membership-snapshots.md)
for the advisory-evidence model, the wire shapes, the boot-time
discovery and post-commit dissemination rules, the quorum arithmetic,
and the sidecar format.

## Status surface

The adapter reports the replica's current mode — `normal`, `view_change`,
`recovering`, or `replaying` — together with the current era, current view,
and the transport id of the current view's primary. The era and view come from
the core's folded configuration: the committed configuration history is the
commit truth, so the era advances exactly when the establishing operation of
a reconfiguration commits. `leader_for_view(era, view)` answers the primary
of an arbitrary era-and-view pair through that same configuration history,
or "unknown" when the era falls outside the retention window.
`lunet_lock_node_own_id` reports the replica's transport id: the
descriptor's addressing row for this process, a stable u32 the C ABI uses
on `own_id`, `status`, `next`, and `receive`. The live protocol identity —
the descriptor's genesis identity, or the replacement a dirty boot minted —
stays inside Rust, mapped to the transport id by the adapter.

## Lock-event journal and console feed

Each replica optionally maintains an append-only binary journal of committed
lock transitions (hold, renew, release, break) under a per-replica directory;
the `lock-feed` process serves the journal directory over REST and WebSocket,
and the console SPA follows it. The journal is observability data: it never
participates in replication or recovery, and a journal write failure crashes
the process under the let-it-crash law (below).

See [the event journal reference](event-journal.md) for record and metafile
byte layouts, file naming, resume-on-reopen semantics, corrupt-tail
tolerance, and the full console catch-up model.

## The write-behind AOF mount

A replica mounts the write-behind AOF writer in the journal's place: the
server takes `--aof-dir PATH` (with the `--aof-flush-ms N` periodic fsync
cadence, 0 fsyncing only at roll and shutdown), and the C ABI takes
`lunet_lock_node_new_aof` with the same two parameters. The mounts are
exclusive — a replica carries the blocking journal or the AOF writer, never
both — and the AOF directory is required: an empty one is refused at
construction, never silently demoted to journaling. The roll threshold is
fixed at the 2 MiB erasure block. The state artefact (the WAL snapshot
store) is unaffected: the two mounts differ only in where the
committed-transition stream goes. See [write-behind](write-behind.md) for
the writer's own contract.

## The console telemetry panel

The console's telemetry view charts the observability contract's JSON log
series ([the test scaffold](test-scaffold.md)): the named protocol events —
the heartbeat cadence (`heartbeat-commit`, `commit-in`), the relay of a
repeated send (`relay-out`, with the wait that fired it), the timeout
events (`leader-timeout-detect` with its measured silence,
`election-wait-fire` with its armed wait, `timeout-poll` with its opinion
and relayed count), the NOMINATE traffic, the lease grants — plus the
telemetry tape's `slot-frontier` records. The panel reads the series over
the admin API at `GET /api/v1/telemetry/log` ([the OpenAPI
contract](../console/openapi.yaml)), with optional `fromMs`/`toMs` window
bounds. The loopback mock and the `aof-console-bridge`
(`--aof-dir` plus `--log-dir`) serve the same shape: the bridge reads the
daily-rolling `<node>.<date>.log` appender files and folds the tape's
state-transition records in with their envelope ns floored to ms. The
charts are the ones the series carries: the per-node heartbeat arrival
intervals (1 s candlestick buckets), the detection silences and election
waits over time, and the per-node slot frontiers. A line that is not a
JSON object carrying `ts` (the Lua host's stdout captured beside a node's
own log) is counted `unparsed`, never served.

## The ui-tape: the UI server's write-behind series

A zero-voting-weight telemetry node can host the console's telemetry: it
applies the replication stream like any member and writes its lock-event
records to an async write-behind log — the **ui-tape** — instead of the
blocking journal. The console's feed and SPA serve off the UI server's
ui-tape, never off a voting member's journal files, and the cluster's
latency cadence is unaffected.

See [the ui-tape](telemetry-aof.md) for the writer
design, the rotation, the rolling and reader-valid-prefix rules, and the
headless console wiring. The per-node INTERNAL trace — everything the
ui-tape never sees — is the [Flight Recorder](flight-recorder.md).

## Time, reincarnation, and durability

The adapter owns the tick clock: a monotonic nondecreasing
milliseconds-since-Unix-epoch value, clamped per node so a wall-clock
regression never reaches the core. Every input the adapter feeds the core
carries such a tick. The core's single liveness input is a tick; the service's
heartbeat and election loops both drive it, and the core's configured
primary-timeout knob — five seconds of primary silence — is what fences a
backup into the next view. The service's recovery loop drives the fenced-boot
attempt while a replica is recovering: the drive ticks the core and, on a
reincarnated node, re-announces its host identifier and superseded
identity.

The durable marker is the `<state>.superblock` file beside the state path:
four fixed, sector-aligned copies of one 112-byte record, each
Aegis-checksummed and hash-chained by a sequence/parent pair — every
lifecycle transition quorum-writes the copies with forced I/O (verified
at the three-of-four write quorum) and the boot classification reads the
highest-sequence read quorum (two of four), so a marker write that did
not reach its quorum is invisible to it. The record carries the host
coordinates — the cluster number and the host identifier — the opaque
128-bit identity, the lifecycle state, and its readable state string:
there is no single-file projection, no crash counter, and no field of the
identity that decodes into host coordinates. Each copy carries its
lifecycle state twice: the numeric code the store reads, and a
fixed-width, space-padded name (`"flushed         "`) stamped into the
record from the same constant table that names the codes —
so a raw hexdump of a written block reads the state directly, and a
write can never stamp disagreeing halves. The boot read validates every
copy's checksum before any classification logic, checks the host
coordinates against the configured cluster number and host identifier,
and enforces the two halves' agreement: a bad checksum on any copy, a
marker written for a different cluster or system, or a checksum-valid copy
whose padded name disagrees with its numeric state, is a loud log and a
panic — the boot refuses, and the store never
clears, repairs, or falls back from a bad block (the operator's reset
tool, writing a fresh record, is the only recovery). A tear is the spread
of writes being inconsistent across
the four copies — checksum-valid copies at differing states — and it
resolves by the stated thresholds, with the non-unanimity fully logged
at the moment of resolution (which copies, their states, their
sequences); a unanimous read logs nothing special. Windows keeps its
documented single-file exception to this store: one durable 43-byte
record — magic/version, cluster number, host identifier, the opaque
identity's sixteen bytes, the state code, and a CRC-32 checksum —
replacing the four-copy construction, never projecting beside it. The
adopted membership facts keep a lazy, never-fsynced copy beside them —
the membership sidecar described under
[membership snapshots](membership-snapshots.md).

The marker classifies the boot: a working quorum that reads `flushed` is
a clean start; a halt that stopped mid-ceremony — the record still
naming the first round's `stopped` — classifies **dirty**. `unflushed`
is the operator's reset record and nothing else: no runtime writer
produces it — a fresh store formats no record at all, so the first boot
reads absence, and a running process never holds one, because startup
writes nothing and the stop path's own first round names `stopped`, never
`unflushed` — so the manufactured record's identity is vouched for by
nothing and classifies **dirty**. The record's write time is the upper
bound of the state it vouches for — the clean stop flushes the lock
table strictly before it writes the record — so a state artefact that
post-dates the record proves a later life under the recorded identity,
a life that never reached its stop path, for the record was never
rewritten: the recorded identity is dead with it, and the boot
classifies **dirty** — minting the fresh identity, announcing the
reincarnation with the old identity, and rebuilding the table from the
replica stream. Startup writes nothing: there is no boot-time marker
round, no emission gate, and no running latch — a crash leaves the
previous record untouched for the next boot's read to judge.

The clean stop is the one durable write on the shutdown path. The wire
closes first; the identity's `stopped` round commits; the view record —
`<state>.view`, one atomically written line of era and view — lands
beside the marker; the committed-transition sink drains to quiescence and
the lock table flushes alongside it; and the drain-proven `flushed` round
commits last, carrying the same identity. The next clean boot resumes
under the saved identity, era, and view.

A dirty restart reincarnates the replica — the core's Crash-Stop-Self-Evict
protocol. There is no same-identity recovery after volatile-state loss: the
boot mints a fresh 128-bit identity — a random UUID v4, opaque, never
derived from the host identifier or any counter — and writes nothing
before announcing. The reincarnation announcement carries the system
identifier and the superseded identity, so the leader resolves the old
identity it must evict; the reopened replica joins at weight zero and is
walked back to voting weight by the leader's forced sequence. A wrong
cluster number or a wrong host identifier refuses the boot before any
announcement.

Durability is a stated property of the design. Under `Stability::Volatile`
the core keeps protocol state in quorum memory, not local storage: a voting
node never writes protocol state to its own disk. A restarting node
reincarnates and recovers its state from the live nodes, whose memory
holds the live locks and the inflight commands whole; the UI server's
ui-tape is never on the startup path. The ui-tape holds the durable copy
of the stream as the deployment's state holder, and the clean-shutdown
sync ceremony flushes it current at a clean halt: the broadcast sync
point drives the UI server's early flush, while the node's certificate is
its own flush (the UI-server-is-the-state-holder ruling in
[decisions](decisions.md)). An ordered
full shutdown therefore leaves the whole stream durable as the certificate
and the operator's backup, while a re-form after a full-cluster cold start
begins empty, and an operator re-bootstrapping such a cluster must do so
only after all outstanding leases can no longer be valid.

Default timers are 200 ms heartbeat, a 1,200 ms election floor plus a 200 ms
per-node stagger (the descriptor's genesis ranks; the first line's member has
zero stagger and is the genesis primary), and 2,500 ms recovery retry.
Override them with `--heartbeat-ms`, `--election-ms`, and `--recovery-ms`.

Peer transport is expected to be on a private network; deployment
infrastructure supplies encryption or other network controls if required.
Clients keep a stable `client_id`, use increasing `request_num` values,
retain only one outstanding request, and retry the exact same envelope. See
[the client protocol](client-protocol.md) for request, reply, and
membership-administration semantics and
[uvr-core](https://github.com/UnboundedViewstampedReplication/uvr-core) for all replication
mechanics and safety proofs.

## Let it crash

Every write failure on every surface crashes the process: stop, log, crash.
There is no disable-and-continue, no drop counter standing in for a lost
event, no degraded mode that keeps serving. A synchronously refused write —
the journal's append, the AOF writer's pump, the state store's snapshot —
crashes the process. The clean shutdown's force flush panics on a bad write
and never records `flushed`. An asynchronous writer whose write fails aborts
the process from its own thread — a live process behind a broken capture is
the one thing this law forbids, and a dead process answers no health probe,
which is the health reporting bad in its most honest form.
