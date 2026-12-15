# The demonstration

This service is the demonstration application of the unbounded
Viewstamped Replication work: a realistic, embeddable small-metadata
lock service — an advisory-lock service for expiring leases — not an
externalised consistency server. It is a running system assembled from
three components, each documented where it lives; this page states the
assembly and signposts the pieces.

The three components:

- [uvr-core](https://github.com/UnboundedViewstampedReplication/uvr-core)
  — the sans-IO Viewstamped Replication Revisited core: one total
  function maps a tick, an input message, and a state to a new state
  and the messages to send; the host owns time, transport, storage,
  packetization, threading, and naming. The core's
  [durability model](https://github.com/UnboundedViewstampedReplication/uvr-core/blob/main/docs/uvr-durability-model.md)
  and its lifecycle demonstrator
  ([`examples/uvr-reincarnation`](https://github.com/UnboundedViewstampedReplication/uvr-core/tree/main/examples/uvr-reincarnation))
  are the references for the superblock cycle itself.
- [tbio-core](https://github.com/UnboundedViewstampedReplication/tbio-core)
  — the fixed-footprint storage crate this service embeds: the
  lifecycle marker record, the append-only file head
  ([AOF.md](https://github.com/UnboundedViewstampedReplication/tbio-core/blob/main/AOF.md)),
  and the write-ahead log snapshot engine
  ([WAL.md](https://github.com/UnboundedViewstampedReplication/tbio-core/blob/main/WAL.md)).
- this repository — the service: the LuaJIT and libuv process, the Teal
  transport and framing, and the small Rust adapter that drives the
  core and owns the lock state machine.

## The assembled lifecycle

The superblock cycle — stop and boot, the marker record's rounds, the
boot classification — is the core's component and lives in the core's
own documentation; this service assembles it with its host machinery
and its application state. The service-side account, including the
marker record's geometry and the stop's write order, is
[the architecture page's](architecture.md) "Time, reincarnation, and
durability" section. In overview:

- **Stopping.** The host runtime's stopping signal is the trigger: the
  process tells libuv to halt, the loop drains, and the hosted node's
  stop runs synchronously once — the wire closes first, then the five
  durable writes in order: the Stopping round, the view record, the
  sink drain, the lock table's state tick and flush, and the Stopped
  round. The flush lands strictly before the record's final round, so
  the record vouches for exactly the state beneath it.
- **Booting.** Every boot reads the marker record first — the boot
  fence — and classifies: a first boot writes nothing and mints a fresh
  identity; a clean boot resumes the recorded identity, era, and view
  and loads the lock table from the WAL snapshot; a boot the record
  cannot vouch for mints a fresh identity and announces the
  reincarnation with the old one, the artefact forgotten and the table
  rebuilt from the replica stream.
- **Continuing.** The resumed node re-enters the cluster through the
  core's recovery: the recorded view's primary re-establishes against
  the surviving quorum, and the node serves again with its leases
  intact — the clean stop's WAL load is the whole of the restart path.

## Idempotency

The demonstration's idempotency seats, each stated once where it lives:

- **Client requests.** Every request carries a message identifier, a
  stable client identifier, and an increasing request number; a retry
  reuses the exact envelope, and replication deduplicates by
  (client, request number), replaying the prior reply. A release is
  idempotent for a missing or expired lease. The request shapes are
  [the external client protocol](client-protocol.md).
- **The stop.** Synchronous and idempotent: a second call reports OK
  without rewriting anything.
- **The state tick.** The steady tick submits the changed set with zero
  fsync; a refusal keeps the changed set so the next tick retries.

## The lock families and their metadata

One lock table, two lifecycle classes — the split the industry itself
confirms; the classes, the state machine, and the name→id assignment
are [the two lock kinds](lock-kinds.md):

- **Ephemeral leases** — numbered, nameless locks created by a granted
  `set`, dying at expiry or release. Fixed-length records, the hot
  path.
- **Durable named locks** — created with a name, surviving expiry and
  restart, destroyed only by an explicit delete, and carrying
  variable-length tags and labels (the fat frames' metadata seats).

The two classes persist through the two separated ring streams of
[the WAL snapshot store](wal-snapshot.md) — one shape per ring, one id
space per stream — which is the engine geometry
[the storage crate's WAL.md](https://github.com/UnboundedViewstampedReplication/tbio-core/blob/main/WAL.md)
states.

## The observability story

Observability is a read-only plane: nothing on it participates in
replication, consensus, or recovery. Two series and one direct
channel:

- [The lock-event journal](event-journal.md) — the per-replica,
  append-only binary record of committed lock transitions, durable
  and replayable.
- [The ui-tape](telemetry-aof.md) — the cluster's public telemetry: a
  non-voting telemetry node's own async write-behind log (the AOF
  pattern: bytes leave the hot path immediately, fsync off the
  critical path), served to the console over REST and WebSocket.
- The adapter's own operator output — zero-abstraction logging: the
  process's stderr, one line per event at the point of the event,
  wall-clock stamped, no logging framework and no buffering layer
  between the event and the stream. The same facts are carried as
  structured fields for an embedding host that mounts a subscriber;
  the service process itself mounts none.

## The service surface

- **The API endpoint** — each replica's TCP client endpoint:
  newline-delimited JSON in and out, the three operations (`get`,
  `set`, `release`) plus the admin verbs, per
  [the external client protocol](client-protocol.md). The deployment
  topology — nodes behind a cloud layer-4 load balancer, the
  client circuit — is [the client topology](client-topology.md).
- **The HTML UI** — the console: a single-page application over the
  ui-tape's REST and WebSocket feed, showing the lock table and the
  transition stream as they happen.
