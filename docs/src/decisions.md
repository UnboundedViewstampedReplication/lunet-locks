# Decisions

Decisions of record for the service: what was decided, why, and what
the decision binds. Each entry states a ruling that code and
configuration are held to. History belongs in the commit log, not
here; an entry describes the standing rule, not the moment it was
made.

## Three voting nodes is the minimum

**The ruling: a cluster never runs with fewer than three voting
members.** "Voting" is load-bearing: a member folded into the
configuration as a learner carries weight zero, contributes nothing to
a quorum, and does not count toward the three.

The ruling is enforced at two points, and at both it refuses rather
than repairs — a configuration that cannot safely commit is a
configuration the operator must be told about, not one to be silently
corrected into a different shape.

- **At boot, on the descriptor path.** A cluster descriptor naming
  fewer than three voting members is refused before any node starts.
- **At execution, on reconfiguration.** Any `Leave` or `Decrement` that
  would leave fewer than three voting members is refused before it
  drives. A member at weight zero leaving, and a departure that leaves
  three voters or more, both proceed: the floor bounds the voting
  count, not the row count.

Contraction is permitted down to exactly three. A fourth member folds
in as a learner at weight zero, is promoted to a fourth voter, and is
demoted again — the cluster returns to three and the floor stands.
The floor is a floor, not a fixed cluster size.

The enforcement is best-effort and is checked at the two points above.
A configuration assembled from a snapshot rather than a descriptor is
held to the same floor by the descriptor that produced it, not
re-derived from the snapshot at read time.

A reconfiguration is complete only once the serving era has caught the
configuration era on every member. An operation driven inside a
still-establishing era is refused — the transition has not committed,
so the cluster's voting count is not the one the operation was
authorised against.

## Failure detection is the flavoured-timeout model alone

Failure detection in this service is the flavoured-timeout model, and
the model is complete without a second estimator.

**The ruling: the randomised leader timeout is the sole
failure-detection mechanism.** The detection contract a second
estimator served is already held by the leader timeout, and every
timeout-related rule in the service is expressed against that model.
The timeout naming law is unchanged by this: timeout unqualified
remains short for leader timeout.

See [Failure detection and the timeouts](failure-detection.md) for the
mechanisms this ruling governs.

## The UI server holds the durable stream; clean shutdown is a sync ceremony

A voting member never writes protocol state to its local disk. The cluster's
store of record is quorum memory, and a restarting node recovers its state
from the streams of its peers. Local disk on a voting member carries the
lifecycle marker, which fences, and observability, which vouches for
nothing.

**The ruling: the UI server is the deployment's state holder.** Every
deployment registers at least one UI server per data centre. A UI server is
outside the roster, never votes, and receives the full phase-2 and commit
stream from every leader in turn. Its ui-tape is the durable
copy of the stream: the UI server records what it receives and tracks two
high-watermarks, the highest frontier it holds in its buffer and the
highest frontier it has flushed. The ui-tape is more than observability: it
is the shutdown certificate, the console's record, and the operator's
backup.

The UI server's write cadence is unchanged by the role: deferred, batched,
force-flushed on a timer rather than on the replication path, so its I/O
jitter stays off the voting members. The one exception is the sync point, below,
which forces an early flush of a batch already in hand: a small amount of
bookkeeping and an early flush, never a change to the streaming protocol.

### The shutdown ceremony

A node shutting down cleanly owes itself one act before it may call
itself flushed: its lock table durable under its own write-behind series.

1. The node broadcasts a sync point, its own committed frontier, to all
   nodes, fire and forget, so that every UI server syncs. Every UI server
   receiving the point applies the same rule: if its flushed watermark
   already covers the frontier it acknowledges immediately; if the
   frontier is in its buffer it forces the flush and acknowledges; if it
   has not yet seen the frontier it holds the point open, flushes the
   moment the stream covers it, and acknowledges then. No reply is
   awaited: the UI servers' ui-tapes are the backup certificate, and the
   node's certificate is its own flush.
2. The node stops its message loop. No further protocol traffic is
   accepted, and anything arriving after this point is dropped.
3. The node writes its own frame: the sync-start marker naming the life
   and the committed frontier, the live-lock records, the end marker,
   forced and renamed by the artefact's discipline, in parallel with the
   superblock marker rounds. The two are independent work and proceed
   concurrently.
4. When all of it is done, the node halts. The flushed marker round is
   written last and vouches for the frame beneath it: the frame's end
   marker is the completeness proof, and a torn frame is refused, never
   repaired. A halt that did not finish the frame is not a clean halt:
   the marker does not claim flushed, and the restart classifies dirty,
   which reincarnates. The ceremony is not a precondition of stopping; a
   node always stops. It is the precondition of the marker that says the
   stop was clean.

### The startup side

The UI server's ui-tape is never on the startup path. A starting node reads
its boot fence, and the classification chooses the path:

- **Clean** (the marker reads flushed): the node reads its own
  write-behind series, rebuilds the lock table from it, and carries on.
  The local series restores the locks; the live peers restore the
  protocol state, as ever. Neither crosses into the other's lane.
- **Dirty**: the node reincarnates at once and never reads the series.
  It gossips its frontiers to every node it knows, every live node
  answers with its frontiers, not only the leader, and the state
  transfer carries the live state whole: all the live locks and every
  inflight command, the retransmission retention the base protocol
  family keeps for exactly this purpose. The live cluster's memory is
  the source of truth for a rejoining node; the tape is not.

A full-cluster cold start re-forms the cluster empty. The UI server's
series is the shutdown certificate and the console's record, and it is the
operator's backup: an ordered shutdown leaves the whole stream durable,
the record exists for an operator-driven recovery, and no startup path
replays it automatically.

Retention on the UI server is bounded by the lease horizon, not by the
deployment's age. The UI server retains its series indefinitely while it
runs, rotates its files at its own reboot, and may drop files old enough
that every lease they record has expired: the live set is small and the
dead record is bulk.

## The system lease is a lease, not a fault detector

This cluster runs an embedded lock as the leader's read lease: a leader
that can serve reads from its own state holds that claim under a
lock in the same lock table every other lease lives in, at an address
reserved for system use. The lock is a lease in the full sense — it is
granted, it has an expiry, it is broken and cleared like any other — and it
is dogfood: the node holds the thing it is trying to sell.

**The distinction that makes it coherent.** The system lease is never read
as a fault detector. A leader that suspects it has been isolated — the
flavoured-timeout model already knows when that is — routes reads through
the quorum regardless of what its lease says. The lease says the leader
believes its reads are fresh; the timeout says the cluster believes the
leader is reachable. When they disagree, the timeout wins, because the
timeout is the only one of the two with evidence behind it.

**The reserved band.** System leases are addressed outside the client
space, and the client space may not reach into it. The band is chosen so
that no client address can collide with it and so that a lock held at a
system address is recognisable in a dump, in the console, and in the tape
without consulting a schema.

**What this binds.** Holding the system lease is never a precondition for
leadership: a cluster that never sets one behaves identically to one that
does, and the leader that cannot take the lease — because a predecessor
still holds it — simply serves reads through the quorum. Only the read path
is optimised, never the write path and never the failure detector. The
lease's renewal rides the leader's existing heartbeat commit in the same
batch, so a heartbeat that already advances the log renews the lease at no
extra round trip. A leader that abdicates cleanly releases the lease in the
same batch as the view-change nomination, so a clean handover starts
without a stale claim. A leader with no read traffic to justify the claim
stops renewing it; the read path is not worth a slot per heartbeat when
nothing is reading.

The lease period is set to the failure-detection interval plus a margin
that covers the recovery's own cost — a leader failover costs two round
trips for the view change and the view-change commit — so that a new leader
does not find the lease already expired and lose the read fast path for the
first moments of its term. The margin is the cluster's clock-drift
allowance, and the allowance is set by the gap between the heartbeat
interval and the failure-detection interval, not by taste.

**Where it lives.** The lease mechanism is a core concern: the paper's
§6.3.1 is the upstream machinery's business, and the optimisations the
paper describes belong to the replication core, not to a deployment. This
repository carries the address policy, the dogfooded lock, and the timeout
arithmetic; the core carries the mechanism.

**What this binds.** A client lock never occupies a reserved address, and a
system lease is never granted to a client: the two spaces do not overlap,
because one is addressed by a client and the other is a claim the cluster
makes about itself.

## The WAL lock snapshot is a Zig engine, and its substrates are settled

The lock table's periodic async snapshot is written by a WAL engine written
in Zig in tbio-core, exposed over a C ABI, and wrapped in Rust only by the
thin safe `StateStore` the seam already names. No WAL or IO machinery is
written in Rust, and the engine takes no third-party dependency: the
surfaces that get called at 2am are written once, from battle-tested
primitives, and are not improvised per feature.

Two operating scenarios are required of it, and both hold: the clean
shutdown takes the eager foreground flush — blocking IO, as fast as the
medium answers — and steady running takes the lazy snapshot on the
~1000 ms timer, never blocking or backpressuring the serving path.
Durability in the steady state is page-cached writes with one fsync
closing each flush generation; a crash mid-period is a dirty boot, and
the dirty boot never reads the artefact, so only the shutdown generation
must be durable.

**The substrates are settled with numbers.**

- The lifecycle marker store is not the snapshot's substrate. Its record
  is one 112-byte lifecycle fact — cluster number, system identifier,
  opaque identity, state — and every marker round forces four
  sector-aligned zone writes. It fences; it does not hold a table.
- The AOF is not the snapshot's substrate. The AOF is the
  cross-datacenter archive: cold, deep, fully hashed, riding redundancy
  across machines and regions. The crash-restart load must be fast, and
  the AOF's chained hashing and single-copy torn-tail refusal are the
  wrong shape for a hot path that rehydrates a live set in seconds.
- The upstream journal is not revendored. It is compile-time-fused to the
  VSR replica — a slot is a 256-byte header and a 1 MiB prepare body, the
  journal carries 84 `Message.Prepare` references and 46 replica call
  sites, and torn tails repair from a peer replica. It cannot hold a
  72-byte lock record without destroying the properties that make it
  battle-tested.

New logic rides vendored upstream primitives and never replaces them: the
engine's append-only file discipline is the upstream AOF's taken as a
pure strip (503 lines deleted, zero added, zero modified), the checksum
and message-header modules are byte-identical, and the superblock is
carved, not rewritten (27 lines added out of reserved padding, 13 test
asserts removed).
