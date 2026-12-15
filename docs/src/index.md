# Lunet advisory lock

`lunet-advisory-lock` is an advisory-lock service for expiring leases with
live, reconfigurable membership. Lunet and Teal provide the TCP/UDP process;
a small Rust adapter owns lock execution and delegates replication to
[uvr-core](https://github.com/UnboundedViewstampedReplication/uvr-core), consumed as a git
dependency at rev `503a7271b1e0159f94d7cf0611eee8c21532a13d`.

## Service topology

Every member starts from the same JSONL deployment descriptor. Each member
has one UDP peer endpoint and one TCP client endpoint:

```console
lunet-run build/server.lua \
  --node n1 --client 127.0.0.1:8001 --state /var/lib/lunet-lock/n1.state \
  --cluster 0 --descriptor /var/lib/lunet-lock/cluster.jsonl
```

The mandatory numeric `--cluster N` selects the deployment's environment:
it is written into the marker when the state file is first created and
checked against the record on every boot, so a state file from another
environment is never adopted. The descriptor is one JSON object per line,
`{"id":101,"system":1,"identity":"...","name":"n1","host":
"127.0.0.1","port":7001,"genesis":true}`. Each entry's `id` is that
replica's transport/address id: admin-assigned, sparse, and never
recycled — a stable u32 that names the addressing row, never the
protocol identity. The non-zero `system` is the
sysadmin-assigned host identifier checked against the marker on every
boot; the `identity` is the genesis life's non-zero 128-bit protocol
identity as a decimal string, carried identically by every replica's
descriptor. The
`genesis` lines, in line order, are the deployment's founding membership
and the genesis succession sequence; the first genesis line's member is the
genesis primary. At least three genesis members are required, member names
must be unique, endpoints must be literal IPv4 `host:port` values, and
`--node` must appear exactly once in the descriptor. A member that joined a
live cluster is appended after the genesis lines with `"genesis":false`;
running processes never reload the file — live membership changes travel
through the admin verbs and the peer broadcast, not through the file. The
supplied `lunet-run` is the project-local official `v0.21.6` runtime from
`.lunet/v0.21.6/`, not a binary from `PATH`.

- [Architecture](architecture.md) describes client forwarding, live
  reconfiguration, reincarnation on restart, and operational boundaries.
- [Membership snapshots](membership-snapshots.md) documents the
  era-qualified configuration discovery, the leader's post-commit
  dissemination, and the lazy membership sidecar.
- [Event journal](event-journal.md) documents the append-only lock-event
  journal, the lock-feed server, and the console catch-up model.
- [The lock telemetry capture file](telemetry-aof.md) documents the
  telemetry node's AOF write-behind series: the async writer, the
  rotation at (re)start, 2 MiB erasure-block rolling, the deferred fsync
  policy, and the console follow path.
- [The write-behind lock table](write-behind.md) documents the voting
  node's local state durability: the lock-state series that is never
  forced on the serving path, the sweeper, the clean-shutdown ceremony,
  and the boot-fence-gated restore.
- [The Flight Recorder](flight-recorder.md) documents the per-node
  internal trace: the debug-level feature-flagged build that records
  everything the telemetry never sees, the commit gate, and the tape
  reader.
- [Failure detection and the timeouts](failure-detection.md) states the
  shipped leader-failure detection contract — the randomised leader
  timeout, the `timedout` toggle, the failover-gap skip, the cluster
  viewchange timeout, and the nemesis interruption rules.
- [External client protocol](client-protocol.md) specifies GET, SET, and
  RELEASE, and the membership-administration verbs.
- [Build and tests](build-and-tests.md) describes the pinned runtime and
  project commands.
- [Building and release](build-and-release.md) documents the two-build
  architecture — the colima sanity gate before every cloud deploy and
  the dual-arch release images — with the no-emulation cross-compile
  mechanics.

Replication mechanics, wire behavior, and safety proofs belong to
[uvr-core](https://github.com/UnboundedViewstampedReplication/uvr-core). This repository
deliberately does not duplicate them.

Every command in this documentation runs from the checkout root against the
pinned toolchain described in [Build and tests](build-and-tests.md).
