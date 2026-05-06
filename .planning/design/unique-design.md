# Unique Design Proposal — Beyond DDB-Local Compatibility

> Task 1694. Proposes 2-3 differentiators that exploit distributed-core
> primitives DDB-local does not have.
> Accepted via handoff to orchestrator.

---

## Differentiator 1 — Always-on Durable ChangeFeed (no per-table opt-in)

### What DDB-local does
DDB-local requires explicit `StreamSpecification: { StreamEnabled: true, StreamViewType: ... }`
on CreateTable or UpdateTable. Streams must be enabled before writes to capture events.
Pre-existing writes are not replayable. The ring buffer is capped and subject to iterator expiry.

### What managed-nosql-store does differently
Every table has a `ChangeFeed` from the moment it is created.
All writes are appended to the feed regardless of whether a consumer is listening.
Consumers replay from `TRIM_HORIZON` to catch up from the very first write.
The feed is WAL-backed, so it survives restarts without losing events.

**Measurable benefit:** consumers can subscribe after-the-fact and replay full table history.
Lambda processing failures don't lose events — consumers re-read from last checkpoint.

**Risk:** WAL retention must be bounded (default: 35d, operator-configurable).
Disk usage grows proportionally to write throughput.

**distributed-core primitive:** `InMemoryChangeFeed` + `SecondaryIndexHook` + `WriteAheadLog`.

---

## Differentiator 2 — Native Cross-DC Replication via distributed-core CrossDCReplicator

### What DDB-local does
DDB-local is a single-node, single-process, in-memory store with a SQLite backend.
It has no replication, no multi-region, no failover. Running two instances requires
manual coordination and they share no state.

### What managed-nosql-store does differently
`CrossDCReplicator` streams mutations between managed-nosql-store clusters
in different data-centers (or different Docker Compose environments).
Origin-tag loop prevention stops write amplification in multi-master topologies.
Consumers can point their `endpoint` at the local DC and read locally-cached state
while writes replicate asynchronously to all DCs.

**Measurable benefit:** local dev environments that mirror production multi-DC topology
without AWS Global Tables. Disaster-recovery story: a replica cluster can serve reads
while the primary is down.

**Risk:** cross-DC replication lag introduces eventual consistency on writes until
the replication cursor catches up. Consumers that require strong cross-DC consistency
must use TransactWriteItems with quorum, which is not yet implemented cross-DC.

**distributed-core primitive:** `CrossDCReplicator` + `InMemoryCrossDCCursorStore`
(C3 module). Wire to ChangeFeed's mutation stream; apply callback writes to the
local KVStore.

---

## Differentiator 3 — Cluster-Aware GSI Maintenance with Leader-Elected Writer

### What DDB-local does
DDB-local maintains GSIs synchronously in the same SQLite transaction as the base-table write.
This gives strong consistency on GSI reads but couples GSI latency to the base write path
and prevents horizontal scaling of the index-write workload.

### What managed-nosql-store does differently
GSI writes are async fan-out via `ChangeFeed` → `SecondaryIndexHook`.
A leader-elected GSI maintainer (one per GSI, elected via `ClusterLeaderElection`)
serializes index writes, preventing duplicate fan-out in multi-node deployments.
The ChangeFeed cursor persists; the maintainer resumes from its last-processed cursor
after a restart or leader re-election, guaranteeing at-least-once index delivery.

**Measurable benefit:** the base write path is not blocked by GSI propagation lag.
GSI reads are eventually consistent (matching DDB's production behavior, unlike DDB-local's
synchronous approach). Under high write throughput the GSI maintainer can be scaled
independently without touching the write path.

**Risk:** GSI lag is non-zero; consumers that issue a write then immediately query the GSI
may read stale data. This matches real DDB behavior but differs from DDB-local,
so migration tests must account for it.

**distributed-core primitive:** `ChangeFeed` + `SecondaryIndexHook` + `ClusterLeaderElection`.

---

## Recommendation

Ship Differentiators 1 and 3 in Phases 1-3 (they fall naturally on the critical path).
Differentiator 2 (cross-DC) is Phase 8 work — it requires the Phase 5 wire-compat
layer and multi-instance Raft to already be stable.

Priority order: 3 → 1 → 2.
