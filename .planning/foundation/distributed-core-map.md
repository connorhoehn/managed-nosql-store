# Distributed-Core Primitive Map

> Task 1691. Catalogues every distributed-core primitive reusable for managed-nosql-store.
> Repo path: `/Users/connorhoehn/Projects/distributed-core`
> Audited at HEAD (commit on 2026-05-06).

---

## Summary

managed-nosql-store layers a DynamoDB-compatible API on top of distributed-core's
storage, consensus, replication, and observability primitives. The table below
maps each DDB feature to the distributed-core primitive that enables it.

| DDB Feature | distributed-core Primitive |
|---|---|
| Item storage (get/put/delete) | `KVStore` / `MemoryKVStore` / `PaginatedKVStore` |
| Consistent reads | `ConditionalProtocol` + `QuorumProtocol` via `LeaderElection` |
| Conditional writes (CAS) | `VersionedKVStoreCAS` (`ConditionalProtocol`) |
| Transactional writes | `RaftEntityRegistry` / `MultiRaftCoordinator` (replicated log) |
| DDB Streams (change feed) | `ChangeFeed` / `InMemoryChangeFeed` + `SecondaryIndexHook` |
| GSI write-path | `ChangeFeed` + `SecondaryIndexHook` |
| LSI | per-partition secondary sort on `KVStore` |
| TTL + sweeper | `InMemoryTTLStore` + `TTLSweeper` |
| WAL / durability | `WriteAheadLog` / `WALWriterImpl` / `WALReaderImpl` |
| Partition/shard model | `makePartition` + `InMemoryPartitionMap` |
| Routing (PK → shard) | `ResourceRouter` + `HashPlacement` |
| Cluster membership | `Cluster` / `ClusterManager` |
| Leader election | `LeaderElection` / `ClusterLeaderElection` |
| Async replication | `LeaderFollower` (single-DC) |
| Cross-DC replication | `CrossDCReplicator` + `CrossDCCursorStore` |
| Anti-entropy | `MerkleSyncer` + `MerkleTree` |
| Hinted handoff | `HintedHandoffQueue` |
| Metrics / observability | `MetricsRegistry` + `PrometheusHttpExporter` + `QueueMetrics` |
| Schema validation | `InMemorySchemaRegistry` + `JsonSchemaValidator` |
| LSM compaction | `LeveledCompactionPolicy` / `CompactionScheduler` |
| Backpressure | `BackpressureController` |

---

## Primitive Detail

### Storage

**`KVStore` / `MemoryKVStore` / `PaginatedKVStore`**
- File: `src/persistence/kv/index.ts`
- API: `get(key)`, `put(key, value)`, `delete(key)`, `scan(options)`, `pagedScan(options)`
- Guarantees: in-memory ref impl; consumers supply durable backends (WAL-backed).
- DDB unlock: base item storage per table partition.

**`WriteAheadLog` / `WALWriterImpl` / `WALReaderImpl`**
- File: `src/persistence/wal/`
- API: `append(entry)`, `read(from, to)`, `sync()`
- Guarantees: durable, fsync-safe sequential log.
- DDB unlock: crash recovery; point-in-time restore foundation.

**`InMemoryTTLStore` / `TTLSweeper`**
- File: `src/persistence/ttl/`
- API: `set(key, ttl)`, `get(key)`, `TTLSweeper({ onExpire, intervalMs })`
- DDB unlock: TTL attribute + background expiry sweep.

### Consensus & Replication

**`RaftEntityRegistry` / `MultiRaftCoordinator` / `IRaftStateMachine`**
- File: `src/cluster/raft/`
- API: `apply(command)`, `read()`, multi-group Raft with `CreateGroupOptions`
- Guarantees: linearizable writes, leader-elected, majority quorum.
- DDB unlock: TransactWriteItems atomicity; consistent reads through leader.

**`LeaderElection` / `ClusterLeaderElection`**
- File: `src/cluster/locks/`
- DDB unlock: ConsistentRead routing — strong reads always route through the Raft leader.

**`VersionedKVStoreCAS` / `ConditionalProtocol`**
- File: `src/cluster/conditional/`
- API: `compareAndSwap(key, expected, value)`, `CASResult`
- DDB unlock: ConditionExpression evaluation on PutItem / UpdateItem / DeleteItem.

**`QuorumProtocol` / `quorumFanOut`**
- File: `src/cluster/quorum/`
- API: configurable R/W quorum; `firstWinsAggregator` for reads
- DDB unlock: eventually-consistent GetItem (ConsistentRead=false) via quorum read.

**`LeaderFollower` / `InMemoryLeaderFollowerTransport`**
- File: `src/cluster/replication/leaderFollower/`
- DDB unlock: async replica fan-out for eventually-consistent reads.

**`CrossDCReplicator` / `InMemoryCrossDCCursorStore`**
- File: `src/cluster/replication/`
- API: streams ChangeFeed between clusters; origin-tag loop prevention
- DDB unlock: cross-DC replication (key differentiator vs DDB-local).

**`MerkleSyncer` / `MerkleTree`**
- File: `src/cluster/antientropy/`
- DDB unlock: background repair for eventual consistency.

### Change Feed & Streams

**`InMemoryChangeFeed` / `ChangeFeed` / `SecondaryIndexHook`**
- File: `src/cluster/changefeed/`
- API: `append(mutation)`, `tail(cursor)`, `SecondaryIndexHook` for fan-out
- Guarantees: lossy in-memory ring; consumers wire WAL for durability.
- DDB unlock: DDB Streams (NEW_IMAGE/OLD_IMAGE/KEYS_ONLY/NEW_AND_OLD_IMAGES) + GSI async write path.

### Routing & Partitioning

**`makePartition` / `InMemoryPartitionMap`**
- File: `src/cluster/partition/`
- DDB unlock: table partition → node mapping; shard model for streams.

**`ResourceRouter` + `HashPlacement`**
- File: `src/routing/`
- DDB unlock: PK-based consistent hashing to route reads/writes to the right shard.

**`RequestCoordinator`**
- File: `src/cluster/coordinator/`
- DDB unlock: fan-out coordinator for quorum reads.

### Observability

**`MetricsRegistry` + `PrometheusHttpExporter` + `QueueMetrics`**
- File: `src/monitoring/metrics/`
- DDB unlock: per-table RPS, p95 latency, throttle counters, GSI lag.

**`HintedHandoffQueue` / `RetryBackoffQueue`**
- File: `src/messaging/handoff/`
- DDB unlock: unavailable-replica write buffering (DDB-style eventual delivery).

---

## Phase → Primitive Dependency Map

| Phase | Primitives required |
|---|---|
| Phase 0 (design) | — (planning only) |
| Phase 1 (MVP CRUD) | KVStore, WAL, CAS, LeaderElection, ChangeFeed |
| Phase 2 (GSI/LSI) | ChangeFeed + SecondaryIndexHook, PartitionMap |
| Phase 3 (Streams) | ChangeFeed, InMemoryPartitionMap (shard model) |
| Phase 4 (Expressions/TTL) | TTLSweeper, InMemoryTTLStore |
| Phase 5 (DDB wire compat) | HTTP endpoint over Phase 1-4 |
| Phase 6 (Perf/Ops) | MetricsRegistry, PrometheusExporter |
| Phase 7 (Consumer migration) | — (handoffs) |
| Phase 8 (Replication) | MultiRaftCoordinator, CrossDCReplicator, MerkleSyncer |
