# Handoffs to distributed-core: Paper Parity Phase 2

> Filed: 2026-05-07
> Context: managed-nosql-store is closing the gap to full DynamoDB paper parity (2022 USENIX paper + Global Tables paper). Phase 1 (6 streams) built the consumer-side infrastructure. Phase 2 requires foundational primitives that belong in distributed-core because they compose existing library building blocks and benefit all consumers, not just managed-nosql-store.
> Pin: currently at `distributed-core#1682d1c`. These handoffs should target a clean tag once the install blocker (handoff #380) is resolved.

---

## Handoff 1: Disk-backed KVStore (LSM tree implementation)

### What exists today

- `KVStore<K,V>` interface (`src/persistence/kv/KVStore.ts`) — already async
- `PaginatedKVStore<K,V>` — paginated scan with opaque cursors
- `MemoryKVStore` — in-memory reference impl
- LSM compaction primitives (`src/persistence/kv/lsm/`):
  - `CompactionPolicy` interface
  - `LeveledCompactionPolicy`, `SizeTieredCompactionPolicy`, `TimeWindowCompactionPolicy`
  - `CompactionScheduler`
- WAL primitives (`src/persistence/wal/`): `WALWriter`, `WALReader`, `WALSegmentManager`, `WALFile`
- `atomicWrite` — atomic file writes (write-temp-then-rename)

The LSM barrel (`src/persistence/kv/lsm/index.ts`) explicitly states:
> "Library ships interfaces + a leveled-policy reference implementation + a scheduler. The library does NOT ship an LSM tree, memtable, or SSTable — those are consumer concerns."

### What to build

`DiskKVStore<K,V>` implementing `PaginatedKVStore<K,V>`, backed by a proper LSM tree. Ship alongside `MemoryKVStore` as the disk-backed sibling.

Components:

1. **Memtable** — sorted in-memory buffer (red-black tree or skip list). Flushes to SSTable when size exceeds configurable threshold (default 4MB).

2. **SSTable format** — immutable sorted file with:
   - Data blocks (sorted key-value pairs, ~4KB blocks)
   - Index block (one entry per data block: last key + offset)
   - Bloom filter block (configurable bits-per-key, default 10)
   - Footer (offsets to index + bloom + metadata)
   - Checksum per block (CRC32)

3. **LSM tree orchestration**:
   - Active memtable + immutable memtable (being flushed)
   - Wire `CompactionScheduler` with `LeveledCompactionPolicy` for background compaction
   - The scheduler's `readState` callback reports current SSTable levels; `execute` callback performs the actual merge
   - Level 0: flushed SSTables (unsorted relative to each other)
   - Levels 1+: sorted, non-overlapping key ranges per level

4. **Read path**: memtable → immutable memtable → L0 SSTables (check bloom filter first) → L1+ (binary search on partition index, then within block)

5. **Write path**: append to WAL (`WALWriter`) → insert into memtable → flush when full → schedule compaction

6. **Recovery**: on `start()`, replay WAL from last checkpoint to rebuild memtable. Use `WALSegmentManager` for segment rotation + retention.

7. **Scan**: merge-sort across memtable + all SSTables. Implement both `scan()` (AsyncIterable) and `scanPaged()` (cursor-based).

8. **Configuration**:
   ```typescript
   interface DiskKVStoreOptions {
     dataDir: string;
     memtableFlushThresholdBytes?: number; // default 4MB
     blockSizeBytes?: number; // default 4096
     bloomFilterBitsPerKey?: number; // default 10
     compactionPolicy?: CompactionPolicy; // default LeveledCompactionPolicy
     walSyncIntervalMs?: number; // default 1000 (1s fsync)
     maxOpenFiles?: number; // default 1000
   }
   ```

### File placement

```
src/persistence/kv/disk/
├── DiskKVStore.ts          — main class, implements PaginatedKVStore<K,V>
├── Memtable.ts             — sorted in-memory buffer
├── SSTable.ts              — SSTable writer + reader
├── SSTableFormat.ts        — block encoding/decoding, footer, checksums
├── BloomFilter.ts          — configurable bloom filter
├── LSMTree.ts              — orchestrates levels, flushes, compaction execution
├── MergeIterator.ts        — merge-sort across multiple sorted sources
├── index.ts                — barrel exports
└── types.ts                — DiskKVStoreOptions, internal types
```

### Acceptance criteria

- Passes the existing `KVStore` contract test suite (mentioned in KVStore.ts docstring)
- `get` p99 < 5ms for in-cache keys, < 50ms for cold keys (1M entries, 1KB values)
- `put` p99 < 10ms (WAL + memtable; flush is async)
- Survives kill -9: restart recovers all committed writes via WAL replay
- Bloom filter reduces unnecessary disk reads by >95% for negative lookups
- Compaction keeps read amplification bounded (< 10x for leveled policy)
- No native dependencies — pure TypeScript + Node.js `fs` APIs

### Effort

2-3 weeks

---

## Handoff 2: Partition Split Orchestrator

### What exists today

- `RangePartitioner` (`src/routing/RangePartitioner.ts`) — has `split(partitionId, splitKey)` that splits the partition descriptor and returns two child `Partition<K>` records
- `InMemoryPartitionMap<K>` — mutable partition map with `upsert`/`remove`
- `MultiRaftCoordinator` — hosts N independent Raft groups per node, creates/destroys groups
- `RebalanceManager` — rebalance loop triggered by membership changes or intervals
- `ResourceRouter` — claim/release/route/transfer resources across nodes
- `ChangeFeed` — per-partition mutation log (emits split events downstream)

### What to build

`PartitionSplitManager` — orchestrates live partition splits without downtime.

Responsibilities:

1. **Detection**: monitor per-partition metrics via a consumer-supplied callback:
   ```typescript
   interface PartitionMetrics {
     partitionId: PartitionId;
     sizeBytes: number;
     readThroughput: number;  // ops/sec over sliding window
     writeThroughput: number;
   }
   type MetricsProvider = (partitionId: PartitionId) => PartitionMetrics;
   ```

2. **Decision**: configurable thresholds trigger a split:
   - `maxPartitionSizeBytes` (default 10GB)
   - `maxPartitionThroughput` (default: table's provisioned capacity * 1.5)
   - Cooldown period between splits (default 5 min)

3. **Split key selection**: given a partition's key range, pick the split point:
   - Default: midpoint of the hash range
   - Optional: consumer-supplied callback for load-aware splitting (e.g., pick the key that divides throughput 50/50)

4. **Orchestration sequence** (the hard part):
   ```
   a. Mark partition as "splitting" (reject new writes briefly OR buffer them)
   b. Snapshot current partition data (via KVStore.snapshot())
   c. Call RangePartitioner.split(partitionId, splitKey) → [left, right]
   d. Create new Raft group for the right partition via MultiRaftCoordinator.createGroup()
   e. Bulk-load right partition's data subset into the new group
   f. Update InMemoryPartitionMap: remove parent, upsert left + right
   g. Resume writes — route to correct child partition
   h. Emit 'partition:split' event for downstream (stream shard splitting, routing updates)
   ```

5. **Split-during-traffic**: the brief pause (step a) should be < 100ms. Writes that arrive during split are buffered and replayed to the correct child after step g.

6. **Events**:
   ```typescript
   'partition:split-started': { parentId, splitKey }
   'partition:split-completed': { parentId, leftId, rightId }
   'partition:split-failed': { parentId, error }
   ```

### What this does NOT cover

- Partition merge (inverse of split) — follow-up handoff
- Cross-node data migration after split (that's `RebalanceManager`'s job — it sees the new partition and may decide to move it)
- Consumer-specific routing propagation (consumer wires `partition:split-completed` to their routing layer)

### File placement

```
src/cluster/partition/
├── PartitionSplitManager.ts   — orchestrator
├── SplitKeyStrategy.ts        — midpoint + pluggable strategies
├── types.ts                   — (extend existing) add split-related types
└── index.ts                   — (extend existing barrel)
```

### Acceptance criteria

- Split completes in < 5s for a 1GB partition
- Write unavailability during split < 100ms
- After split, both child partitions serve reads/writes independently
- `partition:split-completed` event includes both child partition descriptors
- Integrates with `MultiRaftCoordinator.createGroup()` for the new Raft group
- Integrates with `RangePartitioner.split()` for the partition map mutation
- Consumer can subscribe to events and update their routing layer

### Effort

2-3 weeks

---

## Handoff 3: Durable ChangeFeed (WAL-backed)

### What exists today

- `ChangeFeed<K,V>` interface (`src/cluster/changefeed/ChangeFeed.ts`)
- `InMemoryChangeFeed` — bounded ring buffer (LOSSY — oldest mutations dropped when buffer full)
- `WALWriter` / `WALReader` / `WALSegmentManager` — segmented write-ahead log with checksums, rotation, fsync

The `ChangeFeed` docstring says:
> "Library does NOT ship a durable change-feed implementation; consumers with durability requirements wire one over WAL / RaftLog / external storage."

### What to build

`DurableChangeFeed<K,V>` implementing `ChangeFeed<K,V>`, backed by WAL segments.

1. **Write path**: `publish(mutation)` → append to WAL via `WALWriter`. Cursor = segment:offset pair (encoded as opaque string).

2. **Read path**: `subscribe(cursor?)` → if cursor is null, start from earliest retained segment. Otherwise seek to the segment:offset and tail from there. Returns `AsyncIterable<MutationWithCursor<K,V>>`.

3. **Retention policy** (configurable):
   - Time-based: delete segments older than N hours (default 24h)
   - Size-based: keep total WAL size under N bytes
   - Consumers that archive segments (via Handoff 4) can set aggressive local retention

4. **Segment lifecycle**:
   - Active segment receives writes
   - When segment exceeds size threshold, rotate via `WALSegmentManager`
   - Background task prunes segments past retention
   - Cursor validation: if a subscriber's cursor points to a pruned segment, throw `CursorEvictedError` (same as InMemoryChangeFeed)

5. **Tailing**: subscribers that have caught up to the head block on a condition variable / async queue until the next mutation is published. No polling.

6. **Configuration**:
   ```typescript
   interface DurableChangeFeedOptions {
     dataDir: string;
     segmentSizeBytes?: number; // default 64MB
     retentionMs?: number; // default 86_400_000 (24h)
     retentionBytes?: number; // default unlimited
     fsyncIntervalMs?: number; // default 1000
   }
   ```

### File placement

```
src/cluster/changefeed/
├── DurableChangeFeed.ts    — WAL-backed implementation
├── index.ts                — (extend barrel)
└── types.ts                — (extend with DurableChangeFeedOptions)
```

### Acceptance criteria

- Passes `ChangeFeed` contract tests (same interface as `InMemoryChangeFeed`)
- Survives kill -9: restart reconstructs subscriber state from WAL
- 100k mutations/sec sustained write throughput
- Subscriber catches up from 1M backlog in < 10s
- Retention pruning doesn't block writes
- `CursorEvictedError` thrown correctly when cursor is too old

### Effort

1-2 weeks

---

## Handoff 4: Object Store Backup Sink

### What exists today

- `CheckpointWriter` / `CheckpointReader` — snapshot checkpointing with LSN tracking
- `atomicWrite` — safe file writes
- No concept of shipping data to an external durable store

### What to build

`BackupSink` interface + `FileSystemBackupSink` reference impl for continuous backup shipping.

1. **Interface**:
   ```typescript
   interface SegmentMeta {
     id: string;
     partitionId: PartitionId;
     startCursor: Cursor;
     endCursor: Cursor;
     sizeBytes: number;
     createdAt: number;
   }

   interface BackupSink {
     append(segment: Buffer, meta: SegmentMeta): Promise<void>;
     list(partitionId: PartitionId, opts?: { after?: Cursor; limit?: number }): AsyncIterable<SegmentMeta>;
     read(segmentId: string): Promise<Buffer>;
     delete(segmentId: string): Promise<void>;
     latestCursor(partitionId: PartitionId): Promise<Cursor | null>;
   }
   ```

2. **FileSystemBackupSink**: writes segments to `{baseDir}/{partitionId}/{segmentId}.wal` with metadata sidecar files. Suitable for local disk, NFS, or mounted object storage (FUSE).

3. **BackupShipper**: connects `DurableChangeFeed` → `BackupSink`:
   - Subscribes to the change feed
   - Batches mutations into segments (configurable size/time window)
   - Ships completed segments to the sink
   - Tracks the last shipped cursor so restart resumes without replay

4. **Restore path**: `BackupRestorer` reads segments from the sink in cursor order and replays mutations into a `KVStore`. Used for PITR (point-in-time recovery to any cursor within retained segments).

### File placement

```
src/persistence/backup/
├── BackupSink.ts           — interface
├── FileSystemBackupSink.ts — reference impl
├── BackupShipper.ts        — changefeed → sink connector
├── BackupRestorer.ts       — sink → KVStore replay
├── index.ts                — barrel
└── types.ts                — SegmentMeta, config types
```

### Why the library doesn't ship an S3 impl

The library has no cloud SDK dependency and should not acquire one. The interface is designed so consumers can implement `BackupSink` over S3, GCS, Azure Blob, or MinIO with ~50 lines of glue. The `FileSystemBackupSink` covers local testing and FUSE-mounted object stores.

### Acceptance criteria

- `BackupShipper` keeps up with 50k mutations/sec without falling behind
- Restart after crash resumes from last shipped cursor (no duplicate segments, no gaps)
- `BackupRestorer` can rebuild a 10GB partition from segments in < 5 minutes
- PITR: restore to any cursor within the retained window

### Effort

1 week

---

## Handoff 5: 2PC Transaction Coordinator

### What exists today

- `TransactionCoordinator` (`src/cluster/transaction/TransactionCoordinator.ts`) — Calvin-style deterministic transactions. NO locks, NO abort, NO rollback. Correctness via determinism: same global order on all replicas → same outcome.
- `TransactionSequencer` — assigns global order
- `TransactionExecutor` — per-partition apply
- `Transaction<TOp>`, `TransactionResult`, `TransactionStepResult` types

### The gap

DynamoDB's `TransactWriteItems` / `TransactGetItems` use 2PC semantics:
- Prepare: validate preconditions + acquire locks on all participating items
- Commit: apply if all partitions prepared successfully
- Rollback: release locks if any partition fails prepare
- Idempotency: `ClientRequestToken` deduplicates retries within a 10-minute window

The Calvin-style coordinator is great for deterministic workloads but doesn't support:
- Conditional writes (`ConditionExpression` that may fail)
- Read-your-writes isolation within a transaction
- Abort semantics (DynamoDB transactions either fully commit or fully roll back)

### What to build

`TwoPhaseTransactionCoordinator<TOp>` as a sibling to the existing Calvin-style coordinator.

1. **Prepare phase**:
   ```typescript
   interface PrepareResult {
     partitionId: PartitionId;
     status: 'prepared' | 'conflict' | 'condition-failed';
     lockToken?: string;
   }
   ```
   - Route each op to its partition via `partitionForOp`
   - Call `executor.prepare(partitionId, op)` — partition acquires row-level locks, validates preconditions
   - If ALL partitions return `prepared`, proceed to commit
   - If ANY partition returns `conflict` or `condition-failed`, proceed to rollback

2. **Commit phase**:
   - Call `executor.commit(partitionId, lockToken)` on all prepared partitions
   - Partition applies the mutation and releases locks

3. **Rollback phase**:
   - Call `executor.rollback(partitionId, lockToken)` on all prepared partitions
   - Partition releases locks without applying

4. **Timeouts + deadlock prevention**:
   - Per-transaction timeout (default 30s)
   - If coordinator crashes after prepare but before commit/rollback: lock timeout on each partition auto-releases after N seconds
   - Deterministic lock ordering within a partition to prevent deadlocks between concurrent transactions

5. **Idempotency**:
   - Optional `clientRequestToken` on the transaction
   - If a transaction with the same token was already committed within the idempotency window, return the cached result
   - Window is configurable (default 10 minutes, matching DynamoDB)

6. **Interface**:
   ```typescript
   interface TwoPhaseTransactionCoordinatorOptions<TOp> {
     executor: TwoPhaseTransactionExecutor<TOp>;
     partitionForOp: (op: TOp) => PartitionId;
     metrics?: MetricsRegistry;
     timeoutMs?: number; // default 30_000
     idempotencyWindowMs?: number; // default 600_000
   }

   interface TwoPhaseTransactionExecutor<TOp> {
     prepare(partitionId: PartitionId, ops: readonly TOp[]): Promise<PrepareResult>;
     commit(partitionId: PartitionId, lockToken: string): Promise<void>;
     rollback(partitionId: PartitionId, lockToken: string): Promise<void>;
   }
   ```

### File placement

```
src/cluster/transaction/
├── TwoPhaseTransactionCoordinator.ts
├── TwoPhaseTransactionExecutor.ts  — interface (consumer implements)
├── IdempotencyStore.ts             — token dedup store interface + in-memory impl
├── types.ts                        — (extend existing with 2PC types)
└── index.ts                        — (extend barrel)
```

### Relationship to existing Calvin coordinator

Both coordinators coexist. Consumers choose based on workload:
- Calvin (`TransactionCoordinator`): high-throughput, no conditionals, deterministic replay
- 2PC (`TwoPhaseTransactionCoordinator`): conditional writes, read-your-writes, abort semantics

### Acceptance criteria

- All-or-nothing: if any partition fails prepare, no partition commits
- Lock release: locks always release (on commit, rollback, OR timeout)
- Idempotency: same `clientRequestToken` within window returns cached result
- Concurrent transactions on overlapping keys: one wins, other gets `conflict`
- p99 latency < 50ms for 2-partition transaction (in-process, no network)
- No deadlocks under concurrent load (verified by stress test)

### Effort

2-3 weeks

---

## Sequencing

```
P2.1  Handoff 1 (Disk KV / LSM)           — 2-3 weeks  [no dependencies]
P2.2  Handoff 3 (Durable ChangeFeed)       — 1-2 weeks  [no dependencies]
      Handoff 4 (Backup Sink)              — 1 week     [depends on Handoff 3]
P2.3  Handoff 2 (Partition Split)          — 2-3 weeks  [depends on Handoff 1 for data splitting]
P2.4  Handoff 5 (2PC Coordinator)          — 2-3 weeks  [no dependencies]
```

Handoffs 1, 2/3, and 5 can proceed in parallel. Handoff 2 (partition split) should wait for Handoff 1 (disk KV) so the split orchestrator can split disk-backed data, not just in-memory maps.

---

## How managed-nosql-store will consume these

Once shipped, managed-nosql-store wires:

1. **Handoff 1** → Replace Stream B's consumer-built LSM with the library's `DiskKVStore`. ItemStore becomes a thin adapter over `PaginatedKVStore<string, Item>`.

2. **Handoff 2** → Wire `PartitionSplitManager` into Stream D's adaptive capacity. When a partition saturates RCU and has >10GB data, trigger split. Connect `partition:split-completed` to Stream F's `MetadataService` for routing updates and to DynamoDB Streams for shard splitting.

3. **Handoff 3 + 4** → Replace current snapshot + WAL PITR with continuous backup: `DurableChangeFeed` → `BackupShipper` → S3-backed `BackupSink`. Enables 35-day PITR window matching real DynamoDB.

4. **Handoff 5** → Wire `TwoPhaseTransactionCoordinator` to `TransactWriteItems` / `TransactGetItems` handlers. The existing `TransactionExecutor` becomes the 2PC executor with DynamoDB's `ConditionExpression` evaluation in the prepare phase.

---

## Context for the distributed-core agent

- managed-nosql-store is pinned at `distributed-core#1682d1c`. Newer SHAs (44944ec, 90bb5be) fail npm install — fix that first (handoff #380).
- The `KVStore` contract test suite (mentioned in KVStore.ts docstring) should be the acceptance gate for Handoff 1.
- `RangePartitioner.split()` already works — Handoff 2 orchestrates around it, not re-implements it.
- The `ChangeFeed` interface is stable (B3 phase). Handoff 3 adds a durable impl, not a new interface.
- The 2PC coordinator (Handoff 5) should NOT modify the existing Calvin coordinator — they coexist as alternative strategies.
