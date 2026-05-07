# Extract to distributed-core: Merge Plan

**Goal:** Move battle-tested infrastructure from managed-nosql-store into distributed-core so both the DynamoDB and future Cassandra projects benefit.

**Principle:** distributed-core already has strong generic interface conventions (`KVStore<K,V>`, `ChangeFeed<K,V>`, `ConflictResolver<V>`, etc.). Every extraction must follow this pattern: generic interface + in-memory reference + factory/callback injection.

---

## Phase 1: Zero-coupling extractions (Day 1)

These files have no `Item`/`Key`/`TableSchema` imports. Move directly.

### 1.1 LRUCache → `src/persistence/cache/LRUCache.ts`

**Source:** `managed-nosql-store/src/store/LRUCache.ts` (242 lines)

**Target location in d-c:** `src/persistence/cache/LRUCache.ts`

**Interface:**
```typescript
export class LRUCache<K, V> {
  constructor(capacity: number);
  get(key: K): V | undefined;
  put(key: K, value: V): void;
  delete(key: K): boolean;
  has(key: K): boolean;
  clear(): void;
  size(): number;
  keys(): IterableIterator<K>;
}
```

**Export from:** `src/index.ts` under persistence section.

**Why Cassandra needs it:** Row cache, key cache, partition-key filter cache — all LRU.

---

### 1.2 LogReplicator → `src/cluster/replication/logReplica/LogReplicator.ts`

**Source:** `managed-nosql-store/src/cluster/LogReplicator.ts` (241 lines)

**Target location:** `src/cluster/replication/logReplica/`

**Interface:**
```typescript
export interface LogReplicaTransport<E> {
  send(target: string, entries: E[], fromSeq: number): Promise<number>; // returns ackSeq
}

export interface LogReplicatorConfig {
  targets: string[];
  flushIntervalMs?: number;
  maxBatchSize?: number;
}

export class LogReplicator<E> {
  constructor(config: LogReplicatorConfig, transport: LogReplicaTransport<E>);
  enqueue(entry: E): number; // returns assigned seq
  flush(): Promise<void>;
  start(): void;
  stop(): void;
  getAckWatermark(): number;
}
```

**No changes needed:** Already generic — parameterized over entry type `E`.

**Why Cassandra needs it:** CommitLog shipping to remote datacenters (async replication).

---

### 1.3 LogReplicaReceiver → `src/cluster/replication/logReplica/LogReplicaReceiver.ts`

**Source:** `managed-nosql-store/src/cluster/LogReplicaReceiver.ts` (164 lines)

**Interface:**
```typescript
export interface LogReplicaReceiverConfig {
  maxEntries?: number; // retention ring size
}

export class LogReplicaReceiver<E> {
  constructor(config?: LogReplicaReceiverConfig);
  receive(entries: E[], fromSeq: number): number; // returns ackSeq
  getEntries(fromSeq: number, toSeq?: number): E[];
  getLatestSeq(): number;
}

export class InMemoryLogReplicaTransport<E> implements LogReplicaTransport<E> {
  constructor(receiver: LogReplicaReceiver<E>);
}
```

**Why Cassandra needs it:** Receives commitlog segments from peers during cross-DC replication.

---

## Phase 2: Light abstraction (Day 2)

These need the DynamoDB-specific types replaced with callbacks or generics.

### 2.1 ReadRepairManager → `src/cluster/quorum/ReadRepairManager.ts`

**Source:** `managed-nosql-store/src/cluster/ReadRepairManager.ts` (192 lines)

**Current coupling:** Uses `LWWResponseAggregator` and assumes timestamp-based freshness.

**Target interface:**
```typescript
export interface ReadRepairTransport<K, V> {
  writeback(target: string, key: K, value: V): Promise<void>;
}

export interface FreshnessComparator<V> {
  isFresher(a: V, b: V): boolean;
}

export interface ReadRepairConfig {
  enabled?: boolean;
  maxConcurrentRepairs?: number;
}

export class ReadRepairManager<K, V> {
  constructor(
    transport: ReadRepairTransport<K, V>,
    comparator: FreshnessComparator<V>,
    config?: ReadRepairConfig,
  );
  
  maybeRepair(
    key: K,
    freshValue: V,
    responses: Array<{ nodeId: string; value: V | undefined }>,
  ): void; // fire-and-forget

  stats(): { attempted: number; succeeded: number; failed: number };
}
```

**Fits next to:** Existing `src/cluster/quorum/QuorumProtocol.ts` — read repair is the natural complement to quorum reads.

**Why Cassandra needs it:** Read repair is a core Cassandra feature. After a quorum read, the coordinator sends the newest cell version back to any replica that returned stale data.

---

### 2.2 CapacityManager → `src/cluster/admission/CapacityManager.ts`

**Source:** `managed-nosql-store/src/capacity/` (CapacityManager + TokenBucket, ~300 lines relevant)

**Current coupling:** `Item` type for size calculation, RCU/WCU naming.

**Target interface:**
```typescript
export interface TokenBucketConfig {
  capacity: number;
  refillRate: number; // tokens per second
  maxBurstSeconds?: number; // default 300
}

export class TokenBucket {
  constructor(config: TokenBucketConfig);
  tryConsume(tokens: number): boolean;
  refill(): void;
  available(): number;
}

export interface CapacityManagerConfig<T> {
  sizeEstimator: (item: T) => number;
  defaultMode: 'provisioned' | 'on_demand';
}

export class CapacityManager<T> {
  constructor(config: CapacityManagerConfig<T>);
  register(partitionId: string, read: TokenBucketConfig, write: TokenBucketConfig): void;
  consumeRead(partitionId: string, item: T): boolean;
  consumeWrite(partitionId: string, item: T): boolean;
  runAdaptiveCapacity(): void; // hot-to-cold reallocation
}
```

**Fits next to:** Existing `src/server/AdmissionHttpServer.ts` (d-c already has admission control — this complements it with per-partition token buckets).

**Why Cassandra needs it:** `partition_key_rate_limiter`, native transport backpressure, compaction throttling.

---

### 2.3 AutoScaler → `src/cluster/admission/AutoScaler.ts`

**Source:** `managed-nosql-store/src/capacity/AutoScaler.ts` (361 lines)

**Current coupling:** Reads from CapacityManager metrics, adjusts RCU/WCU.

**Target interface:**
```typescript
export interface ScalingMetrics {
  utilizationPercent: number;
  partitionId: string;
}

export interface AutoScalerConfig {
  targetUtilization: number; // 0.0-1.0
  scaleUpCooldownMs: number;
  scaleDownCooldownMs: number;
  minCapacity: number;
  maxCapacity: number;
  evaluationIntervalMs: number;
}

export interface ScaleAction {
  partitionId: string;
  direction: 'up' | 'down';
  newCapacity: number;
}

export class AutoScaler {
  constructor(
    config: AutoScalerConfig,
    metricsSource: () => ScalingMetrics[],
    applyAction: (action: ScaleAction) => void,
  );
  start(): void;
  stop(): void;
  evaluate(): ScaleAction[]; // for testing
}
```

**Why Cassandra needs it:** Auto-adjusting compaction throughput, rate limiter thresholds based on observed workload.

---

### 2.4 PartitionMergeAutoTrigger → `src/cluster/partition/PartitionMergeAutoTrigger.ts`

**Source:** `managed-nosql-store/src/cluster/PartitionMergeAutoTrigger.ts` (286 lines)

**Current coupling:** Minimal — uses `CapacityManager` for utilization metrics.

**Target interface:**
```typescript
export interface MergeCandidate {
  partitionA: PartitionId;
  partitionB: PartitionId;
  utilization: number;
}

export interface PartitionMergeAutoTriggerConfig {
  utilizationThreshold: number; // default 0.20
  sustainedDurationMs: number; // default 15 minutes
  evaluationIntervalMs: number; // default 60s
}

export class PartitionMergeAutoTrigger {
  constructor(
    config: PartitionMergeAutoTriggerConfig,
    partitionMap: PartitionMap<unknown>,
    utilizationSource: (partitionId: PartitionId) => number,
    mergeExecutor: (a: PartitionId, b: PartitionId) => Promise<void>,
  );
  start(): void;
  stop(): void;
  evaluateAndMerge(): Promise<MergeCandidate[]>; // for testing
}
```

**Fits next to:** Existing `src/cluster/partition/PartitionMergeManager.ts` — this adds the auto-trigger policy on top.

**Why Cassandra needs it:** After decommissioning a node, adjacent token ranges become underutilized and should merge.

---

## Phase 3: Deeper abstraction (Day 3)

### 3.1 TTLSweeper → `src/persistence/ttl/TTLSweeper.ts`

**Source:** `managed-nosql-store/src/ttl/TTLSweeper.ts` (250 lines)

**Current coupling:** Reads `item[ttlAttribute].N` (DynamoDB attribute format), calls `ItemStore.delete()`.

**Note:** distributed-core already has `src/persistence/ttl/` with `Expirable<K>` and `InMemoryTTLStore`. The managed-nosql-store sweeper is more battle-tested (write-observer pattern, incremental index).

**Target: Enhance existing d-c TTL module:**
```typescript
// Enhance existing Expirable interface
export interface TTLSweeperConfig<K> {
  sweepIntervalMs: number;
  batchSize?: number;
}

export interface TTLStore<K> {
  getExpiredKeys(nowMs: number, limit: number): K[];
  remove(key: K): void;
  track(key: K, expiresAtMs: number): void;
  untrack(key: K): void;
}

export class TTLSweeper<K> {
  constructor(
    config: TTLSweeperConfig<K>,
    store: TTLStore<K>,
    onExpire: (key: K) => void,
  );
  start(): void;
  stop(): void;
  sweep(): number; // returns count expired
}
```

**Why Cassandra needs it:** `gc_grace_seconds` tombstone collection, cell-level TTL expiration.

---

### 3.2 ContinuousBackupsManager → `src/persistence/backup/ContinuousBackupsManager.ts`

**Source:** `managed-nosql-store/src/cluster/ContinuousBackupsManager.ts` (67 lines)

**Target interface:**
```typescript
export interface ContinuousBackupState {
  enabled: boolean;
  enabledAt?: number;
  earliestRestorableTime?: number;
  latestRestorableTime?: number;
}

export class ContinuousBackupsManager {
  constructor(retentionDays?: number);
  getStatus(partitionId: string): ContinuousBackupState;
  setEnabled(partitionId: string, enabled: boolean): void;
}
```

**Fits next to:** Existing `src/persistence/snapshot/` and backup primitives.

**Why Cassandra needs it:** Incremental backup state tracking (Cassandra's `nodetool snapshot` + incremental backup).

---

## Integration Checklist

For each extraction:

```
□ Create file in distributed-core at target location
□ Ensure zero imports from managed-nosql-store types
□ Add to src/index.ts barrel exports
□ Write unit tests in distributed-core (port relevant tests)
□ Update managed-nosql-store to import from distributed-core
□ Remove original file from managed-nosql-store
□ Run both test suites green
```

---

## File Mapping Summary

| managed-nosql-store | → distributed-core | Effort |
|---|---|---|
| `src/store/LRUCache.ts` | `src/persistence/cache/LRUCache.ts` | Copy |
| `src/cluster/LogReplicator.ts` | `src/cluster/replication/logReplica/LogReplicator.ts` | Copy |
| `src/cluster/LogReplicaReceiver.ts` | `src/cluster/replication/logReplica/LogReplicaReceiver.ts` | Copy |
| `src/cluster/ReadRepairManager.ts` | `src/cluster/quorum/ReadRepairManager.ts` | Generify response type |
| `src/capacity/CapacityManager.ts` | `src/cluster/admission/CapacityManager.ts` | Extract `TokenBucket`, generify `T` |
| `src/capacity/AutoScaler.ts` | `src/cluster/admission/AutoScaler.ts` | Callback-ify metrics + actions |
| `src/cluster/PartitionMergeAutoTrigger.ts` | `src/cluster/partition/PartitionMergeAutoTrigger.ts` | Callback-ify utilization source |
| `src/ttl/TTLSweeper.ts` | `src/persistence/ttl/TTLSweeper.ts` | Enhance existing module |
| `src/cluster/ContinuousBackupsManager.ts` | `src/persistence/backup/ContinuousBackupsManager.ts` | Copy + rename partition concept |

---

## What stays in managed-nosql-store (thin wrappers)

After extraction, managed-nosql-store keeps only the DynamoDB-specific bindings:

```typescript
// src/capacity/index.ts — thin wrapper
import { CapacityManager, TokenBucket } from 'distributed-core';
import { Item } from '../types';

export function calculateItemSizeBytes(item: Item): number { /* DDB-specific */ }

export const capacityManager = new CapacityManager<Item>({
  sizeEstimator: calculateItemSizeBytes,
  defaultMode: 'on_demand',
});
```

```typescript
// src/ttl/TTLSweeper.ts — thin wrapper
import { TTLSweeper as GenericSweeper } from 'distributed-core';
import { Item } from '../types';

function extractTtl(item: Item, attr: string): number | null {
  const val = item[attr];
  if (val && 'N' in val) return parseInt(val.N, 10) * 1000;
  return null;
}
```

```typescript
// src/cluster/ReadRepairManager.ts — thin wrapper
import { ReadRepairManager as GenericRRM } from 'distributed-core';

const comparator = { isFresher: (a, b) => a.timestamp > b.timestamp };
```

---

## Dependency Graph (post-extraction)

```
distributed-core (v0.16.0)
├── persistence/cache/LRUCache
├── persistence/ttl/TTLSweeper
├── persistence/backup/ContinuousBackupsManager
├── cluster/replication/logReplica/{Replicator,Receiver}
├── cluster/quorum/ReadRepairManager
├── cluster/admission/{CapacityManager,AutoScaler,TokenBucket}
└── cluster/partition/PartitionMergeAutoTrigger

managed-nosql-store (imports from d-c v0.16.0)
├── DDB-specific size estimator → CapacityManager<Item>
├── DDB-specific TTL extractor → TTLSweeper<Key>
├── LWW comparator → ReadRepairManager<Key, Item>
└── DDB-specific log entry → LogReplicator<WalEntry>

future-cassandra-store (imports from d-c v0.16.0)
├── Cell-size estimator → CapacityManager<Cell>
├── gc_grace_seconds → TTLSweeper<CellKey>
├── Cell-timestamp comparator → ReadRepairManager<CellKey, Cell>
└── CommitLog entry → LogReplicator<CommitLogSegment>
```

---

## Execution Order

| Day | Phase | Files | Test impact |
|---|---|---|---|
| 1 | Phase 1 | LRUCache, LogReplicator, LogReplicaReceiver | No managed-nosql-store changes (additive to d-c) |
| 2 | Phase 2 | ReadRepairManager, CapacityManager, AutoScaler, MergeAutoTrigger | managed-nosql-store switches to d-c imports |
| 3 | Phase 3 | TTLSweeper, ContinuousBackupsManager | managed-nosql-store thin wrappers |
| 3 | Finalize | Bump d-c to v0.16.0, update managed-nosql-store dep, delete originals | Full test suite both projects |

---

## Validation

After each phase:
1. `cd distributed-core && npm test` — all d-c tests green
2. `cd managed-nosql-store && npx vitest run` — all 1474 tests green
3. No DynamoDB-specific types (`Item`, `Key`, `TableSchema`) anywhere in extracted code
