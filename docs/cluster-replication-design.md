# Multi-Instance Replication Design

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    3-Node Cluster                            │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐    │
│  │   Node 1     │   │   Node 2     │   │   Node 3     │    │
│  │  (LEADER)    │   │  (FOLLOWER)  │   │  (FOLLOWER)  │    │
│  │              │   │              │   │              │    │
│  │  ItemStore   │   │  ItemStore   │   │  ItemStore   │    │
│  │  ┌────────┐  │   │  ┌────────┐  │   │  ┌────────┐  │    │
│  │  │ Raft   │  │   │  │ Raft   │  │   │  │ Raft   │  │    │
│  │  │ Log    │  │   │  │ Log    │  │   │  │ Log    │  │    │
│  │  └────────┘  │   │  └────────┘  │   │  └────────┘  │    │
│  └──────┬───────┘   └──────┬───────┘   └──────┬───────┘    │
│         │                  │                  │             │
│         └──────────────────┴──────────────────┘             │
│                    Consensus Network                         │
└─────────────────────────────────────────────────────────────┘
```

## Raft Integration

### Log Entry Format

```typescript
interface ReplicatedLogEntry {
  index: number;
  term: number;
  operation: 'PUT' | 'UPDATE' | 'DELETE' | 'CREATE_TABLE' | 'DELETE_TABLE';
  tableName: string;
  key?: Item;
  item?: Item;
  updateExpression?: string;
  conditionExpression?: string;
  // ... other operation-specific fields
}
```

### Write Path

1. **Client → Leader**: Write request arrives at leader node
2. **Leader → Log**: Append entry to Raft log
3. **Leader → Followers**: Replicate log entry to followers
4. **Followers → Leader**: Acknowledge replication
5. **Leader → ItemStore**: Apply entry to local ItemStore (once committed)
6. **Leader → Client**: Return success

### Read Path

**Eventually Consistent Reads** (default):
- Served from any replica (local ItemStore)
- No leader roundtrip
- May see stale data if follower is behind

**Strongly Consistent Reads** (`ConsistentRead=true`):
- Routed to leader
- Read from leader's ItemStore
- Guaranteed to see latest committed writes

## Implementation with distributed-core

### Cluster Manager

```typescript
import { RaftNode, RaftLog, ConsensusModule } from 'distributed-core';

export class ClusterManager {
  private raftNode: RaftNode;
  private localStore: ItemStore;
  private isLeader: boolean = false;

  constructor(nodeId: string, peers: string[]) {
    this.raftNode = new RaftNode({
      nodeId,
      peers,
      onBecomeLeader: () => this.handleBecomeLeader(),
      onBecomeFollower: () => this.handleBecomeFollower(),
      onLogCommit: (entry) => this.applyLogEntry(entry),
    });
    this.localStore = new ItemStore();
  }

  async putItem(input: PutItemInput, consistentRead = false): Promise<PutItemOutput> {
    if (!this.isLeader) {
      // Forward to leader
      return this.forwardToLeader('PutItem', input);
    }

    // Append to Raft log
    const logEntry: ReplicatedLogEntry = {
      index: this.raftNode.nextIndex(),
      term: this.raftNode.currentTerm(),
      operation: 'PUT',
      tableName: input.tableName,
      item: input.item,
      conditionExpression: input.conditionExpression,
      // ... other fields
    };

    await this.raftNode.appendEntry(logEntry);

    // Wait for commit
    await this.raftNode.waitForCommit(logEntry.index);

    // Entry is now committed and applied to localStore
    return { /* return value */ };
  }

  async getItem(input: GetItemInput): Promise<GetItemOutput> {
    if (input.consistentRead && !this.isLeader) {
      // Route consistent reads to leader
      return this.forwardToLeader('GetItem', input);
    }

    // Eventually consistent read from local replica
    return getItem(this.localStore, input);
  }

  private applyLogEntry(entry: ReplicatedLogEntry): void {
    switch (entry.operation) {
      case 'PUT':
        putItem(this.localStore, { tableName: entry.tableName, item: entry.item! });
        break;
      case 'UPDATE':
        updateItem(this.localStore, { /* ... */ });
        break;
      case 'DELETE':
        deleteItem(this.localStore, { /* ... */ });
        break;
      // ... other operations
    }
  }

  private handleBecomeLeader(): void {
    this.isLeader = true;
    console.log('[Cluster] This node is now LEADER');
  }

  private handleBecomeFollower(): void {
    this.isLeader = false;
    console.log('[Cluster] This node is now FOLLOWER');
  }

  private async forwardToLeader(operation: string, input: any): Promise<any> {
    const leaderId = this.raftNode.getLeaderId();
    if (!leaderId) {
      throw new Error('No leader available');
    }

    // HTTP request to leader node
    const response = await fetch(`http://${leaderId}:8000/${operation}`, {
      method: 'POST',
      body: JSON.stringify(input),
    });

    return response.json();
  }
}
```

## Write Durability

When a write is acknowledged, and what can still lose it:

- **Raft mode (`NODE_ID` set).** distributed-core's `RaftLog` fsyncs every
  append before the node answers the leader, and the leader acknowledges the
  client only after a majority has the entry. An acknowledged write is on
  stable storage on a majority of nodes, so losing it takes losing a
  majority's disks. A one-voter cluster gives the same guarantee for its one
  disk.
- **`DurableItemStore` (the library's single-node WAL store).** It takes a
  `syncOnCommit` option, **on by default**: each mutation (`put`, `delete`,
  `createTable`, `updateTable`, `deleteTable`) fsyncs the WAL before its
  promise resolves, so nothing acknowledged is lost to a process crash, an OS
  crash or a power failure.
  With `syncOnCommit: false` the WAL is fsynced on a timer instead
  (`syncIntervalMs`, default 1000 ms). A process crash still loses nothing,
  because each append has already been written to the kernel. An OS crash or
  power failure loses every write acknowledged since the last completed
  fsync: up to `syncIntervalMs` of acknowledged writes (1 s by default), plus
  any acknowledged while that fsync was still running. Turn it off only when
  another layer already makes the write durable.
- **Standalone server (no `NODE_ID`).** Items live in memory, as with
  DynamoDB Local's `-inMemory`; only table schemas are written to
  `DATA_DIR`. A restart loses every item. Run a one-voter Raft node to keep
  data.

## Failure Scenarios

### Leader Failure

1. **Detection**: Followers detect missing heartbeats (timeout: 1s)
2. **Election**: Followers initiate leader election
3. **New Leader**: Node with most up-to-date log wins
4. **Recovery Time**: < 5s (per acceptance criteria)

**Data Loss**: None — Raft guarantees committed writes survive leader failure

### Follower Failure

1. **Detection**: Leader detects follower is unreachable
2. **Writes Continue**: Leader can commit with majority (2/3 nodes)
3. **Catch-Up**: When follower recovers, leader sends missing log entries

### Network Partition

**Split-Brain Prevention**: Raft's majority quorum prevents split-brain

- **Scenario**: 3-node cluster partitions into [Leader, Follower] and [Follower]
- **Result**: 
  - Partition with 2 nodes (majority) elects new leader
  - Partition with 1 node (minority) cannot accept writes
  - When partition heals, minority node catches up

## Configuration

```typescript
interface ClusterConfig {
  nodeId: string;
  peers: string[]; // ['node1:8000', 'node2:8000', 'node3:8000']
  raftConfig: {
    electionTimeoutMs: number; // 1000-2000 (randomized)
    heartbeatIntervalMs: number; // 500
    logRetentionEntries: number; // 10000 (before snapshot)
  };
}
```

## Acceptance Tests

### Test 1: Kill-Leader (No Data Loss)

```typescript
// Setup: 3-node cluster
const cluster = await startCluster(3);

// Write 1000 items
for (let i = 0; i < 1000; i++) {
  await cluster.putItem({ tableName: 'test', item: { pk: { S: `item-${i}` } } });
}

// Kill leader
await cluster.killNode(cluster.getLeaderId());

// Wait for new leader election
await cluster.waitForLeaderElection(); // Should complete within 5s

// Verify all 1000 items still accessible
const newLeader = cluster.getLeaderId();
for (let i = 0; i < 1000; i++) {
  const result = await cluster.getItem({ tableName: 'test', key: { pk: { S: `item-${i}` } } });
  assert(result.item !== undefined);
}
```

### Test 2: ConsistentRead Routing

```typescript
// Setup: 3-node cluster
const cluster = await startCluster(3);

// Write to leader
await cluster.putItem({ tableName: 'test', item: { pk: { S: 'test-key' }, value: { N: '42' } } });

// Eventually consistent read from follower (may be stale)
const follower = cluster.getFollowerNode();
const eventualRead = await follower.getItem({ tableName: 'test', key: { pk: { S: 'test-key' } } });

// Strongly consistent read (routes to leader)
const consistentRead = await follower.getItem({
  tableName: 'test',
  key: { pk: { S: 'test-key' } },
  consistentRead: true,
});

assert(consistentRead.item.value.N === '42');
```

## Performance Impact

| Metric | Single-Node | 3-Node Cluster | Delta |
|--------|-------------|----------------|-------|
| **Write Latency** | 0.001 ms | 2-5 ms | +2000-5000x (network + replication) |
| **Read Latency (eventual)** | 0.001 ms | 0.001 ms | No change (local) |
| **Read Latency (consistent)** | 0.001 ms | 1-2 ms | +1000-2000x (leader roundtrip) |
| **Write Throughput** | 1.4M ops/sec | ~10k ops/sec | -140x (consensus overhead) |

**Recommendation**: Use replication for durability, not performance. For high throughput, shard across multiple clusters.

## Anti-Entropy / Merkle Sync

`MultiNodeCluster` constructs an `AntiEntropySweeper` (see
`src/cluster/antientropy/`) that periodically Merkle-syncs every replica with
every peer to catch divergence that Raft alone cannot heal — bit-rot, missed
applies during partition, follower drift after recovery.

### What it does

- For each `(replica, table, peer)` tuple, builds a Merkle tree over the
  per-replica `ItemStore` (via `ItemStoreKVAdapter`) and exchanges roots.
- Repairs only the LOCAL replica with values pulled from the peer. The
  exchange uses distributed-core's `MerkleSyncer` (the C1 contract).
- Skips silently when both sides hash equal — a quiescent 1000-item table
  costs two scans + two hashes per peer, well under 1 ms in practice.

### Conflict resolution

Default resolver is **leader-wins**: if the peer is the current leader and the
local replica is not, the peer's value (including a tombstone, i.e.
`undefined`) overwrites the local copy. If neither side is the leader (e.g.
the leader was killed mid-sweep), the local value is kept — anti-entropy must
not amplify follower-only corruption. Callers can override via the
`resolverFactory` option.

### Wiring

```typescript
const cluster = new MultiNodeCluster({
  nodes: ['node-0', 'node-1', 'node-2'],
  antiEntropy: {
    intervalMs: 60_000,        // sweep cadence (default 60s)
    leafSize: 64,              // Merkle leaf granularity
    onDivergence: (info) => {  // alerts before convergence
      log.warn(`drift: ${info.tableName} ${info.localNodeId}↔${info.peerNodeId} keys=${info.keysCompared} repaired=${info.keysRepaired}`);
    },
  },
});
cluster.startAntiEntropy(); // off by default to keep tests deterministic
```

The sweeper is constructed by default but **not** auto-started — call
`startAntiEntropy()` (or run a one-shot `runAntiEntropySweep()` for tests).
Pass `antiEntropy: false` to skip construction entirely.

### What it does NOT do

- It is out-of-band of Raft — it never appends to the log or interacts with
  consensus. Repairs are direct writes to the local `ItemStore`.
- Default behaviour logs every divergence (`alertOnDivergence: true`) so
  operators get a signal *before* convergence happens silently.
