# Backup + Point-in-Time Restore Design

## Snapshot backups

### SnapshotManager

Full-snapshot backup system for disaster recovery:

- **Periodic snapshots**: Serialize entire ItemStore state to JSON
- **Retention**: Automatic cleanup of snapshots older than 35 days (configurable)
- **Restore**: Deserialize snapshot to reconstruct ItemStore

### Usage

```typescript
import { SnapshotManager } from 'managed-nosql-store/backup';

const backupManager = new SnapshotManager({
  backupDir: './backups',
  retentionDays: 35,
});

// Create snapshot
const snapshot = backupManager.createSnapshot(store);
// => { snapshotId: 'snapshot-1746489600-abc123', timestamp: 1746489600, ... }

// List snapshots
const snapshots = backupManager.listSnapshots();

// Restore from snapshot
const restoredStore = backupManager.restoreSnapshot(snapshot.snapshotId);
```

### Limitations

- ❌ **No PITR**: Can only restore to snapshot timestamps (not arbitrary seconds)
- ❌ **Full snapshots only**: No incremental backups
- ❌ **No WAL**: No continuous log shipping
- ❌ **In-memory only**: Snapshots are JSON files on disk, not integrated with distributed-core

---

## Point-in-time restore

### Requirements

1. **WAL Integration**: Continuous write-ahead log for all mutations (PutItem/UpdateItem/DeleteItem)
2. **Log Shipping**: Stream WAL segments to durable storage (S3/GCS)
3. **Snapshot + WAL Replay**: Restore = load snapshot + replay WAL from snapshot time → target time
4. **Retention Window**: Default 35 days, configurable

### Architecture

```
┌──────────────┐
│ ItemStore    │
└──────┬───────┘
       │ PutItem/UpdateItem/DeleteItem
       ▼
┌──────────────────────────────────┐
│ WAL Writer                        │
│ - Append operation to log         │
│ - Segment rotation (1 GB)         │
│ - Async upload to object storage  │
└────────────┬─────────────────────┘
             │
             ▼
┌──────────────────────────────────┐
│ Object Storage (S3/GCS)           │
│ - WAL segments: wal-000001.log    │
│ - Snapshots: snapshot-123.json    │
└──────────────────────────────────┘

PITR Restore:
1. Find snapshot ≤ target_time
2. Load snapshot
3. Replay WAL segments from snapshot_time → target_time
4. Replay stops at target_time
```

### WAL Entry Format

```typescript
interface WALEntry {
  sequenceNumber: number; // Monotonic
  timestamp: number; // Milliseconds since epoch
  operation: 'PUT' | 'UPDATE' | 'DELETE';
  tableName: string;
  key: Item; // Primary key
  item?: Item; // For PUT/UPDATE
  updateExpression?: string; // For UPDATE
}
```

### Snapshot Schedule

- **Full snapshots**: Every 6 hours (4 per day)
- **WAL segments**: Continuous, rotated at 1 GB or 1 hour (whichever first)
- **Retention**: 35 days (snapshots + WAL segments)

### PITR API

```typescript
interface PITRManager {
  /**
   * Restore store to any second within retention window
   */
  restoreToTimestamp(targetTimestamp: number): ItemStore;

  /**
   * Get earliest restorable timestamp
   */
  getEarliestRestorableTime(): number;
}
```

### Example

```typescript
const pitrManager = new PITRManager({
  backupDir: './backups',
  retentionDays: 35,
});

// Restore to 2 hours ago
const targetTime = Date.now() - 2 * 60 * 60 * 1000;
const restoredStore = pitrManager.restoreToTimestamp(targetTime);
```

---

## Raft Snapshots

Separate from the disk-based `SnapshotManager` above, the Raft state machine in
`src/cluster/raft/DynamoStateMachine.ts` exposes `exportUserState()` /
`importUserState()` so a follower joining or catching up can be initialized
from a single state-machine snapshot instead of replaying the full log.

`exportUserState()` walks every table via `store.scan(tableName)` and
serializes both schema and items, so newly-joining followers receive item data
along with the table definitions. The path is sized for the small and
in-process clusters covered by `MultiNodeCluster` and the integration tests.
