# Backup + Point-in-Time Restore Design

## Current Implementation (Phase 6)

### SnapshotManager

Full-snapshot backup system for disaster recovery:

- **Periodic snapshots**: Serialize entire ItemStore state to JSON
- **Retention**: Automatic cleanup of snapshots older than 35 days (configurable)
- **Restore**: Deserialize snapshot to reconstruct ItemStore
- **Acceptance**: Backup → restore roundtrip recovers exact state ✅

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

## Phase 8 Evolution: PITR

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

## Implementation Plan (Phase 8)

### 8.1 WAL Infrastructure

1. **WALWriter**: Append-only log with segment rotation
2. **WALReader**: Replay log entries from offset
3. **Integration**: Hook into putItem/updateItem/deleteItem operations

### 8.2 Object Storage Integration

1. **Uploader**: Async upload of WAL segments + snapshots
2. **Downloader**: Fetch segments/snapshots for restore
3. **Cleanup**: Delete segments/snapshots older than retention window

### 8.3 PITR Restore

1. **Snapshot Selection**: Binary search for snapshot ≤ target_time
2. **WAL Replay**: Stream WAL entries from snapshot_time → target_time
3. **Time Filtering**: Stop replay at target_time (inclusive)

### 8.4 Acceptance Criteria

- ✅ Restore to any second within 35-day window
- ✅ WAL segments uploaded to S3/GCS within 60 seconds
- ✅ Full snapshot taken every 6 hours
- ✅ Restore operation completes in <5 minutes for 1M items
- ✅ Integration test: corrupt store → restore to T-1h → verify exact state

---

## Current Status

**Phase 6**: SnapshotManager implemented with full snapshots + retention
**Phase 8**: PITR landed (snapshot + WAL replay) — see `src/backup/SnapshotManager.ts` and `src/backup/WalManager.ts`

For Phase 6, the backup → restore roundtrip works as specified. PITR requires Phase 8 distributed-core integration (WAL + object storage).

---

## Raft Snapshots (in-flight)

Separate from the disk-based `SnapshotManager` above, the Raft state machine in
`src/cluster/raft/DynamoStateMachine.ts` exposes `exportUserState()` /
`importUserState()` so a follower joining or catching up can be initialized
from a single state-machine snapshot instead of replaying the full log.

Today `exportUserState()` walks every table via `store.scan(tableName)` and
serializes both schema and items, so newly-joining followers do receive item
data along with the table definitions. A sibling agent on the
**`parallel/snapshot-expand-v2`** branch is rebuilding this path to harden
the encoding (streaming chunks, deterministic key derivation, GSI/LSI
re-projection on import) and to add coverage for the edge cases that the
current path glosses over (large items, `B` attributes, sets).

Operators tracking that work should consult the `parallel/snapshot-expand-v2`
branch directly. This document is **not** blocked on its merge — the
existing snapshot path is correct for the small/in-process clusters covered
by `MultiNodeCluster` and the integration tests.
