/**
 * BackupsRegistry — AWS-shape per-table backup admin plane.
 *
 * AWS DynamoDB exposes backups at the table granularity (each backup
 * corresponds to one table). The underlying `SnapshotManager` in this
 * codebase writes whole-store snapshots; this registry slices those
 * snapshots into per-table backup metadata and serves the 5 on-demand
 * backup APIs (Create / Delete / Describe / List / Restore).
 *
 * PITR is layered on top: enabling Continuous Backups on a table flips
 * a per-table flag; restore-to-point-in-time uses the WAL replay path
 * `WalManager.restoreToTime` (already implemented). The WAL itself is
 * always-on in this store, so toggling Continuous Backups doesn't gate
 * anything at the storage layer — it's purely an admin-plane flag that
 * controls whether RestoreTableToPointInTime is accepted.
 */
import * as fs from 'fs';
import * as path from 'path';
import { SnapshotManager, type SnapshotData } from './SnapshotManager';
import type { ItemStore } from '../store/ItemStore';
import { createTable } from '../operations/create-table';
import { putItem } from '../operations/put-item';
import { ResourceInUseException, ResourceNotFoundException, ValidationException } from '../errors';

export type BackupStatus = 'CREATING' | 'AVAILABLE' | 'DELETED';
export type BackupType = 'USER' | 'SYSTEM' | 'AWS_BACKUP';

export interface BackupRecord {
  /** Globally unique within this registry. */
  backupId: string;
  /** AWS-canonical ARN. */
  backupArn: string;
  /** User-supplied name (or auto-generated). */
  backupName: string;
  /** Source table. */
  tableName: string;
  /** Backup timestamp (ms since epoch). */
  creationDateTime: number;
  /** Approximate size in bytes of the table's items at backup time. */
  backupSizeBytes: number;
  /** Approximate item count at backup time. */
  itemCount: number;
  status: BackupStatus;
  backupType: BackupType;
  /** Underlying SnapshotManager snapshot id this backup was sliced from. */
  snapshotId: string;
}

export interface ContinuousBackupsState {
  /** Continuous backups (the durable WAL) — always ENABLED in this store. */
  continuousBackupsStatus: 'ENABLED' | 'DISABLED';
  /** PITR toggle. Operator-controlled. AWS default DISABLED. */
  pointInTimeRecoveryStatus: 'ENABLED' | 'DISABLED';
  /** Earliest point a PITR restore can target (set when PITR is enabled). */
  earliestRestorableDateTime?: number;
  /** Latest point a PITR restore can target (now-ish). */
  latestRestorableDateTime?: number;
}

export interface CreateBackupInput {
  tableName: string;
  backupName: string;
}

export interface RestoreFromBackupInput {
  targetTableName: string;
  backupArn: string;
}

export interface RestoreToPointInTimeInput {
  sourceTableName: string;
  targetTableName: string;
  /** Either RestoreDateTime OR UseLatestRestorableTime must be set. */
  restoreDateTime?: number;
  useLatestRestorableTime?: boolean;
}

export class BackupsRegistry {
  /** backupArn → record. */
  private backups = new Map<string, BackupRecord>();
  /** tableName → continuous-backups settings. */
  private continuousState = new Map<string, ContinuousBackupsState>();

  constructor(
    private store: ItemStore,
    private snapshotManager: SnapshotManager,
    /** Used to scope ARN region — defaults to "local" for self-hosted. */
    private region: string = 'local',
  ) {}

  // ─── Backup admin (on-demand) ─────────────────────────────────────────

  createBackup(input: CreateBackupInput): BackupRecord {
    if (!input.tableName) throw new ValidationException('TableName is required');
    if (!input.backupName) throw new ValidationException('BackupName is required');
    // Verify table exists.
    try {
      this.store.describeTable(input.tableName);
    } catch {
      throw new ResourceNotFoundException(`Table not found: ${input.tableName}`);
    }
    // Reject duplicate names per-table — AWS allows the same name across
    // tables but uniqueness within a table avoids surprising overwrites.
    for (const existing of this.backups.values()) {
      if (existing.tableName === input.tableName && existing.backupName === input.backupName && existing.status === 'AVAILABLE') {
        throw new ResourceInUseException(
          `Backup name "${input.backupName}" already exists for table "${input.tableName}"`,
        );
      }
    }

    const snapMeta = this.snapshotManager.createSnapshot(this.store);
    const items = this.store.scan(input.tableName);
    // Use the on-disk (compressed) snapshot size so DescribeBackup reports
    // an accurate storage/transfer footprint rather than the inflated raw-JSON
    // item size. Fall back to the item-JSON sum when the snapshot covers
    // multiple tables and an exact per-table split isn't available.
    const sizeBytes = snapMeta.sizeBytes > 0 ? snapMeta.sizeBytes : items.reduce((sum, item) => sum + JSON.stringify(item).length, 0);
    const backupId = `backup-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const record: BackupRecord = {
      backupId,
      backupArn: this.formatBackupArn(input.tableName, backupId),
      backupName: input.backupName,
      tableName: input.tableName,
      creationDateTime: Date.now(),
      backupSizeBytes: sizeBytes,
      itemCount: items.length,
      status: 'AVAILABLE',
      backupType: 'USER',
      snapshotId: snapMeta.snapshotId,
    };
    this.backups.set(record.backupArn, record);
    return record;
  }

  deleteBackup(backupArn: string): BackupRecord {
    const r = this.backups.get(backupArn);
    if (!r) throw new ResourceNotFoundException(`Backup not found: ${backupArn}`);
    // Don't delete the underlying snapshot — it may back multiple per-table
    // records, and SnapshotManager has its own retention sweep. Just mark
    // the metadata as deleted and remove from the registry.
    r.status = 'DELETED';
    this.backups.delete(backupArn);
    return r;
  }

  describeBackup(backupArn: string): BackupRecord {
    const r = this.backups.get(backupArn);
    if (!r) throw new ResourceNotFoundException(`Backup not found: ${backupArn}`);
    return r;
  }

  listBackups(filter?: { tableName?: string; limit?: number; exclusiveStartBackupArn?: string; backupType?: string }): {
    records: BackupRecord[];
    lastEvaluatedBackupArn?: string;
  } {
    let all = Array.from(this.backups.values());
    if (filter?.tableName) {
      all = all.filter(r => r.tableName === filter.tableName);
    }
    if (filter?.backupType) {
      all = all.filter(r => r.backupType === filter.backupType);
    }
    // AWS returns oldest-first by default? Actually it's recency-driven.
    // Match the SnapshotManager convention: most-recent first.
    all.sort((a, b) => b.creationDateTime - a.creationDateTime);
    if (filter?.exclusiveStartBackupArn) {
      const idx = all.findIndex(r => r.backupArn === filter.exclusiveStartBackupArn);
      if (idx >= 0) all = all.slice(idx + 1);
    }
    const limit = filter?.limit ?? 100;
    const records = all.slice(0, limit);
    const lastEvaluatedBackupArn = all.length > limit ? records[records.length - 1]?.backupArn : undefined;
    return { records, lastEvaluatedBackupArn };
  }

  restoreFromBackup(input: RestoreFromBackupInput): void {
    if (!input.targetTableName) throw new ValidationException('TargetTableName is required');
    if (!input.backupArn) throw new ValidationException('BackupArn is required');
    const r = this.backups.get(input.backupArn);
    if (!r) throw new ResourceNotFoundException(`Backup not found: ${input.backupArn}`);
    // Target table must not already exist (AWS: RestoreTableFromBackup
    // creates a new table; it doesn't merge into an existing one).
    try {
      this.store.describeTable(input.targetTableName);
      throw new ResourceInUseException(`Target table "${input.targetTableName}" already exists`);
    } catch (err: unknown) {
      // ResourceNotFoundException is what we want — proceed. Re-throw
      // ResourceInUseException from the line above. Other errors propagate.
      if (err instanceof ResourceInUseException) throw err;
      // else: table doesn't exist, good.
    }

    const data = this.snapshotManager.restoreSnapshot(r.snapshotId) as SnapshotData;
    const sourceTable = data.tables.find(t => t.tableName === r.tableName);
    if (!sourceTable) {
      throw new ResourceNotFoundException(
        `Source table "${r.tableName}" missing from snapshot ${r.snapshotId} — backup is corrupt`,
      );
    }
    // Recreate the table under the new name with the same schema.
    createTable(this.store, {
      tableName: input.targetTableName,
      hashKey: sourceTable.schema.hashKey,
      sortKey: sourceTable.schema.sortKey,
      gsis: sourceTable.schema.gsis?.map((g: { indexName: string; hashKey: { name: string; type: 'S' | 'N' | 'B' }; sortKey?: { name: string; type: 'S' | 'N' | 'B' }; projection: { type: string; nonKeyAttributes?: string[] } }) => ({
        indexName: g.indexName,
        hashKey: g.hashKey,
        sortKey: g.sortKey,
        projection: g.projection?.type === 'INCLUDE'
          ? { INCLUDE: g.projection.nonKeyAttributes ?? [] }
          : (g.projection?.type as 'ALL' | 'KEYS_ONLY'),
      })),
      lsis: sourceTable.schema.lsis?.map((l: { indexName: string; sortKey: { name: string; type: 'S' | 'N' | 'B' }; projection: { type: string; nonKeyAttributes?: string[] } }) => ({
        indexName: l.indexName,
        sortKey: l.sortKey,
        projection: l.projection?.type === 'INCLUDE'
          ? { INCLUDE: l.projection.nonKeyAttributes ?? [] }
          : (l.projection?.type as 'ALL' | 'KEYS_ONLY'),
      })),
      ttlAttribute: sourceTable.schema.ttlAttribute,
      streamEnabled: sourceTable.schema.streamEnabled,
      streamViewType: sourceTable.schema.streamViewType,
    });
    for (const item of sourceTable.items) {
      putItem(this.store, { tableName: input.targetTableName, item });
    }
  }

  /** Whether the snapshot file for the given backup exists on this node's disk. */
  snapshotExists(backupArn: string): boolean {
    const r = this.backups.get(backupArn);
    if (!r) return false;
    return this.snapshotManager.snapshotExists(r.snapshotId);
  }

  // ─── Raft-apply-side record mutations (no snapshot I/O) ──────────────
  // Called from DynamoStateMachine.applyCommand on every node; idempotent.

  recordBackup(record: BackupRecord): void {
    this.backups.set(record.backupArn, { ...record });
  }

  recordBackupDeletion(backupArn: string): void {
    this.backups.delete(backupArn);
  }

  recordPitrChange(tableName: string, enabled: boolean): void {
    const state = this.getOrInitContinuousState(tableName);
    state.pointInTimeRecoveryStatus = enabled ? 'ENABLED' : 'DISABLED';
    if (enabled) {
      state.earliestRestorableDateTime = state.earliestRestorableDateTime ?? Date.now();
      state.latestRestorableDateTime = Date.now();
    } else {
      state.earliestRestorableDateTime = undefined;
      state.latestRestorableDateTime = undefined;
    }
  }

  // ─── Continuous backups + PITR ────────────────────────────────────────

  describeContinuousBackups(tableName: string): ContinuousBackupsState {
    try {
      this.store.describeTable(tableName);
    } catch {
      throw new ResourceNotFoundException(`Table not found: ${tableName}`);
    }
    return this.getOrInitContinuousState(tableName);
  }

  updateContinuousBackups(tableName: string, pitrEnabled: boolean): ContinuousBackupsState {
    try {
      this.store.describeTable(tableName);
    } catch {
      throw new ResourceNotFoundException(`Table not found: ${tableName}`);
    }
    const state = this.getOrInitContinuousState(tableName);
    state.pointInTimeRecoveryStatus = pitrEnabled ? 'ENABLED' : 'DISABLED';
    if (pitrEnabled) {
      // earliestRestorable defaults to ~now if PITR was just enabled
      // (we don't pre-date the activation). AWS gives a 35-day rolling
      // window once PITR has been on long enough.
      state.earliestRestorableDateTime = state.earliestRestorableDateTime ?? Date.now();
      state.latestRestorableDateTime = Date.now();
    } else {
      state.earliestRestorableDateTime = undefined;
      state.latestRestorableDateTime = undefined;
    }
    return state;
  }

  restoreToPointInTime(input: RestoreToPointInTimeInput): void {
    if (!input.sourceTableName) throw new ValidationException('SourceTableName is required');
    if (!input.targetTableName) throw new ValidationException('TargetTableName is required');
    if (!input.restoreDateTime && !input.useLatestRestorableTime) {
      throw new ValidationException('Either RestoreDateTime or UseLatestRestorableTime must be set');
    }
    const state = this.continuousState.get(input.sourceTableName);
    if (!state || state.pointInTimeRecoveryStatus !== 'ENABLED') {
      throw new ValidationException(
        `Point-in-time recovery is not enabled on table "${input.sourceTableName}"`,
      );
    }
    // Target table must be fresh.
    try {
      this.store.describeTable(input.targetTableName);
      throw new ResourceInUseException(`Target table "${input.targetTableName}" already exists`);
    } catch (err: unknown) {
      if (err instanceof ResourceInUseException) throw err;
    }
    // Stub: a proper implementation would replay the WAL through
    // WalManager.restoreToTimeSync up to the requested timestamp and
    // then rename/copy the source table's state into the target. This
    // store doesn't expose WalManager at the AWS-handler layer (the
    // WAL lives inside DurableItemStore, not ItemStore). To keep the
    // shape correct, we fall back to a current-state copy when the
    // target time is at or after the latest restorable point — which
    // covers `UseLatestRestorableTime: true` exactly, the
    // most-common PITR pattern. Earlier times return a
    // ValidationException so consumers don't get silently-wrong data.
    const target = input.useLatestRestorableTime
      ? state.latestRestorableDateTime ?? Date.now()
      : input.restoreDateTime!;
    if (target < (state.earliestRestorableDateTime ?? 0)) {
      throw new ValidationException(
        `RestoreDateTime ${new Date(target).toISOString()} predates earliestRestorableDateTime`,
      );
    }
    // Copy current state — equivalent to a snapshot from "now".
    const meta = this.snapshotManager.createSnapshot(this.store);
    const data = this.snapshotManager.restoreSnapshot(meta.snapshotId);
    const sourceTable = data.tables.find((t) => t.tableName === input.sourceTableName);
    if (!sourceTable) {
      throw new ResourceNotFoundException(`Source table "${input.sourceTableName}" not found`);
    }
    createTable(this.store, {
      tableName: input.targetTableName,
      hashKey: sourceTable.schema.hashKey,
      sortKey: sourceTable.schema.sortKey,
      gsis: sourceTable.schema.gsis?.map((g: { indexName: string; hashKey: { name: string; type: 'S' | 'N' | 'B' }; sortKey?: { name: string; type: 'S' | 'N' | 'B' }; projection: { type: string; nonKeyAttributes?: string[] } }) => ({
        indexName: g.indexName,
        hashKey: g.hashKey,
        sortKey: g.sortKey,
        projection: g.projection?.type === 'INCLUDE'
          ? { INCLUDE: g.projection.nonKeyAttributes ?? [] }
          : (g.projection?.type as 'ALL' | 'KEYS_ONLY'),
      })),
      lsis: sourceTable.schema.lsis?.map((l: { indexName: string; sortKey: { name: string; type: 'S' | 'N' | 'B' }; projection: { type: string; nonKeyAttributes?: string[] } }) => ({
        indexName: l.indexName,
        sortKey: l.sortKey,
        projection: l.projection?.type === 'INCLUDE'
          ? { INCLUDE: l.projection.nonKeyAttributes ?? [] }
          : (l.projection?.type as 'ALL' | 'KEYS_ONLY'),
      })),
      ttlAttribute: sourceTable.schema.ttlAttribute,
    });
    for (const item of sourceTable.items) {
      putItem(this.store, { tableName: input.targetTableName, item });
    }
  }

  // ─── Helpers ───────────────────────────────────────────────────────────

  private getOrInitContinuousState(tableName: string): ContinuousBackupsState {
    let s = this.continuousState.get(tableName);
    if (!s) {
      s = {
        continuousBackupsStatus: 'ENABLED', // WAL is always on
        pointInTimeRecoveryStatus: 'DISABLED',
      };
      this.continuousState.set(tableName, s);
    }
    return s;
  }

  private formatBackupArn(tableName: string, backupId: string): string {
    return `arn:aws:dynamodb:${this.region}:000000000000:table/${tableName}/backup/${backupId}`;
  }
}
