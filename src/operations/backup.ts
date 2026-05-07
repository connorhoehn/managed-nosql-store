/**
 * DDB Backup + Restore HTTP operations.
 *
 * Wires `CreateBackup`, `DescribeBackup`, `DeleteBackup`, `ListBackups`,
 * `RestoreTableFromBackup`, and `RestoreTableToPointInTime` over the
 * existing `SnapshotManager` (full snapshots) + `WalManager` (write-ahead
 * log) backup infrastructure described in `docs/backup-pitr-design.md`.
 *
 * Design notes:
 *   - Each `ItemStore` instance gets a lazily-constructed `BackupRegistry`
 *     keyed via WeakMap. The registry owns one `SnapshotManager` and one
 *     `WalManager` rooted at `MNS_BACKUP_DIR` (env) or
 *     `<os.tmpdir()>/mns-backups-<pid>`. We do not auto-attach a
 *     `WriteObserver` here — PITR coverage requires the operator to opt
 *     in by mutating through the WAL surface. (Auto-attach would couple
 *     write latency to disk fsync on every Put/Delete; that's left for
 *     a follow-up once a config knob lands.)
 *   - `BackupArn` synthesis: `arn:aws:dynamodb:local:000000000000:table/{T}/backup/{snapshotId}`.
 *     The snapshotId is the on-disk filename produced by `SnapshotManager`
 *     so it round-trips cleanly through Describe/Delete/RestoreFromBackup.
 *   - `BackupType` is always `USER` — we don't differentiate `SYSTEM`
 *     (PITR-internal) or `AWS_BACKUP` (we're local; not applicable).
 *   - Restore creates a brand-new table on the target store. If the target
 *     name is already in use, we throw `ResourceInUseException` to mirror
 *     DDB's `TableAlreadyExistsException` behavior (the `__type` is the
 *     same wire string as the existing CreateTable conflict path).
 */
import os from 'os';
import path from 'path';
import { ItemStore } from '../store/ItemStore';
import { ResourceInUseException, ResourceNotFoundException, ValidationException } from '../errors';
import { SnapshotManager, SnapshotMetadata } from '../backup/SnapshotManager';
import { WalManager } from '../backup/WalManager';
import { createTable } from './create-table';
import { putItem } from './put-item';
import { TableSchema } from '../types';

const ARN_ACCOUNT = '000000000000';
const ARN_REGION = 'local';

function arnFor(tableName: string, snapshotId: string): string {
  return `arn:aws:dynamodb:${ARN_REGION}:${ARN_ACCOUNT}:table/${tableName}/backup/${snapshotId}`;
}

interface ParsedArn {
  tableName: string;
  snapshotId: string;
}

function parseArn(arn: string): ParsedArn {
  // arn:aws:dynamodb:<region>:<acct>:table/<TableName>/backup/<snapshotId>
  const m = /^arn:aws:dynamodb:[^:]*:[^:]*:table\/([^/]+)\/backup\/(.+)$/.exec(arn);
  if (!m) throw new ValidationException(`Invalid BackupArn: ${arn}`);
  return { tableName: m[1], snapshotId: m[2] };
}

export interface BackupRegistry {
  snapshots: SnapshotManager;
  wal: WalManager;
  /** Map from snapshotId → original source-table name (so DescribeBackup
   * can recover the source-table for arbitrary single-table snapshots). */
  sourceTable: Map<string, string>;
  /** Map from snapshotId → user-supplied BackupName. */
  backupName: Map<string, string>;
}

const REGISTRIES = new WeakMap<ItemStore, BackupRegistry>();

/**
 * Public test/admin hook to inject a BackupRegistry for a given store.
 * Production callers should prefer the lazy default (`getRegistry`) — this
 * is exposed so tests can route backups to a temp dir.
 */
export function setBackupRegistry(store: ItemStore, registry: BackupRegistry): void {
  REGISTRIES.set(store, registry);
}

export function getRegistry(store: ItemStore): BackupRegistry {
  let r = REGISTRIES.get(store);
  if (!r) {
    const dir = process.env.MNS_BACKUP_DIR
      ?? path.join(os.tmpdir(), `mns-backups-${process.pid}`);
    r = {
      snapshots: new SnapshotManager({ backupDir: path.join(dir, 'snapshots') }),
      wal: new WalManager({ walDir: path.join(dir, 'wal') }),
      sourceTable: new Map(),
      backupName: new Map(),
    };
    REGISTRIES.set(store, r);
  }
  return r;
}

// ─── CreateBackup ───────────────────────────────────────────────────────────

export interface CreateBackupInput {
  TableName: string;
  BackupName: string;
}

export interface BackupDetails {
  BackupArn: string;
  BackupName: string;
  BackupSizeBytes: number;
  BackupStatus: 'AVAILABLE' | 'CREATING' | 'DELETED';
  BackupType: 'USER' | 'SYSTEM' | 'AWS_BACKUP';
  BackupCreationDateTime: number;
}

export interface CreateBackupOutput {
  BackupDetails: BackupDetails;
}

/**
 * CreateBackup. Behavior:
 *   - Verifies the source table exists (else `ResourceNotFoundException`).
 *   - Snapshots ALL tables in the store (SnapshotManager exports the full
 *     state machine; per-table snapshots aren't separately materialized).
 *     The snapshot is tagged with the requested source table so DescribeBackup
 *     and ListBackups can filter by table name.
 *   - Returns `BackupStatus: AVAILABLE` immediately — snapshot creation is
 *     synchronous in our impl, unlike real DDB where backups are async.
 */
export function createBackup(store: ItemStore, input: CreateBackupInput): CreateBackupOutput {
  if (typeof input.BackupName !== 'string' || input.BackupName.length === 0) {
    throw new ValidationException('BackupName must be a non-empty string');
  }
  // ResourceNotFoundException if the source table is missing.
  store.describeTable(input.TableName);
  const reg = getRegistry(store);
  const meta = reg.snapshots.createSnapshot(store);
  reg.sourceTable.set(meta.snapshotId, input.TableName);
  reg.backupName.set(meta.snapshotId, input.BackupName);
  return {
    BackupDetails: {
      BackupArn: arnFor(input.TableName, meta.snapshotId),
      BackupName: input.BackupName,
      BackupSizeBytes: meta.sizeBytes,
      BackupStatus: 'AVAILABLE',
      BackupType: 'USER',
      BackupCreationDateTime: Math.floor(meta.timestamp / 1000),
    },
  };
}

// ─── DescribeBackup ─────────────────────────────────────────────────────────

export interface DescribeBackupInput {
  BackupArn: string;
}

export interface DescribeBackupOutput {
  BackupDescription: {
    BackupDetails: BackupDetails;
    SourceTableDetails: {
      TableName: string;
      TableId: string;
      KeySchema: Array<{ AttributeName: string; KeyType: string }>;
      TableCreationDateTime: number;
      ItemCount: number;
      TableSizeBytes: number;
    };
    SourceTableFeatureDetails: {
      GlobalSecondaryIndexes?: Array<{
        IndexName: string;
        KeySchema: Array<{ AttributeName: string; KeyType: string }>;
        Projection: { ProjectionType: string; NonKeyAttributes?: string[] };
      }>;
      LocalSecondaryIndexes?: Array<{
        IndexName: string;
        KeySchema: Array<{ AttributeName: string; KeyType: string }>;
        Projection: { ProjectionType: string; NonKeyAttributes?: string[] };
      }>;
      TimeToLiveDescription?: { Enabled: boolean; AttributeName?: string };
      StreamDescription?: { StreamEnabled: boolean; StreamViewType?: string };
    };
  };
}

function findSnapshotMeta(reg: BackupRegistry, snapshotId: string): SnapshotMetadata {
  const snap = reg.snapshots.listSnapshots().find(s => s.snapshotId === snapshotId);
  if (!snap) {
    // DDB error code is `BackupNotFoundException` for unknown ARNs; we map it
    // to ResourceNotFoundException with a BackupNotFound-flavored message so
    // SDK consumers get the appropriate __type while still seeing the
    // backup-flavored error text.
    throw new ResourceNotFoundException(`backup ${snapshotId} (BackupNotFoundException)`);
  }
  return snap;
}

function gsiSchemaToWire(schema: TableSchema): NonNullable<DescribeBackupOutput['BackupDescription']['SourceTableFeatureDetails']['GlobalSecondaryIndexes']> | undefined {
  if (!schema.gsis || schema.gsis.length === 0) return undefined;
  return schema.gsis.map(g => ({
    IndexName: g.indexName,
    KeySchema: [
      { AttributeName: g.hashKey.name, KeyType: 'HASH' },
      ...(g.sortKey ? [{ AttributeName: g.sortKey.name, KeyType: 'RANGE' }] : []),
    ],
    Projection: {
      ProjectionType: g.projection.type,
      ...(g.projection.nonKeyAttributes ? { NonKeyAttributes: g.projection.nonKeyAttributes } : {}),
    },
  }));
}

function lsiSchemaToWire(schema: TableSchema): NonNullable<DescribeBackupOutput['BackupDescription']['SourceTableFeatureDetails']['LocalSecondaryIndexes']> | undefined {
  if (!schema.lsis || schema.lsis.length === 0) return undefined;
  return schema.lsis.map(l => ({
    IndexName: l.indexName,
    KeySchema: [
      { AttributeName: l.sortKey.name, KeyType: 'RANGE' },
    ],
    Projection: {
      ProjectionType: l.projection.type,
      ...(l.projection.nonKeyAttributes ? { NonKeyAttributes: l.projection.nonKeyAttributes } : {}),
    },
  }));
}

export function describeBackup(store: ItemStore, input: DescribeBackupInput): DescribeBackupOutput {
  if (typeof input.BackupArn !== 'string') {
    throw new ValidationException('BackupArn must be a string');
  }
  const { tableName, snapshotId } = parseArn(input.BackupArn);
  const reg = getRegistry(store);
  const meta = findSnapshotMeta(reg, snapshotId);

  const data = reg.snapshots.restoreSnapshot(snapshotId);
  const tableEntry = data.tables.find(t => t.tableName === tableName)
    ?? data.tables.find(t => t.tableName === reg.sourceTable.get(snapshotId));
  if (!tableEntry) {
    throw new ResourceNotFoundException(`source table ${tableName} not present in backup ${snapshotId}`);
  }
  const tableSchema: TableSchema = tableEntry.schema;
  const itemCount = tableEntry.items.length;
  const sizeBytes = Buffer.byteLength(JSON.stringify(tableEntry.items), 'utf8');

  const backupName = reg.backupName.get(snapshotId) ?? snapshotId;
  return {
    BackupDescription: {
      BackupDetails: {
        BackupArn: input.BackupArn,
        BackupName: backupName,
        BackupSizeBytes: meta.sizeBytes,
        BackupStatus: 'AVAILABLE',
        BackupType: 'USER',
        BackupCreationDateTime: Math.floor(meta.timestamp / 1000),
      },
      SourceTableDetails: {
        TableName: tableSchema.tableName,
        TableId: snapshotId,
        KeySchema: [
          { AttributeName: tableSchema.hashKey.name, KeyType: 'HASH' },
          ...(tableSchema.sortKey ? [{ AttributeName: tableSchema.sortKey.name, KeyType: 'RANGE' }] : []),
        ],
        TableCreationDateTime: Math.floor(meta.timestamp / 1000),
        ItemCount: itemCount,
        TableSizeBytes: sizeBytes,
      },
      SourceTableFeatureDetails: {
        ...(gsiSchemaToWire(tableSchema) ? { GlobalSecondaryIndexes: gsiSchemaToWire(tableSchema) } : {}),
        ...(lsiSchemaToWire(tableSchema) ? { LocalSecondaryIndexes: lsiSchemaToWire(tableSchema) } : {}),
        ...(tableSchema.ttlAttribute
          ? { TimeToLiveDescription: { Enabled: true, AttributeName: tableSchema.ttlAttribute } }
          : {}),
        ...(tableSchema.streamEnabled
          ? { StreamDescription: { StreamEnabled: true, StreamViewType: tableSchema.streamViewType } }
          : {}),
      },
    },
  };
}

// ─── DeleteBackup ───────────────────────────────────────────────────────────

export interface DeleteBackupInput {
  BackupArn: string;
}

export interface DeleteBackupOutput {
  BackupDescription: DescribeBackupOutput['BackupDescription'];
}

export function deleteBackup(store: ItemStore, input: DeleteBackupInput): DeleteBackupOutput {
  if (typeof input.BackupArn !== 'string') {
    throw new ValidationException('BackupArn must be a string');
  }
  // Capture the description first so we can return it after the file is gone.
  const desc = describeBackup(store, { BackupArn: input.BackupArn });
  const { snapshotId } = parseArn(input.BackupArn);
  const reg = getRegistry(store);
  reg.snapshots.deleteSnapshot(snapshotId);
  reg.sourceTable.delete(snapshotId);
  reg.backupName.delete(snapshotId);
  // Per-DDB the response advertises the now-deleted state.
  desc.BackupDescription.BackupDetails.BackupStatus = 'DELETED';
  return { BackupDescription: desc.BackupDescription };
}

// ─── ListBackups ────────────────────────────────────────────────────────────

export interface ListBackupsInput {
  TableName?: string;
  BackupType?: 'USER' | 'SYSTEM' | 'AWS_BACKUP' | 'ALL';
  Limit?: number;
  ExclusiveStartBackupArn?: string;
}

export interface BackupSummary {
  BackupArn: string;
  BackupName: string;
  BackupCreationDateTime: number;
  BackupStatus: 'AVAILABLE' | 'CREATING' | 'DELETED';
  BackupType: 'USER' | 'SYSTEM' | 'AWS_BACKUP';
  BackupSizeBytes: number;
  TableName: string;
  TableId: string;
}

export interface ListBackupsOutput {
  BackupSummaries: BackupSummary[];
  LastEvaluatedBackupArn?: string;
}

export function listBackups(store: ItemStore, input: ListBackupsInput): ListBackupsOutput {
  const reg = getRegistry(store);
  // Listed in DDB convention: most-recent first (matches `SnapshotManager.listSnapshots`).
  let snaps = reg.snapshots.listSnapshots();
  if (input.TableName !== undefined) {
    snaps = snaps.filter(s =>
      reg.sourceTable.get(s.snapshotId) === input.TableName
      || s.tableNames.includes(input.TableName!),
    );
  }
  if (input.BackupType !== undefined && input.BackupType !== 'ALL' && input.BackupType !== 'USER') {
    // We only produce USER-type backups; SYSTEM/AWS_BACKUP filters return
    // empty (parity with DDB when no SYSTEM PITR backups exist).
    snaps = [];
  }
  // Pagination: the request uses an opaque ARN cursor. Resume right after the
  // last-seen snapshotId; the ordering is stable (timestamp-desc) so this
  // can't return duplicates across pages.
  if (input.ExclusiveStartBackupArn) {
    const { snapshotId: startId } = parseArn(input.ExclusiveStartBackupArn);
    const idx = snaps.findIndex(s => s.snapshotId === startId);
    if (idx >= 0) snaps = snaps.slice(idx + 1);
  }
  const limit = input.Limit;
  let lastEvaluated: string | undefined;
  if (limit !== undefined && snaps.length > limit) {
    const page = snaps.slice(0, limit);
    const last = page[page.length - 1];
    const tn = reg.sourceTable.get(last.snapshotId) ?? last.tableNames[0] ?? 'unknown';
    lastEvaluated = arnFor(tn, last.snapshotId);
    snaps = page;
  }
  return {
    BackupSummaries: snaps.map(s => {
      const tn = reg.sourceTable.get(s.snapshotId) ?? s.tableNames[0] ?? 'unknown';
      return {
        BackupArn: arnFor(tn, s.snapshotId),
        BackupName: reg.backupName.get(s.snapshotId) ?? s.snapshotId,
        BackupCreationDateTime: Math.floor(s.timestamp / 1000),
        BackupStatus: 'AVAILABLE' as const,
        BackupType: 'USER' as const,
        BackupSizeBytes: s.sizeBytes,
        TableName: tn,
        TableId: s.snapshotId,
      };
    }),
    ...(lastEvaluated ? { LastEvaluatedBackupArn: lastEvaluated } : {}),
  };
}

// ─── RestoreTableFromBackup ─────────────────────────────────────────────────

export interface RestoreTableFromBackupInput {
  TargetTableName: string;
  BackupArn: string;
}

export interface RestoreTableFromBackupOutput {
  TableDescription: {
    TableName: string;
    TableStatus: 'CREATING' | 'ACTIVE';
    KeySchema: Array<{ AttributeName: string; KeyType: string }>;
    ItemCount: number;
    RestoreSummary: {
      SourceBackupArn: string;
      RestoreDateTime: number;
      RestoreInProgress: boolean;
    };
  };
}

function restoreTableEntry(store: ItemStore, srcSchema: TableSchema, items: Record<string, unknown>[], targetName: string): { itemCount: number } {
  if (store.listTables().includes(targetName)) {
    throw new ResourceInUseException(targetName);
  }
  // Reuse SnapshotManager.rebuildStore-style logic for one table.
  createTable(store, {
    tableName: targetName,
    hashKey: srcSchema.hashKey,
    sortKey: srcSchema.sortKey,
    gsis: srcSchema.gsis?.map(g => ({
      indexName: g.indexName,
      hashKey: g.hashKey,
      sortKey: g.sortKey,
      projection: g.projection.type === 'INCLUDE'
        ? { INCLUDE: g.projection.nonKeyAttributes ?? [] }
        : g.projection.type,
    })),
    lsis: srcSchema.lsis?.map(l => ({
      indexName: l.indexName,
      sortKey: l.sortKey,
      projection: l.projection.type === 'INCLUDE'
        ? { INCLUDE: l.projection.nonKeyAttributes ?? [] }
        : l.projection.type,
    })),
    ttlAttribute: srcSchema.ttlAttribute,
    streamEnabled: srcSchema.streamEnabled,
    streamViewType: srcSchema.streamViewType,
  });
  let count = 0;
  for (const item of items) {
    putItem(store, { tableName: targetName, item: item as never });
    count++;
  }
  return { itemCount: count };
}

export function restoreTableFromBackup(store: ItemStore, input: RestoreTableFromBackupInput): RestoreTableFromBackupOutput {
  if (typeof input.TargetTableName !== 'string' || input.TargetTableName.length === 0) {
    throw new ValidationException('TargetTableName must be a non-empty string');
  }
  if (typeof input.BackupArn !== 'string') {
    throw new ValidationException('BackupArn must be a string');
  }
  const reg = getRegistry(store);
  const { tableName: srcTable, snapshotId } = parseArn(input.BackupArn);
  // Validate the snapshot exists before unpacking it.
  findSnapshotMeta(reg, snapshotId);

  const data = reg.snapshots.restoreSnapshot(snapshotId);
  const sourceTable = reg.sourceTable.get(snapshotId) ?? srcTable;
  const tableEntry = data.tables.find(t => t.tableName === sourceTable);
  if (!tableEntry) {
    throw new ResourceNotFoundException(`source table ${sourceTable} not present in backup ${snapshotId}`);
  }
  const { itemCount } = restoreTableEntry(store, tableEntry.schema, tableEntry.items, input.TargetTableName);
  const restoredSchema = store.describeTable(input.TargetTableName);
  return {
    TableDescription: {
      TableName: input.TargetTableName,
      TableStatus: 'ACTIVE',
      KeySchema: [
        { AttributeName: restoredSchema.hashKey.name, KeyType: 'HASH' },
        ...(restoredSchema.sortKey ? [{ AttributeName: restoredSchema.sortKey.name, KeyType: 'RANGE' }] : []),
      ],
      ItemCount: itemCount,
      RestoreSummary: {
        SourceBackupArn: input.BackupArn,
        RestoreDateTime: Math.floor(Date.now() / 1000),
        RestoreInProgress: false,
      },
    },
  };
}

// ─── RestoreTableToPointInTime ──────────────────────────────────────────────

export interface RestoreTableToPointInTimeInput {
  TargetTableName: string;
  SourceTableName: string;
  /** Either RestoreDateTime (epoch seconds) or UseLatestRestorableTime. */
  RestoreDateTime?: number;
  UseLatestRestorableTime?: boolean;
}

export interface RestoreTableToPointInTimeOutput {
  TableDescription: {
    TableName: string;
    TableStatus: 'CREATING' | 'ACTIVE';
    KeySchema: Array<{ AttributeName: string; KeyType: string }>;
    ItemCount: number;
    RestoreSummary: {
      SourceTableName: string;
      RestoreDateTime: number;
      RestoreInProgress: boolean;
    };
  };
}

export function restoreTableToPointInTime(store: ItemStore, input: RestoreTableToPointInTimeInput): RestoreTableToPointInTimeOutput {
  if (typeof input.TargetTableName !== 'string' || input.TargetTableName.length === 0) {
    throw new ValidationException('TargetTableName must be a non-empty string');
  }
  if (typeof input.SourceTableName !== 'string' || input.SourceTableName.length === 0) {
    throw new ValidationException('SourceTableName must be a non-empty string');
  }
  if (!input.UseLatestRestorableTime && (input.RestoreDateTime === undefined || input.RestoreDateTime === null)) {
    throw new ValidationException('Either RestoreDateTime or UseLatestRestorableTime must be supplied');
  }
  const reg = getRegistry(store);
  // For `UseLatestRestorableTime`, anchor on millisecond-precise `Date.now()`
  // — flooring to whole seconds would discard the snapshot/WAL timestamps
  // that landed in the same second as the request and surface as
  // "no snapshot found at or before T" errors.
  const targetMs = input.UseLatestRestorableTime
    ? Date.now()
    : (input.RestoreDateTime ?? 0) * 1000;
  const targetSeconds = Math.floor(targetMs / 1000);
  if (!Number.isFinite(targetMs)) {
    throw new ValidationException('RestoreDateTime must be a finite number (epoch seconds)');
  }

  // Build the restored snapshot+WAL state in an isolated temp ItemStore, then
  // copy out the source table into the live store under TargetTableName.
  // (We can't replay into `store` directly — `restoreToTimeSync` recreates
  // tables fresh and would collide with anything already there.)
  const tempStore = reg.wal.restoreToTimeSync(targetMs, reg.snapshots);
  if (!tempStore.listTables().includes(input.SourceTableName)) {
    throw new ResourceNotFoundException(`source table ${input.SourceTableName} not present at the requested point in time`);
  }
  const srcSchema = tempStore.describeTable(input.SourceTableName);
  const srcItems = tempStore.scan(input.SourceTableName);
  const { itemCount } = restoreTableEntry(store, srcSchema, srcItems as unknown as Record<string, unknown>[], input.TargetTableName);

  const restoredSchema = store.describeTable(input.TargetTableName);
  return {
    TableDescription: {
      TableName: input.TargetTableName,
      TableStatus: 'ACTIVE',
      KeySchema: [
        { AttributeName: restoredSchema.hashKey.name, KeyType: 'HASH' },
        ...(restoredSchema.sortKey ? [{ AttributeName: restoredSchema.sortKey.name, KeyType: 'RANGE' }] : []),
      ],
      ItemCount: itemCount,
      RestoreSummary: {
        SourceTableName: input.SourceTableName,
        RestoreDateTime: targetSeconds,
        RestoreInProgress: false,
      },
    },
  };
}
