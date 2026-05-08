/**
 * DDB Backup + Restore HTTP operations.
 */
import os from 'os';
import path from 'path';
import { CheckpointFencer } from 'distributed-core';
import { ItemStore } from '../store/ItemStore';
import { ResourceInUseException, ResourceNotFoundException, ValidationException, TableAlreadyExistsException, TableNotFoundException, PointInTimeRecoveryUnavailableException } from '../errors';
import { SnapshotManager, SnapshotMetadata } from '../backup/SnapshotManager';
import { WalManager } from '../backup/WalManager';
import { createTable } from './create-table';
import { putItem } from './put-item';
import { TableSchema, BillingMode } from '../types';
import { ContinuousBackupsManager } from 'distributed-core';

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
  const m = /^arn:aws:dynamodb:[^:]*:[^:]*:table\/([^/]+)\/backup\/(.+)$/.exec(arn);
  if (!m) throw new ValidationException(`Invalid BackupArn: ${arn}`);
  return { tableName: m[1], snapshotId: m[2] };
}

export interface BackupRegistry {
  snapshots: SnapshotManager;
  wal: WalManager;
  sourceTable: Map<string, string>;
  backupName: Map<string, string>;
}

const REGISTRIES = new WeakMap<ItemStore, BackupRegistry>();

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

// --- CreateBackup ---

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

export async function createBackup(store: ItemStore, input: CreateBackupInput): Promise<CreateBackupOutput> {
  if (typeof input.BackupName !== 'string' || input.BackupName.length === 0) {
    throw new ValidationException('BackupName must be a non-empty string');
  }
  store.describeTable(input.TableName);
  const reg = getRegistry(store);
  const meta = await CheckpointFencer.fencedSnapshot(reg.wal, async () => reg.snapshots.createSnapshot(store));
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

// --- DescribeBackup ---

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

// --- DeleteBackup ---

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
  const desc = describeBackup(store, { BackupArn: input.BackupArn });
  const { snapshotId } = parseArn(input.BackupArn);
  const reg = getRegistry(store);
  reg.snapshots.deleteSnapshot(snapshotId);
  reg.sourceTable.delete(snapshotId);
  reg.backupName.delete(snapshotId);
  desc.BackupDescription.BackupDetails.BackupStatus = 'DELETED';
  return { BackupDescription: desc.BackupDescription };
}

// --- ListBackups ---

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
  let snaps = reg.snapshots.listSnapshots();
  if (input.TableName !== undefined) {
    snaps = snaps.filter(s =>
      reg.sourceTable.get(s.snapshotId) === input.TableName
      || s.tableNames.includes(input.TableName!),
    );
  }
  if (input.BackupType !== undefined && input.BackupType !== 'ALL' && input.BackupType !== 'USER') {
    snaps = [];
  }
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

// --- RestoreTableFromBackup ---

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
  const tables = store.listTables();
  if (tables.includes(targetName)) {
    throw new ResourceInUseException(targetName);
  }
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
    billingMode: srcSchema.billingMode,
    provisionedThroughput: srcSchema.provisionedThroughput,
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

// --- RestoreTableToPointInTime ---

export interface RestoreTableToPointInTimeInput {
  TargetTableName: string;
  SourceTableName: string;
  RestoreDateTime?: number;
  UseLatestRestorableTime?: boolean;
  BillingModeOverride?: BillingMode;
  GlobalSecondaryIndexOverride?: Array<{
    IndexName: string;
    KeySchema: Array<{ AttributeName: string; KeyType: string }>;
    Projection: { ProjectionType: string; NonKeyAttributes?: string[] };
    ProvisionedThroughput?: { ReadCapacityUnits: number; WriteCapacityUnits: number };
  }>;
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

export function restoreTableToPointInTime(store: ItemStore, input: RestoreTableToPointInTimeInput, continuousBackupsManager?: ContinuousBackupsManager): RestoreTableToPointInTimeOutput {
  if (typeof input.TargetTableName !== 'string' || input.TargetTableName.length === 0) {
    throw new ValidationException('TargetTableName must be a non-empty string');
  }
  if (typeof input.SourceTableName !== 'string' || input.SourceTableName.length === 0) {
    throw new ValidationException('SourceTableName must be a non-empty string');
  }
  if (!input.UseLatestRestorableTime && (input.RestoreDateTime === undefined || input.RestoreDateTime === null)) {
    throw new ValidationException('Either RestoreDateTime or UseLatestRestorableTime must be supplied');
  }

  // Edge case 1: Target table already exists
  const existingTables = store.listTables();
  if (existingTables.includes(input.TargetTableName)) {
    throw new TableAlreadyExistsException(input.TargetTableName);
  }

  // Edge case 2: Source table doesn't exist
  try {
    store.describeTable(input.SourceTableName);
  } catch {
    throw new TableNotFoundException(input.SourceTableName);
  }

  // Edge case 3: PITR not enabled on source
  if (continuousBackupsManager) {
    const pitrStatus = continuousBackupsManager.getStatus(input.SourceTableName);
    if (!pitrStatus.enabled) {
      throw new PointInTimeRecoveryUnavailableException(input.SourceTableName);
    }

    // Edge case 6: UseLatestRestorableTime=true ignores RestoreDateTime
    const targetMs = input.UseLatestRestorableTime
      ? Date.now()
      : (input.RestoreDateTime ?? 0) * 1000;
    const targetSeconds = Math.floor(targetMs / 1000);

    if (!Number.isFinite(targetMs)) {
      throw new ValidationException('RestoreDateTime must be a finite number (epoch seconds)');
    }

    // Edge case 4: RestoreDateTime in the future
    if (!input.UseLatestRestorableTime && targetMs > Date.now()) {
      throw new ValidationException('RestoreDateTime cannot be in the future');
    }

    // Edge case 5: RestoreDateTime before EarliestRestorableDateTime
    if (!input.UseLatestRestorableTime && pitrStatus.earliestRestorableDateTime !== undefined && targetMs < pitrStatus.earliestRestorableDateTime) {
      throw new ValidationException(
        `RestoreDateTime is before the earliest restorable time for this table (${new Date(pitrStatus.earliestRestorableDateTime).toISOString()})`,
      );
    }

    const reg = getRegistry(store);
    const tempStore = reg.wal.restoreToTimeSync(targetMs, reg.snapshots);
    const tempTables = tempStore.listTables();
    if (!tempTables.includes(input.SourceTableName)) {
      throw new TableNotFoundException(input.SourceTableName);
    }
    const srcSchema = tempStore.describeTable(input.SourceTableName);
    const srcItems = tempStore.scan(input.SourceTableName);

    // Apply overrides (edge cases 8 and 9)
    const effectiveSchema = applyOverrides(srcSchema, input);

    const { itemCount } = restoreTableEntry(store, effectiveSchema, srcItems as unknown as Record<string, unknown>[], input.TargetTableName);

    const restoredSchema = store.describeTable(input.TargetTableName);
    // Edge case 7: Restored table should have status CREATING initially
    return {
      TableDescription: {
        TableName: input.TargetTableName,
        TableStatus: 'CREATING',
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

  // Fallback path: no ContinuousBackupsManager (legacy behavior)
  const reg = getRegistry(store);
  const targetMs = input.UseLatestRestorableTime
    ? Date.now()
    : (input.RestoreDateTime ?? 0) * 1000;
  const targetSeconds = Math.floor(targetMs / 1000);
  if (!Number.isFinite(targetMs)) {
    throw new ValidationException('RestoreDateTime must be a finite number (epoch seconds)');
  }

  const tempStore = reg.wal.restoreToTimeSync(targetMs, reg.snapshots);
  const tempTables = tempStore.listTables();
  if (!tempTables.includes(input.SourceTableName)) {
    throw new TableNotFoundException(input.SourceTableName);
  }
  const srcSchema = tempStore.describeTable(input.SourceTableName);
  const srcItems = tempStore.scan(input.SourceTableName);

  // Apply overrides (edge cases 8 and 9)
  const effectiveSchema = applyOverrides(srcSchema, input);

  const { itemCount } = restoreTableEntry(store, effectiveSchema, srcItems as unknown as Record<string, unknown>[], input.TargetTableName);

  const restoredSchema = store.describeTable(input.TargetTableName);
  return {
    TableDescription: {
      TableName: input.TargetTableName,
      TableStatus: 'CREATING',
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

/**
 * Apply BillingModeOverride and GlobalSecondaryIndexOverride to the source schema.
 */
function applyOverrides(srcSchema: TableSchema, input: RestoreTableToPointInTimeInput): TableSchema {
  const schema = { ...srcSchema };

  // Edge case 8: BillingModeOverride
  if (input.BillingModeOverride) {
    schema.billingMode = input.BillingModeOverride;
  }

  // Edge case 9: GlobalSecondaryIndexOverride
  if (input.GlobalSecondaryIndexOverride) {
    schema.gsis = input.GlobalSecondaryIndexOverride.map(g => {
      const hashKeyEntry = g.KeySchema.find(k => k.KeyType === 'HASH');
      const sortKeyEntry = g.KeySchema.find(k => k.KeyType === 'RANGE');
      return {
        indexName: g.IndexName,
        hashKey: { name: hashKeyEntry!.AttributeName, type: 'S' as const },
        sortKey: sortKeyEntry ? { name: sortKeyEntry.AttributeName, type: 'S' as const } : undefined,
        projection: {
          type: g.Projection.ProjectionType as 'ALL' | 'KEYS_ONLY' | 'INCLUDE',
          nonKeyAttributes: g.Projection.NonKeyAttributes,
        },
      };
    });
  }

  return schema;
}
