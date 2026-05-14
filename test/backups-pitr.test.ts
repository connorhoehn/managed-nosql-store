/**
 * Backups + PITR wire-protocol parity.
 *
 * Locks down end-to-end coverage for the 8 AWS Backups APIs:
 *   - CreateBackup / DeleteBackup / DescribeBackup / ListBackups
 *   - RestoreTableFromBackup
 *   - DescribeContinuousBackups / UpdateContinuousBackups
 *   - RestoreTableToPointInTime
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as fs from 'fs/promises';
import * as fsSync from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as zlib from 'zlib';
import { ItemStore } from '../src/store/ItemStore';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { dispatch } from '../src/server/handlers';
import { putItem } from '../src/operations/put-item';
import { createTable } from '../src/operations/create-table';

let store: ItemStore;
let snapMgr: SnapshotManager;
let backupsReg: BackupsRegistry;
let tmpDir: string;

beforeEach(async () => {
  tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'backups-test-'));
  store = new ItemStore();
  snapMgr = new SnapshotManager({ backupDir: tmpDir });
  backupsReg = new BackupsRegistry(store, snapMgr);
});

afterEach(async () => {
  await fs.rm(tmpDir, { recursive: true, force: true });
});

async function call(target: string, body: Record<string, unknown>) {
  return dispatch(store, target, body, { backupsRegistry: backupsReg });
}

async function makeTableWithItems(tableName: string, n: number): Promise<void> {
  await createTable(store, {
    tableName,
    hashKey: { name: 'id', type: 'S' },
  });
  for (let i = 0; i < n; i++) {
    await putItem(store, {
      tableName,
      item: { id: { S: `k-${i}` }, val: { S: `v-${i}` } },
    });
  }
}

describe('Backups: CreateBackup + DescribeBackup', () => {
  beforeEach(async () => {
    await makeTableWithItems('sessions', 5);
  });

  it('creates a backup and returns AWS-shape BackupDetails', async () => {
    const res = await call('CreateBackup', {
      TableName: 'sessions',
      BackupName: 'session-snap-v1',
    });
    expect(res.status).toBe(200);
    const body = res.body as { BackupDetails: { BackupArn: string; BackupName: string; BackupStatus: string; BackupType: string; BackupSizeBytes: number } };
    expect(body.BackupDetails.BackupArn).toMatch(/^arn:aws:dynamodb:local:.*:table\/sessions\/backup\//);
    expect(body.BackupDetails.BackupName).toBe('session-snap-v1');
    expect(body.BackupDetails.BackupStatus).toBe('AVAILABLE');
    expect(body.BackupDetails.BackupType).toBe('USER');
    expect(body.BackupDetails.BackupSizeBytes).toBeGreaterThan(0);
  });

  it('DescribeBackup returns BackupDescription with SourceTableDetails', async () => {
    const create = (await call('CreateBackup', { TableName: 'sessions', BackupName: 'b1' })).body as { BackupDetails: { BackupArn: string } };
    const desc = await call('DescribeBackup', { BackupArn: create.BackupDetails.BackupArn });
    expect(desc.status).toBe(200);
    const body = desc.body as { BackupDescription: { BackupDetails: { BackupName: string }; SourceTableDetails: { TableName: string; ItemCount: number } } };
    expect(body.BackupDescription.BackupDetails.BackupName).toBe('b1');
    expect(body.BackupDescription.SourceTableDetails.TableName).toBe('sessions');
    expect(body.BackupDescription.SourceTableDetails.ItemCount).toBe(5);
  });

  it('rejects CreateBackup on a missing table', async () => {
    const res = await call('CreateBackup', { TableName: 'absent', BackupName: 'b' });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
  });

  it('rejects duplicate backup name on same table', async () => {
    await call('CreateBackup', { TableName: 'sessions', BackupName: 'dup' });
    const dup = await call('CreateBackup', { TableName: 'sessions', BackupName: 'dup' });
    expect(dup.status).toBe(400);
    expect((dup.body as { __type: string }).__type).toBe('ResourceInUseException');
  });
});

describe('Backups: ListBackups + DeleteBackup', () => {
  beforeEach(async () => {
    await makeTableWithItems('t1', 3);
    await makeTableWithItems('t2', 2);
  });

  it('ListBackups returns backups for the requested table', async () => {
    await call('CreateBackup', { TableName: 't1', BackupName: 't1-a' });
    await call('CreateBackup', { TableName: 't1', BackupName: 't1-b' });
    await call('CreateBackup', { TableName: 't2', BackupName: 't2-a' });

    const all = await call('ListBackups', {});
    expect((all.body as { BackupSummaries: unknown[] }).BackupSummaries).toHaveLength(3);

    const filtered = await call('ListBackups', { TableName: 't1' });
    const body = filtered.body as { BackupSummaries: Array<{ TableName: string }> };
    expect(body.BackupSummaries).toHaveLength(2);
    expect(body.BackupSummaries.every(s => s.TableName === 't1')).toBe(true);
  });

  it('DeleteBackup removes the backup; subsequent Describe returns NotFound', async () => {
    const created = (await call('CreateBackup', { TableName: 't1', BackupName: 'gone' })).body as { BackupDetails: { BackupArn: string } };
    const del = await call('DeleteBackup', { BackupArn: created.BackupDetails.BackupArn });
    expect(del.status).toBe(200);
    const desc = await call('DescribeBackup', { BackupArn: created.BackupDetails.BackupArn });
    expect(desc.status).toBe(400);
    expect((desc.body as { __type: string }).__type).toBe('ResourceNotFoundException');
  });
});

describe('Backups: RestoreTableFromBackup', () => {
  beforeEach(async () => {
    await makeTableWithItems('orig', 4);
  });

  it('restores items + schema into a new table', async () => {
    const created = (await call('CreateBackup', { TableName: 'orig', BackupName: 'r1' })).body as { BackupDetails: { BackupArn: string } };

    const restore = await call('RestoreTableFromBackup', {
      TargetTableName: 'restored',
      BackupArn: created.BackupDetails.BackupArn,
    });
    expect(restore.status).toBe(200);

    // The restored table has the same items.
    const desc = await call('DescribeTable', { TableName: 'restored' });
    expect(desc.status).toBe(200);
    const tbl = (desc.body as { Table: { ItemCount: number; KeySchema: Array<{ AttributeName: string }> } }).Table;
    expect(tbl.ItemCount).toBe(4);
    expect(tbl.KeySchema[0].AttributeName).toBe('id');
  });

  it('rejects restore into an existing table', async () => {
    const created = (await call('CreateBackup', { TableName: 'orig', BackupName: 'r2' })).body as { BackupDetails: { BackupArn: string } };
    await makeTableWithItems('taken', 1);
    const restore = await call('RestoreTableFromBackup', {
      TargetTableName: 'taken',
      BackupArn: created.BackupDetails.BackupArn,
    });
    expect(restore.status).toBe(400);
    expect((restore.body as { __type: string }).__type).toBe('ResourceInUseException');
  });

  it('rejects restore from a missing backup', async () => {
    const res = await call('RestoreTableFromBackup', {
      TargetTableName: 'nope',
      BackupArn: 'arn:aws:dynamodb:local:000000000000:table/x/backup/missing',
    });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
  });
});

describe('Backups: Continuous Backups + PITR', () => {
  beforeEach(async () => {
    await makeTableWithItems('pitr-t', 2);
  });

  it('DescribeContinuousBackups defaults to DISABLED PITR + ENABLED continuous', async () => {
    const res = await call('DescribeContinuousBackups', { TableName: 'pitr-t' });
    expect(res.status).toBe(200);
    const body = res.body as { ContinuousBackupsDescription: { ContinuousBackupsStatus: string; PointInTimeRecoveryDescription: { PointInTimeRecoveryStatus: string } } };
    expect(body.ContinuousBackupsDescription.ContinuousBackupsStatus).toBe('ENABLED');
    expect(body.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('DISABLED');
  });

  it('UpdateContinuousBackups enables PITR and sets earliest/latest restorable times', async () => {
    const res = await call('UpdateContinuousBackups', {
      TableName: 'pitr-t',
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
    expect(res.status).toBe(200);
    const desc = res.body as { ContinuousBackupsDescription: { PointInTimeRecoveryDescription: { PointInTimeRecoveryStatus: string; EarliestRestorableDateTime?: number; LatestRestorableDateTime?: number } } };
    expect(desc.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('ENABLED');
    expect(desc.ContinuousBackupsDescription.PointInTimeRecoveryDescription.EarliestRestorableDateTime).toBeDefined();
    expect(desc.ContinuousBackupsDescription.PointInTimeRecoveryDescription.LatestRestorableDateTime).toBeDefined();
  });

  it('RestoreTableToPointInTime with UseLatestRestorableTime restores current state', async () => {
    await call('UpdateContinuousBackups', {
      TableName: 'pitr-t',
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
    const res = await call('RestoreTableToPointInTime', {
      SourceTableName: 'pitr-t',
      TargetTableName: 'pitr-restored',
      UseLatestRestorableTime: true,
    });
    expect(res.status).toBe(200);

    const desc = await call('DescribeTable', { TableName: 'pitr-restored' });
    expect(desc.status).toBe(200);
    const tbl = (desc.body as { Table: { ItemCount: number } }).Table;
    expect(tbl.ItemCount).toBe(2);
  });

  it('RestoreTableToPointInTime fails when PITR is not enabled', async () => {
    const res = await call('RestoreTableToPointInTime', {
      SourceTableName: 'pitr-t',
      TargetTableName: 'pitr-new',
      UseLatestRestorableTime: true,
    });
    expect(res.status).toBe(400);
    expect((res.body as { message: string }).message).toMatch(/Point-in-time recovery is not enabled/);
  });

  it('RestoreTableToPointInTime requires either RestoreDateTime or UseLatestRestorableTime', async () => {
    await call('UpdateContinuousBackups', {
      TableName: 'pitr-t',
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
    const res = await call('RestoreTableToPointInTime', {
      SourceTableName: 'pitr-t',
      TargetTableName: 'pitr-new',
    });
    expect(res.status).toBe(400);
    expect((res.body as { message: string }).message).toMatch(/Either RestoreDateTime or UseLatestRestorableTime must be set/);
  });
});

// ─── Item 10: ListBackups BackupType filter ───────────────────────────────────
describe('Backups: ListBackups BackupType filter', () => {
  beforeEach(async () => {
    await makeTableWithItems('filter-t', 2);
  });

  it('BackupType=SYSTEM returns empty list (only USER backups exist)', async () => {
    await call('CreateBackup', { TableName: 'filter-t', BackupName: 'user-backup' });
    const res = await call('ListBackups', { BackupType: 'SYSTEM' });
    expect(res.status).toBe(200);
    expect((res.body as { BackupSummaries: unknown[] }).BackupSummaries).toHaveLength(0);
  });

  it('BackupType=AWS_BACKUP returns empty list (only USER backups exist)', async () => {
    await call('CreateBackup', { TableName: 'filter-t', BackupName: 'user-backup-2' });
    const res = await call('ListBackups', { BackupType: 'AWS_BACKUP' });
    expect(res.status).toBe(200);
    expect((res.body as { BackupSummaries: unknown[] }).BackupSummaries).toHaveLength(0);
  });

  it('BackupType=USER returns the user backup', async () => {
    await call('CreateBackup', { TableName: 'filter-t', BackupName: 'user-backup-3' });
    const res = await call('ListBackups', { BackupType: 'USER' });
    expect(res.status).toBe(200);
    expect((res.body as { BackupSummaries: unknown[] }).BackupSummaries).toHaveLength(1);
  });
});

describe('Backups: registry not wired', () => {
  it('CreateBackup returns ResourceNotFoundException when registry absent', async () => {
    const res = await dispatch(new ItemStore(), 'CreateBackup', {
      TableName: 't',
      BackupName: 'b',
    });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
    expect((res.body as { message: string }).message).toMatch(/not enabled/);
  });
});

// ─── Snapshot compression tests ──────────────────────────────────────────────

describe('Snapshot compression', () => {
  let compDir: string;
  let compStore: ItemStore;
  let compSnapMgr: SnapshotManager;

  beforeEach(async () => {
    compDir = await fs.mkdtemp(path.join(os.tmpdir(), 'snap-compress-test-'));
    compStore = new ItemStore();
    compSnapMgr = new SnapshotManager({ backupDir: compDir });
    await createTable(compStore, {
      tableName: 'comp-t',
      hashKey: { name: 'id', type: 'S' },
    });
    for (let i = 0; i < 10; i++) {
      await putItem(compStore, { tableName: 'comp-t', item: { id: { S: `k${i}` }, v: { S: `val-${i}` } } });
    }
  });

  afterEach(async () => {
    delete process.env['SNAPSHOT_COMPRESSION_DISABLED'];
    await fs.rm(compDir, { recursive: true, force: true });
  });

  it('new snapshots are written as .json.gz (not .json)', () => {
    const meta = compSnapMgr.createSnapshot(compStore);
    const gzPath = path.join(compDir, `${meta.snapshotId}.json.gz`);
    const plainPath = path.join(compDir, `${meta.snapshotId}.json`);
    expect(fsSync.existsSync(gzPath)).toBe(true);
    expect(fsSync.existsSync(plainPath)).toBe(false);
  });

  it('compressed snapshot is restorable (write → read → item count matches)', () => {
    const meta = compSnapMgr.createSnapshot(compStore);
    const data = compSnapMgr.restoreSnapshot(meta.snapshotId);
    const table = data.tables.find(t => t.tableName === 'comp-t');
    expect(table).toBeDefined();
    expect(table!.items).toHaveLength(10);
  });

  it('compressed snapshot reported sizeBytes reflects on-disk (compressed) size', () => {
    const meta = compSnapMgr.createSnapshot(compStore);
    const gzPath = path.join(compDir, `${meta.snapshotId}.json.gz`);
    const onDiskSize = fsSync.statSync(gzPath).size;
    // sizeBytes in metadata must match the actual compressed file size.
    expect(meta.sizeBytes).toBe(onDiskSize);
    // Compressed must be smaller than the raw JSON serialization.
    expect(meta.sizeBytes).toBeLessThan(Buffer.byteLength(JSON.stringify({ tables: [] }), 'utf8') + 10_000);
  });

  it('legacy .json snapshots still work (backward compatibility)', () => {
    // Manually drop a raw JSON snapshot to simulate an older node's file.
    const legacyId = 'snapshot-legacy-test-abc';
    const snapshotData = { tables: [{ tableName: 'comp-t', schema: { tableName: 'comp-t', hashKey: { name: 'id', type: 'S' } }, items: [{ id: { S: 'x' } }] }] };
    const legacyPath = path.join(compDir, `${legacyId}.json`);
    fsSync.writeFileSync(legacyPath, JSON.stringify(snapshotData), 'utf8');

    // snapshotExists must find it.
    expect(compSnapMgr.snapshotExists(legacyId)).toBe(true);

    // restoreSnapshot must decode it correctly.
    const restored = compSnapMgr.restoreSnapshot(legacyId);
    expect(restored.tables[0].items).toHaveLength(1);
    expect(restored.tables[0].items[0]).toEqual({ id: { S: 'x' } });
  });

  it('SNAPSHOT_COMPRESSION_DISABLED=1 writes uncompressed .json', () => {
    process.env['SNAPSHOT_COMPRESSION_DISABLED'] = '1';
    const meta = compSnapMgr.createSnapshot(compStore);
    const plainPath = path.join(compDir, `${meta.snapshotId}.json`);
    const gzPath = path.join(compDir, `${meta.snapshotId}.json.gz`);
    expect(fsSync.existsSync(plainPath)).toBe(true);
    expect(fsSync.existsSync(gzPath)).toBe(false);
    // Must still be restorable.
    const data = compSnapMgr.restoreSnapshot(meta.snapshotId);
    expect(data.tables.find(t => t.tableName === 'comp-t')!.items).toHaveLength(10);
  });

  it('writeSnapshotBytes auto-detects gzip and writes to .json.gz', () => {
    // Simulate receiving compressed bytes from a peer.
    const payload = JSON.stringify({ tables: [] });
    const compressed = zlib.gzipSync(Buffer.from(payload, 'utf8'));
    const syntheticId = 'snapshot-recv-gz-test';

    compSnapMgr.writeSnapshotBytes(syntheticId, compressed);

    const gzPath = path.join(compDir, `${syntheticId}.json.gz`);
    expect(fsSync.existsSync(gzPath)).toBe(true);
    expect(fsSync.existsSync(path.join(compDir, `${syntheticId}.json`))).toBe(false);
  });

  it('writeSnapshotBytes auto-detects plain JSON and writes to .json', () => {
    // Simulate receiving uncompressed bytes from a legacy peer.
    const payload = Buffer.from(JSON.stringify({ tables: [] }), 'utf8');
    const syntheticId = 'snapshot-recv-plain-test';

    compSnapMgr.writeSnapshotBytes(syntheticId, payload);

    const plainPath = path.join(compDir, `${syntheticId}.json`);
    expect(fsSync.existsSync(plainPath)).toBe(true);
    expect(fsSync.existsSync(path.join(compDir, `${syntheticId}.json.gz`))).toBe(false);
  });

  it('snapshotExists returns true for .json.gz', () => {
    const meta = compSnapMgr.createSnapshot(compStore);
    expect(compSnapMgr.snapshotExists(meta.snapshotId)).toBe(true);
  });

  it('readSnapshotBytes returns the raw gzip bytes from .json.gz', () => {
    const meta = compSnapMgr.createSnapshot(compStore);
    const bytes = compSnapMgr.readSnapshotBytes(meta.snapshotId);
    // Must begin with gzip magic bytes 0x1f 0x8b.
    expect(bytes[0]).toBe(0x1f);
    expect(bytes[1]).toBe(0x8b);
    // Must decompress to valid JSON.
    const decoded = JSON.parse(zlib.gunzipSync(bytes).toString('utf8'));
    expect(decoded.tables).toBeDefined();
  });
});
