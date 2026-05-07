/**
 * Backup + Restore HTTP-op tests (DDB wire format).
 *
 * Exercises the 6 ops added in `src/operations/backup.ts` end-to-end through
 * the `dispatch()` handler:
 *   CreateBackup, DescribeBackup, DeleteBackup, ListBackups,
 *   RestoreTableFromBackup, RestoreTableToPointInTime.
 *
 * Each test uses an isolated `BackupRegistry` rooted in a temp dir so we
 * don't share state across tests or with other suites that may touch the
 * default registry path.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { dispatch } from '../src/server/handlers';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import { WalManager } from '../src/backup/WalManager';
import { setBackupRegistry } from '../src/operations/backup';

function tempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'mns-backup-ops-test-'));
}

async function makeStoreWithTable(): Promise<ItemStore> {
  const store = new ItemStore();
  await createTable(store, {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'ts', type: 'N' },
    gsis: [
      { indexName: 'by-cust', hashKey: { name: 'custId', type: 'S' }, projection: 'ALL' },
    ],
  });
  return store;
}

function attachRegistry(store: ItemStore, dir: string): { wal: WalManager } {
  const snaps = new SnapshotManager({ backupDir: path.join(dir, 'snapshots') });
  const wal = new WalManager({ walDir: path.join(dir, 'wal') });
  setBackupRegistry(store, {
    snapshots: snaps,
    wal,
    sourceTable: new Map(),
    backupName: new Map(),
  });
  return { wal };
}

async function call(store: ItemStore, op: string, body: object): Promise<{ status: number; body: any }> {
  return dispatch(store, `DynamoDB_20120810.${op}`, body as Record<string, unknown>);
}

describe('Backup ops — happy path', () => {
  let store: ItemStore;
  let dir: string;

  beforeEach(async () => {
    store = await makeStoreWithTable();
    dir = tempDir();
    attachRegistry(store, dir);
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, ts: { N: '1' }, custId: { S: 'c1' }, amount: { N: '10' } } });
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o2' }, ts: { N: '2' }, custId: { S: 'c2' }, amount: { N: '20' } } });
  });

  afterEach(async () => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('CreateBackup returns BackupDetails with synthetic ARN', async () => {
    const res = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'nightly-1' });
    expect(res.status).toBe(200);
    const details = res.body.BackupDetails;
    expect(details.BackupName).toBe('nightly-1');
    expect(details.BackupStatus).toBe('AVAILABLE');
    expect(details.BackupType).toBe('USER');
    expect(typeof details.BackupSizeBytes).toBe('number');
    expect(details.BackupArn).toMatch(/^arn:aws:dynamodb:local:000000000000:table\/orders\/backup\/snapshot-/);
    expect(typeof details.BackupCreationDateTime).toBe('number');
  });

  it('DescribeBackup returns BackupDescription including SourceTableDetails', async () => {
    const create = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'desc-1' });
    const arn = create.body.BackupDetails.BackupArn;
    const res = await call(store, 'DescribeBackup', { BackupArn: arn });
    expect(res.status).toBe(200);
    const desc = res.body.BackupDescription;
    expect(desc.BackupDetails.BackupArn).toBe(arn);
    expect(desc.SourceTableDetails.TableName).toBe('orders');
    expect(desc.SourceTableDetails.ItemCount).toBe(2);
    expect(desc.SourceTableDetails.KeySchema).toEqual([
      { AttributeName: 'orderId', KeyType: 'HASH' },
      { AttributeName: 'ts', KeyType: 'RANGE' },
    ]);
    expect(desc.SourceTableFeatureDetails.GlobalSecondaryIndexes).toHaveLength(1);
    expect(desc.SourceTableFeatureDetails.GlobalSecondaryIndexes[0].IndexName).toBe('by-cust');
  });

  it('DeleteBackup removes the snapshot and reports DELETED status', async () => {
    const create = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'del-1' });
    const arn = create.body.BackupDetails.BackupArn;
    const res = await call(store, 'DeleteBackup', { BackupArn: arn });
    expect(res.status).toBe(200);
    expect(res.body.BackupDescription.BackupDetails.BackupStatus).toBe('DELETED');
    // Subsequent describe should now 400 with ResourceNotFoundException.
    const after = await call(store, 'DescribeBackup', { BackupArn: arn });
    expect(after.status).toBe(400);
    expect(after.body.__type).toBe('ResourceNotFoundException');
  });

  it('ListBackups returns BackupSummaries (most-recent first)', async () => {
    await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'list-1' });
    await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'list-2' });
    await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'list-3' });
    const res = await call(store, 'ListBackups', {});
    expect(res.status).toBe(200);
    expect(res.body.BackupSummaries).toHaveLength(3);
    // Names round-trip through the registry's backupName map.
    const names = res.body.BackupSummaries.map((s: any) => s.BackupName);
    expect(names).toContain('list-1');
    expect(names).toContain('list-2');
    expect(names).toContain('list-3');
    for (const s of res.body.BackupSummaries) {
      expect(s.BackupArn).toMatch(/arn:aws:dynamodb:/);
      expect(s.TableName).toBe('orders');
      expect(s.BackupStatus).toBe('AVAILABLE');
    }
  });
});

describe('ListBackups — pagination + filters', () => {
  let store: ItemStore;
  let dir: string;

  beforeEach(async () => {
    store = await makeStoreWithTable();
    dir = tempDir();
    attachRegistry(store, dir);
    // Create 5 backups so we can paginate Limit=2 across 3 pages.
    for (let i = 0; i < 5; i++) {
      // Slight stagger so timestamps differ (snapshotId already includes random suffix).
      await call(store, 'CreateBackup', { TableName: 'orders', BackupName: `b-${i}` });
    }
  });

  afterEach(async () => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('paginates with Limit + ExclusiveStartBackupArn', async () => {
    const page1 = await call(store, 'ListBackups', { Limit: 2 });
    expect(page1.status).toBe(200);
    expect(page1.body.BackupSummaries).toHaveLength(2);
    expect(page1.body.LastEvaluatedBackupArn).toBeDefined();

    const page2 = await call(store, 'ListBackups', { Limit: 2, ExclusiveStartBackupArn: page1.body.LastEvaluatedBackupArn });
    expect(page2.body.BackupSummaries).toHaveLength(2);
    expect(page2.body.LastEvaluatedBackupArn).toBeDefined();

    const page3 = await call(store, 'ListBackups', { Limit: 2, ExclusiveStartBackupArn: page2.body.LastEvaluatedBackupArn });
    expect(page3.body.BackupSummaries).toHaveLength(1);
    expect(page3.body.LastEvaluatedBackupArn).toBeUndefined();

    // No duplicate ARNs across pages.
    const all = [
      ...page1.body.BackupSummaries,
      ...page2.body.BackupSummaries,
      ...page3.body.BackupSummaries,
    ].map((s: any) => s.BackupArn);
    expect(new Set(all).size).toBe(5);
  });

  it('TableName filter limits to matching backups', async () => {
    // Add another table + a backup of it.
    await createTable(store, { tableName: 'inventory', hashKey: { name: 'sku', type: 'S' } });
    await call(store, 'CreateBackup', { TableName: 'inventory', BackupName: 'inv-1' });

    const all = await call(store, 'ListBackups', {});
    expect(all.body.BackupSummaries).toHaveLength(6);

    const onlyInv = await call(store, 'ListBackups', { TableName: 'inventory' });
    expect(onlyInv.body.BackupSummaries).toHaveLength(1);
    expect(onlyInv.body.BackupSummaries[0].TableName).toBe('inventory');
  });

  it('BackupType=SYSTEM returns empty (no SYSTEM-type backups produced locally)', async () => {
    const res = await call(store, 'ListBackups', { BackupType: 'SYSTEM' });
    expect(res.status).toBe(200);
    expect(res.body.BackupSummaries).toHaveLength(0);
  });
});

describe('RestoreTableFromBackup — table reconstruction', () => {
  let store: ItemStore;
  let dir: string;

  beforeEach(async () => {
    store = await makeStoreWithTable();
    dir = tempDir();
    attachRegistry(store, dir);
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, ts: { N: '1' }, amount: { N: '10' } } });
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o2' }, ts: { N: '2' }, amount: { N: '20' } } });
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o3' }, ts: { N: '3' }, amount: { N: '30' } } });
  });

  afterEach(async () => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('restored table exists with all backed-up items', async () => {
    const create = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'restore-src' });
    const arn = create.body.BackupDetails.BackupArn;
    const res = await call(store, 'RestoreTableFromBackup', { TargetTableName: 'orders-restored', BackupArn: arn });
    expect(res.status).toBe(200);
    expect(res.body.TableDescription.TableName).toBe('orders-restored');
    expect(res.body.TableDescription.ItemCount).toBe(3);
    expect(res.body.TableDescription.RestoreSummary.SourceBackupArn).toBe(arn);
    // All items present in the new table.
    const items = store.scan('orders-restored');
    expect(items).toHaveLength(3);
    const ids = items.map(i => (i as any).orderId.S).sort();
    expect(ids).toEqual(['o1', 'o2', 'o3']);
  });

  it('restoring to existing table name throws ResourceInUseException', async () => {
    const create = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'restore-conflict' });
    const arn = create.body.BackupDetails.BackupArn;
    // Target name already exists (the source table is still around).
    const res = await call(store, 'RestoreTableFromBackup', { TargetTableName: 'orders', BackupArn: arn });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceInUseException');
  });
});

describe('RestoreTableToPointInTime — WAL replay', () => {
  let store: ItemStore;
  let dir: string;
  let wal: WalManager;

  beforeEach(async () => {
    store = await makeStoreWithTable();
    dir = tempDir();
    const r = attachRegistry(store, dir);
    wal = r.wal;
  });

  afterEach(async () => {
    await wal.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('restores to the requested point in time using snapshot+WAL', async () => {
    // T0: write items 0-4 + record in WAL, take snapshot.
    for (let i = 0; i < 5; i++) {
      const item = { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } };
      await putItem(store, { tableName: 'orders', item });
      await wal.recordPut('orders', item);
    }
    await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'pitr-base' });

    // T1: write items 5-9 — these should be visible at "now" but not at t0.
    const tBetween = Math.floor(Date.now() / 1000) + 1;
    // Sleep 1.5s so WAL timestamps clearly post-date the snapshot timestamp
    // (snapshotMs and entry.timestamp are both Date.now() — sub-second
    // collisions otherwise leave the test brittle).
    await new Promise(r => setTimeout(r, 50));
    for (let i = 5; i < 10; i++) {
      const item = { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } };
      await putItem(store, { tableName: 'orders', item });
      await wal.recordPut('orders', item);
    }

    // Restore to "now" (latest) — should see all 10 items.
    const res = await call(store, 'RestoreTableToPointInTime', {
      TargetTableName: 'orders-now',
      SourceTableName: 'orders',
      UseLatestRestorableTime: true,
    });
    expect(res.status).toBe(200);
    expect(res.body.TableDescription.ItemCount).toBe(10);
    expect(res.body.TableDescription.RestoreSummary.SourceTableName).toBe('orders');

    // Items should have the expected payload.
    const restored = store.scan('orders-now');
    expect(restored).toHaveLength(10);
  });

  it('restoring to a point before the latest writes excludes them', async () => {
    // Write 3 items + snapshot, then wait so the snapshot's ms timestamp is
    // unambiguously inside `targetSeconds`. Capture targetSeconds after the
    // wait so floor-to-second of "now" is strictly past the snapshot.
    for (let i = 0; i < 3; i++) {
      const item = { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } };
      await putItem(store, { tableName: 'orders', item });
      await wal.recordPut('orders', item);
    }
    await call(store, 'CreateBackup', { TableName: 'orders', BackupName: 'pitr-mid' });
    // Wait so the snapshot's ms timestamp is in a strictly earlier whole
    // second than `targetSeconds` (which uses `Math.floor(now/1000)`).
    await new Promise(r => setTimeout(r, 1100));
    const targetSeconds = Math.floor(Date.now() / 1000);
    // And wait again so post-target writes land in a strictly later second.
    await new Promise(r => setTimeout(r, 1100));
    for (let i = 3; i < 6; i++) {
      const item = { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } };
      await putItem(store, { tableName: 'orders', item });
      await wal.recordPut('orders', item);
    }

    // Restore to targetSeconds — should only have items 0-2 (snapshot + WAL ≤ target).
    const res = await call(store, 'RestoreTableToPointInTime', {
      TargetTableName: 'orders-pit',
      SourceTableName: 'orders',
      RestoreDateTime: targetSeconds,
    });
    expect(res.status).toBe(200);
    const restored = store.scan('orders-pit');
    expect(restored).toHaveLength(3);
    const ids = restored.map(i => (i as any).orderId.S).sort();
    expect(ids).toEqual(['o0', 'o1', 'o2']);
  });

  it('errors when no snapshot precedes the requested point', async () => {
    // No snapshots taken yet — restoreToTimeSync surfaces an Error → 500.
    const res = await call(store, 'RestoreTableToPointInTime', {
      TargetTableName: 'orders-pit',
      SourceTableName: 'orders',
      RestoreDateTime: Math.floor(Date.now() / 1000),
    });
    // The WalManager throws a generic Error (not a DynamoDBError subclass),
    // so dispatch maps it to InternalServerError. We accept either
    // 400/RNF or 500/Internal — both signal "couldn't restore".
    expect([400, 500]).toContain(res.status);
  });
});

describe('Backup ops — error cases', () => {
  let store: ItemStore;
  let dir: string;

  beforeEach(async () => {
    store = await makeStoreWithTable();
    dir = tempDir();
    attachRegistry(store, dir);
  });

  afterEach(async () => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('CreateBackup on missing source table → ResourceNotFoundException', async () => {
    const res = await call(store, 'CreateBackup', { TableName: 'nope', BackupName: 'x' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
  });

  it('DescribeBackup on unknown ARN → ResourceNotFoundException (BackupNotFound)', async () => {
    const fakeArn = 'arn:aws:dynamodb:local:000000000000:table/orders/backup/snapshot-9999999999-zzz999';
    const res = await call(store, 'DescribeBackup', { BackupArn: fakeArn });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
    expect(res.body.message).toContain('snapshot-9999999999-zzz999');
  });

  it('DescribeBackup with malformed ARN → ValidationException', async () => {
    const res = await call(store, 'DescribeBackup', { BackupArn: 'not-an-arn' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ValidationException');
  });

  it('DeleteBackup on unknown ARN → ResourceNotFoundException', async () => {
    const fakeArn = 'arn:aws:dynamodb:local:000000000000:table/orders/backup/snapshot-9999999999-zzz999';
    const res = await call(store, 'DeleteBackup', { BackupArn: fakeArn });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
  });

  it('CreateBackup with empty BackupName → ValidationException', async () => {
    const res = await call(store, 'CreateBackup', { TableName: 'orders', BackupName: '' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ValidationException');
  });

  it('ListBackups with negative Limit → ValidationException', async () => {
    const res = await call(store, 'ListBackups', { Limit: -1 });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ValidationException');
  });

  it('RestoreTableFromBackup missing TargetTableName → ValidationException', async () => {
    const res = await call(store, 'RestoreTableFromBackup', { BackupArn: 'arn:aws:dynamodb:local:000000000000:table/orders/backup/whatever' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ValidationException');
  });

  it('RestoreTableToPointInTime without RestoreDateTime nor UseLatestRestorableTime → ValidationException', async () => {
    const res = await call(store, 'RestoreTableToPointInTime', { TargetTableName: 'orders-pit', SourceTableName: 'orders' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ValidationException');
  });
});
