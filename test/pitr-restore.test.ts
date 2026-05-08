/**
 * PITR RestoreTableToPointInTime — edge case tests.
 *
 * Tests all the DynamoDB-compatible edge cases that should be enforced:
 *   1. Target table already exists -> TableAlreadyExistsException
 *   2. Source table doesn't exist -> TableNotFoundException
 *   3. PITR not enabled on source -> PointInTimeRecoveryUnavailableException
 *   4. RestoreDateTime in the future -> ValidationException
 *   5. RestoreDateTime before EarliestRestorableDateTime -> ValidationException
 *   6. UseLatestRestorableTime=true ignores RestoreDateTime
 *   7. Restored table has status CREATING initially
 *   8. BillingModeOverride overrides source billing mode
 *   9. GlobalSecondaryIndexOverride overrides source GSIs
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { dispatch, DispatchContext } from '../src/server/handlers';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import { WalManager } from '../src/backup/WalManager';
import { setBackupRegistry } from '../src/operations/backup';
import { ContinuousBackupsManager } from 'distributed-core';

function tempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'mns-pitr-restore-test-'));
}

describe('RestoreTableToPointInTime — edge cases', () => {
  let store: ItemStore;
  let dir: string;
  let wal: WalManager;
  let snaps: SnapshotManager;
  let cbm: ContinuousBackupsManager;
  let ctx: DispatchContext;

  beforeEach(async () => {
    store = new ItemStore();
    createTable(store, {
      tableName: 'source-table',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'N' },
      gsis: [
        { indexName: 'by-status', hashKey: { name: 'status', type: 'S' }, projection: 'ALL' },
      ],
      billingMode: 'PAY_PER_REQUEST',
    });
    // Insert some items
    await putItem(store, { tableName: 'source-table', item: { pk: { S: 'item1' }, sk: { N: '1' }, status: { S: 'active' } } });
    await putItem(store, { tableName: 'source-table', item: { pk: { S: 'item2' }, sk: { N: '2' }, status: { S: 'pending' } } });

    dir = tempDir();
    snaps = new SnapshotManager({ backupDir: path.join(dir, 'snapshots') });
    wal = new WalManager({ walDir: path.join(dir, 'wal') });
    setBackupRegistry(store, {
      snapshots: snaps,
      wal,
      sourceTable: new Map(),
      backupName: new Map(),
    });

    cbm = new ContinuousBackupsManager();
    ctx = { continuousBackupsManager: cbm };

    // Take a snapshot + record WAL entries so PITR restore can work
    snaps.createSnapshot(store);
    await wal.recordPut('source-table', { pk: { S: 'item1' }, sk: { N: '1' }, status: { S: 'active' } });
    await wal.recordPut('source-table', { pk: { S: 'item2' }, sk: { N: '2' }, status: { S: 'pending' } });
  });

  afterEach(async () => {
    await wal.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  function call(op: string, body: object) {
    return dispatch(store, `DynamoDB_20120810.${op}`, body as Record<string, unknown>, ctx);
  }

  // --- Edge case 1: Target table already exists ---
  it('returns TableAlreadyExistsException when target table already exists', async () => {
    // Enable PITR so we get past that check
    cbm.setEnabled('source-table', true);

    // Create a table with the same name as the target
    createTable(store, {
      tableName: 'my-restored-table',
      hashKey: { name: 'pk', type: 'S' },
    });

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'my-restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('TableAlreadyExistsException');
    expect((res.body as any).message).toContain('my-restored-table');
  });

  // --- Edge case 2: Source table doesn't exist ---
  it('returns TableNotFoundException when source table does not exist', async () => {
    cbm.setEnabled('nonexistent-table', true);

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'nonexistent-table',
      UseLatestRestorableTime: true,
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('TableNotFoundException');
    expect((res.body as any).message).toContain('nonexistent-table');
  });

  // --- Edge case 3: PITR not enabled on source ---
  it('returns PointInTimeRecoveryUnavailableException when PITR is disabled', async () => {
    // PITR is disabled by default — don't enable it
    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('PointInTimeRecoveryUnavailableException');
    expect((res.body as any).message).toContain('source-table');
  });

  // --- Edge case 4: RestoreDateTime in the future ---
  it('returns ValidationException when RestoreDateTime is in the future', async () => {
    cbm.setEnabled('source-table', true);

    const futureTime = Math.floor(Date.now() / 1000) + 3600; // 1 hour from now

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      RestoreDateTime: futureTime,
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toContain('future');
  });

  // --- Edge case 5: RestoreDateTime before EarliestRestorableDateTime ---
  it('returns ValidationException when RestoreDateTime is before earliest restorable time', async () => {
    cbm.setEnabled('source-table', true);

    // The earliest restorable time should be set by ContinuousBackupsManager when we enable PITR.
    // Use a time that's before Unix epoch to guarantee it's before the earliest.
    const veryOldTime = 1; // epoch second 1 (Jan 1, 1970)

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      RestoreDateTime: veryOldTime,
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toContain('earliest restorable time');
  });

  // --- Edge case 6: UseLatestRestorableTime=true ignores RestoreDateTime ---
  it('UseLatestRestorableTime=true succeeds even when RestoreDateTime would be invalid', async () => {
    cbm.setEnabled('source-table', true);

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
      RestoreDateTime: 999999999999, // far future — would fail if used
    });

    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.TableDescription.TableName).toBe('restored-table');
    expect(body.TableDescription.ItemCount).toBe(2);
  });

  // --- Edge case 7: Restored table has status CREATING ---
  it('restored table has status CREATING initially', async () => {
    cbm.setEnabled('source-table', true);

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
    });

    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.TableDescription.TableStatus).toBe('CREATING');
    expect(body.TableDescription.RestoreSummary.SourceTableName).toBe('source-table');
    expect(body.TableDescription.RestoreSummary.RestoreInProgress).toBe(false);
  });

  // --- Edge case 8: BillingModeOverride ---
  it('BillingModeOverride overrides the source billing mode', async () => {
    // Create a source table with PROVISIONED billing mode
    createTable(store, {
      tableName: 'provisioned-table',
      hashKey: { name: 'pk', type: 'S' },
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
    await putItem(store, { tableName: 'provisioned-table', item: { pk: { S: 'item1' } } });

    // Take a snapshot that includes the provisioned table
    snaps.createSnapshot(store);
    await wal.recordPut('provisioned-table', { pk: { S: 'item1' } });

    cbm.setEnabled('provisioned-table', true);

    // Override to PAY_PER_REQUEST
    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'provisioned-table',
      UseLatestRestorableTime: true,
      BillingModeOverride: 'PAY_PER_REQUEST',
    });

    expect(res.status).toBe(200);
    // Verify the restored table has the overridden billing mode
    const schema = store.describeTable('restored-table');
    expect(schema.billingMode).toBe('PAY_PER_REQUEST');
  });

  // --- Edge case 9: GlobalSecondaryIndexOverride ---
  it('GlobalSecondaryIndexOverride overrides the source GSIs', async () => {
    cbm.setEnabled('source-table', true);

    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
      GlobalSecondaryIndexOverride: [
        {
          IndexName: 'new-gsi',
          KeySchema: [
            { AttributeName: 'status', KeyType: 'HASH' },
            { AttributeName: 'pk', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'KEYS_ONLY' },
        },
      ],
    });

    expect(res.status).toBe(200);
    // Verify the restored table has the overridden GSI
    const schema = store.describeTable('restored-table');
    expect(schema.gsis).toHaveLength(1);
    expect(schema.gsis![0].indexName).toBe('new-gsi');
    expect(schema.gsis![0].projection.type).toBe('KEYS_ONLY');
  });

  // --- Additional validation ---
  it('returns ValidationException when neither RestoreDateTime nor UseLatestRestorableTime is supplied', async () => {
    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
    });

    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toContain('Either RestoreDateTime or UseLatestRestorableTime');
  });

  it('RestoreSummary includes correct RestoreDateTime when UseLatestRestorableTime is true', async () => {
    cbm.setEnabled('source-table', true);

    const before = Math.floor(Date.now() / 1000);
    const res = await call('RestoreTableToPointInTime', {
      TargetTableName: 'restored-table',
      SourceTableName: 'source-table',
      UseLatestRestorableTime: true,
    });
    const after = Math.floor(Date.now() / 1000);

    expect(res.status).toBe(200);
    const restoreTime = (res.body as any).TableDescription.RestoreSummary.RestoreDateTime;
    expect(restoreTime).toBeGreaterThanOrEqual(before);
    expect(restoreTime).toBeLessThanOrEqual(after);
  });
});
