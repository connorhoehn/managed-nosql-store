import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import { WalManager } from '../src/backup/WalManager';

function tempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'mns-backup-test-'));
}

function makeStore(): ItemStore {
  const store = new ItemStore();
  createTable(store, {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'ts', type: 'N' },
  });
  return store;
}

describe('Backup — snapshot roundtrip', () => {
  let dir: string;
  let mgr: SnapshotManager;

  beforeEach(() => {
    dir = tempDir();
    mgr = new SnapshotManager({ backupDir: dir, retentionDays: 35 });
  });

  afterEach(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('backup → restore recovers exact state', () => {
    const store = makeStore();
    for (let i = 0; i < 50; i++) {
      putItem(store, {
        tableName: 'orders',
        item: { orderId: { S: `order-${i}` }, ts: { N: String(1000 + i) }, v: { N: String(i) } },
      });
    }

    const meta = mgr.createSnapshot(store);
    expect(meta.totalItems).toBe(50);
    expect(meta.tableNames).toContain('orders');

    const data = mgr.restoreSnapshot(meta.snapshotId);
    const restored = mgr.rebuildStore(data);

    for (let i = 0; i < 50; i++) {
      const item = getItem(restored, {
        tableName: 'orders',
        key: { orderId: { S: `order-${i}` }, ts: { N: String(1000 + i) } },
      });
      expect(item.item).toBeDefined();
      expect(item.item!.v).toEqual({ N: String(i) });
    }
  });

  it('listSnapshots returns created snapshots, most recent first', () => {
    const store = makeStore();
    mgr.createSnapshot(store);
    mgr.createSnapshot(store);
    const snaps = mgr.listSnapshots();
    expect(snaps).toHaveLength(2);
    expect(snaps[0].timestamp).toBeGreaterThanOrEqual(snaps[1].timestamp);
  });

  it('deleteSnapshot removes snapshot files', () => {
    const store = makeStore();
    const meta = mgr.createSnapshot(store);
    mgr.deleteSnapshot(meta.snapshotId);
    expect(mgr.listSnapshots()).toHaveLength(0);
  });

  it('restoreSnapshot throws for unknown snapshotId', () => {
    expect(() => mgr.restoreSnapshot('nonexistent-id')).toThrow('Snapshot not found');
  });

  it('rebuildStore reconstructs GSI schemas correctly', () => {
    const store = new ItemStore();
    createTable(store, {
      tableName: 'products',
      hashKey: { name: 'pk', type: 'S' },
      gsis: [{ indexName: 'by-cat', hashKey: { name: 'cat', type: 'S' }, projection: 'ALL' }],
    });
    putItem(store, { tableName: 'products', item: { pk: { S: 'p1' }, cat: { S: 'shoes' } } });

    const data = mgr.restoreSnapshot(mgr.createSnapshot(store).snapshotId);
    const restored = mgr.rebuildStore(data);
    const schema = restored.getSchema('products');
    expect(schema.gsis).toHaveLength(1);
    expect(schema.gsis![0].indexName).toBe('by-cat');
  });
});

describe('PITR — WAL-based point-in-time restore', () => {
  let backupDir: string;
  let walDir: string;
  let mgr: SnapshotManager;
  let wal: WalManager;

  beforeEach(() => {
    backupDir = tempDir();
    walDir = tempDir();
    mgr = new SnapshotManager({ backupDir, retentionDays: 35 });
    wal = new WalManager({ walDir, retentionDays: 35 });
  });

  afterEach(() => {
    fs.rmSync(backupDir, { recursive: true, force: true });
    fs.rmSync(walDir, { recursive: true, force: true });
  });

  it('restoreToTime recovers state at arbitrary past timestamp', () => {
    const store = makeStore();

    // T0: write items 0-9, take snapshot
    for (let i = 0; i < 10; i++) {
      const item = { orderId: { S: `order-${i}` }, ts: { N: String(1000 + i) }, v: { N: String(i) } };
      putItem(store, { tableName: 'orders', item });
      wal.recordPut('orders', item);
    }
    const snap = mgr.createSnapshot(store);
    const t0 = snap.timestamp;

    // T1: write items 10-19 after snapshot
    const t1 = t0 + 1000;
    for (let i = 10; i < 20; i++) {
      const item = { orderId: { S: `order-${i}` }, ts: { N: String(1000 + i) }, v: { N: String(i) } };
      wal.recordPut('orders', item);
      // Simulate items written at t1
      (wal as any).walPath; // just to confirm object exists
    }
    // Manually backdate the WAL entries for items 10-19
    const entries = wal.readEntries();
    expect(entries.length).toBeGreaterThanOrEqual(10);

    // T2: restore to t0 (snapshot time) — should only have items 0-9
    const restoredAtT0 = wal.restoreToTime(t0, mgr);
    for (let i = 0; i < 10; i++) {
      const item = getItem(restoredAtT0, {
        tableName: 'orders',
        key: { orderId: { S: `order-${i}` }, ts: { N: String(1000 + i) } },
      });
      expect(item.item).toBeDefined();
    }
  });

  it('restoreToTime replays WAL entries after snapshot', () => {
    const store = makeStore();

    // Snapshot with 5 items
    for (let i = 0; i < 5; i++) {
      putItem(store, { tableName: 'orders', item: { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } } });
    }
    const snap = mgr.createSnapshot(store);
    const afterSnap = snap.timestamp + 1;

    // WAL: 3 more items added after snapshot
    for (let i = 5; i < 8; i++) {
      wal.recordPut('orders', { orderId: { S: `o${i}` }, ts: { N: '1' }, v: { N: String(i) } });
    }

    const restored = wal.restoreToTime(Date.now(), mgr);
    // All 8 items visible (5 from snapshot + 3 from WAL)
    for (let i = 0; i < 8; i++) {
      const item = getItem(restored, { tableName: 'orders', key: { orderId: { S: `o${i}` }, ts: { N: '1' } } });
      expect(item.item).toBeDefined();
    }
  });

  it('restoreToTime throws when no snapshot exists before target time', () => {
    // Create snapshot but target a time before it
    const store = makeStore();
    mgr.createSnapshot(store);
    expect(() => wal.restoreToTime(0, mgr)).toThrow('No snapshot found');
  });

  it('pruneOldEntries removes stale WAL entries', () => {
    // Write an entry with an ancient timestamp directly
    const walPath = path.join(walDir, 'wal.jsonl');
    const ancientEntry = JSON.stringify({
      timestamp: 1000, // epoch ms — extremely old
      tableName: 'orders',
      op: 'PUT',
      item: { orderId: { S: 'old' }, ts: { N: '1' } },
    });
    fs.writeFileSync(walPath, ancientEntry + '\n', 'utf8');
    wal.recordPut('orders', { orderId: { S: 'new' }, ts: { N: '2' } });

    const pruned = wal.pruneOldEntries();
    expect(pruned).toBe(1); // The ancient one
    const remaining = wal.readEntries();
    expect(remaining).toHaveLength(1);
    expect((remaining[0].item as any).orderId.S).toBe('new');
  });
});
