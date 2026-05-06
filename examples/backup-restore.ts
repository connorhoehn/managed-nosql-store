#!/usr/bin/env tsx
/**
 * Example: Backup and restore with SnapshotManager
 *
 * Usage:
 *   tsx examples/backup-restore.ts
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { SnapshotManager } from '../src/backup/SnapshotManager';

async function main() {
  console.log('=== Backup + Restore Example ===\n');

  const backupManager = new SnapshotManager({
    backupDir: './backups',
    retentionDays: 35,
  });

  // 1. Create and populate store
  console.log('[1] Creating store and inserting 1000 items...');
  const store = new ItemStore();

  createTable(store, {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'timestamp', type: 'N' },
  });

  const baseTimestamp = Date.now();
  for (let i = 0; i < 1000; i++) {
    putItem(store, {
      tableName: 'orders',
      item: {
        orderId: { S: `order-${i}` },
        timestamp: { N: String(baseTimestamp + i) },
        amount: { N: String(Math.floor(Math.random() * 1000)) },
        status: { S: i % 3 === 0 ? 'completed' : 'pending' },
      },
    });
  }

  console.log('✓ Store populated with 1000 items\n');

  // 2. Create backup
  console.log('[2] Creating snapshot...');
  const snapshot = backupManager.createSnapshot(store);

  console.log(`✓ Snapshot created: ${snapshot.snapshotId}`);
  console.log(`  Timestamp: ${new Date(snapshot.timestamp).toISOString()}`);
  console.log(`  Tables: ${snapshot.tableNames.join(', ')}`);
  console.log(`  Total items: ${snapshot.totalItems}`);
  console.log(`  Size: ${(snapshot.sizeBytes / 1024).toFixed(2)} KB\n`);

  // 3. Simulate data loss
  console.log('[3] Simulating data loss (clearing store)...');
  const originalItem = getItem(store, {
    tableName: 'orders',
    key: { orderId: { S: 'order-500' }, timestamp: { N: String(baseTimestamp + 500) } },
  });

  // Clear store (simulate crash)
  const emptyStore = new ItemStore();
  console.log('✓ Store cleared\n');

  // 4. Restore from backup
  console.log('[4] Restoring from snapshot...');
  const snapshotData = backupManager.restoreSnapshot(snapshot.snapshotId);

  // Reconstruct store from snapshot
  const restoredStore = new ItemStore();
  for (const table of snapshotData.tables) {
    createTable(restoredStore, table.schema);
    for (const item of table.items) {
      putItem(restoredStore, { tableName: table.tableName, item });
    }
  }

  const restoredItem = getItem(restoredStore, {
    tableName: 'orders',
    key: { orderId: { S: 'order-500' }, timestamp: { N: String(baseTimestamp + 500) } },
  });

  console.log('✓ Snapshot restored\n');

  // 5. Verify restoration
  console.log('[5] Verifying restoration...');

  if (restoredItem.item) {
    console.log(`✓ Item retrieved: ${restoredItem.item.orderId.S}`);
    console.log(`  Status: ${restoredItem.item.status?.S}`);
    console.log(`  Amount: ${restoredItem.item.amount?.N}`);
  } else {
    console.log('✗ Item not found after restore');
  }

  // 6. List all snapshots
  console.log('\n[6] Listing all snapshots:');
  const snapshots = backupManager.listSnapshots();
  for (const s of snapshots) {
    console.log(`  ${s.snapshotId} — ${new Date(s.timestamp).toISOString()} — ${s.totalItems} items`);
  }

  console.log('\n✓ Backup → restore roundtrip complete');
}

main().catch(err => {
  console.error('[Error]', err);
  process.exit(1);
});
