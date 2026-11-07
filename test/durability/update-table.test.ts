/**
 * Phase B3 acceptance test: Dynamic GSI add/remove via UpdateTable.
 *
 * Verifies:
 * - UpdateTable adds new GSI with backfill from existing data
 * - Backfilled GSI is immediately queryable
 * - New writes during/after backfill update the GSI
 * - UpdateTable removes GSI cleanly
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/update-table-test';

describe('DurableItemStore UpdateTable (B3)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    // These tests time 10k-item index operations, not durability, so skip
    // the per-write fsync (sync-on-commit is covered in sync-on-commit.test.ts).
    store = new DurableItemStore(TEST_DATA_DIR, { syncOnCommit: false });
    await store.start();
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('adds GSI with backfill from existing data', async () => {
    // Create table without GSI
    await store.createTable({
      tableName: 'Products',
      hashKey: { name: 'productId', type: 'S' },
    });

    // Insert 100 items
    for (let i = 0; i < 100; i++) {
      await store.put('Products', {
        productId: { S: `prod-${i}` },
        category: { S: `cat-${i % 10}` },
        price: { N: String(i * 10) },
      });
    }

    // Add CategoryIndex GSI
    await store.updateTable('Products', {
      addGSIs: [
        {
          indexName: 'CategoryIndex',
          hashKey: { name: 'category', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Query the new GSI - should return backfilled data
    const result = await store.queryGSI('Products', 'CategoryIndex', { S: 'cat-5' });

    expect(result.items).toHaveLength(10);
    const productIds = result.items.map(i => i.productId.S).sort();
    expect(productIds).toEqual(['prod-15', 'prod-25', 'prod-35', 'prod-45', 'prod-5', 'prod-55', 'prod-65', 'prod-75', 'prod-85', 'prod-95']);
  });

  it('new writes after GSI added update the GSI', async () => {
    await store.createTable({
      tableName: 'Orders',
      hashKey: { name: 'orderId', type: 'S' },
    });

    // Insert initial order
    await store.put('Orders', {
      orderId: { S: 'order-1' },
      status: { S: 'pending' },
    });

    // Add StatusIndex
    await store.updateTable('Orders', {
      addGSIs: [
        {
          indexName: 'StatusIndex',
          hashKey: { name: 'status', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Verify initial order in GSI
    const result1 = await store.queryGSI('Orders', 'StatusIndex', { S: 'pending' });
    expect(result1.items).toHaveLength(1);

    // Add new order AFTER GSI created
    await store.put('Orders', {
      orderId: { S: 'order-2' },
      status: { S: 'pending' },
    });

    // Should appear in GSI
    const result2 = await store.queryGSI('Orders', 'StatusIndex', { S: 'pending' });
    expect(result2.items).toHaveLength(2);
  });

  it('removes GSI cleanly', async () => {
    await store.createTable({
      tableName: 'Users',
      hashKey: { name: 'userId', type: 'S' },
      gsis: [
        {
          indexName: 'EmailIndex',
          hashKey: { name: 'email', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    await store.put('Users', {
      userId: { S: 'user-1' },
      email: { S: 'test@example.com' },
    });

    // Verify GSI works
    const before = await store.queryGSI('Users', 'EmailIndex', { S: 'test@example.com' });
    expect(before.items).toHaveLength(1);

    // Remove GSI
    await store.updateTable('Users', {
      removeGSIs: ['EmailIndex'],
    });

    // Should throw ValidationException when querying removed GSI
    await expect(
      store.queryGSI('Users', 'EmailIndex', { S: 'test@example.com' })
    ).rejects.toThrow('GSI not found: EmailIndex');
  });

  it('backfills large dataset efficiently', async () => {
    await store.createTable({
      tableName: 'Events',
      hashKey: { name: 'eventId', type: 'S' },
    });

    // Insert 10,000 items
    for (let i = 0; i < 10000; i++) {
      await store.put('Events', {
        eventId: { S: `evt-${i}` },
        type: { S: `type-${i % 100}` },
        timestamp: { N: String(i) },
      });
    }

    // Add GSI with backfill
    const start = Date.now();
    await store.updateTable('Events', {
      addGSIs: [
        {
          indexName: 'TypeIndex',
          hashKey: { name: 'type', type: 'S' },
          projection: { type: 'KEYS_ONLY' },
        },
      ],
    });
    const backfillTime = Date.now() - start;

    // Verify backfill completed
    const result = await store.queryGSI('Events', 'TypeIndex', { S: 'type-50' });
    expect(result.items).toHaveLength(100);

    console.log(`Backfilled 10k items: ${backfillTime}ms`);
    expect(backfillTime).toBeLessThan(5000); // Should be reasonably fast
  });

  it('handles items without GSI key attributes during backfill', async () => {
    await store.createTable({
      tableName: 'Mixed',
      hashKey: { name: 'id', type: 'S' },
    });

    // Insert items - some with 'status', some without
    await store.put('Mixed', { id: { S: 'item-1' }, status: { S: 'active' }, name: { S: 'A' } });
    await store.put('Mixed', { id: { S: 'item-2' }, name: { S: 'B' } }); // No status
    await store.put('Mixed', { id: { S: 'item-3' }, status: { S: 'active' }, name: { S: 'C' } });

    // Add StatusIndex
    await store.updateTable('Mixed', {
      addGSIs: [
        {
          indexName: 'StatusIndex',
          hashKey: { name: 'status', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Should only have 2 items (item-2 doesn't have status)
    const result = await store.queryGSI('Mixed', 'StatusIndex', { S: 'active' });
    expect(result.items).toHaveLength(2);
    const ids = result.items.map(i => i.id.S).sort();
    expect(ids).toEqual(['item-1', 'item-3']);
  });

  it('multiple GSI operations in single UpdateTable call', async () => {
    await store.createTable({
      tableName: 'Data',
      hashKey: { name: 'id', type: 'S' },
      gsis: [
        {
          indexName: 'OldIndex',
          hashKey: { name: 'oldAttr', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    await store.put('Data', {
      id: { S: 'data-1' },
      oldAttr: { S: 'old-value' },
      newAttr: { S: 'new-value' },
    });

    // Remove OldIndex and add NewIndex in same call
    await store.updateTable('Data', {
      removeGSIs: ['OldIndex'],
      addGSIs: [
        {
          indexName: 'NewIndex',
          hashKey: { name: 'newAttr', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // OldIndex should be gone
    await expect(
      store.queryGSI('Data', 'OldIndex', { S: 'old-value' })
    ).rejects.toThrow('GSI not found: OldIndex');

    // NewIndex should work
    const result = await store.queryGSI('Data', 'NewIndex', { S: 'new-value' });
    expect(result.items).toHaveLength(1);
  });
});
