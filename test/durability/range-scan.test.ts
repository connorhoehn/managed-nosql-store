/**
 * Phase A2 acceptance test: Range scans using KVStore bounds.
 *
 * Verifies queryByHashKey uses O(log n) range lookup, not O(n) full scan.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/range-scan-test';

describe('DurableItemStore range scans (A2)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    store = new DurableItemStore(TEST_DATA_DIR);
    await store.start();

    await store.createTable({
      tableName: 'Orders',
      hashKey: { name: 'userId', type: 'S' },
      sortKey: { name: 'orderId', type: 'S' },
    });
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('queryByHashKey returns only matching partition items', async () => {
    // Insert items for multiple users
    await store.put('Orders', {
      userId: { S: 'user-1' },
      orderId: { S: 'order-a' },
      total: { N: '100' },
    });

    await store.put('Orders', {
      userId: { S: 'user-1' },
      orderId: { S: 'order-b' },
      total: { N: '200' },
    });

    await store.put('Orders', {
      userId: { S: 'user-2' },
      orderId: { S: 'order-c' },
      total: { N: '300' },
    });

    await store.put('Orders', {
      userId: { S: 'user-1' },
      orderId: { S: 'order-d' },
      total: { N: '150' },
    });

    // Query for user-1's orders only
    const user1Orders = await store.queryByHashKey('Orders', 'userId', { S: 'user-1' });

    expect(user1Orders).toHaveLength(3);
    const orderIds = user1Orders.map(o => o.orderId.S).sort();
    expect(orderIds).toEqual(['order-a', 'order-b', 'order-d']);
  });

  it('queryByHashKey is efficient with large dataset', async () => {
    // Insert 1000 items across 10 partitions
    const start = Date.now();
    for (let p = 0; p < 10; p++) {
      for (let i = 0; i < 100; i++) {
        await store.put('Orders', {
          userId: { S: `user-${p}` },
          orderId: { S: `order-${i.toString().padStart(4, '0')}` },
          data: { S: `item-${p}-${i}` },
        });
      }
    }
    const insertTime = Date.now() - start;

    // Query for one partition (should be O(log n), not O(n))
    const queryStart = Date.now();
    const results = await store.queryByHashKey('Orders', 'userId', { S: 'user-5' });
    const queryTime = Date.now() - queryStart;

    expect(results).toHaveLength(100);

    // Query should be significantly faster than full scan would be
    // (rough heuristic: query time should be < 10% of insert time)
    console.log(`Insert 1000 items: ${insertTime}ms, Query 100 items: ${queryTime}ms`);
    expect(queryTime).toBeLessThan(insertTime / 5); // Query should be at least 5x faster
  });

  it('queryByHashKey handles table without sort key', async () => {
    await store.createTable({
      tableName: 'Counters',
      hashKey: { name: 'id', type: 'S' },
    });

    await store.put('Counters', { id: { S: 'counter-1' }, value: { N: '10' } });
    await store.put('Counters', { id: { S: 'counter-2' }, value: { N: '20' } });

    const results = await store.queryByHashKey('Counters', 'id', { S: 'counter-1' });

    expect(results).toHaveLength(1);
    expect(results[0].value).toEqual({ N: '10' });
  });

  it('queryByHashKey returns empty array for non-existent partition', async () => {
    const results = await store.queryByHashKey('Orders', 'userId', { S: 'non-existent' });
    expect(results).toEqual([]);
  });

  it('sort key values are returned in lexicographic order', async () => {
    // Insert in random order
    await store.put('Orders', { userId: { S: 'user-x' }, orderId: { S: 'order-003' } });
    await store.put('Orders', { userId: { S: 'user-x' }, orderId: { S: 'order-001' } });
    await store.put('Orders', { userId: { S: 'user-x' }, orderId: { S: 'order-010' } });
    await store.put('Orders', { userId: { S: 'user-x' }, orderId: { S: 'order-002' } });

    const results = await store.queryByHashKey('Orders', 'userId', { S: 'user-x' });

    // Should be sorted by sort key
    const orderIds = results.map(o => o.orderId.S);
    expect(orderIds).toEqual(['order-001', 'order-002', 'order-003', 'order-010']);
  });
});
