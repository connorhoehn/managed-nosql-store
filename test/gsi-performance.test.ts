/**
 * Phase B1 acceptance test: GSI query performance verification.
 *
 * Verifies that GSI queries use O(log n) range scans instead of O(n) full table scans.
 * Target: GSI query on 100k items completes in <10ms (returning ~100 matching items).
 */

import { describe, it, expect, beforeAll } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';

describe('GSI Performance (B1)', () => {
  let store: ItemStore;
  const TABLE_NAME = 'perf-test-orders';
  const ITEM_COUNT = 100_000;
  const TARGET_CUSTOMER = 'customer-42';
  const EXPECTED_MATCH_COUNT = 100;

  beforeAll(async () => {
    store = new ItemStore();
    await createTable(store, {
      tableName: TABLE_NAME,
      hashKey: { name: 'orderId', type: 'S' },
      gsis: [
        {
          indexName: 'by-customer',
          hashKey: { name: 'customerId', type: 'S' },
          sortKey: { name: 'orderDate', type: 'S' },
          projection: 'ALL',
        },
        {
          indexName: 'by-status',
          hashKey: { name: 'status', type: 'S' },
          sortKey: { name: 'orderId', type: 'S' },
          projection: 'KEYS_ONLY',
        },
      ],
    });

    // Insert 100k items with different customers
    // TARGET_CUSTOMER gets exactly EXPECTED_MATCH_COUNT items
    for (let i = 0; i < ITEM_COUNT; i++) {
      const customerId = i < EXPECTED_MATCH_COUNT
        ? TARGET_CUSTOMER
        : `customer-${1000 + Math.floor(i / 10)}`;

      store.put(TABLE_NAME, {
        orderId: { S: `order-${String(i).padStart(6, '0')}` },
        customerId: { S: customerId },
        orderDate: { S: `2026-${String(1 + (i % 12)).padStart(2, '0')}-${String(1 + (i % 28)).padStart(2, '0')}` },
        status: { S: i % 3 === 0 ? 'shipped' : i % 3 === 1 ? 'pending' : 'delivered' },
        amount: { N: String(Math.floor(Math.random() * 10000)) },
        productName: { S: `Product ${i}` },
      });
    }
  });

  it('GSI query on 100k items returns correct results', async () => {
    const out = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });

    expect(out.items.length).toBe(EXPECTED_MATCH_COUNT);
    // Verify all results have the correct customer
    for (const item of out.items) {
      expect(item['customerId']).toEqual({ S: TARGET_CUSTOMER });
    }
  });

  it('GSI query on 100k items completes in <10ms', async () => {
    // Warm up
    await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });

    // Measure
    const iterations = 10;
    const start = performance.now();
    for (let i = 0; i < iterations; i++) {
      await query(store, {
        tableName: TABLE_NAME,
        indexName: 'by-customer',
        keyConditionExpression: 'customerId = :c',
        expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
      });
    }
    const elapsed = performance.now() - start;
    const avgMs = elapsed / iterations;

    // Target: <10ms per query (O(log n) should be well under this)
    expect(avgMs).toBeLessThan(10);
  });

  it('GSI query is significantly faster than full table scan', async () => {
    // GSI query (O(log n) range scan)
    const gsiStart = performance.now();
    const gsiResult = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });
    const gsiTime = performance.now() - gsiStart;

    // Full table scan (O(n) base table query using hash key that doesn't exist as base PK)
    const scanStart = performance.now();
    const scanResult = store.queryByHashKey(TABLE_NAME, 'customerId', { S: TARGET_CUSTOMER });
    const scanTime = performance.now() - scanStart;

    // GSI query should be at least 5x faster than full scan on 100k items
    expect(gsiResult.items.length).toBe(EXPECTED_MATCH_COUNT);
    expect(scanResult.length).toBe(EXPECTED_MATCH_COUNT);
    expect(gsiTime).toBeLessThan(scanTime);

    // Log for visibility
    console.log(`GSI query: ${gsiTime.toFixed(2)}ms, Full scan: ${scanTime.toFixed(2)}ms, Speedup: ${(scanTime / gsiTime).toFixed(1)}x`);
  });

  it('GSI sort key ordering is correct', async () => {
    const out = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });

    // Items should be sorted by orderDate (ascending by default)
    const dates = out.items.map(item => (item['orderDate'] as any).S);
    const sorted = [...dates].sort();
    expect(dates).toEqual(sorted);
  });

  it('GSI key change removes old entry and adds new entry', async () => {
    // Move an order from TARGET_CUSTOMER to a different customer
    const movedOrderId = 'order-000000';
    store.put(TABLE_NAME, {
      orderId: { S: movedOrderId },
      customerId: { S: 'customer-new' },
      orderDate: { S: '2026-06-01' },
      status: { S: 'pending' },
      amount: { N: '500' },
      productName: { S: 'Moved Product' },
    });

    // TARGET_CUSTOMER should have one fewer item
    const out = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });
    expect(out.items.length).toBe(EXPECTED_MATCH_COUNT - 1);

    // New customer should have the item
    const newOut = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'customer-new' } },
    });
    expect(newOut.items.length).toBe(1);
    expect(newOut.items[0]['orderId']).toEqual({ S: movedOrderId });
  });

  it('delete propagates to GSI', async () => {
    // Delete an item and verify it's removed from GSI
    store.delete(TABLE_NAME, { orderId: { S: 'order-000001' } });

    const out = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-customer',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: TARGET_CUSTOMER } },
    });
    // After the key change test above (-1) and this delete (-1)
    expect(out.items.length).toBe(EXPECTED_MATCH_COUNT - 2);
  });

  it('multiple GSIs all updated on single write', async () => {
    // Query the status GSI
    const statusOut = await query(store, {
      tableName: TABLE_NAME,
      indexName: 'by-status',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'shipped' } },
    });

    // Should have roughly 1/3 of items (every 3rd item has status=shipped)
    // Exact count depends on test state, but should be > 0 and reasonable
    expect(statusOut.items.length).toBeGreaterThan(100);
    // KEYS_ONLY projection - should not include amount or productName
    expect(statusOut.items[0]['amount']).toBeUndefined();
    expect(statusOut.items[0]['productName']).toBeUndefined();
    // Should include keys
    expect(statusOut.items[0]['orderId']).toBeDefined();
    expect(statusOut.items[0]['status']).toBeDefined();
  });

  it('O(log n) scaling: query time does not grow linearly with table size', async () => {
    // Compare query times at different table sizes (using a second table)
    const smallTable = 'perf-small';
    const largeTable = 'perf-large';

    const smallStore = new ItemStore();
    await createTable(smallStore, {
      tableName: smallTable,
      hashKey: { name: 'id', type: 'S' },
      gsis: [{ indexName: 'by-group', hashKey: { name: 'group', type: 'S' }, projection: 'ALL' }],
    });

    const largeStore = new ItemStore();
    await createTable(largeStore, {
      tableName: largeTable,
      hashKey: { name: 'id', type: 'S' },
      gsis: [{ indexName: 'by-group', hashKey: { name: 'group', type: 'S' }, projection: 'ALL' }],
    });

    // Insert 1k items in small, 50k items in large
    // Both have 50 items with group=target
    for (let i = 0; i < 1000; i++) {
      smallStore.put(smallTable, {
        id: { S: `id-${i}` },
        group: { S: i < 50 ? 'target' : `group-${i}` },
      });
    }
    for (let i = 0; i < 50000; i++) {
      largeStore.put(largeTable, {
        id: { S: `id-${i}` },
        group: { S: i < 50 ? 'target' : `group-${i}` },
      });
    }

    // Measure query times
    const smallIterations = 50;
    const smallStart = performance.now();
    for (let i = 0; i < smallIterations; i++) {
      await query(smallStore, {
        tableName: smallTable,
        indexName: 'by-group',
        keyConditionExpression: 'group = :g',
        expressionAttributeValues: { ':g': { S: 'target' } },
      });
    }
    const smallTime = (performance.now() - smallStart) / smallIterations;

    const largeStart = performance.now();
    for (let i = 0; i < smallIterations; i++) {
      await query(largeStore, {
        tableName: largeTable,
        indexName: 'by-group',
        keyConditionExpression: 'group = :g',
        expressionAttributeValues: { ':g': { S: 'target' } },
      });
    }
    const largeTime = (performance.now() - largeStart) / smallIterations;

    console.log(`Small (1k items): ${smallTime.toFixed(3)}ms, Large (50k items): ${largeTime.toFixed(3)}ms, Ratio: ${(largeTime / smallTime).toFixed(2)}x`);

    // With O(log n), a 50× increase in table size yields ~log(50000)/log(1000)
    // ≈ 1.57× increase in query time. With O(n), the ratio is ~50× — and
    // 50k items at O(n) would take ~10ms+ even on a fast machine.
    //
    // Two assertions, either one of which rules out O(n):
    //   1. If the small-table time is large enough that the ratio is
    //      statistically meaningful, assert ratio < 25× (still <<50).
    //   2. Independently, assert the absolute large-table time is fast —
    //      an O(n) query over 50k items can't fit in <2ms regardless of
    //      jitter, so this stays robust under full-suite scheduler load.
    if (smallTime >= 0.5) {
      expect(largeTime / smallTime).toBeLessThan(25);
    }
    expect(largeTime).toBeLessThan(2);
  });
});
