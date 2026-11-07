/**
 * Phase B1+B2 acceptance test: GSI as separate KVStore with projection types.
 *
 * Verifies:
 * - GSI query is O(log n), not O(n) full table scan
 * - GSI key changes handled correctly (old entry deleted, new entry added)
 * - Delete propagates to all GSIs
 * - Projection types (ALL, KEYS_ONLY, INCLUDE) work correctly
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/gsi-test';

describe('DurableItemStore GSI (B1+B2)', () => {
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

  it('GSI query is O(log n) on large dataset', async () => {
    await store.createTable({
      tableName: 'Users',
      hashKey: { name: 'userId', type: 'S' },
      sortKey: { name: 'timestamp', type: 'N' },
      gsis: [
        {
          indexName: 'EmailIndex',
          hashKey: { name: 'email', type: 'S' },
          sortKey: { name: 'timestamp', type: 'N' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Insert 10,000 items across 100 different emails
    for (let i = 0; i < 10000; i++) {
      await store.put('Users', {
        userId: { S: `user-${i}` },
        timestamp: { N: String(i) },
        email: { S: `user${i % 100}@example.com` },
        data: { S: `data-${i}` },
      });
    }

    // Query one email (should return 100 items)
    const start = Date.now();
    const result = await store.queryGSI('Users', 'EmailIndex', { S: 'user50@example.com' });
    const queryTime = Date.now() - start;

    expect(result.items).toHaveLength(100);

    // Should be very fast (< 50ms) - if full table scan, would be much slower
    console.log(`GSI query 100 items from 10k total: ${queryTime}ms`);
    expect(queryTime).toBeLessThan(50);
  });

  it('GSI key change updates GSI position', async () => {
    await store.createTable({
      tableName: 'Orders',
      hashKey: { name: 'orderId', type: 'S' },
      gsis: [
        {
          indexName: 'StatusIndex',
          hashKey: { name: 'status', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Insert order with status=pending
    await store.put('Orders', {
      orderId: { S: 'order-1' },
      status: { S: 'pending' },
      amount: { N: '100' },
    });

    // Verify it appears in pending query
    const pending1 = await store.queryGSI('Orders', 'StatusIndex', { S: 'pending' });
    expect(pending1.items).toHaveLength(1);
    expect(pending1.items[0].orderId).toEqual({ S: 'order-1' });

    // Update status to completed
    await store.put('Orders', {
      orderId: { S: 'order-1' },
      status: { S: 'completed' },
      amount: { N: '100' },
    });

    // Should no longer appear in pending
    const pending2 = await store.queryGSI('Orders', 'StatusIndex', { S: 'pending' });
    expect(pending2.items).toHaveLength(0);

    // Should appear in completed
    const completed = await store.queryGSI('Orders', 'StatusIndex', { S: 'completed' });
    expect(completed.items).toHaveLength(1);
    expect(completed.items[0].orderId).toEqual({ S: 'order-1' });
  });

  it('delete removes item from all GSIs', async () => {
    await store.createTable({
      tableName: 'Products',
      hashKey: { name: 'productId', type: 'S' },
      gsis: [
        {
          indexName: 'CategoryIndex',
          hashKey: { name: 'category', type: 'S' },
          projection: { type: 'ALL' },
        },
        {
          indexName: 'BrandIndex',
          hashKey: { name: 'brand', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    await store.put('Products', {
      productId: { S: 'prod-1' },
      category: { S: 'electronics' },
      brand: { S: 'apple' },
      name: { S: 'iPhone' },
    });

    // Verify in both GSIs
    const categoryBefore = await store.queryGSI('Products', 'CategoryIndex', { S: 'electronics' });
    const brandBefore = await store.queryGSI('Products', 'BrandIndex', { S: 'apple' });
    expect(categoryBefore.items).toHaveLength(1);
    expect(brandBefore.items).toHaveLength(1);

    // Delete item
    await store.delete('Products', { productId: { S: 'prod-1' } });

    // Should be removed from both GSIs
    const categoryAfter = await store.queryGSI('Products', 'CategoryIndex', { S: 'electronics' });
    const brandAfter = await store.queryGSI('Products', 'BrandIndex', { S: 'apple' });
    expect(categoryAfter.items).toHaveLength(0);
    expect(brandAfter.items).toHaveLength(0);
  });

  it('projection type ALL returns entire item', async () => {
    await store.createTable({
      tableName: 'Items',
      hashKey: { name: 'id', type: 'S' },
      gsis: [
        {
          indexName: 'TypeIndex',
          hashKey: { name: 'type', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    await store.put('Items', {
      id: { S: 'item-1' },
      type: { S: 'book' },
      title: { S: 'The Great Gatsby' },
      author: { S: 'F. Scott Fitzgerald' },
      year: { N: '1925' },
    });

    const result = await store.queryGSI('Items', 'TypeIndex', { S: 'book' });

    expect(result.items).toHaveLength(1);
    const item = result.items[0];
    expect(item.id).toEqual({ S: 'item-1' });
    expect(item.type).toEqual({ S: 'book' });
    expect(item.title).toEqual({ S: 'The Great Gatsby' });
    expect(item.author).toEqual({ S: 'F. Scott Fitzgerald' });
    expect(item.year).toEqual({ N: '1925' });
  });

  it('projection type KEYS_ONLY returns only keys', async () => {
    await store.createTable({
      tableName: 'Items',
      hashKey: { name: 'id', type: 'S' },
      sortKey: { name: 'timestamp', type: 'N' },
      gsis: [
        {
          indexName: 'TypeIndex',
          hashKey: { name: 'type', type: 'S' },
          projection: { type: 'KEYS_ONLY' },
        },
      ],
    });

    await store.put('Items', {
      id: { S: 'item-2' },
      timestamp: { N: '1000' },
      type: { S: 'video' },
      title: { S: 'Example Video' },
      duration: { N: '120' },
      size: { N: '1024000' },
    });

    const result = await store.queryGSI('Items', 'TypeIndex', { S: 'video' });

    expect(result.items).toHaveLength(1);
    const item = result.items[0];

    // Should have base table keys + GSI key
    expect(item.id).toEqual({ S: 'item-2' });
    expect(item.timestamp).toEqual({ N: '1000' });
    expect(item.type).toEqual({ S: 'video' });

    // Should NOT have non-key attributes
    expect(item.title).toBeUndefined();
    expect(item.duration).toBeUndefined();
    expect(item.size).toBeUndefined();
  });

  it('projection type INCLUDE returns keys + specified attributes', async () => {
    await store.createTable({
      tableName: 'Items',
      hashKey: { name: 'id', type: 'S' },
      gsis: [
        {
          indexName: 'CategoryIndex',
          hashKey: { name: 'category', type: 'S' },
          projection: {
            type: 'INCLUDE',
            nonKeyAttributes: ['name', 'price'],
          },
        },
      ],
    });

    await store.put('Items', {
      id: { S: 'item-3' },
      category: { S: 'electronics' },
      name: { S: 'Laptop' },
      price: { N: '999' },
      description: { S: 'High-performance laptop' },
      stock: { N: '50' },
    });

    const result = await store.queryGSI('Items', 'CategoryIndex', { S: 'electronics' });

    expect(result.items).toHaveLength(1);
    const item = result.items[0];

    // Should have keys + included attributes
    expect(item.id).toEqual({ S: 'item-3' });
    expect(item.category).toEqual({ S: 'electronics' });
    expect(item.name).toEqual({ S: 'Laptop' });
    expect(item.price).toEqual({ N: '999' });

    // Should NOT have non-included attributes
    expect(item.description).toBeUndefined();
    expect(item.stock).toBeUndefined();
  });

  it('multiple GSIs updated on single write', async () => {
    await store.createTable({
      tableName: 'Events',
      hashKey: { name: 'eventId', type: 'S' },
      gsis: [
        {
          indexName: 'UserIndex',
          hashKey: { name: 'userId', type: 'S' },
          sortKey: { name: 'timestamp', type: 'N' },
          projection: { type: 'ALL' },
        },
        {
          indexName: 'TypeIndex',
          hashKey: { name: 'type', type: 'S' },
          sortKey: { name: 'timestamp', type: 'N' },
          projection: { type: 'KEYS_ONLY' },
        },
        {
          indexName: 'StatusIndex',
          hashKey: { name: 'status', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });

    await store.put('Events', {
      eventId: { S: 'evt-1' },
      userId: { S: 'user-123' },
      type: { S: 'login' },
      status: { S: 'success' },
      timestamp: { N: '1000' },
      ipAddress: { S: '192.168.1.1' },
    });

    // Verify in all 3 GSIs
    const userResult = await store.queryGSI('Events', 'UserIndex', { S: 'user-123' });
    const typeResult = await store.queryGSI('Events', 'TypeIndex', { S: 'login' });
    const statusResult = await store.queryGSI('Events', 'StatusIndex', { S: 'success' });

    expect(userResult.items).toHaveLength(1);
    expect(typeResult.items).toHaveLength(1);
    expect(statusResult.items).toHaveLength(1);

    // TypeIndex has KEYS_ONLY projection
    expect(typeResult.items[0].ipAddress).toBeUndefined();

    // UserIndex and StatusIndex have ALL projection
    expect(userResult.items[0].ipAddress).toEqual({ S: '192.168.1.1' });
    expect(statusResult.items[0].ipAddress).toEqual({ S: '192.168.1.1' });
  });

  it('GSI query with pagination', async () => {
    await store.createTable({
      tableName: 'Logs',
      hashKey: { name: 'logId', type: 'S' },
      gsis: [
        {
          indexName: 'LevelIndex',
          hashKey: { name: 'level', type: 'S' },
          sortKey: { name: 'timestamp', type: 'N' },
          projection: { type: 'ALL' },
        },
      ],
    });

    // Insert 50 error logs
    for (let i = 0; i < 50; i++) {
      await store.put('Logs', {
        logId: { S: `log-${i}` },
        level: { S: 'ERROR' },
        timestamp: { N: String(i) },
        message: { S: `Error ${i}` },
      });
    }

    // Get first page
    const page1 = await store.queryGSI('Logs', 'LevelIndex', { S: 'ERROR' }, { limit: 20 });
    expect(page1.items).toHaveLength(20);
    expect(page1.nextCursor).toBeDefined();

    // Get second page
    const page2 = await store.queryGSI('Logs', 'LevelIndex', { S: 'ERROR' }, {
      limit: 20,
      cursor: page1.nextCursor,
    });
    expect(page2.items).toHaveLength(20);
    expect(page2.nextCursor).toBeDefined();

    // Get third page
    const page3 = await store.queryGSI('Logs', 'LevelIndex', { S: 'ERROR' }, {
      limit: 20,
      cursor: page2.nextCursor,
    });
    expect(page3.items).toHaveLength(10);
    expect(page3.nextCursor).toBeUndefined(); // No more pages
  });
});
