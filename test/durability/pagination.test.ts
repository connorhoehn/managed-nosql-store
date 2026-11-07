/**
 * Phase A3 acceptance test: Cursor-based pagination via PaginatedKVStore.
 *
 * Verifies pagination is O(1) resume (no linear skip), cursors are opaque,
 * and ExclusiveStartKey round-trips correctly.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/pagination-test';

describe('DurableItemStore pagination (A3)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    // These tests time 10k-item index operations, not durability, so skip
    // the per-write fsync (sync-on-commit is covered in sync-on-commit.test.ts).
    store = new DurableItemStore(TEST_DATA_DIR, { syncOnCommit: false });
    await store.start();

    await store.createTable({
      tableName: 'Products',
      hashKey: { name: 'category', type: 'S' },
      sortKey: { name: 'productId', type: 'S' },
    });
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('pages through results with cursor', async () => {
    // Insert 50 items
    for (let i = 0; i < 50; i++) {
      await store.put('Products', {
        category: { S: 'electronics' },
        productId: { S: `prod-${i.toString().padStart(3, '0')}` },
        name: { S: `Product ${i}` },
      });
    }

    // Page 1: get first 10
    const page1 = await store.queryByHashKeyPaged('Products', 'category', { S: 'electronics' }, {
      limit: 10,
    });

    expect(page1.items).toHaveLength(10);
    expect(page1.nextCursor).toBeDefined();
    expect(page1.items[0].productId.S).toBe('prod-000');
    expect(page1.items[9].productId.S).toBe('prod-009');

    // Page 2: resume from cursor
    const page2 = await store.queryByHashKeyPaged('Products', 'category', { S: 'electronics' }, {
      limit: 10,
      cursor: page1.nextCursor,
    });

    expect(page2.items).toHaveLength(10);
    expect(page2.nextCursor).toBeDefined();
    expect(page2.items[0].productId.S).toBe('prod-010');
    expect(page2.items[9].productId.S).toBe('prod-019');

    // Page 3
    const page3 = await store.queryByHashKeyPaged('Products', 'category', { S: 'electronics' }, {
      limit: 10,
      cursor: page2.nextCursor,
    });

    expect(page3.items).toHaveLength(10);
    expect(page3.items[0].productId.S).toBe('prod-020');
  });

  it('last page has no nextCursor', async () => {
    // Insert exactly 25 items
    for (let i = 0; i < 25; i++) {
      await store.put('Products', {
        category: { S: 'books' },
        productId: { S: `book-${i}` },
      });
    }

    // Get first 20
    const page1 = await store.queryByHashKeyPaged('Products', 'category', { S: 'books' }, {
      limit: 20,
    });

    expect(page1.items).toHaveLength(20);
    expect(page1.nextCursor).toBeDefined();

    // Get remaining 5
    const page2 = await store.queryByHashKeyPaged('Products', 'category', { S: 'books' }, {
      limit: 20,
      cursor: page1.nextCursor,
    });

    expect(page2.items).toHaveLength(5);
    expect(page2.nextCursor).toBeUndefined(); // No more pages
  });

  it('pagination is O(1) resume - no linear skip', async () => {
    // Insert 10,000 items (enough to make linear skip measurably slow)
    for (let i = 0; i < 10000; i++) {
      await store.put('Products', {
        category: { S: 'large-catalog' },
        productId: { S: `item-${i.toString().padStart(5, '0')}` },
      });
    }

    // Get page 1
    const start1 = Date.now();
    const page1 = await store.queryByHashKeyPaged('Products', 'category', { S: 'large-catalog' }, {
      limit: 100,
    });
    const time1 = Date.now() - start1;

    expect(page1.items).toHaveLength(100);

    // Skip to page 50 (5000 items in)
    let cursor = page1.nextCursor;
    for (let p = 2; p <= 50; p++) {
      const page = await store.queryByHashKeyPaged('Products', 'category', { S: 'large-catalog' }, {
        limit: 100,
        cursor,
      });
      cursor = page.nextCursor;
    }

    // Get page 51 (should be O(1), not O(5000))
    const start51 = Date.now();
    const page51 = await store.queryByHashKeyPaged('Products', 'category', { S: 'large-catalog' }, {
      limit: 100,
      cursor,
    });
    const time51 = Date.now() - start51;

    expect(page51.items).toHaveLength(100);
    expect(page51.items[0].productId.S).toBe('item-05000');

    // Page 51 should be roughly same speed as page 1 (cursor seek, not linear skip)
    console.log(`Page 1: ${time1}ms, Page 51 (at offset 5000): ${time51}ms`);
    // Both should be very fast (< 50ms) - if linear skip, page 51 would be much slower
    expect(time51).toBeLessThan(50);
    expect(time1).toBeLessThan(50);
  });

  it('reverse pagination works', async () => {
    for (let i = 0; i < 30; i++) {
      await store.put('Products', {
        category: { S: 'test' },
        productId: { S: `item-${i}` },
      });
    }

    // Reverse scan
    const page1 = await store.queryByHashKeyPaged('Products', 'category', { S: 'test' }, {
      limit: 10,
      reverse: true,
    });

    expect(page1.items).toHaveLength(10);
    // In reverse, should start from highest sort key
    const ids = page1.items.map(i => i.productId.S);
    expect(ids[0]).toMatch(/item-[0-9]+/);

    // Verify descending order (string comparison for sort keys)
    for (let i = 1; i < ids.length; i++) {
      expect(ids[i] < ids[i - 1]).toBe(true);
    }
  });

  it('handles empty result set', async () => {
    const result = await store.queryByHashKeyPaged('Products', 'category', { S: 'non-existent' }, {
      limit: 10,
    });

    expect(result.items).toEqual([]);
    expect(result.nextCursor).toBeUndefined();
  });

  it('cursor is opaque - no assumptions about format', async () => {
    for (let i = 0; i < 20; i++) {
      await store.put('Products', {
        category: { S: 'test' },
        productId: { S: `item-${i}` },
      });
    }

    const page1 = await store.queryByHashKeyPaged('Products', 'category', { S: 'test' }, {
      limit: 10,
    });

    // Cursor should be a string but otherwise opaque
    expect(typeof page1.nextCursor).toBe('string');
    expect(page1.nextCursor).toBeTruthy();

    // Should work as-is without parsing
    const page2 = await store.queryByHashKeyPaged('Products', 'category', { S: 'test' }, {
      limit: 10,
      cursor: page1.nextCursor,
    });

    expect(page2.items).toHaveLength(10);
    expect(page2.items[0].productId.S).not.toBe(page1.items[0].productId.S);
  });
});
