/**
 * Pagination tests: verify LastEvaluatedKey / ExclusiveStartKey behavior.
 * Acceptance: resuming with LastEvaluatedKey returns the next page exactly once with no duplicates and no gaps.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'pagination-test',
    hashKey: { name: 'roomId', type: 'S' },
    sortKey: { name: 'postId', type: 'S' },
  });
});

describe('Query Pagination', () => {
  it('paginates through all items with no duplicates or gaps', async () => {
    // Insert 100 items
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room1' },
          postId: { S: `post${i.toString().padStart(3, '0')}` },
          data: { N: String(i) },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;
    let pageCount = 0;

    // Paginate with limit=10
    do {
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :room',
        expressionAttributeValues: { ':room': { S: 'room1' } },
        limit: 10,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.postId.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
      pageCount++;

      if (pageCount > 15) throw new Error('Infinite loop detected');
    } while (exclusiveStartKey);

    // Verify: 100 unique items, no duplicates, in order
    expect(allItems).toHaveLength(100);
    expect(new Set(allItems).size).toBe(100); // No duplicates
    expect(allItems).toEqual([...allItems].sort()); // In order
    expect(allItems[0]).toBe('post000');
    expect(allItems[99]).toBe('post099');
  });

  it('handles limit exactly equal to result count (DDB parity: LEK is set)', async () => {
    // Insert exactly 10 items
    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room2' },
          postId: { S: `post${i}` },
        },
      });
    }

    const res1 = await query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'room2' } },
      limit: 10,
    });

    expect(res1.items).toHaveLength(10);
    // DDB-local sets LEK whenever the page filled to Limit, even when the
    // dataset ended exactly at Limit. Resuming returns 0 items and clears LEK.
    expect(res1.lastEvaluatedKey).toBeDefined();

    const res2 = await query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'room2' } },
      limit: 10,
      exclusiveStartKey: res1.lastEvaluatedKey,
    });
    expect(res2.items).toHaveLength(0);
    expect(res2.lastEvaluatedKey).toBeUndefined();
  });

  it('handles limit greater than result count', async () => {
    // Insert 5 items, request 10
    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room3' },
          postId: { S: `post${i}` },
        },
      });
    }

    const res = await query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'room3' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(5);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('respects scanIndexForward=false (descending order)', async () => {
    for (let i = 0; i < 20; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room4' },
          postId: { S: `post${i.toString().padStart(2, '0')}` },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;

    do {
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :room',
        expressionAttributeValues: { ':room': { S: 'room4' } },
        limit: 7,
        scanIndexForward: false,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.postId.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(20);
    expect(new Set(allItems).size).toBe(20);
    expect(allItems).toEqual([...allItems].sort().reverse()); // Descending
    expect(allItems[0]).toBe('post19');
    expect(allItems[19]).toBe('post00');
  });

  it('pagination after FilterExpression', async () => {
    // Insert 50 items, only 25 match filter
    for (let i = 0; i < 50; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room5' },
          postId: { S: `post${i.toString().padStart(2, '0')}` },
          even: { BOOL: i % 2 === 0 },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;

    do {
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :room',
        filterExpression: 'even = :true',
        expressionAttributeValues: { ':room': { S: 'room5' }, ':true': { BOOL: true } },
        limit: 10,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.postId.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(25);
    expect(new Set(allItems).size).toBe(25);
    expect(allItems.every(id => parseInt(id.replace('post', ''), 10) % 2 === 0)).toBe(true);
  });
});

describe('Scan Pagination', () => {
  it('paginates through all items with no duplicates or gaps', async () => {
    // Insert 100 items across multiple rooms
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: `room${Math.floor(i / 10)}` },
          postId: { S: `post${i.toString().padStart(3, '0')}` },
          data: { N: String(i) },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;
    let pageCount = 0;

    do {
      const res = await scan(store, {
        tableName: 'pagination-test',
        limit: 15,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.postId.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
      pageCount++;

      if (pageCount > 10) throw new Error('Infinite loop detected');
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(100);
    expect(new Set(allItems).size).toBe(100); // No duplicates
  });

  it('handles limit exactly equal to result count (DDB parity: LEK is set)', async () => {
    await createTable(store, {
      tableName: 'scan-test-exact',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 20; i++) {
      await putItem(store, {
        tableName: 'scan-test-exact',
        item: { id: { S: `id${i}` } },
      });
    }

    const res = await scan(store, {
      tableName: 'scan-test-exact',
      limit: 20,
    });

    expect(res.items).toHaveLength(20);
    // DDB-local sets LEK whenever the page filled to Limit, even when the
    // dataset ended exactly at Limit. Resuming returns 0 items and clears LEK.
    expect(res.lastEvaluatedKey).toBeDefined();

    const res2 = await scan(store, {
      tableName: 'scan-test-exact',
      limit: 20,
      exclusiveStartKey: res.lastEvaluatedKey,
    });
    expect(res2.items).toHaveLength(0);
    expect(res2.lastEvaluatedKey).toBeUndefined();
  });

  it('pagination after FilterExpression', async () => {
    await createTable(store, {
      tableName: 'scan-test-filter',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 60; i++) {
      await putItem(store, {
        tableName: 'scan-test-filter',
        item: {
          id: { S: `id${i}` },
          score: { N: String(i) },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;

    do {
      const res = await scan(store, {
        tableName: 'scan-test-filter',
        filterExpression: 'score >= :min',
        expressionAttributeValues: { ':min': { N: '30' } },
        limit: 10,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.id.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(30); // 30 items with score >= 30
    expect(new Set(allItems).size).toBe(30);
  });

  it('parallel scan pagination (no overlaps)', async () => {
    await createTable(store, {
      tableName: 'scan-test-parallel',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'scan-test-parallel',
        item: { id: { S: `id${i.toString().padStart(3, '0')}` } },
      });
    }

    // Run 4 parallel scans
    const segments = [0, 1, 2, 3];
    const allItems: string[] = [];

    for (const segment of segments) {
      let exclusiveStartKey = undefined;
      do {
        const res = await scan(store, {
          tableName: 'scan-test-parallel',
          segment,
          totalSegments: 4,
          limit: 5,
          exclusiveStartKey,
        });

        allItems.push(...res.items.map(i => i.id.S!));
        exclusiveStartKey = res.lastEvaluatedKey;
      } while (exclusiveStartKey);
    }

    expect(allItems).toHaveLength(100);
    expect(new Set(allItems).size).toBe(100); // No duplicates
  });
});

/**
 * Regression suite for the LastEvaluatedKey divergence found via shadow recon
 * (branch parallel/shadow-recon, scripts/shadow-sweep.sh): when Query/Scan
 * results hit the Limit, our impl previously omitted LastEvaluatedKey when
 * candidates.length === limit. Real DynamoDB sets LEK whenever Limit truncated
 * the candidate set OR more matching items remain. The fix also moves Limit to
 * apply BEFORE FilterExpression (matching DDB), so post-filter Count < Limit
 * does not hide the existence of further pages.
 */
describe('LastEvaluatedKey regression (shadow recon parity)', () => {
  describe('Query base table', () => {
    it('emits LEK when Limit truncates candidates and more items remain', async () => {
      for (let i = 0; i < 30; i++) {
        await putItem(store, {
          tableName: 'pagination-test',
          item: { roomId: { S: 'r' }, postId: { S: `p${i.toString().padStart(2, '0')}` } },
        });
      }
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        expressionAttributeValues: { ':r': { S: 'r' } },
        limit: 5,
      });
      expect(res.items).toHaveLength(5);
      expect(res.lastEvaluatedKey).toBeDefined();
      // LEK shape must be ExclusiveStartKey-compatible: contains base-table HK + SK
      expect(res.lastEvaluatedKey!['roomId']).toEqual({ S: 'r' });
      expect(res.lastEvaluatedKey!['postId']).toEqual({ S: 'p04' });

      // Round-trip: ExclusiveStartKey resumes after the LEK item with no gaps/dupes
      const res2 = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        expressionAttributeValues: { ':r': { S: 'r' } },
        limit: 5,
        exclusiveStartKey: res.lastEvaluatedKey,
      });
      expect(res2.items.map(i => i.postId.S)).toEqual(['p05', 'p06', 'p07', 'p08', 'p09']);
    });

    it('omits LEK when fully consumed without Limit', async () => {
      for (let i = 0; i < 5; i++) {
        await putItem(store, {
          tableName: 'pagination-test',
          item: { roomId: { S: 'r2' }, postId: { S: `p${i}` } },
        });
      }
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        expressionAttributeValues: { ':r': { S: 'r2' } },
      });
      expect(res.items).toHaveLength(5);
      expect(res.lastEvaluatedKey).toBeUndefined();
    });

    it('emits LEK when Count == Limit exactly (DDB-local boundary parity)', async () => {
      // Insert exactly 3 items; query with Limit=3. DDB-local emits LEK
      // whenever the page filled to Limit, even when no further candidates
      // exist. Pre-fix this returned undefined (the residual bug behind 772
      // shadow-recon divergences in websocket-gateway).
      for (let i = 0; i < 3; i++) {
        await putItem(store, {
          tableName: 'pagination-test',
          item: { roomId: { S: 'exact3' }, postId: { S: `p${i}` } },
        });
      }
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        expressionAttributeValues: { ':r': { S: 'exact3' } },
        limit: 3,
      });
      expect(res.items).toHaveLength(3);
      expect(res.scannedCount).toBe(3);
      // Was undefined before the fix; DDB-local sets it.
      expect(res.lastEvaluatedKey).toBeDefined();
      expect(res.lastEvaluatedKey!['postId']).toEqual({ S: 'p2' });

      // Resuming returns 0 items and clears LEK — caller terminates naturally.
      const res2 = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        expressionAttributeValues: { ':r': { S: 'exact3' } },
        limit: 3,
        exclusiveStartKey: res.lastEvaluatedKey,
      });
      expect(res2.items).toHaveLength(0);
      expect(res2.lastEvaluatedKey).toBeUndefined();
    });

    it('emits LEK when Limit caps and FilterExpression discards items in the page', async () => {
      // 50 items; only odd ones pass filter. With limit=10 (pre-filter), page 1
      // scans items 0-9, returns 5 odd. LEK MUST be set so the caller can
      // continue paginating to reach the remaining 20 odd items.
      for (let i = 0; i < 50; i++) {
        await putItem(store, {
          tableName: 'pagination-test',
          item: {
            roomId: { S: 'rf' },
            postId: { S: `p${i.toString().padStart(2, '0')}` },
            odd: { BOOL: i % 2 === 1 },
          },
        });
      }
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :r',
        filterExpression: 'odd = :t',
        expressionAttributeValues: { ':r': { S: 'rf' }, ':t': { BOOL: true } },
        limit: 10,
      });
      // Pre-filter limit truncated 50 candidates to 10; filter then shrinks Count
      expect(res.items.length).toBeLessThan(10);
      expect(res.scannedCount).toBe(10);
      expect(res.lastEvaluatedKey).toBeDefined();
      expect(res.lastEvaluatedKey!['postId']).toEqual({ S: 'p09' });
    });
  });

  describe('Query GSI', () => {
    beforeEach(async () => {
      await createTable(store, {
        tableName: 'gsi-pagination',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'gsi1',
          hashKey: { name: 'gpk', type: 'S' },
          sortKey: { name: 'gsk', type: 'S' },
          projection: { type: 'ALL' },
        }],
      });
      for (let i = 0; i < 25; i++) {
        await putItem(store, {
          tableName: 'gsi-pagination',
          item: {
            pk: { S: `p${i}` },
            sk: { S: 'meta' },
            gpk: { S: 'group-a' },
            gsk: { S: `s${i.toString().padStart(2, '0')}` },
          },
        });
      }
    });

    it('emits LEK on GSI query with Limit truncation; LEK contains base + GSI keys', async () => {
      const res = await query(store, {
        tableName: 'gsi-pagination',
        indexName: 'gsi1',
        keyConditionExpression: 'gpk = :g',
        expressionAttributeValues: { ':g': { S: 'group-a' } },
        limit: 10,
      });
      expect(res.items).toHaveLength(10);
      expect(res.lastEvaluatedKey).toBeDefined();
      // GSI LEK must include both base-table key (pk, sk) AND GSI key (gpk, gsk)
      const lek = res.lastEvaluatedKey!;
      expect(lek['pk']).toBeDefined();
      expect(lek['sk']).toEqual({ S: 'meta' });
      expect(lek['gpk']).toEqual({ S: 'group-a' });
      expect(lek['gsk']).toEqual({ S: 's09' });
    });

    it('omits LEK on GSI query when fully consumed', async () => {
      const res = await query(store, {
        tableName: 'gsi-pagination',
        indexName: 'gsi1',
        keyConditionExpression: 'gpk = :g',
        expressionAttributeValues: { ':g': { S: 'group-a' } },
      });
      expect(res.items).toHaveLength(25);
      expect(res.lastEvaluatedKey).toBeUndefined();
    });
  });

  describe('Scan', () => {
    beforeEach(async () => {
      await createTable(store, {
        tableName: 'scan-regression',
        hashKey: { name: 'id', type: 'S' },
      });
      for (let i = 0; i < 30; i++) {
        await putItem(store, {
          tableName: 'scan-regression',
          item: { id: { S: `id${i.toString().padStart(2, '0')}` }, n: { N: String(i) } },
        });
      }
    });

    it('emits LEK when Limit truncates and more items remain', async () => {
      const res = await scan(store, { tableName: 'scan-regression', limit: 7 });
      expect(res.items).toHaveLength(7);
      expect(res.lastEvaluatedKey).toBeDefined();
    });

    it('emits LEK when Limit caps and FilterExpression discards items in the page', async () => {
      // Only items with n >= 100 match filter (none match in first page) — but
      // LEK MUST still be returned so the caller can paginate further.
      const res = await scan(store, {
        tableName: 'scan-regression',
        filterExpression: 'n >= :hi',
        expressionAttributeValues: { ':hi': { N: '100' } },
        limit: 5,
      });
      expect(res.items).toHaveLength(0);
      expect(res.scannedCount).toBe(5);
      expect(res.lastEvaluatedKey).toBeDefined();
    });

    it('omits LEK when fully consumed without Limit', async () => {
      const res = await scan(store, { tableName: 'scan-regression' });
      expect(res.items).toHaveLength(30);
      expect(res.lastEvaluatedKey).toBeUndefined();
    });
  });
});

describe('Edge Cases', () => {
  it('handles empty result set', async () => {
    const res = await query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'nonexistent' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(0);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('handles single item', async () => {
    await putItem(store, {
      tableName: 'pagination-test',
      item: {
        roomId: { S: 'single' },
        postId: { S: 'only' },
      },
    });

    const res = await query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'single' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(1);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('handles limit=1 pagination', async () => {
    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'limit1' },
          postId: { S: `post${i}` },
        },
      });
    }

    const allItems: string[] = [];
    let exclusiveStartKey = undefined;

    do {
      const res = await query(store, {
        tableName: 'pagination-test',
        keyConditionExpression: 'roomId = :room',
        expressionAttributeValues: { ':room': { S: 'limit1' } },
        limit: 1,
        exclusiveStartKey,
      });

      allItems.push(...res.items.map(i => i.postId.S!));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(5);
    expect(new Set(allItems).size).toBe(5);
  });
});
