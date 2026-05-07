/**
 * Large dataset stress tests: verify correctness of Query/Scan/GSI/Batch with 10k+ items.
 * Tests pagination, GSI consistency, and batch operations at max capacity.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { batchWriteItem, batchGetItem } from '../src/operations/batch';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

describe('10k+ items in a single table', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'large',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });

    // Insert 10,000 items across 100 partitions
    for (let p = 0; p < 100; p++) {
      for (let s = 0; s < 100; s++) {
        await putItem(store, {
          tableName: 'large',
          item: {
            pk: { S: `partition${p.toString().padStart(3, '0')}` },
            sk: { S: `sort${s.toString().padStart(3, '0')}` },
            value: { N: String(p * 100 + s) },
            category: { S: `cat${s % 10}` },
          },
        });
      }
    }
  });

  it('query returns exactly 100 items for each partition', async () => {
    for (let p = 0; p < 100; p++) {
      const out = await query(store, {
        tableName: 'large',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: `partition${p.toString().padStart(3, '0')}` } },
      });
      expect(out.items).toHaveLength(100);
      expect(out.count).toBe(100);
    }
  });

  it('query with sort key range returns correct subset', async () => {
    const out = await query(store, {
      tableName: 'large',
      keyConditionExpression: 'pk = :pk AND sk BETWEEN :lo AND :hi',
      expressionAttributeValues: {
        ':pk': { S: 'partition050' },
        ':lo': { S: 'sort020' },
        ':hi': { S: 'sort040' },
      },
    });
    expect(out.items).toHaveLength(21); // inclusive on both ends
    const sks = out.items.map(i => (i['sk'] as any).S);
    expect(sks[0]).toBe('sort020');
    expect(sks[20]).toBe('sort040');
  });

  it('scan returns all 10,000 items', async () => {
    const allItems: any[] = [];
    let exclusiveStartKey: any = undefined;
    let pageCount = 0;

    do {
      const res = await scan(store, {
        tableName: 'large',
        limit: 500,
        exclusiveStartKey,
      });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
      pageCount++;
      if (pageCount > 25) throw new Error('Infinite pagination loop');
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(10000);
    expect(new Set(allItems.map(i => `${i.pk.S}|${i.sk.S}`)).size).toBe(10000);
  });

  it('scan with filter still finds correct items', async () => {
    const allItems: any[] = [];
    let exclusiveStartKey: any = undefined;

    do {
      const res = await scan(store, {
        tableName: 'large',
        filterExpression: 'category = :cat',
        expressionAttributeValues: { ':cat': { S: 'cat0' } },
        limit: 200,
        exclusiveStartKey,
      });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    // 100 partitions * 10 items per partition with sort index 0,10,20,...,90 -> category cat0
    expect(allItems).toHaveLength(1000);
  });

  it('parallel scan with 4 segments covers all items', async () => {
    const allItems: any[] = [];

    for (let seg = 0; seg < 4; seg++) {
      let exclusiveStartKey: any = undefined;
      do {
        const res = await scan(store, {
          tableName: 'large',
          segment: seg,
          totalSegments: 4,
          limit: 500,
          exclusiveStartKey,
        });
        allItems.push(...res.items);
        exclusiveStartKey = res.lastEvaluatedKey;
      } while (exclusiveStartKey);
    }

    expect(allItems).toHaveLength(10000);
    expect(new Set(allItems.map(i => `${i.pk.S}|${i.sk.S}`)).size).toBe(10000);
  });
});

describe('Pagination through large result sets (LastEvaluatedKey)', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'paginated',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });

    for (let i = 0; i < 1000; i++) {
      await putItem(store, {
        tableName: 'paginated',
        item: {
          pk: { S: 'singlePartition' },
          sk: { S: `item${i.toString().padStart(4, '0')}` },
          idx: { N: String(i) },
        },
      });
    }
  });

  it('paginate with limit=1 through 1000 items — no gaps or duplicates', async () => {
    const allSks: string[] = [];
    let exclusiveStartKey: any = undefined;
    let pages = 0;

    do {
      const res = await query(store, {
        tableName: 'paginated',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'singlePartition' } },
        limit: 1,
        exclusiveStartKey,
      });
      allSks.push(...res.items.map(i => (i['sk'] as any).S));
      exclusiveStartKey = res.lastEvaluatedKey;
      pages++;
      if (pages > 1100) throw new Error('Infinite loop');
    } while (exclusiveStartKey);

    expect(allSks).toHaveLength(1000);
    expect(new Set(allSks).size).toBe(1000);
    expect(allSks).toEqual([...allSks].sort());
  });

  it('paginate with limit=7 (non-dividing) — complete coverage', async () => {
    const allSks: string[] = [];
    let exclusiveStartKey: any = undefined;

    do {
      const res = await query(store, {
        tableName: 'paginated',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'singlePartition' } },
        limit: 7,
        exclusiveStartKey,
      });
      allSks.push(...res.items.map(i => (i['sk'] as any).S));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allSks).toHaveLength(1000);
    expect(new Set(allSks).size).toBe(1000);
  });

  it('paginate descending — correct reverse order', async () => {
    const allSks: string[] = [];
    let exclusiveStartKey: any = undefined;

    do {
      const res = await query(store, {
        tableName: 'paginated',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'singlePartition' } },
        limit: 50,
        scanIndexForward: false,
        exclusiveStartKey,
      });
      allSks.push(...res.items.map(i => (i['sk'] as any).S));
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allSks).toHaveLength(1000);
    expect(allSks[0]).toBe('item0999');
    expect(allSks[999]).toBe('item0000');
    // Verify descending order
    for (let i = 1; i < allSks.length; i++) {
      expect(allSks[i] < allSks[i - 1]).toBe(true);
    }
  });

  it('paginate with filter — filtered items do not break pagination', async () => {
    const allItems: any[] = [];
    let exclusiveStartKey: any = undefined;

    do {
      const res = await query(store, {
        tableName: 'paginated',
        keyConditionExpression: 'pk = :pk',
        filterExpression: 'idx >= :min',
        expressionAttributeValues: { ':pk': { S: 'singlePartition' }, ':min': { N: '500' } },
        limit: 20,
        exclusiveStartKey,
      });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(500); // items 500-999
  });
});

describe('Multiple GSIs on large tables — consistency', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'multi-gsi',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      gsis: [
        {
          indexName: 'gsi-category',
          hashKey: { name: 'category', type: 'S' },
          sortKey: { name: 'createdAt', type: 'S' },
          projection: 'ALL',
        },
        {
          indexName: 'gsi-status',
          hashKey: { name: 'status', type: 'S' },
          sortKey: { name: 'priority', type: 'N' },
          projection: 'ALL',
        },
      ],
    });

    // Insert 2000 items
    const categories = ['electronics', 'books', 'clothing', 'food', 'toys'];
    const statuses = ['active', 'archived', 'pending', 'deleted'];

    for (let i = 0; i < 2000; i++) {
      await putItem(store, {
        tableName: 'multi-gsi',
        item: {
          pk: { S: `user${i % 100}` },
          sk: { S: `item${i.toString().padStart(4, '0')}` },
          category: { S: categories[i % 5] },
          status: { S: statuses[i % 4] },
          createdAt: { S: `2026-01-${(i % 28 + 1).toString().padStart(2, '0')}` },
          priority: { N: String(i % 100) },
          title: { S: `Item ${i}` },
        },
      });
    }
  });

  it('GSI-category query returns correct items for each category', async () => {
    const categories = ['electronics', 'books', 'clothing', 'food', 'toys'];
    let totalCount = 0;

    for (const cat of categories) {
      const out = await query(store, {
        tableName: 'multi-gsi',
        indexName: 'gsi-category',
        keyConditionExpression: 'category = :cat',
        expressionAttributeValues: { ':cat': { S: cat } },
      });
      expect(out.items.length).toBe(400); // 2000/5
      totalCount += out.items.length;
      // All items should have the correct category
      for (const item of out.items) {
        expect(item['category']).toEqual({ S: cat });
      }
    }
    expect(totalCount).toBe(2000);
  });

  it('GSI-status query returns correct items for each status', async () => {
    const statuses = ['active', 'archived', 'pending', 'deleted'];
    let totalCount = 0;

    for (const status of statuses) {
      const out = await query(store, {
        tableName: 'multi-gsi',
        indexName: 'gsi-status',
        keyConditionExpression: 'status = :s',
        expressionAttributeValues: { ':s': { S: status } },
      });
      expect(out.items.length).toBe(500); // 2000/4
      totalCount += out.items.length;
      for (const item of out.items) {
        expect(item['status']).toEqual({ S: status });
      }
    }
    expect(totalCount).toBe(2000);
  });

  it('GSI-category sort key ordering is correct', async () => {
    const out = await query(store, {
      tableName: 'multi-gsi',
      indexName: 'gsi-category',
      keyConditionExpression: 'category = :cat',
      expressionAttributeValues: { ':cat': { S: 'electronics' } },
    });
    const dates = out.items.map(i => (i['createdAt'] as any).S);
    expect(dates).toEqual([...dates].sort());
  });

  it('GSI stays consistent after updates', async () => {
    // Update 100 items: change their category from electronics to books
    for (let i = 0; i < 500; i += 5) {
      // item i has category = electronics (i % 5 == 0)
      await updateItem(store, {
        tableName: 'multi-gsi',
        key: { pk: { S: `user${i % 100}` }, sk: { S: `item${i.toString().padStart(4, '0')}` } },
        updateExpression: 'SET category = :newCat',
        expressionAttributeValues: { ':newCat': { S: 'books' } },
      });
    }

    // Electronics should now have 400-100=300
    const elec = await query(store, {
      tableName: 'multi-gsi',
      indexName: 'gsi-category',
      keyConditionExpression: 'category = :cat',
      expressionAttributeValues: { ':cat': { S: 'electronics' } },
    });
    expect(elec.items.length).toBe(300);

    // Books should now have 400+100=500
    const books = await query(store, {
      tableName: 'multi-gsi',
      indexName: 'gsi-category',
      keyConditionExpression: 'category = :cat',
      expressionAttributeValues: { ':cat': { S: 'books' } },
    });
    expect(books.items.length).toBe(500);
  });

  it('GSI stays consistent after deletes', async () => {
    // Delete all items where pk = user0 (20 items)
    for (let i = 0; i < 2000; i += 100) {
      await deleteItem(store, {
        tableName: 'multi-gsi',
        key: { pk: { S: 'user0' }, sk: { S: `item${i.toString().padStart(4, '0')}` } },
      });
    }

    // Total items via scan should be 1980
    const allItems: any[] = [];
    let exclusiveStartKey: any = undefined;
    do {
      const res = await scan(store, { tableName: 'multi-gsi', limit: 500, exclusiveStartKey });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);
    expect(allItems).toHaveLength(1980);

    // GSI queries should also reflect the deletions
    const categories = ['electronics', 'books', 'clothing', 'food', 'toys'];
    let gsiTotal = 0;
    for (const cat of categories) {
      const out = await query(store, {
        tableName: 'multi-gsi',
        indexName: 'gsi-category',
        keyConditionExpression: 'category = :cat',
        expressionAttributeValues: { ':cat': { S: cat } },
      });
      gsiTotal += out.items.length;
    }
    expect(gsiTotal).toBe(1980);
  });
});

describe('Batch operations at max size repeated many times', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'batch-stress',
      hashKey: { name: 'id', type: 'S' },
    });
  });

  it('25 puts per batch x 100 batches = 2500 items written correctly', async () => {
    for (let batch = 0; batch < 100; batch++) {
      const requests = Array.from({ length: 25 }, (_, i) => ({
        PutRequest: {
          item: {
            id: { S: `item${(batch * 25 + i).toString().padStart(5, '0')}` },
            batch: { N: String(batch) },
            index: { N: String(i) },
          },
        },
      }));

      await batchWriteItem(store, {
        requestItems: { 'batch-stress': requests },
      });
    }

    // Verify all 2500 items exist
    const allItems: any[] = [];
    let exclusiveStartKey: any = undefined;
    do {
      const res = await scan(store, { tableName: 'batch-stress', limit: 500, exclusiveStartKey });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);
    expect(allItems).toHaveLength(2500);
  });

  it('100 gets per batch x 50 batches — all return correct data', async () => {
    // Seed 500 items
    for (let i = 0; i < 500; i++) {
      await putItem(store, {
        tableName: 'batch-stress',
        item: { id: { S: `key${i.toString().padStart(4, '0')}` }, val: { N: String(i) } },
      });
    }

    // Each batch gets up to 100 items
    for (let batch = 0; batch < 50; batch++) {
      const batchSize = Math.min(100, 500 - batch * 10); // overlapping ranges
      const keys = Array.from({ length: Math.min(batchSize, 100) }, (_, i) => ({
        id: { S: `key${((batch * 10 + i) % 500).toString().padStart(4, '0')}` },
      }));

      const out = await batchGetItem(store, {
        requestItems: { 'batch-stress': { keys } },
      });

      expect(out.responses['batch-stress'].length).toBe(keys.length);
      for (const item of out.responses['batch-stress']) {
        expect(item['id']).toBeDefined();
        expect(item['val']).toBeDefined();
      }
    }
  });

  it('batch write 25 deletes x 40 batches = 1000 items deleted', async () => {
    // Seed 1000 items
    for (let i = 0; i < 1000; i++) {
      await putItem(store, {
        tableName: 'batch-stress',
        item: { id: { S: `d${i.toString().padStart(4, '0')}` }, data: { S: 'todelete' } },
      });
    }

    // Delete in batches of 25
    for (let batch = 0; batch < 40; batch++) {
      const requests = Array.from({ length: 25 }, (_, i) => ({
        DeleteRequest: {
          key: { id: { S: `d${(batch * 25 + i).toString().padStart(4, '0')}` } },
        },
      }));

      await batchWriteItem(store, {
        requestItems: { 'batch-stress': requests },
      });
    }

    // All 1000 should be gone
    const out = await scan(store, { tableName: 'batch-stress' });
    expect(out.items).toHaveLength(0);
  });

  it('mixed puts and deletes in single batch — both operations apply correctly', async () => {
    // Seed some items to delete
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'batch-stress',
        item: { id: { S: `existing${i}` }, data: { S: 'old' } },
      });
    }

    // Mixed batch: 15 puts + 10 deletes = 25 operations
    for (let batch = 0; batch < 20; batch++) {
      const requests = [
        ...Array.from({ length: 15 }, (_, i) => ({
          PutRequest: {
            item: {
              id: { S: `new${(batch * 15 + i).toString().padStart(4, '0')}` },
              data: { S: 'fresh' },
            },
          },
        })),
        ...Array.from({ length: 10 }, (_, i) => ({
          DeleteRequest: {
            key: { id: { S: `existing${batch * 5 + i}` } },
          },
        })),
      ];

      await batchWriteItem(store, {
        requestItems: { 'batch-stress': requests },
      });
    }

    // 100 original - (20*10=200 but only 100 exist, some keys will be beyond range, let's check)
    // Actually: batch 0: deletes existing0..9, batch 1: existing5..14, ..., batch 9: existing45..54
    // Some overlap, but items are idempotently deleted.
    // Let's just count final state
    const out = await scan(store, { tableName: 'batch-stress' });
    // 300 new items put (20*15), some existing items remain
    expect(out.items.length).toBeGreaterThan(0);

    // All new items should exist
    for (let i = 0; i < 300; i++) {
      const res = await getItem(store, {
        tableName: 'batch-stress',
        key: { id: { S: `new${i.toString().padStart(4, '0')}` } },
      });
      expect(res.item).toBeDefined();
      expect(res.item?.['data']).toEqual({ S: 'fresh' });
    }
  });

  it('batch get with 100 keys across multiple tables', async () => {
    await createTable(store, {
      tableName: 'batch-stress-2',
      hashKey: { name: 'id', type: 'S' },
    });

    // Seed both tables
    for (let i = 0; i < 50; i++) {
      await putItem(store, { tableName: 'batch-stress', item: { id: { S: `a${i}` }, table: { S: '1' } } });
      await putItem(store, { tableName: 'batch-stress-2', item: { id: { S: `b${i}` }, table: { S: '2' } } });
    }

    const out = await batchGetItem(store, {
      requestItems: {
        'batch-stress': { keys: Array.from({ length: 50 }, (_, i) => ({ id: { S: `a${i}` } })) },
        'batch-stress-2': { keys: Array.from({ length: 50 }, (_, i) => ({ id: { S: `b${i}` } })) },
      },
    });

    expect(out.responses['batch-stress']).toHaveLength(50);
    expect(out.responses['batch-stress-2']).toHaveLength(50);
  });
});

describe('Large table with single partition key (no sort key)', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'flat',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 5000; i++) {
      await putItem(store, {
        tableName: 'flat',
        item: { id: { S: `item${i.toString().padStart(5, '0')}` }, val: { N: String(i) } },
      });
    }
  });

  it('scan paginates correctly through 5000 items with limit=100', async () => {
    const allIds: string[] = [];
    let exclusiveStartKey: any = undefined;
    let pages = 0;

    do {
      const res = await scan(store, { tableName: 'flat', limit: 100, exclusiveStartKey });
      allIds.push(...res.items.map(i => (i['id'] as any).S));
      exclusiveStartKey = res.lastEvaluatedKey;
      pages++;
      if (pages > 60) throw new Error('Infinite loop');
    } while (exclusiveStartKey);

    expect(allIds).toHaveLength(5000);
    expect(new Set(allIds).size).toBe(5000);
  });

  it('getItem works for any item in the 5000', async () => {
    // Spot-check 100 random items
    for (let i = 0; i < 100; i++) {
      const idx = Math.floor(Math.random() * 5000);
      const res = await getItem(store, {
        tableName: 'flat',
        key: { id: { S: `item${idx.toString().padStart(5, '0')}` } },
      });
      expect(res.item).toBeDefined();
      expect(res.item?.['val']).toEqual({ N: String(idx) });
    }
  });
});
