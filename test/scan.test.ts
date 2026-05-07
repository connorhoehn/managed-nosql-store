import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { scan } from '../src/operations/scan';
import { ValidationException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'items', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'sk', type: 'S' } });
  const rows = [
    { pk: { S: 'a' }, sk: { S: '1' }, cat: { S: 'books' }, price: { N: '10' } },
    { pk: { S: 'a' }, sk: { S: '2' }, cat: { S: 'music' }, price: { N: '20' } },
    { pk: { S: 'b' }, sk: { S: '1' }, cat: { S: 'books' }, price: { N: '30' } },
    { pk: { S: 'b' }, sk: { S: '2' }, cat: { S: 'games' }, price: { N: '40' } },
    { pk: { S: 'c' }, sk: { S: '1' }, cat: { S: 'books' }, price: { N: '50' } },
  ];
  for (const item of rows) await putItem(store, { tableName: 'items', item });
});

describe('Scan', () => {
  it('returns all items when no filter', async () => {
    const out = await scan(store, { tableName: 'items' });
    expect(out.items).toHaveLength(5);
    expect(out.count).toBe(5);
    expect(out.scannedCount).toBe(5);
  });

  it('FilterExpression narrows results', async () => {
    const out = await scan(store, {
      tableName: 'items',
      filterExpression: 'cat = :c',
      expressionAttributeValues: { ':c': { S: 'books' } },
    });
    expect(out.items).toHaveLength(3);
    expect(out.scannedCount).toBe(5);
  });

  it('FilterExpression with numeric comparison', async () => {
    const out = await scan(store, {
      tableName: 'items',
      filterExpression: 'price > :p',
      expressionAttributeValues: { ':p': { N: '25' } },
    });
    expect(out.items).toHaveLength(3);
  });

  it('Limit caps results and returns LastEvaluatedKey', async () => {
    const out = await scan(store, { tableName: 'items', limit: 2 });
    expect(out.items).toHaveLength(2);
    expect(out.lastEvaluatedKey).toBeDefined();
  });

  it('Limit larger than total returns all items without LastEvaluatedKey', async () => {
    const out = await scan(store, { tableName: 'items', limit: 100 });
    expect(out.items).toHaveLength(5);
    expect(out.lastEvaluatedKey).toBeUndefined();
  });

  it('ProjectionExpression limits returned attributes', async () => {
    const out = await scan(store, {
      tableName: 'items',
      projectionExpression: 'pk, sk',
    });
    expect(out.items[0]['cat']).toBeUndefined();
    expect(out.items[0]['pk']).toBeDefined();
  });

  it('ExpressionAttributeNames works in filter', async () => {
    const out = await scan(store, {
      tableName: 'items',
      filterExpression: '#c = :c',
      expressionAttributeNames: { '#c': 'cat' },
      expressionAttributeValues: { ':c': { S: 'music' } },
    });
    expect(out.items).toHaveLength(1);
  });

  it('parallel scan — two segments cover all items without overlap', async () => {
    const seg0 = await scan(store, { tableName: 'items', segment: 0, totalSegments: 2 });
    const seg1 = await scan(store, { tableName: 'items', segment: 1, totalSegments: 2 });
    // Use composite key (pk+sk) so items with the same pk are still unique
    const keys0 = seg0.items.map(i => JSON.stringify([i['pk'], i['sk']]));
    const keys1 = seg1.items.map(i => JSON.stringify([i['pk'], i['sk']]));
    const all = new Set([...keys0, ...keys1]);
    expect(all.size).toBe(keys0.length + keys1.length); // no overlap
    expect(seg0.items.length + seg1.items.length).toBe(5); // full coverage
  });

  it('parallel scan — segment only required with totalSegments', async () => {
    await expect(async () => await scan(store, { tableName: 'items', segment: 0 })).rejects.toThrow(ValidationException);
  });

  it('parallel scan — totalSegments only required with segment', async () => {
    await expect(async () => await scan(store, { tableName: 'items', totalSegments: 2 })).rejects.toThrow(ValidationException);
  });

  it('parallel scan — single segment returns all items', async () => {
    const out = await scan(store, { tableName: 'items', segment: 0, totalSegments: 1 });
    expect(out.items).toHaveLength(5);
  });

  it('1MB page limit: stops accumulating items when cumulative size exceeds 1MB', async () => {
    // Create a separate table with large items to trigger 1MB limit
    await createTable(store, { tableName: 'big', hashKey: { name: 'id', type: 'S' } });
    const bigValue = 'x'.repeat(300 * 1024); // 300KB each, so 4 items would exceed 1MB
    for (let i = 0; i < 5; i++) {
      await putItem(store, { tableName: 'big', item: { id: { S: `k${i}` }, data: { S: bigValue } } });
    }
    const out = await scan(store, { tableName: 'big' });
    // Each item is ~300KB; 1MB / 300KB ≈ 3 items max before exceeding 1MB
    expect(out.items.length).toBeLessThan(5);
    expect(out.lastEvaluatedKey).toBeDefined();
  });

  // --- DynamoDB ScannedCount/Limit parity (regression for shadow-recon bug) ---
  // DDB: ScannedCount is items examined PRE-filter, but BOTH ScannedCount and Count
  // are bounded by Limit. amazon/dynamodb-local caps ScannedCount at Limit.
  // Ref: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Scan.html
  describe('ScannedCount honors Limit (DDB parity)', () => {
    it('Limit + no filter: ScannedCount == Count == Limit', async () => {
      const out = await scan(store, { tableName: 'items', limit: 2 });
      expect(out.scannedCount).toBe(2);
      expect(out.count).toBe(2);
      expect(out.scannedCount).toBeLessThanOrEqual(2);
    });

    it('Limit + filter that drops items: ScannedCount == Limit, Count <= Limit', async () => {
      const out = await scan(store, {
        tableName: 'items',
        limit: 3,
        filterExpression: 'cat = :c',
        expressionAttributeValues: { ':c': { S: 'books' } },
      });
      expect(out.scannedCount).toBe(3);
      expect(out.count).toBeLessThanOrEqual(out.scannedCount);
      expect(out.scannedCount).toBeLessThanOrEqual(3);
    });

    it('Limit + filter that keeps all items: ScannedCount == Count == Limit', async () => {
      const out = await scan(store, {
        tableName: 'items',
        limit: 3,
        filterExpression: 'price >= :p',
        expressionAttributeValues: { ':p': { N: '0' } },
      });
      expect(out.scannedCount).toBe(3);
      expect(out.count).toBe(3);
    });

    it('No Limit: ScannedCount equals all candidates, Count = post-filter', async () => {
      const out = await scan(store, {
        tableName: 'items',
        filterExpression: 'cat = :c',
        expressionAttributeValues: { ':c': { S: 'books' } },
      });
      expect(out.scannedCount).toBe(5);
      expect(out.count).toBe(3);
    });

    it('Limit larger than dataset: ScannedCount = dataset size, no LastEvaluatedKey', async () => {
      const out = await scan(store, { tableName: 'items', limit: 100 });
      expect(out.scannedCount).toBe(5);
      expect(out.count).toBe(5);
      expect(out.lastEvaluatedKey).toBeUndefined();
    });

    it('Limit + filter that drops everything: ScannedCount == Limit, Count == 0', async () => {
      const out = await scan(store, {
        tableName: 'items',
        limit: 2,
        filterExpression: 'cat = :c',
        expressionAttributeValues: { ':c': { S: 'nonexistent' } },
      });
      expect(out.scannedCount).toBe(2);
      expect(out.count).toBe(0);
      expect(out.lastEvaluatedKey).toBeDefined();
    });
  });
});
