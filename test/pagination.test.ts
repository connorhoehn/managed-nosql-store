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

beforeEach(() => {
  store = new ItemStore();
  createTable(store, {
    tableName: 'pagination-test',
    hashKey: { name: 'roomId', type: 'S' },
    sortKey: { name: 'postId', type: 'S' },
  });
});

describe('Query Pagination', () => {
  it('paginates through all items with no duplicates or gaps', () => {
    // Insert 100 items
    for (let i = 0; i < 100; i++) {
      putItem(store, {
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
      const res = query(store, {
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

  it('handles limit exactly equal to result count', () => {
    // Insert exactly 10 items
    for (let i = 0; i < 10; i++) {
      putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room2' },
          postId: { S: `post${i}` },
        },
      });
    }

    const res1 = query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'room2' } },
      limit: 10,
    });

    expect(res1.items).toHaveLength(10);
    expect(res1.lastEvaluatedKey).toBeUndefined(); // No more pages
  });

  it('handles limit greater than result count', () => {
    // Insert 5 items, request 10
    for (let i = 0; i < 5; i++) {
      putItem(store, {
        tableName: 'pagination-test',
        item: {
          roomId: { S: 'room3' },
          postId: { S: `post${i}` },
        },
      });
    }

    const res = query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'room3' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(5);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('respects scanIndexForward=false (descending order)', () => {
    for (let i = 0; i < 20; i++) {
      putItem(store, {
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
      const res = query(store, {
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

  it('pagination after FilterExpression', () => {
    // Insert 50 items, only 25 match filter
    for (let i = 0; i < 50; i++) {
      putItem(store, {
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
      const res = query(store, {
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
  it('paginates through all items with no duplicates or gaps', () => {
    // Insert 100 items across multiple rooms
    for (let i = 0; i < 100; i++) {
      putItem(store, {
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
      const res = scan(store, {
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

  it('handles limit exactly equal to result count', () => {
    createTable(store, {
      tableName: 'scan-test-exact',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 20; i++) {
      putItem(store, {
        tableName: 'scan-test-exact',
        item: { id: { S: `id${i}` } },
      });
    }

    const res = scan(store, {
      tableName: 'scan-test-exact',
      limit: 20,
    });

    expect(res.items).toHaveLength(20);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('pagination after FilterExpression', () => {
    createTable(store, {
      tableName: 'scan-test-filter',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 60; i++) {
      putItem(store, {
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
      const res = scan(store, {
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

  it('parallel scan pagination (no overlaps)', () => {
    createTable(store, {
      tableName: 'scan-test-parallel',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 100; i++) {
      putItem(store, {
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
        const res = scan(store, {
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

describe('Edge Cases', () => {
  it('handles empty result set', () => {
    const res = query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'nonexistent' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(0);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('handles single item', () => {
    putItem(store, {
      tableName: 'pagination-test',
      item: {
        roomId: { S: 'single' },
        postId: { S: 'only' },
      },
    });

    const res = query(store, {
      tableName: 'pagination-test',
      keyConditionExpression: 'roomId = :room',
      expressionAttributeValues: { ':room': { S: 'single' } },
      limit: 10,
    });

    expect(res.items).toHaveLength(1);
    expect(res.lastEvaluatedKey).toBeUndefined();
  });

  it('handles limit=1 pagination', () => {
    for (let i = 0; i < 5; i++) {
      putItem(store, {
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
      const res = query(store, {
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
