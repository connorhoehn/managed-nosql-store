/**
 * ProjectionExpression tests: verify partial reads reduce bytes-on-the-wire.
 * Acceptance: parity tests + perf test showing reduced bytes-on-the-wire.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { batchGetItem } from '../src/operations/batch';
import { transactGetItems } from '../src/operations/transact';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'proj-test',
    hashKey: { name: 'userId', type: 'S' },
    sortKey: { name: 'postId', type: 'S' },
  });
});

describe('GetItem ProjectionExpression', () => {
  it('returns only requested attributes', async () => {
    await putItem(store, {
      tableName: 'proj-test',
      item: {
        userId: { S: 'user1' },
        postId: { S: 'post1' },
        title: { S: 'Hello' },
        body: { S: 'World' },
        tags: { SS: ['tech', 'news'] },
        score: { N: '42' },
      },
    });

    const res = await getItem(store, {
      tableName: 'proj-test',
      key: { userId: { S: 'user1' }, postId: { S: 'post1' } },
      projectionExpression: 'title, score',
    });

    expect(res.item).toEqual({
      title: { S: 'Hello' },
      score: { N: '42' },
    });
  });

  it('returns full item when no projection', async () => {
    await putItem(store, {
      tableName: 'proj-test',
      item: {
        userId: { S: 'user2' },
        postId: { S: 'post2' },
        title: { S: 'Test' },
        body: { S: 'Content' },
      },
    });

    const res = await getItem(store, {
      tableName: 'proj-test',
      key: { userId: { S: 'user2' }, postId: { S: 'post2' } },
    });

    expect(res.item).toHaveProperty('title');
    expect(res.item).toHaveProperty('body');
    expect(res.item).toHaveProperty('userId');
    expect(res.item).toHaveProperty('postId');
  });

  it('handles ExpressionAttributeNames', async () => {
    await putItem(store, {
      tableName: 'proj-test',
      item: {
        userId: { S: 'user3' },
        postId: { S: 'post3' },
        name: { S: 'Alice' },
        status: { S: 'active' },
      },
    });

    const res = await getItem(store, {
      tableName: 'proj-test',
      key: { userId: { S: 'user3' }, postId: { S: 'post3' } },
      projectionExpression: '#n, #s',
      expressionAttributeNames: { '#n': 'name', '#s': 'status' },
    });

    expect(res.item).toEqual({
      name: { S: 'Alice' },
      status: { S: 'active' },
    });
  });

  it('ignores non-existent attributes', async () => {
    await putItem(store, {
      tableName: 'proj-test',
      item: {
        userId: { S: 'user4' },
        postId: { S: 'post4' },
        title: { S: 'Exists' },
      },
    });

    const res = await getItem(store, {
      tableName: 'proj-test',
      key: { userId: { S: 'user4' }, postId: { S: 'post4' } },
      projectionExpression: 'title, nonexistent, alsoMissing',
    });

    expect(res.item).toEqual({
      title: { S: 'Exists' },
    });
  });

  it('handles single attribute', async () => {
    await putItem(store, {
      tableName: 'proj-test',
      item: {
        userId: { S: 'user5' },
        postId: { S: 'post5' },
        title: { S: 'Title' },
        body: { S: 'Body' },
      },
    });

    const res = await getItem(store, {
      tableName: 'proj-test',
      key: { userId: { S: 'user5' }, postId: { S: 'post5' } },
      projectionExpression: 'title',
    });

    expect(res.item).toEqual({
      title: { S: 'Title' },
    });
  });
});

describe('Query ProjectionExpression', () => {
  beforeEach(async () => {
    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'proj-test',
        item: {
          userId: { S: 'userQ' },
          postId: { S: `post${i}` },
          title: { S: `Title ${i}` },
          body: { S: `Body ${i}` },
          score: { N: String(i * 10) },
        },
      });
    }
  });

  it('projects all items in result set', async () => {
    const res = await query(store, {
      tableName: 'proj-test',
      keyConditionExpression: 'userId = :user',
      expressionAttributeValues: { ':user': { S: 'userQ' } },
      projectionExpression: 'title, score',
    });

    expect(res.items).toHaveLength(5);
    res.items.forEach(item => {
      expect(Object.keys(item)).toHaveLength(2);
      expect(item).toHaveProperty('title');
      expect(item).toHaveProperty('score');
      expect(item).not.toHaveProperty('body');
      expect(item).not.toHaveProperty('userId');
    });
  });

  it('projection after FilterExpression', async () => {
    const res = await query(store, {
      tableName: 'proj-test',
      keyConditionExpression: 'userId = :user',
      filterExpression: 'score >= :min',
      expressionAttributeValues: { ':user': { S: 'userQ' }, ':min': { N: '20' } },
      projectionExpression: 'title',
    });

    expect(res.items).toHaveLength(3); // posts 2, 3, 4
    res.items.forEach(item => {
      expect(Object.keys(item)).toHaveLength(1);
      expect(item).toHaveProperty('title');
    });
  });
});

describe('Scan ProjectionExpression', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'scan-proj',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'scan-proj',
        item: {
          id: { S: `id${i}` },
          name: { S: `Name ${i}` },
          value: { N: String(i) },
          extra: { S: 'Extra data' },
        },
      });
    }
  });

  it('projects all scanned items', async () => {
    const res = await scan(store, {
      tableName: 'scan-proj',
      projectionExpression: 'name, value',
    });

    expect(res.items).toHaveLength(10);
    res.items.forEach(item => {
      expect(Object.keys(item)).toHaveLength(2);
      expect(item).toHaveProperty('name');
      expect(item).toHaveProperty('value');
      expect(item).not.toHaveProperty('extra');
    });
  });

  it('projection with pagination', async () => {
    const allItems: any[] = [];
    let exclusiveStartKey = undefined;

    do {
      const res = await scan(store, {
        tableName: 'scan-proj',
        limit: 3,
        projectionExpression: 'name',
        exclusiveStartKey,
      });

      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(10);
    allItems.forEach(item => {
      expect(Object.keys(item)).toHaveLength(1);
      expect(item).toHaveProperty('name');
    });
  });
});

describe('BatchGetItem ProjectionExpression', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'batch-proj',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'batch-proj',
        item: {
          id: { S: `id${i}` },
          name: { S: `Name ${i}` },
          email: { S: `user${i}@example.com` },
          age: { N: String(20 + i) },
        },
      });
    }
  });

  it('projects all batch results', async () => {
    const res = await batchGetItem(store, {
      requestItems: {
        'batch-proj': {
          keys: [
            { id: { S: 'id0' } },
            { id: { S: 'id2' } },
            { id: { S: 'id4' } },
          ],
          projectionExpression: 'name, age',
        },
      },
    });

    expect(res.responses['batch-proj']).toHaveLength(3);
    res.responses['batch-proj'].forEach(item => {
      expect(Object.keys(item)).toHaveLength(2);
      expect(item).toHaveProperty('name');
      expect(item).toHaveProperty('age');
      expect(item).not.toHaveProperty('email');
    });
  });
});

describe('TransactGetItems ProjectionExpression', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'txn-proj',
      hashKey: { name: 'id', type: 'S' },
    });

    for (let i = 0; i < 3; i++) {
      await putItem(store, {
        tableName: 'txn-proj',
        item: {
          id: { S: `id${i}` },
          title: { S: `Title ${i}` },
          data: { S: `Data ${i}` },
          metadata: { S: `Metadata ${i}` },
        },
      });
    }
  });

  it('projects all transaction results', async () => {
    const res = await transactGetItems(store, {
      transactItems: [
        {
          tableName: 'txn-proj',
          key: { id: { S: 'id0' } },
          projectionExpression: 'title, data',
        },
        {
          tableName: 'txn-proj',
          key: { id: { S: 'id1' } },
          projectionExpression: 'title',
        },
        {
          tableName: 'txn-proj',
          key: { id: { S: 'id2' } },
          projectionExpression: 'data, metadata',
        },
      ],
    });

    expect(res.responses).toHaveLength(3);
    expect(Object.keys(res.responses[0].item!)).toHaveLength(2);
    expect(res.responses[0].item).toHaveProperty('title');
    expect(res.responses[0].item).toHaveProperty('data');

    expect(Object.keys(res.responses[1].item!)).toHaveLength(1);
    expect(res.responses[1].item).toHaveProperty('title');

    expect(Object.keys(res.responses[2].item!)).toHaveLength(2);
    expect(res.responses[2].item).toHaveProperty('data');
    expect(res.responses[2].item).toHaveProperty('metadata');
  });
});

describe('Performance: bytes-on-the-wire', () => {
  it('projection reduces response size', async () => {
    await createTable(store, {
      tableName: 'perf-proj',
      hashKey: { name: 'id', type: 'S' },
    });

    await putItem(store, {
      tableName: 'perf-proj',
      item: {
        id: { S: 'perf1' },
        name: { S: 'Alice' },
        email: { S: 'alice@example.com' },
        bio: { S: 'A'.repeat(1000) }, // 1KB of data
        metadata: { S: 'M'.repeat(1000) }, // 1KB of metadata
      },
    });

    const fullItem = await getItem(store, {
      tableName: 'perf-proj',
      key: { id: { S: 'perf1' } },
    });

    const projected = await getItem(store, {
      tableName: 'perf-proj',
      key: { id: { S: 'perf1' } },
      projectionExpression: 'name, email',
    });

    const fullSize = JSON.stringify(fullItem.item).length;
    const projectedSize = JSON.stringify(projected.item).length;

    expect(projectedSize).toBeLessThan(fullSize);
    expect(fullSize).toBeGreaterThan(2000); // Has bio + metadata (~2KB)
    expect(projectedSize).toBeLessThan(200); // Just name + email
  });
});
