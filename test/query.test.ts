import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';

let store: ItemStore;
beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'posts', hashKey: { name: 'roomId', type: 'S' }, sortKey: { name: 'postId', type: 'S' } });
  const items = [
    { roomId: { S: 'room1' }, postId: { S: 'p01' }, author: { S: 'alice' }, score: { N: '10' } },
    { roomId: { S: 'room1' }, postId: { S: 'p02' }, author: { S: 'bob' }, score: { N: '20' } },
    { roomId: { S: 'room1' }, postId: { S: 'p03' }, author: { S: 'alice' }, score: { N: '30' } },
    { roomId: { S: 'room1' }, postId: { S: 'p04' }, author: { S: 'carol' }, score: { N: '40' } },
    { roomId: { S: 'room1' }, postId: { S: 'p05' }, author: { S: 'alice' }, score: { N: '50' } },
    { roomId: { S: 'room2' }, postId: { S: 'p01' }, author: { S: 'dave' }, score: { N: '99' } },
  ];
  for (const item of items) putItem(store, { tableName: 'posts', item });
});

describe('Query', () => {
  it('returns all items for a hash key', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    expect(out.items).toHaveLength(5);
    expect(out.count).toBe(5);
  });

  it('sort key = exact match', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r AND postId = :p',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':p': { S: 'p02' } },
    });
    expect(out.items).toHaveLength(1);
    expect(out.items[0]['author']).toEqual({ S: 'bob' });
  });

  it('sort key begins_with', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r AND begins_with(postId, :prefix)',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':prefix': { S: 'p0' } },
    });
    expect(out.items).toHaveLength(5);
  });

  it('sort key BETWEEN', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r AND postId BETWEEN :lo AND :hi',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':lo': { S: 'p02' }, ':hi': { S: 'p04' } },
    });
    expect(out.items).toHaveLength(3);
  });

  it('sort key > operator', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r AND postId > :p',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':p': { S: 'p03' } },
    });
    expect(out.items).toHaveLength(2);
  });

  it('results are ascending by default', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    const ids = out.items.map(i => (i['postId'] as any).S);
    expect(ids).toEqual(['p01', 'p02', 'p03', 'p04', 'p05']);
  });

  it('ScanIndexForward=false returns descending', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      scanIndexForward: false,
    });
    const ids = out.items.map(i => (i['postId'] as any).S);
    expect(ids).toEqual(['p05', 'p04', 'p03', 'p02', 'p01']);
  });

  it('Limit truncates results', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      limit: 3,
    });
    expect(out.items).toHaveLength(3);
    expect(out.lastEvaluatedKey).toBeDefined();
  });

  it('FilterExpression narrows post-key results', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      filterExpression: 'author = :a',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':a': { S: 'alice' } },
    });
    expect(out.items).toHaveLength(3);
    expect(out.scannedCount).toBe(5);
  });

  it('FilterExpression with numeric comparison', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      filterExpression: 'score >= :s',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':s': { N: '30' } },
    });
    expect(out.items).toHaveLength(3);
  });

  it('different hash key returns only its items', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room2' } },
    });
    expect(out.items).toHaveLength(1);
    expect(out.items[0]['author']).toEqual({ S: 'dave' });
  });

  it('ExpressionAttributeNames in key condition', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: '#r = :r',
      expressionAttributeNames: { '#r': 'roomId' },
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    expect(out.items).toHaveLength(5);
  });

  it('ProjectionExpression limits returned attributes', () => {
    const out = query(store, {
      tableName: 'posts',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      projectionExpression: 'roomId, postId',
    });
    expect(out.items[0]['author']).toBeUndefined();
    expect(out.items[0]['roomId']).toBeDefined();
  });
});
