import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  // Table: messages per room, sorted by timestamp (base SK)
  // LSI: messages sorted by score (popularity), same room (same hash key)
  createTable(store, {
    tableName: 'messages',
    hashKey: { name: 'roomId', type: 'S' },
    sortKey: { name: 'timestamp', type: 'N' },
    lsis: [
      {
        indexName: 'roomId-score-index',
        sortKey: { name: 'score', type: 'N' },
        projection: 'ALL',
      },
      {
        indexName: 'roomId-score-keys',
        sortKey: { name: 'score', type: 'N' },
        projection: 'KEYS_ONLY',
      },
      {
        indexName: 'roomId-score-include',
        sortKey: { name: 'score', type: 'N' },
        projection: { INCLUDE: ['author'] },
      },
    ],
  });

  for (const [ts, score, author] of [
    [100, 5, 'alice'],
    [200, 9, 'bob'],
    [300, 3, 'carol'],
    [400, 7, 'dave'],
  ]) {
    putItem(store, {
      tableName: 'messages',
      item: {
        roomId: { S: 'room1' },
        timestamp: { N: String(ts) },
        score: { N: String(score) },
        author: { S: String(author) },
        body: { S: `message ${ts}` },
      },
    });
  }
});

describe('LSI Query', () => {
  it('base table sorts by base sort key (timestamp)', () => {
    const out = query(store, {
      tableName: 'messages',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    const timestamps = out.items.map(i => (i['timestamp'] as { N: string }).N);
    expect(timestamps).toEqual(['100', '200', '300', '400']);
  });

  it('LSI ALL projection sorts by LSI sort key (score)', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    const scores = out.items.map(i => (i['score'] as { N: string }).N);
    expect(scores).toEqual(['3', '5', '7', '9']);
    // ALL projection keeps all attributes
    expect(out.items[0]['body']).toBeDefined();
    expect(out.items[0]['author']).toBeDefined();
  });

  it('LSI descending order', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      scanIndexForward: false,
    });
    const scores = out.items.map(i => (i['score'] as { N: string }).N);
    expect(scores).toEqual(['9', '7', '5', '3']);
  });

  it('LSI sort key range condition (>)', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r AND score > :s',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':s': { N: '5' } },
    });
    const scores = out.items.map(i => (i['score'] as { N: string }).N);
    expect(scores).toEqual(['7', '9']);
  });

  it('LSI sort key BETWEEN', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r AND score BETWEEN :lo AND :hi',
      expressionAttributeValues: { ':r': { S: 'room1' }, ':lo': { N: '5' }, ':hi': { N: '8' } },
    });
    const scores = out.items.map(i => (i['score'] as { N: string }).N);
    expect(scores).toEqual(['5', '7']);
  });

  it('LSI KEYS_ONLY projection strips non-key attributes', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-keys',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    expect(out.items[0]['roomId']).toBeDefined();    // base hash key
    expect(out.items[0]['timestamp']).toBeDefined(); // base sort key
    expect(out.items[0]['score']).toBeDefined();     // LSI sort key
    expect(out.items[0]['author']).toBeUndefined();  // non-key
    expect(out.items[0]['body']).toBeUndefined();    // non-key
  });

  it('LSI INCLUDE projection keeps specified non-key attributes', () => {
    const out = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-include',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
    });
    expect(out.items[0]['roomId']).toBeDefined();
    expect(out.items[0]['score']).toBeDefined();
    expect(out.items[0]['author']).toBeDefined();   // in INCLUDE list
    expect(out.items[0]['body']).toBeUndefined();   // not in INCLUDE list
  });

  it('LSI with Limit + pagination', () => {
    const page1 = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      limit: 2,
    });
    expect(page1.items).toHaveLength(2);
    expect(page1.lastEvaluatedKey).toBeDefined();

    const page2 = query(store, {
      tableName: 'messages',
      indexName: 'roomId-score-index',
      keyConditionExpression: 'roomId = :r',
      expressionAttributeValues: { ':r': { S: 'room1' } },
      limit: 2,
      exclusiveStartKey: page1.lastEvaluatedKey,
    });
    expect(page2.items).toHaveLength(2);
    expect(page2.lastEvaluatedKey).toBeUndefined();

    const allScores = [...page1.items, ...page2.items].map(i => (i['score'] as { N: string }).N);
    expect(allScores).toEqual(['3', '5', '7', '9']);
  });
});
