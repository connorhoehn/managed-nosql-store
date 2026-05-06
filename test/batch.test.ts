import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { batchGetItem, batchWriteItem } from '../src/operations/batch';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  createTable(store, { tableName: 'orders', hashKey: { name: 'orderId', type: 'S' } });

  putItem(store, { tableName: 'users', item: { userId: { S: 'u1' }, name: { S: 'Alice' } } });
  putItem(store, { tableName: 'users', item: { userId: { S: 'u2' }, name: { S: 'Bob' } } });
  putItem(store, { tableName: 'users', item: { userId: { S: 'u3' }, name: { S: 'Carol' } } });
  putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, total: { N: '100' } } });
});

describe('BatchGetItem', () => {
  it('fetches multiple items from one table', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'u2' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(2);
    expect(out.unprocessedKeys).toEqual({});
  });

  it('missing keys are omitted from response', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'missing' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
  });

  it('fetches from multiple tables', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }] },
        orders: { keys: [{ orderId: { S: 'o1' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
    expect(out.responses['orders']).toHaveLength(1);
  });

  it('ProjectionExpression limits returned attributes', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: {
          keys: [{ userId: { S: 'u1' } }],
          projectionExpression: 'userId',
        },
      },
    });
    expect(out.responses['users'][0]['name']).toBeUndefined();
    expect(out.responses['users'][0]['userId']).toBeDefined();
  });
});

describe('BatchWriteItem', () => {
  it('puts multiple items', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [
          { PutRequest: { item: { userId: { S: 'u4' }, name: { S: 'Dave' } } } },
          { PutRequest: { item: { userId: { S: 'u5' }, name: { S: 'Eve' } } } },
        ],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u4' } } }).item).toBeDefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u5' } } }).item).toBeDefined();
  });

  it('deletes items', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [
          { DeleteRequest: { key: { userId: { S: 'u1' } } } },
          { DeleteRequest: { key: { userId: { S: 'u2' } } } },
        ],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u1' } } }).item).toBeUndefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u2' } } }).item).toBeUndefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u3' } } }).item).toBeDefined();
  });

  it('mixes puts and deletes across tables', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [{ PutRequest: { item: { userId: { S: 'u6' }, name: { S: 'Frank' } } } }],
        orders: [{ DeleteRequest: { key: { orderId: { S: 'o1' } } } }],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u6' } } }).item).toBeDefined();
    expect(getItem(store, { tableName: 'orders', key: { orderId: { S: 'o1' } } }).item).toBeUndefined();
  });

  it('returns empty unprocessedItems', () => {
    const out = batchWriteItem(store, {
      requestItems: {
        users: [{ PutRequest: { item: { userId: { S: 'u7' }, name: { S: 'Grace' } } } }],
      },
    });
    expect(out.unprocessedItems).toEqual({});
  });
});
