import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';

let store: ItemStore;
beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  putItem(store, { tableName: 'users', item: { userId: { S: 'u1' }, name: { S: 'Alice' }, age: { N: '30' } } });
});

describe('GetItem', () => {
  it('returns an existing item', () => {
    const out = getItem(store, { tableName: 'users', key: { userId: { S: 'u1' } } });
    expect(out.item?.['name']).toEqual({ S: 'Alice' });
    expect(out.item?.['age']).toEqual({ N: '30' });
  });

  it('returns undefined for missing item', () => {
    const out = getItem(store, { tableName: 'users', key: { userId: { S: 'missing' } } });
    expect(out.item).toBeUndefined();
  });

  it('consistentRead flag accepted (always consistent in single-node)', () => {
    const out = getItem(store, { tableName: 'users', key: { userId: { S: 'u1' } }, consistentRead: true });
    expect(out.item?.['name']).toEqual({ S: 'Alice' });
  });

  it('projectionExpression filters attributes', () => {
    const out = getItem(store, {
      tableName: 'users',
      key: { userId: { S: 'u1' } },
      projectionExpression: 'name',
    });
    expect(out.item?.['name']).toEqual({ S: 'Alice' });
    expect(out.item?.['age']).toBeUndefined();
  });

  it('projectionExpression with ExpressionAttributeNames', () => {
    const out = getItem(store, {
      tableName: 'users',
      key: { userId: { S: 'u1' } },
      projectionExpression: '#n',
      expressionAttributeNames: { '#n': 'name' },
    });
    expect(out.item?.['name']).toEqual({ S: 'Alice' });
    expect(out.item?.['age']).toBeUndefined();
  });
});
