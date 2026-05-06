import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { ConditionalCheckFailedException } from '../src/errors';
import { Item } from '../src/types';

let store: ItemStore;
beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'test', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'sk', type: 'S' } });
});

describe('PutItem', () => {
  it('puts a new item', () => {
    putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'x' } } });
    const got = store.get('test', { pk: { S: 'a' }, sk: { S: '1' } });
    expect(got?.['val']).toEqual({ S: 'x' });
  });

  it('overwrites an existing item', () => {
    const item: Item = { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'old' } };
    putItem(store, { tableName: 'test', item });
    putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'new' } } });
    expect(store.get('test', { pk: { S: 'a' }, sk: { S: '1' } })?.['val']).toEqual({ S: 'new' });
  });

  it('returns ALL_OLD on overwrite', () => {
    putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'old' } } });
    const out = putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'new' } },
      returnValues: 'ALL_OLD',
    });
    expect(out.attributes?.['val']).toEqual({ S: 'old' });
  });

  it('condition attribute_not_exists — item absent → succeeds', () => {
    expect(() => putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'b' }, sk: { S: '1' } },
      conditionExpression: 'attribute_not_exists(pk)',
    })).not.toThrow();
  });

  it('condition attribute_not_exists — item present → throws', () => {
    putItem(store, { tableName: 'test', item: { pk: { S: 'c' }, sk: { S: '1' } } });
    expect(() => putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'c' }, sk: { S: '1' } },
      conditionExpression: 'attribute_not_exists(pk)',
    })).toThrow(ConditionalCheckFailedException);
  });

  it('condition on attribute value', () => {
    putItem(store, { tableName: 'test', item: { pk: { S: 'd' }, sk: { S: '1' }, status: { S: 'active' } } });
    expect(() => putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'd' }, sk: { S: '1' }, status: { S: 'inactive' } },
      conditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    })).not.toThrow();
  });

  it('condition fails on wrong value', () => {
    putItem(store, { tableName: 'test', item: { pk: { S: 'e' }, sk: { S: '1' }, status: { S: 'active' } } });
    expect(() => putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'e' }, sk: { S: '1' } },
      conditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'deleted' } },
    })).toThrow(ConditionalCheckFailedException);
  });
});
