import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { getItem } from '../src/operations/get-item';
import { ConditionalCheckFailedException } from '../src/errors';

let store: ItemStore;
beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'posts', hashKey: { name: 'roomId', type: 'S' }, sortKey: { name: 'postId', type: 'S' } });
  putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hello' }, likes: { N: '0' } } });
});

const key = { roomId: { S: 'r1' }, postId: { S: 'p1' } };

describe('UpdateItem', () => {
  it('SET new attribute', () => {
    updateItem(store, { tableName: 'posts', key, updateExpression: 'SET edited = :t', expressionAttributeValues: { ':t': { S: 'now' } } });
    expect(getItem(store, { tableName: 'posts', key }).item?.['edited']).toEqual({ S: 'now' });
  });

  it('SET numeric increment', () => {
    updateItem(store, { tableName: 'posts', key, updateExpression: 'SET likes = likes + :one', expressionAttributeValues: { ':one': { N: '1' } } });
    expect(getItem(store, { tableName: 'posts', key }).item?.['likes']).toEqual({ N: '1' });
  });

  it('REMOVE attribute', () => {
    updateItem(store, { tableName: 'posts', key, updateExpression: 'REMOVE body' });
    expect(getItem(store, { tableName: 'posts', key }).item?.['body']).toBeUndefined();
  });

  it('ADD to number', () => {
    updateItem(store, { tableName: 'posts', key, updateExpression: 'ADD likes :delta', expressionAttributeValues: { ':delta': { N: '5' } } });
    expect(getItem(store, { tableName: 'posts', key }).item?.['likes']).toEqual({ N: '5' });
  });

  it('returns ALL_NEW', () => {
    const out = updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'updated' } }, returnValues: 'ALL_NEW' });
    expect(out.attributes?.['body']).toEqual({ S: 'updated' });
  });

  it('returns ALL_OLD', () => {
    const out = updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'updated' } }, returnValues: 'ALL_OLD' });
    expect(out.attributes?.['body']).toEqual({ S: 'hello' });
  });

  it('condition succeeds', () => {
    expect(() => updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_exists(postId)',
      expressionAttributeValues: { ':b': { S: 'ok' } },
    })).not.toThrow();
  });

  it('condition fails → throws ConditionalCheckFailedException', () => {
    expect(() => updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_not_exists(postId)',
      expressionAttributeValues: { ':b': { S: 'fail' } },
    })).toThrow(ConditionalCheckFailedException);
  });

  it('preserves key attributes after update', () => {
    updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'x' } } });
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['roomId']).toEqual({ S: 'r1' });
    expect(item?.['postId']).toEqual({ S: 'p1' });
  });

  it('creates item via update if it does not exist', () => {
    const newKey = { roomId: { S: 'r2' }, postId: { S: 'p1' } };
    updateItem(store, { tableName: 'posts', key: newKey, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'new' } } });
    expect(getItem(store, { tableName: 'posts', key: newKey }).item?.['body']).toEqual({ S: 'new' });
  });
});
