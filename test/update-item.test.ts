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

  // --- Regression: shadow recon Bug A ---
  // SET #x = if_not_exists(#v, :z) + :inc REMOVE #y
  // previously crashed with InternalServerError: Cannot use 'in' operator to search for 'N' in undefined
  it('SET if_not_exists(...) + :inc REMOVE combo (Bug A regression)', () => {
    updateItem(store, {
      tableName: 'posts',
      key,
      updateExpression: 'SET #x = if_not_exists(#v, :z) + :inc REMOVE #y',
      expressionAttributeNames: { '#x': 'counter', '#v': 'counter', '#y': 'body' },
      expressionAttributeValues: { ':z': { N: '0' }, ':inc': { N: '1' } },
    });
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['counter']).toEqual({ N: '1' });
    expect(item?.['body']).toBeUndefined();
  });

  it('SET if_not_exists(...) + :inc when attribute already exists', () => {
    putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, counter: { N: '7' } } });
    updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET #x = if_not_exists(#v, :z) + :inc',
      expressionAttributeNames: { '#x': 'counter', '#v': 'counter' },
      expressionAttributeValues: { ':z': { N: '0' }, ':inc': { N: '1' } },
    });
    expect(getItem(store, { tableName: 'posts', key }).item?.['counter']).toEqual({ N: '8' });
  });

  // --- Regression: shadow recon Bug B ---
  // SET updatedAt = :now silently no-op'd in some cases
  it('SET updatedAt = :now persists value (Bug B regression)', () => {
    updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET updatedAt = :now',
      expressionAttributeValues: { ':now': { N: '1736188800' } },
    });
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
  });

  it('SET budget = :budget, updatedAt = :now persists both (vnl-ads scenario)', () => {
    updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET budget = :budget, updatedAt = :now',
      expressionAttributeValues: {
        ':budget': { N: '1234' },
        ':now': { N: '1736188800' },
      },
    });
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['budget']).toEqual({ N: '1234' });
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
  });

  it('SET multi-clause persists every assignment (Bug B compound regression)', () => {
    updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET updatedAt = :now, body = :b ADD likes :one',
      expressionAttributeValues: {
        ':now': { N: '1736188800' },
        ':b': { S: 'edited' },
        ':one': { N: '1' },
      },
    });
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
    expect(item?.['body']).toEqual({ S: 'edited' });
    expect(item?.['likes']).toEqual({ N: '1' });
  });

  it('atomic write semantics: SET is rolled back if ADD type-mismatch throws', () => {
    // Documents the all-or-nothing semantics that mask "SET silently no-op'd"
    // symptoms when a later clause raises (Bug B family).
    expect(() => updateItem(store, {
      tableName: 'posts', key,
      // body is type S; ADD on a string attr will throw
      updateExpression: 'SET edited = :t ADD body :one',
      expressionAttributeValues: { ':t': { S: 'now' }, ':one': { N: '1' } },
    })).toThrow();
    const item = getItem(store, { tableName: 'posts', key }).item;
    expect(item?.['edited']).toBeUndefined(); // SET did NOT persist
  });

  // Property-style coverage of compound SET + REMOVE + ADD + DELETE
  it('compound SET + REMOVE + ADD + DELETE all apply', () => {
    putItem(store, {
      tableName: 'posts',
      item: {
        roomId: { S: 'r1' }, postId: { S: 'p1' },
        body: { S: 'old' }, likes: { N: '5' },
        tags: { SS: ['a', 'b', 'c'] }, transient: { S: 'gone' },
      },
    });
    updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b REMOVE transient ADD likes :inc DELETE tags :rm',
      expressionAttributeValues: {
        ':b': { S: 'new' },
        ':inc': { N: '2' },
        ':rm': { SS: ['b'] },
      },
    });
    const item = getItem(store, { tableName: 'posts', key }).item!;
    expect(item['body']).toEqual({ S: 'new' });
    expect(item['transient']).toBeUndefined();
    expect(item['likes']).toEqual({ N: '7' });
    expect((item['tags'] as { SS: string[] }).SS.sort()).toEqual(['a', 'c']);
  });
});
