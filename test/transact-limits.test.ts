import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { transactWriteItems, transactGetItems } from '../src/operations/transact';
import { ValidationException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'items', hashKey: { name: 'id', type: 'S' } });
});

describe('TransactWriteItems limits', () => {
  it('rejects more than 100 items', () => {
    const transactItems = Array.from({ length: 101 }, (_, i) => ({
      Put: { tableName: 'items', item: { id: { S: `item-${i}` } } },
    }));
    expect(() => transactWriteItems(store, { transactItems })).toThrow(ValidationException);
    expect(() => transactWriteItems(store, { transactItems })).toThrow(
      'Member must have length less than or equal to 100'
    );
  });

  it('accepts exactly 100 items', () => {
    const transactItems = Array.from({ length: 100 }, (_, i) => ({
      Put: { tableName: 'items', item: { id: { S: `item-${i}` } } },
    }));
    expect(() => transactWriteItems(store, { transactItems })).not.toThrow();
  });

  it('rejects aggregate payload exceeding 4MB', () => {
    // Create items with large payloads to exceed 4MB total
    const bigValue = 'x'.repeat(500_000); // 500KB per item
    const transactItems = Array.from({ length: 10 }, (_, i) => ({
      Put: { tableName: 'items', item: { id: { S: `item-${i}` }, data: { S: bigValue } } },
    }));
    expect(() => transactWriteItems(store, { transactItems })).toThrow(ValidationException);
    expect(() => transactWriteItems(store, { transactItems })).toThrow(
      'Member must have length less than or equal to 4194304'
    );
  });

  it('rejects duplicate item keys in same transaction (Update + Delete)', () => {
    expect(() =>
      transactWriteItems(store, {
        transactItems: [
          { Update: { tableName: 'items', key: { id: { S: 'dup' } }, updateExpression: 'SET #a = :v', expressionAttributeNames: { '#a': 'x' }, expressionAttributeValues: { ':v': { S: '1' } } } },
          { Delete: { tableName: 'items', key: { id: { S: 'dup' } } } },
        ],
      })
    ).toThrow(ValidationException);
    expect(() =>
      transactWriteItems(store, {
        transactItems: [
          { Update: { tableName: 'items', key: { id: { S: 'dup' } }, updateExpression: 'SET #a = :v', expressionAttributeNames: { '#a': 'x' }, expressionAttributeValues: { ':v': { S: '1' } } } },
          { Delete: { tableName: 'items', key: { id: { S: 'dup' } } } },
        ],
      })
    ).toThrow('Transaction request cannot include multiple operations on one item');
  });

  it('rejects duplicate item keys with Put targeting same key', () => {
    expect(() =>
      transactWriteItems(store, {
        transactItems: [
          { Put: { tableName: 'items', item: { id: { S: 'dup' }, val: { S: 'a' } } } },
          { Put: { tableName: 'items', item: { id: { S: 'dup' }, val: { S: 'b' } } } },
        ],
      })
    ).toThrow('Transaction request cannot include multiple operations on one item');
  });

  it('allows different keys in same transaction', () => {
    expect(() =>
      transactWriteItems(store, {
        transactItems: [
          { Put: { tableName: 'items', item: { id: { S: 'a' } } } },
          { Put: { tableName: 'items', item: { id: { S: 'b' } } } },
        ],
      })
    ).not.toThrow();
  });
});

describe('TransactGetItems limits', () => {
  it('rejects more than 100 items', async () => {
    const transactItems = Array.from({ length: 101 }, (_, i) => ({
      tableName: 'items',
      key: { id: { S: `item-${i}` } },
    }));
    await expect(transactGetItems(store, { transactItems })).rejects.toThrow(ValidationException);
    await expect(transactGetItems(store, { transactItems })).rejects.toThrow(
      'Member must have length less than or equal to 100'
    );
  });

  it('accepts exactly 100 items', async () => {
    const transactItems = Array.from({ length: 100 }, (_, i) => ({
      tableName: 'items',
      key: { id: { S: `item-${i}` } },
    }));
    await expect(transactGetItems(store, { transactItems })).resolves.toBeDefined();
  });

  it('rejects duplicate item keys', async () => {
    await expect(
      transactGetItems(store, {
        transactItems: [
          { tableName: 'items', key: { id: { S: 'same' } } },
          { tableName: 'items', key: { id: { S: 'same' } } },
        ],
      })
    ).rejects.toThrow('Transaction request cannot include multiple operations on one item');
  });

  it('allows different keys', async () => {
    await expect(
      transactGetItems(store, {
        transactItems: [
          { tableName: 'items', key: { id: { S: 'a' } } },
          { tableName: 'items', key: { id: { S: 'b' } } },
        ],
      })
    ).resolves.toBeDefined();
  });

  it('rejects aggregate payload exceeding 4MB', async () => {
    const bigKey = 'x'.repeat(500_000);
    const transactItems = Array.from({ length: 10 }, (_, i) => ({
      tableName: 'items',
      key: { id: { S: `${bigKey}-${i}` } },
    }));
    await expect(transactGetItems(store, { transactItems })).rejects.toThrow(ValidationException);
    await expect(transactGetItems(store, { transactItems })).rejects.toThrow(
      'Member must have length less than or equal to 4194304'
    );
  });
});
