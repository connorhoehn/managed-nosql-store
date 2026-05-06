import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { deleteTable } from '../src/operations/delete-table';
import { ResourceNotFoundException } from '../src/errors';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

describe('DeleteTable operation', () => {
  it('removes the table and its items', () => {
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    putItem(store, { tableName: 'foo', item: { id: { S: '1' }, v: { S: 'a' } } });

    const out = deleteTable(store, { tableName: 'foo' });
    expect(out.tableDescription.tableStatus).toBe('DELETING');
    expect(out.tableDescription.tableName).toBe('foo');
    expect(store.listTables()).not.toContain('foo');
  });

  it('throws ResourceNotFoundException on missing table', () => {
    expect(() => deleteTable(store, { tableName: 'nope' })).toThrow(ResourceNotFoundException);
  });

  it('drops GSI stores', () => {
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      gsis: [{ indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' } }],
    });
    putItem(store, { tableName: 'foo', item: { id: { S: '1' }, gk: { S: 'a' } } });

    deleteTable(store, { tableName: 'foo' });
    expect(() => store.queryGSI('foo', 'gsi1', { S: 'a' })).toThrow(ResourceNotFoundException);
  });

  it('drops stream state for the table', () => {
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });
    expect(store.streams.getStreamArn('foo')).toBeDefined();

    deleteTable(store, { tableName: 'foo' });
    expect(store.streams.getStreamArn('foo')).toBeUndefined();
    expect(store.streams.listStreams()).toHaveLength(0);
  });

  it('drops TTL state when table is deleted and recreated', () => {
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
    deleteTable(store, { tableName: 'foo' });

    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    expect(store.getTtlAttribute('foo')).toBeUndefined();
  });

  it('allows the table to be recreated after deletion', () => {
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    deleteTable(store, { tableName: 'foo' });
    createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    expect(store.listTables()).toContain('foo');
  });
});
