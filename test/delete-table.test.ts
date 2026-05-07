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
  it('removes the table and its items', async () => {
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    await putItem(store, { tableName: 'foo', item: { id: { S: '1' }, v: { S: 'a' } } });

    const out = await deleteTable(store, { tableName: 'foo' });
    expect(out.tableDescription.tableStatus).toBe('DELETING');
    expect(out.tableDescription.tableName).toBe('foo');
    expect(store.listTables()).not.toContain('foo');
  });

  it('throws ResourceNotFoundException on missing table', async () => {
    await expect(async () => await deleteTable(store, { tableName: 'nope' })).rejects.toThrow(ResourceNotFoundException);
  });

  it('drops GSI stores', async () => {
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      gsis: [{ indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' } }],
    });
    await putItem(store, { tableName: 'foo', item: { id: { S: '1' }, gk: { S: 'a' } } });

    await deleteTable(store, { tableName: 'foo' });
    expect(() => store.queryGSI('foo', 'gsi1', { S: 'a' })).toThrow(ResourceNotFoundException);
  });

  it('drops stream state for the table', async () => {
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });
    expect(store.streams.getStreamArn('foo')).toBeDefined();

    await deleteTable(store, { tableName: 'foo' });
    expect(store.streams.getStreamArn('foo')).toBeUndefined();
    expect(store.streams.listStreams()).toHaveLength(0);
  });

  it('drops TTL state when table is deleted and recreated', async () => {
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
    await deleteTable(store, { tableName: 'foo' });

    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    expect(store.getTtlAttribute('foo')).toBeUndefined();
  });

  it('allows the table to be recreated after deletion', async () => {
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    await deleteTable(store, { tableName: 'foo' });
    await createTable(store, {
      tableName: 'foo',
      hashKey: { name: 'id', type: 'S' },
    });
    expect(store.listTables()).toContain('foo');
  });
});
