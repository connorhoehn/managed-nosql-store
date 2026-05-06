import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { deleteTable } from '../src/operations/delete-table';
import { ResourceNotFoundException } from '../src/errors';

describe('DeleteTable', () => {
  let store: ItemStore;

  beforeEach(() => {
    store = new ItemStore();
  });

  it('deletes an existing table', () => {
    createTable(store, {
      tableName: 'Users',
      hashKey: { name: 'id', type: 'S' },
    });

    expect(store.listTables()).toContain('Users');

    deleteTable(store, { tableName: 'Users' });

    expect(store.listTables()).not.toContain('Users');
  });

  it('throws ResourceNotFoundException when table does not exist', () => {
    expect(() => deleteTable(store, { tableName: 'NonExistent' }))
      .toThrow(ResourceNotFoundException);
  });

  it('deletes table with GSIs', () => {
    createTable(store, {
      tableName: 'Products',
      hashKey: { name: 'id', type: 'S' },
      gsis: [
        {
          indexName: 'CategoryIndex',
          hashKey: { name: 'category', type: 'S' },
        },
      ],
    });

    expect(store.listTables()).toContain('Products');

    deleteTable(store, { tableName: 'Products' });

    expect(store.listTables()).not.toContain('Products');
  });

  it('allows recreating a deleted table', () => {
    createTable(store, {
      tableName: 'Events',
      hashKey: { name: 'id', type: 'S' },
    });

    deleteTable(store, { tableName: 'Events' });

    // Should be able to create again with same name
    createTable(store, {
      tableName: 'Events',
      hashKey: { name: 'eventId', type: 'S' },
    });

    expect(store.listTables()).toContain('Events');
    const schema = store.describeTable('Events');
    expect(schema.hashKey.name).toBe('eventId');
  });
});
