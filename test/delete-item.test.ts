import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { deleteItem } from '../src/operations/delete-item';
import { getItem } from '../src/operations/get-item';
import { ConditionalCheckFailedException } from '../src/errors';

let store: ItemStore;
const key = { pk: { S: 'item1' } };

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'items', hashKey: { name: 'pk', type: 'S' } });
  await putItem(store, { tableName: 'items', item: { pk: { S: 'item1' }, status: { S: 'active' } } });
});

describe('DeleteItem', () => {
  it('deletes an existing item', async () => {
    await deleteItem(store, { tableName: 'items', key });
    expect((await getItem(store, { tableName: 'items', key })).item).toBeUndefined();
  });

  it('delete missing item is a no-op', async () => {
    await deleteItem(store, { tableName: 'items', key: { pk: { S: 'ghost' } } });
    expect((await getItem(store, { tableName: 'items', key })).item).toBeDefined();
  });

  it('returns ALL_OLD', async () => {
    const out = await deleteItem(store, { tableName: 'items', key, returnValues: 'ALL_OLD' });
    expect(out.attributes?.['status']).toEqual({ S: 'active' });
  });

  it('condition passes → deletes', async () => {
    await deleteItem(store, { tableName: 'items', key, conditionExpression: 'status = :s', expressionAttributeValues: { ':s': { S: 'active' } } });
    expect((await getItem(store, { tableName: 'items', key })).item).toBeUndefined();
  });

  it('condition fails → throws, item intact', async () => {
    await expect(async () => await deleteItem(store, {
      tableName: 'items', key,
      conditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'deleted' } },
    })).rejects.toThrow(ConditionalCheckFailedException);
    expect((await getItem(store, { tableName: 'items', key })).item).toBeDefined();
  });
});
