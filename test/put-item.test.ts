import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { ConditionalCheckFailedException, ValidationException } from '../src/errors';
import { Item } from '../src/types';
import { validateAttributeValueShape } from '../src/server/validation';

let store: ItemStore;
beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'test', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'sk', type: 'S' } });
});

describe('PutItem', () => {
  it('puts a new item', async () => {
    await putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'x' } } });
    const got = store.get('test', { pk: { S: 'a' }, sk: { S: '1' } });
    expect(got?.['val']).toEqual({ S: 'x' });
  });

  it('overwrites an existing item', async () => {
    const item: Item = { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'old' } };
    await putItem(store, { tableName: 'test', item });
    await putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'new' } } });
    expect(store.get('test', { pk: { S: 'a' }, sk: { S: '1' } })?.['val']).toEqual({ S: 'new' });
  });

  it('returns ALL_OLD on overwrite', async () => {
    await putItem(store, { tableName: 'test', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'old' } } });
    const out = await putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'new' } },
      returnValues: 'ALL_OLD',
    });
    expect(out.attributes?.['val']).toEqual({ S: 'old' });
  });

  it('condition attribute_not_exists — item absent → succeeds', async () => {
    await expect(async () => await putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'b' }, sk: { S: '1' } },
      conditionExpression: 'attribute_not_exists(pk)',
    })).not.toThrow();
  });

  it('condition attribute_not_exists — item present → throws', async () => {
    await putItem(store, { tableName: 'test', item: { pk: { S: 'c' }, sk: { S: '1' } } });
    await expect(async () => await putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'c' }, sk: { S: '1' } },
      conditionExpression: 'attribute_not_exists(pk)',
    })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('condition on attribute value', async () => {
    await putItem(store, { tableName: 'test', item: { pk: { S: 'd' }, sk: { S: '1' }, status: { S: 'active' } } });
    await expect(async () => await putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'd' }, sk: { S: '1' }, status: { S: 'inactive' } },
      conditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    })).not.toThrow();
  });

  it('condition fails on wrong value', async () => {
    await putItem(store, { tableName: 'test', item: { pk: { S: 'e' }, sk: { S: '1' }, status: { S: 'active' } } });
    await expect(async () => await putItem(store, {
      tableName: 'test',
      item: { pk: { S: 'e' }, sk: { S: '1' } },
      conditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'deleted' } },
    })).rejects.toThrow(ConditionalCheckFailedException);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Bug #6: Empty SS/NS/BS sets must be rejected at the validation layer
// ─────────────────────────────────────────────────────────────────────────────
describe('Empty set validation (Bug #6)', () => {
  it('{ SS: [] } throws ValidationException', () => {
    expect(() => validateAttributeValueShape({ SS: [] }, 'Item.foo'))
      .toThrow(ValidationException);
    expect(() => validateAttributeValueShape({ SS: [] }, 'Item.foo'))
      .toThrow('An String Set may not be empty');
  });

  it('{ NS: [] } throws ValidationException', () => {
    expect(() => validateAttributeValueShape({ NS: [] }, 'Item.foo'))
      .toThrow(ValidationException);
    expect(() => validateAttributeValueShape({ NS: [] }, 'Item.foo'))
      .toThrow('An Number Set may not be empty');
  });

  it('{ BS: [] } throws ValidationException', () => {
    expect(() => validateAttributeValueShape({ BS: [] }, 'Item.foo'))
      .toThrow(ValidationException);
    expect(() => validateAttributeValueShape({ BS: [] }, 'Item.foo'))
      .toThrow('An Binary Set may not be empty');
  });

  it('non-empty SS is accepted', () => {
    expect(() => validateAttributeValueShape({ SS: ['a', 'b'] }, 'Item.foo')).not.toThrow();
  });

  it('non-empty NS is accepted', () => {
    expect(() => validateAttributeValueShape({ NS: ['1', '2'] }, 'Item.foo')).not.toThrow();
  });

  it('non-empty BS is accepted', () => {
    expect(() => validateAttributeValueShape({ BS: ['aGVsbG8='] }, 'Item.foo')).not.toThrow();
  });
});
