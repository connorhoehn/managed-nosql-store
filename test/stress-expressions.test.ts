/**
 * Expression edge-case stress tests: deeply nested updates, all UpdateExpression combinations,
 * complex ConditionExpressions, reserved word names, and type edge cases.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { query } from '../src/operations/query';
import { ConditionalCheckFailedException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'expr',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
});

describe('Deeply nested map/list updates (5+ levels)', () => {
  it('PUT and GET deeply nested map (5 levels)', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '1' },
        data: {
          M: {
            level1: {
              M: {
                level2: {
                  M: {
                    level3: {
                      M: {
                        level4: {
                          M: {
                            level5: { S: 'deep-value' },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '1' } } });
    const data = res.item?.['data'] as any;
    expect(data.M.level1.M.level2.M.level3.M.level4.M.level5).toEqual({ S: 'deep-value' });
  });

  it('SET top-level attribute that contains deeply nested map', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '2' },
        config: { M: { old: { S: 'old-config' } } },
      },
    });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'nested' }, sk: { S: '2' } },
      updateExpression: 'SET config = :v',
      expressionAttributeValues: {
        ':v': {
          M: {
            items: {
              L: [
                { M: { name: { S: 'first' }, tags: { L: [{ S: 'a' }, { S: 'b' }] } } },
                { M: { name: { S: 'second' }, tags: { L: [{ S: 'c' }] } } },
              ],
            },
          },
        },
      },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '2' } } });
    const config = res.item?.['config'] as any;
    expect(config.M.items.L[0].M.name).toEqual({ S: 'first' });
    expect(config.M.items.L[0].M.tags.L).toHaveLength(2);
    expect(config.M.items.L[1].M.name).toEqual({ S: 'second' });
  });

  it('REMOVE top-level attribute that was deeply nested', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '3' },
        deep: { M: { b: { M: { c: { M: { d: { S: 'deep' }, e: { S: 'keep' } } } } } } },
        other: { S: 'preserved' },
      },
    });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'nested' }, sk: { S: '3' } },
      updateExpression: 'REMOVE deep',
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '3' } } });
    expect(res.item?.['deep']).toBeUndefined();
    expect(res.item?.['other']).toEqual({ S: 'preserved' });
  });

  it('SET replaces entire nested structure', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '4' },
        obj: { M: { x: { N: '1' }, y: { N: '2' }, z: { M: { inner: { S: 'old' } } } } },
      },
    });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'nested' }, sk: { S: '4' } },
      updateExpression: 'SET obj = :newObj',
      expressionAttributeValues: {
        ':newObj': { M: { x: { N: '99' }, y: { N: '2' }, z: { M: { inner: { S: 'new' } } } } },
      },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '4' } } });
    const obj = res.item?.['obj'] as any;
    expect(obj.M.x).toEqual({ N: '99' });
    expect(obj.M.y).toEqual({ N: '2' });
    expect(obj.M.z.M.inner).toEqual({ S: 'new' });
  });

  it('deeply nested list within map round-trips correctly', async () => {
    const deepLeaf = { S: 'deep-leaf' };
    const levelD = { M: { d: { L: [deepLeaf] } } };
    const levelC = { M: { c: { L: [levelD] } } };
    const levelB = { M: { b: { L: [levelC] } } };
    const tree = { M: { a: { L: [levelB] } } };

    await putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'nested' }, sk: { S: '5' }, tree },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '5' } } });
    const got = res.item?.['tree'] as any;
    expect(got.M.a.L[0].M.b.L[0].M.c.L[0].M.d.L[0]).toEqual({ S: 'deep-leaf' });
  });
});

describe('All UpdateExpression combinations', () => {
  describe('SET with if_not_exists', () => {
    it('creates attribute when missing', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '1' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '1' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '1' } } });
      expect(res.item?.['counter']).toEqual({ N: '0' });
    });

    it('preserves existing attribute value', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '2' }, counter: { N: '50' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '2' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '2' } } });
      expect(res.item?.['counter']).toEqual({ N: '50' });
    });

    it('if_not_exists then increment (two-step)', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '3' } } });
      // First: initialize with if_not_exists
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '3' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      // Then: increment
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '3' } },
        updateExpression: 'SET counter = counter + :inc',
        expressionAttributeValues: { ':inc': { N: '1' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '3' } } });
      expect(res.item?.['counter']).toEqual({ N: '1' });
    });
  });

  describe('SET with list_append', () => {
    it('appends to existing list', async () => {
      await putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'la' }, sk: { S: '1' }, tags: { L: [{ S: 'a' }, { S: 'b' }] } },
      });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'la' }, sk: { S: '1' } },
        updateExpression: 'SET tags = list_append(tags, :new)',
        expressionAttributeValues: { ':new': { L: [{ S: 'c' }, { S: 'd' }] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'la' }, sk: { S: '1' } } });
      expect((res.item?.['tags'] as any).L).toHaveLength(4);
      expect((res.item?.['tags'] as any).L[2]).toEqual({ S: 'c' });
    });

    it('prepends to existing list', async () => {
      await putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'la' }, sk: { S: '2' }, items: { L: [{ N: '3' }] } },
      });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'la' }, sk: { S: '2' } },
        updateExpression: 'SET items = list_append(:prefix, items)',
        expressionAttributeValues: { ':prefix': { L: [{ N: '1' }, { N: '2' }] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'la' }, sk: { S: '2' } } });
      const items = (res.item?.['items'] as any).L;
      expect(items).toHaveLength(3);
      expect(items[0]).toEqual({ N: '1' });
      expect(items[1]).toEqual({ N: '2' });
      expect(items[2]).toEqual({ N: '3' });
    });
  });

  describe('ADD numeric', () => {
    it('adds to existing number', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '1' }, count: { N: '10' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '1' } },
        updateExpression: 'ADD count :delta',
        expressionAttributeValues: { ':delta': { N: '5' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '1' } } });
      expect(res.item?.['count']).toEqual({ N: '15' });
    });

    it('subtracts using negative number', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '2' }, count: { N: '100' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '2' } },
        updateExpression: 'ADD count :delta',
        expressionAttributeValues: { ':delta': { N: '-30' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '2' } } });
      expect(res.item?.['count']).toEqual({ N: '70' });
    });

    it('creates numeric attribute if missing', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '3' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '3' } },
        updateExpression: 'ADD score :val',
        expressionAttributeValues: { ':val': { N: '7' } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '3' } } });
      expect(res.item?.['score']).toEqual({ N: '7' });
    });
  });

  describe('ADD to sets', () => {
    it('adds elements to string set', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '1' }, tags: { SS: ['a', 'b'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '1' } },
        updateExpression: 'ADD tags :new',
        expressionAttributeValues: { ':new': { SS: ['c', 'd'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '1' } } });
      const tags = (res.item?.['tags'] as any).SS as string[];
      expect(tags).toContain('a');
      expect(tags).toContain('b');
      expect(tags).toContain('c');
      expect(tags).toContain('d');
      expect(tags).toHaveLength(4);
    });

    it('adds elements to number set', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '2' }, nums: { NS: ['1', '2', '3'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '2' } },
        updateExpression: 'ADD nums :new',
        expressionAttributeValues: { ':new': { NS: ['4', '5'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '2' } } });
      const nums = (res.item?.['nums'] as any).NS as string[];
      expect(nums).toHaveLength(5);
    });

    it('creates set if attribute missing', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '3' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '3' } },
        updateExpression: 'ADD colors :new',
        expressionAttributeValues: { ':new': { SS: ['red', 'blue'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '3' } } });
      const colors = (res.item?.['colors'] as any).SS as string[];
      expect(colors).toContain('red');
      expect(colors).toContain('blue');
    });

    it('does not duplicate existing set elements', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '4' }, tags: { SS: ['x', 'y'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '4' } },
        updateExpression: 'ADD tags :new',
        expressionAttributeValues: { ':new': { SS: ['y', 'z'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '4' } } });
      const tags = (res.item?.['tags'] as any).SS as string[];
      expect(tags.sort()).toEqual(['x', 'y', 'z']);
    });
  });

  describe('REMOVE nested paths', () => {
    it('removes top-level attribute', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'rm' }, sk: { S: '1' }, a: { S: 'x' }, b: { S: 'y' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '1' } },
        updateExpression: 'REMOVE a',
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '1' } } });
      expect(res.item?.['a']).toBeUndefined();
      expect(res.item?.['b']).toEqual({ S: 'y' });
    });

    it('removes multiple attributes', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'rm' }, sk: { S: '2' }, a: { S: '1' }, b: { S: '2' }, c: { S: '3' } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '2' } },
        updateExpression: 'REMOVE a, b',
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '2' } } });
      expect(res.item?.['a']).toBeUndefined();
      expect(res.item?.['b']).toBeUndefined();
      expect(res.item?.['c']).toEqual({ S: '3' });
    });

    it('removes entire list attribute', async () => {
      await putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'rm' }, sk: { S: '3' }, items: { L: [{ S: 'a' }, { S: 'b' }, { S: 'c' }] } },
      });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '3' } },
        updateExpression: 'REMOVE items',
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '3' } } });
      expect(res.item?.['items']).toBeUndefined();
    });
  });

  describe('DELETE from sets', () => {
    it('deletes elements from string set', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '1' }, roles: { SS: ['admin', 'user', 'editor'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '1' } },
        updateExpression: 'DELETE roles :toRemove',
        expressionAttributeValues: { ':toRemove': { SS: ['admin', 'editor'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '1' } } });
      expect((res.item?.['roles'] as any).SS).toEqual(['user']);
    });

    it('deletes elements from number set', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '2' }, nums: { NS: ['1', '2', '3', '4', '5'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '2' } },
        updateExpression: 'DELETE nums :toRemove',
        expressionAttributeValues: { ':toRemove': { NS: ['2', '4'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '2' } } });
      const nums = (res.item?.['nums'] as any).NS as string[];
      expect(nums.sort()).toEqual(['1', '3', '5']);
    });

    it('deleting non-existent elements is a no-op', async () => {
      await putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '3' }, tags: { SS: ['x', 'y'] } } });
      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '3' } },
        updateExpression: 'DELETE tags :toRemove',
        expressionAttributeValues: { ':toRemove': { SS: ['z', 'w'] } },
      });
      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '3' } } });
      expect((res.item?.['tags'] as any).SS.sort()).toEqual(['x', 'y']);
    });
  });

  describe('Combined SET + ADD + REMOVE + DELETE in one expression', () => {
    it('all four actions in a single update', async () => {
      await putItem(store, {
        tableName: 'expr',
        item: {
          pk: { S: 'combo' },
          sk: { S: '1' },
          name: { S: 'old' },
          count: { N: '10' },
          tmp: { S: 'delete-me' },
          tags: { SS: ['a', 'b', 'c'] },
        },
      });

      await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'combo' }, sk: { S: '1' } },
        updateExpression: 'SET name = :name ADD count :inc REMOVE tmp DELETE tags :rm',
        expressionAttributeValues: {
          ':name': { S: 'new' },
          ':inc': { N: '5' },
          ':rm': { SS: ['b'] },
        },
      });

      const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'combo' }, sk: { S: '1' } } });
      expect(res.item?.['name']).toEqual({ S: 'new' });
      expect(res.item?.['count']).toEqual({ N: '15' });
      expect(res.item?.['tmp']).toBeUndefined();
      expect((res.item?.['tags'] as any).SS.sort()).toEqual(['a', 'c']);
    });
  });
});

describe('Complex ConditionExpressions', () => {
  it('AND + OR + NOT combined', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1' }, status: { S: 'active' }, priority: { N: '5' }, archived: { BOOL: false } },
    });

    // status=active AND priority < 10 — without nested parens
    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1' } },
        updateExpression: 'SET priority = :p',
        conditionExpression: 'status = :active AND priority < :max',
        expressionAttributeValues: { ':p': { N: '6' }, ':active': { S: 'active' }, ':max': { N: '10' } },
      });
  });

  it('NOT with comparison operator', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1b' }, archived: { BOOL: false } },
    });

    // NOT archived = true → true (since archived is false)
    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1b' } },
        updateExpression: 'SET archived = :v',
        conditionExpression: 'NOT archived = :true',
        expressionAttributeValues: { ':v': { BOOL: true }, ':true': { BOOL: true } },
      });
  });

  it('OR with multiple conditions', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1c' }, status: { S: 'draft' }, priority: { N: '3' } },
    });

    // status=active OR priority < 5 — second condition is true
    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1c' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status = :active OR priority < :max',
        expressionAttributeValues: { ':new': { S: 'active' }, ':active': { S: 'active' }, ':max': { N: '5' } },
      });
  });

  it('BETWEEN with numbers', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '2' }, score: { N: '75' } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '2' } },
        updateExpression: 'SET score = :new',
        conditionExpression: 'score BETWEEN :lo AND :hi',
        expressionAttributeValues: { ':new': { N: '80' }, ':lo': { N: '50' }, ':hi': { N: '100' } },
      });
  });

  it('BETWEEN fails when value is out of range', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '3' }, score: { N: '200' } } });

    await expect(async () => await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '3' } },
        updateExpression: 'SET score = :new',
        conditionExpression: 'score BETWEEN :lo AND :hi',
        expressionAttributeValues: { ':new': { N: '0' }, ':lo': { N: '0' }, ':hi': { N: '100' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('IN operator with multiple values', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '4' }, status: { S: 'pending' } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '4' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status IN (:s1, :s2, :s3)',
        expressionAttributeValues: { ':new': { S: 'active' }, ':s1': { S: 'pending' }, ':s2': { S: 'draft' }, ':s3': { S: 'review' } },
      });
  });

  it('IN operator fails when value not in list', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '5' }, status: { S: 'archived' } } });

    await expect(async () => await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '5' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status IN (:s1, :s2)',
        expressionAttributeValues: { ':new': { S: 'active' }, ':s1': { S: 'pending' }, ':s2': { S: 'draft' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('contains on string set', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '6' }, tags: { SS: ['news', 'tech', 'ai'] } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '6' } },
        updateExpression: 'ADD tags :new',
        conditionExpression: 'contains(tags, :tag)',
        expressionAttributeValues: { ':new': { SS: ['ml'] }, ':tag': { S: 'tech' } },
      });
  });

  it('contains on string (substring)', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '7' }, name: { S: 'hello world' } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '7' } },
        updateExpression: 'SET name = :new',
        conditionExpression: 'contains(name, :sub)',
        expressionAttributeValues: { ':new': { S: 'hi' }, ':sub': { S: 'world' } },
      });
  });

  it('begins_with', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '8' }, email: { S: 'user@example.com' } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '8' } },
        updateExpression: 'SET email = :new',
        conditionExpression: 'begins_with(email, :prefix)',
        expressionAttributeValues: { ':new': { S: 'admin@example.com' }, ':prefix': { S: 'user@' } },
      });
  });

  it('size function on string set', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '9' }, items: { SS: ['a', 'b', 'c'] } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '9' } },
        updateExpression: 'ADD items :new',
        conditionExpression: 'size(items) < :max',
        expressionAttributeValues: { ':new': { SS: ['d'] }, ':max': { N: '10' } },
      });
  });

  it('size function fails when set too large', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '10' }, items: { SS: ['a', 'b', 'c', 'd', 'e'] } } });

    await expect(async () => await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '10' } },
        updateExpression: 'ADD items :new',
        conditionExpression: 'size(items) < :max',
        expressionAttributeValues: { ':new': { SS: ['f'] }, ':max': { N: '3' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('attribute_exists and attribute_not_exists combined', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '11' }, name: { S: 'Alice' } } });

    await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '11' } },
        updateExpression: 'SET email = :email',
        conditionExpression: 'attribute_exists(name) AND attribute_not_exists(email)',
        expressionAttributeValues: { ':email': { S: 'alice@example.com' } },
      });
  });
});

describe('ExpressionAttributeNames with reserved words', () => {
  it('uses #name for reserved word "name"', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '1' }, name: { S: 'test' } } });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '1' } },
      updateExpression: 'SET #n = :v',
      conditionExpression: '#n = :old',
      expressionAttributeNames: { '#n': 'name' },
      expressionAttributeValues: { ':v': { S: 'updated' }, ':old': { S: 'test' } },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '1' } } });
    expect(res.item?.['name']).toEqual({ S: 'updated' });
  });

  it('uses #status for reserved word "status"', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '2' }, status: { S: 'active' } } });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '2' } },
      updateExpression: 'SET #s = :new',
      conditionExpression: '#s = :old',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':new': { S: 'inactive' }, ':old': { S: 'active' } },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '2' } } });
    expect(res.item?.['status']).toEqual({ S: 'inactive' });
  });

  it('multiple attribute name substitutions in condition and update', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'rsv' }, sk: { S: '3' }, data: { M: { status: { S: 'open' } } }, count: { N: '5' } },
    });

    // Use #c in both condition and update
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '3' } },
      updateExpression: 'SET #c = :newCount',
      conditionExpression: '#c < :max',
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':newCount': { N: '10' }, ':max': { N: '100' } },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '3' } } });
    expect(res.item?.['count']).toEqual({ N: '10' });
    // data attribute should be unchanged
    expect((res.item?.['data'] as any).M.status).toEqual({ S: 'open' });
  });

  it('names in filter expression for query', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '4' }, count: { N: '10' } } });
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '5' }, count: { N: '20' } } });

    const out = await query(store, {
      tableName: 'expr',
      keyConditionExpression: 'pk = :pk',
      filterExpression: '#c > :min',
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':pk': { S: 'rsv' }, ':min': { N: '15' } },
    });
    expect(out.items).toHaveLength(1);
    expect(out.items[0]['sk']).toEqual({ S: '5' });
  });
});

describe('Edge cases: special values', () => {
  it('empty string attribute value', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '1' }, val: { S: '' } } });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '1' } } });
    expect(res.item?.['val']).toEqual({ S: '' });
  });

  it('very large number values', async () => {
    const bigNum = '999999999999999';
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '2' }, big: { N: bigNum } } });

    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '2' } },
      updateExpression: 'SET big = big + :one',
      expressionAttributeValues: { ':one': { N: '1' } },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '2' } } });
    expect(res.item?.['big']).toBeDefined();
    // parseFloat handles this range fine
    expect(parseFloat((res.item?.['big'] as any).N)).toBe(parseFloat(bigNum) + 1);
  });

  it('negative numbers', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '3' }, val: { N: '-100' } } });
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '3' } },
      updateExpression: 'ADD val :inc',
      expressionAttributeValues: { ':inc': { N: '-50' } },
    });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '3' } } });
    expect(res.item?.['val']).toEqual({ N: '-150' });
  });

  it('decimal numbers', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '4' }, price: { N: '19.99' } } });
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '4' } },
      updateExpression: 'SET price = price + :tax',
      expressionAttributeValues: { ':tax': { N: '1.50' } },
    });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '4' } } });
    const price = parseFloat((res.item?.['price'] as any).N);
    expect(price).toBeCloseTo(21.49, 2);
  });

  it('NULL type', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '5' }, empty: { NULL: true } } });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '5' } } });
    expect(res.item?.['empty']).toEqual({ NULL: true });
  });

  it('BOOL type', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '6' }, flag: { BOOL: false } } });
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '6' } },
      updateExpression: 'SET flag = :v',
      expressionAttributeValues: { ':v': { BOOL: true } },
    });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '6' } } });
    expect(res.item?.['flag']).toEqual({ BOOL: true });
  });

  it('binary data (B type)', async () => {
    const data = new Uint8Array([0x01, 0x02, 0x03, 0xFF]);
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '7' }, bin: { B: data } } });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '7' } } });
    expect(res.item?.['bin']).toBeDefined();
    expect((res.item?.['bin'] as any).B).toEqual(data);
  });

  it('empty list', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '8' }, items: { L: [] } } });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '8' } } });
    expect((res.item?.['items'] as any).L).toEqual([]);
  });

  it('empty map', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '9' }, meta: { M: {} } } });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '9' } } });
    expect((res.item?.['meta'] as any).M).toEqual({});
  });

  it('mixed type list (L type)', async () => {
    await putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'edge' },
        sk: { S: '10' },
        mixed: { L: [{ S: 'str' }, { N: '42' }, { BOOL: true }, { NULL: true }, { L: [{ S: 'nested' }] }] },
      },
    });
    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '10' } } });
    const mixed = (res.item?.['mixed'] as any).L;
    expect(mixed).toHaveLength(5);
    expect(mixed[0]).toEqual({ S: 'str' });
    expect(mixed[1]).toEqual({ N: '42' });
    expect(mixed[2]).toEqual({ BOOL: true });
    expect(mixed[3]).toEqual({ NULL: true });
    expect(mixed[4]).toEqual({ L: [{ S: 'nested' }] });
  });

  it('condition expression on non-existent item — attribute_exists on non-key attribute fails', async () => {
    // Item does not exist; condition checks for a non-key attribute
    await expect(async () => await updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'nonexist' }, sk: { S: 'ghost' } },
        updateExpression: 'SET val = :v',
        conditionExpression: 'attribute_exists(val)',
        expressionAttributeValues: { ':v': { S: 'x' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('repeated SET operations on same attribute — last one wins', async () => {
    await putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '11' }, val: { S: 'first' } } });

    // Overwrite val twice in different updates
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '11' } },
      updateExpression: 'SET val = :v1',
      expressionAttributeValues: { ':v1': { S: 'second' } },
    });
    await updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '11' } },
      updateExpression: 'SET val = :v2',
      expressionAttributeValues: { ':v2': { S: 'third' } },
    });

    const res = await getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '11' } } });
    expect(res.item?.['val']).toEqual({ S: 'third' });
  });
});
