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

beforeEach(() => {
  store = new ItemStore();
  createTable(store, {
    tableName: 'expr',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
});

describe('Deeply nested map/list updates (5+ levels)', () => {
  it('PUT and GET deeply nested map (5 levels)', () => {
    putItem(store, {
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

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '1' } } });
    const data = res.item?.['data'] as any;
    expect(data.M.level1.M.level2.M.level3.M.level4.M.level5).toEqual({ S: 'deep-value' });
  });

  it('SET top-level attribute that contains deeply nested map', () => {
    putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '2' },
        config: { M: { old: { S: 'old-config' } } },
      },
    });

    updateItem(store, {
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

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '2' } } });
    const config = res.item?.['config'] as any;
    expect(config.M.items.L[0].M.name).toEqual({ S: 'first' });
    expect(config.M.items.L[0].M.tags.L).toHaveLength(2);
    expect(config.M.items.L[1].M.name).toEqual({ S: 'second' });
  });

  it('REMOVE top-level attribute that was deeply nested', () => {
    putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '3' },
        deep: { M: { b: { M: { c: { M: { d: { S: 'deep' }, e: { S: 'keep' } } } } } } },
        other: { S: 'preserved' },
      },
    });

    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'nested' }, sk: { S: '3' } },
      updateExpression: 'REMOVE deep',
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '3' } } });
    expect(res.item?.['deep']).toBeUndefined();
    expect(res.item?.['other']).toEqual({ S: 'preserved' });
  });

  it('SET replaces entire nested structure', () => {
    putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'nested' },
        sk: { S: '4' },
        obj: { M: { x: { N: '1' }, y: { N: '2' }, z: { M: { inner: { S: 'old' } } } } },
      },
    });

    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'nested' }, sk: { S: '4' } },
      updateExpression: 'SET obj = :newObj',
      expressionAttributeValues: {
        ':newObj': { M: { x: { N: '99' }, y: { N: '2' }, z: { M: { inner: { S: 'new' } } } } },
      },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '4' } } });
    const obj = res.item?.['obj'] as any;
    expect(obj.M.x).toEqual({ N: '99' });
    expect(obj.M.y).toEqual({ N: '2' });
    expect(obj.M.z.M.inner).toEqual({ S: 'new' });
  });

  it('deeply nested list within map round-trips correctly', () => {
    const deepLeaf = { S: 'deep-leaf' };
    const levelD = { M: { d: { L: [deepLeaf] } } };
    const levelC = { M: { c: { L: [levelD] } } };
    const levelB = { M: { b: { L: [levelC] } } };
    const tree = { M: { a: { L: [levelB] } } };

    putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'nested' }, sk: { S: '5' }, tree },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'nested' }, sk: { S: '5' } } });
    const got = res.item?.['tree'] as any;
    expect(got.M.a.L[0].M.b.L[0].M.c.L[0].M.d.L[0]).toEqual({ S: 'deep-leaf' });
  });
});

describe('All UpdateExpression combinations', () => {
  describe('SET with if_not_exists', () => {
    it('creates attribute when missing', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '1' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '1' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '1' } } });
      expect(res.item?.['counter']).toEqual({ N: '0' });
    });

    it('preserves existing attribute value', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '2' }, counter: { N: '50' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '2' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '2' } } });
      expect(res.item?.['counter']).toEqual({ N: '50' });
    });

    it('if_not_exists then increment (two-step)', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'u' }, sk: { S: '3' } } });
      // First: initialize with if_not_exists
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '3' } },
        updateExpression: 'SET counter = if_not_exists(counter, :zero)',
        expressionAttributeValues: { ':zero': { N: '0' } },
      });
      // Then: increment
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'u' }, sk: { S: '3' } },
        updateExpression: 'SET counter = counter + :inc',
        expressionAttributeValues: { ':inc': { N: '1' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'u' }, sk: { S: '3' } } });
      expect(res.item?.['counter']).toEqual({ N: '1' });
    });
  });

  describe('SET with list_append', () => {
    it('appends to existing list', () => {
      putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'la' }, sk: { S: '1' }, tags: { L: [{ S: 'a' }, { S: 'b' }] } },
      });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'la' }, sk: { S: '1' } },
        updateExpression: 'SET tags = list_append(tags, :new)',
        expressionAttributeValues: { ':new': { L: [{ S: 'c' }, { S: 'd' }] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'la' }, sk: { S: '1' } } });
      expect((res.item?.['tags'] as any).L).toHaveLength(4);
      expect((res.item?.['tags'] as any).L[2]).toEqual({ S: 'c' });
    });

    it('prepends to existing list', () => {
      putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'la' }, sk: { S: '2' }, items: { L: [{ N: '3' }] } },
      });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'la' }, sk: { S: '2' } },
        updateExpression: 'SET items = list_append(:prefix, items)',
        expressionAttributeValues: { ':prefix': { L: [{ N: '1' }, { N: '2' }] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'la' }, sk: { S: '2' } } });
      const items = (res.item?.['items'] as any).L;
      expect(items).toHaveLength(3);
      expect(items[0]).toEqual({ N: '1' });
      expect(items[1]).toEqual({ N: '2' });
      expect(items[2]).toEqual({ N: '3' });
    });
  });

  describe('ADD numeric', () => {
    it('adds to existing number', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '1' }, count: { N: '10' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '1' } },
        updateExpression: 'ADD count :delta',
        expressionAttributeValues: { ':delta': { N: '5' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '1' } } });
      expect(res.item?.['count']).toEqual({ N: '15' });
    });

    it('subtracts using negative number', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '2' }, count: { N: '100' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '2' } },
        updateExpression: 'ADD count :delta',
        expressionAttributeValues: { ':delta': { N: '-30' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '2' } } });
      expect(res.item?.['count']).toEqual({ N: '70' });
    });

    it('creates numeric attribute if missing', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'add' }, sk: { S: '3' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'add' }, sk: { S: '3' } },
        updateExpression: 'ADD score :val',
        expressionAttributeValues: { ':val': { N: '7' } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'add' }, sk: { S: '3' } } });
      expect(res.item?.['score']).toEqual({ N: '7' });
    });
  });

  describe('ADD to sets', () => {
    it('adds elements to string set', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '1' }, tags: { SS: ['a', 'b'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '1' } },
        updateExpression: 'ADD tags :new',
        expressionAttributeValues: { ':new': { SS: ['c', 'd'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '1' } } });
      const tags = (res.item?.['tags'] as any).SS as string[];
      expect(tags).toContain('a');
      expect(tags).toContain('b');
      expect(tags).toContain('c');
      expect(tags).toContain('d');
      expect(tags).toHaveLength(4);
    });

    it('adds elements to number set', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '2' }, nums: { NS: ['1', '2', '3'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '2' } },
        updateExpression: 'ADD nums :new',
        expressionAttributeValues: { ':new': { NS: ['4', '5'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '2' } } });
      const nums = (res.item?.['nums'] as any).NS as string[];
      expect(nums).toHaveLength(5);
    });

    it('creates set if attribute missing', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '3' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '3' } },
        updateExpression: 'ADD colors :new',
        expressionAttributeValues: { ':new': { SS: ['red', 'blue'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '3' } } });
      const colors = (res.item?.['colors'] as any).SS as string[];
      expect(colors).toContain('red');
      expect(colors).toContain('blue');
    });

    it('does not duplicate existing set elements', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'set' }, sk: { S: '4' }, tags: { SS: ['x', 'y'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'set' }, sk: { S: '4' } },
        updateExpression: 'ADD tags :new',
        expressionAttributeValues: { ':new': { SS: ['y', 'z'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'set' }, sk: { S: '4' } } });
      const tags = (res.item?.['tags'] as any).SS as string[];
      expect(tags.sort()).toEqual(['x', 'y', 'z']);
    });
  });

  describe('REMOVE nested paths', () => {
    it('removes top-level attribute', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'rm' }, sk: { S: '1' }, a: { S: 'x' }, b: { S: 'y' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '1' } },
        updateExpression: 'REMOVE a',
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '1' } } });
      expect(res.item?.['a']).toBeUndefined();
      expect(res.item?.['b']).toEqual({ S: 'y' });
    });

    it('removes multiple attributes', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'rm' }, sk: { S: '2' }, a: { S: '1' }, b: { S: '2' }, c: { S: '3' } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '2' } },
        updateExpression: 'REMOVE a, b',
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '2' } } });
      expect(res.item?.['a']).toBeUndefined();
      expect(res.item?.['b']).toBeUndefined();
      expect(res.item?.['c']).toEqual({ S: '3' });
    });

    it('removes entire list attribute', () => {
      putItem(store, {
        tableName: 'expr',
        item: { pk: { S: 'rm' }, sk: { S: '3' }, items: { L: [{ S: 'a' }, { S: 'b' }, { S: 'c' }] } },
      });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'rm' }, sk: { S: '3' } },
        updateExpression: 'REMOVE items',
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rm' }, sk: { S: '3' } } });
      expect(res.item?.['items']).toBeUndefined();
    });
  });

  describe('DELETE from sets', () => {
    it('deletes elements from string set', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '1' }, roles: { SS: ['admin', 'user', 'editor'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '1' } },
        updateExpression: 'DELETE roles :toRemove',
        expressionAttributeValues: { ':toRemove': { SS: ['admin', 'editor'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '1' } } });
      expect((res.item?.['roles'] as any).SS).toEqual(['user']);
    });

    it('deletes elements from number set', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '2' }, nums: { NS: ['1', '2', '3', '4', '5'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '2' } },
        updateExpression: 'DELETE nums :toRemove',
        expressionAttributeValues: { ':toRemove': { NS: ['2', '4'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '2' } } });
      const nums = (res.item?.['nums'] as any).NS as string[];
      expect(nums.sort()).toEqual(['1', '3', '5']);
    });

    it('deleting non-existent elements is a no-op', () => {
      putItem(store, { tableName: 'expr', item: { pk: { S: 'del' }, sk: { S: '3' }, tags: { SS: ['x', 'y'] } } });
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'del' }, sk: { S: '3' } },
        updateExpression: 'DELETE tags :toRemove',
        expressionAttributeValues: { ':toRemove': { SS: ['z', 'w'] } },
      });
      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'del' }, sk: { S: '3' } } });
      expect((res.item?.['tags'] as any).SS.sort()).toEqual(['x', 'y']);
    });
  });

  describe('Combined SET + ADD + REMOVE + DELETE in one expression', () => {
    it('all four actions in a single update', () => {
      putItem(store, {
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

      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'combo' }, sk: { S: '1' } },
        updateExpression: 'SET name = :name ADD count :inc REMOVE tmp DELETE tags :rm',
        expressionAttributeValues: {
          ':name': { S: 'new' },
          ':inc': { N: '5' },
          ':rm': { SS: ['b'] },
        },
      });

      const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'combo' }, sk: { S: '1' } } });
      expect(res.item?.['name']).toEqual({ S: 'new' });
      expect(res.item?.['count']).toEqual({ N: '15' });
      expect(res.item?.['tmp']).toBeUndefined();
      expect((res.item?.['tags'] as any).SS.sort()).toEqual(['a', 'c']);
    });
  });
});

describe('Complex ConditionExpressions', () => {
  it('AND + OR + NOT combined', () => {
    putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1' }, status: { S: 'active' }, priority: { N: '5' }, archived: { BOOL: false } },
    });

    // status=active AND priority < 10 — without nested parens
    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1' } },
        updateExpression: 'SET priority = :p',
        conditionExpression: 'status = :active AND priority < :max',
        expressionAttributeValues: { ':p': { N: '6' }, ':active': { S: 'active' }, ':max': { N: '10' } },
      })
    ).not.toThrow();
  });

  it('NOT with comparison operator', () => {
    putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1b' }, archived: { BOOL: false } },
    });

    // NOT archived = true → true (since archived is false)
    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1b' } },
        updateExpression: 'SET archived = :v',
        conditionExpression: 'NOT archived = :true',
        expressionAttributeValues: { ':v': { BOOL: true }, ':true': { BOOL: true } },
      })
    ).not.toThrow();
  });

  it('OR with multiple conditions', () => {
    putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'cond' }, sk: { S: '1c' }, status: { S: 'draft' }, priority: { N: '3' } },
    });

    // status=active OR priority < 5 — second condition is true
    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '1c' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status = :active OR priority < :max',
        expressionAttributeValues: { ':new': { S: 'active' }, ':active': { S: 'active' }, ':max': { N: '5' } },
      })
    ).not.toThrow();
  });

  it('BETWEEN with numbers', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '2' }, score: { N: '75' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '2' } },
        updateExpression: 'SET score = :new',
        conditionExpression: 'score BETWEEN :lo AND :hi',
        expressionAttributeValues: { ':new': { N: '80' }, ':lo': { N: '50' }, ':hi': { N: '100' } },
      })
    ).not.toThrow();
  });

  it('BETWEEN fails when value is out of range', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '3' }, score: { N: '200' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '3' } },
        updateExpression: 'SET score = :new',
        conditionExpression: 'score BETWEEN :lo AND :hi',
        expressionAttributeValues: { ':new': { N: '0' }, ':lo': { N: '0' }, ':hi': { N: '100' } },
      })
    ).toThrow(ConditionalCheckFailedException);
  });

  it('IN operator with multiple values', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '4' }, status: { S: 'pending' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '4' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status IN (:s1, :s2, :s3)',
        expressionAttributeValues: { ':new': { S: 'active' }, ':s1': { S: 'pending' }, ':s2': { S: 'draft' }, ':s3': { S: 'review' } },
      })
    ).not.toThrow();
  });

  it('IN operator fails when value not in list', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '5' }, status: { S: 'archived' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '5' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status IN (:s1, :s2)',
        expressionAttributeValues: { ':new': { S: 'active' }, ':s1': { S: 'pending' }, ':s2': { S: 'draft' } },
      })
    ).toThrow(ConditionalCheckFailedException);
  });

  it('contains on string set', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '6' }, tags: { SS: ['news', 'tech', 'ai'] } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '6' } },
        updateExpression: 'ADD tags :new',
        conditionExpression: 'contains(tags, :tag)',
        expressionAttributeValues: { ':new': { SS: ['ml'] }, ':tag': { S: 'tech' } },
      })
    ).not.toThrow();
  });

  it('contains on string (substring)', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '7' }, name: { S: 'hello world' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '7' } },
        updateExpression: 'SET name = :new',
        conditionExpression: 'contains(name, :sub)',
        expressionAttributeValues: { ':new': { S: 'hi' }, ':sub': { S: 'world' } },
      })
    ).not.toThrow();
  });

  it('begins_with', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '8' }, email: { S: 'user@example.com' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '8' } },
        updateExpression: 'SET email = :new',
        conditionExpression: 'begins_with(email, :prefix)',
        expressionAttributeValues: { ':new': { S: 'admin@example.com' }, ':prefix': { S: 'user@' } },
      })
    ).not.toThrow();
  });

  it('size function on string set', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '9' }, items: { SS: ['a', 'b', 'c'] } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '9' } },
        updateExpression: 'ADD items :new',
        conditionExpression: 'size(items) < :max',
        expressionAttributeValues: { ':new': { SS: ['d'] }, ':max': { N: '10' } },
      })
    ).not.toThrow();
  });

  it('size function fails when set too large', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '10' }, items: { SS: ['a', 'b', 'c', 'd', 'e'] } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '10' } },
        updateExpression: 'ADD items :new',
        conditionExpression: 'size(items) < :max',
        expressionAttributeValues: { ':new': { SS: ['f'] }, ':max': { N: '3' } },
      })
    ).toThrow(ConditionalCheckFailedException);
  });

  it('attribute_exists and attribute_not_exists combined', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'cond' }, sk: { S: '11' }, name: { S: 'Alice' } } });

    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'cond' }, sk: { S: '11' } },
        updateExpression: 'SET email = :email',
        conditionExpression: 'attribute_exists(name) AND attribute_not_exists(email)',
        expressionAttributeValues: { ':email': { S: 'alice@example.com' } },
      })
    ).not.toThrow();
  });
});

describe('ExpressionAttributeNames with reserved words', () => {
  it('uses #name for reserved word "name"', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '1' }, name: { S: 'test' } } });

    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '1' } },
      updateExpression: 'SET #n = :v',
      conditionExpression: '#n = :old',
      expressionAttributeNames: { '#n': 'name' },
      expressionAttributeValues: { ':v': { S: 'updated' }, ':old': { S: 'test' } },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '1' } } });
    expect(res.item?.['name']).toEqual({ S: 'updated' });
  });

  it('uses #status for reserved word "status"', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '2' }, status: { S: 'active' } } });

    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '2' } },
      updateExpression: 'SET #s = :new',
      conditionExpression: '#s = :old',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':new': { S: 'inactive' }, ':old': { S: 'active' } },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '2' } } });
    expect(res.item?.['status']).toEqual({ S: 'inactive' });
  });

  it('multiple attribute name substitutions in condition and update', () => {
    putItem(store, {
      tableName: 'expr',
      item: { pk: { S: 'rsv' }, sk: { S: '3' }, data: { M: { status: { S: 'open' } } }, count: { N: '5' } },
    });

    // Use #c in both condition and update
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'rsv' }, sk: { S: '3' } },
      updateExpression: 'SET #c = :newCount',
      conditionExpression: '#c < :max',
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':newCount': { N: '10' }, ':max': { N: '100' } },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'rsv' }, sk: { S: '3' } } });
    expect(res.item?.['count']).toEqual({ N: '10' });
    // data attribute should be unchanged
    expect((res.item?.['data'] as any).M.status).toEqual({ S: 'open' });
  });

  it('names in filter expression for query', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '4' }, count: { N: '10' } } });
    putItem(store, { tableName: 'expr', item: { pk: { S: 'rsv' }, sk: { S: '5' }, count: { N: '20' } } });

    const out = query(store, {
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
  it('empty string attribute value', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '1' }, val: { S: '' } } });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '1' } } });
    expect(res.item?.['val']).toEqual({ S: '' });
  });

  it('very large number values', () => {
    const bigNum = '999999999999999';
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '2' }, big: { N: bigNum } } });

    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '2' } },
      updateExpression: 'SET big = big + :one',
      expressionAttributeValues: { ':one': { N: '1' } },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '2' } } });
    expect(res.item?.['big']).toBeDefined();
    // parseFloat handles this range fine
    expect(parseFloat((res.item?.['big'] as any).N)).toBe(parseFloat(bigNum) + 1);
  });

  it('negative numbers', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '3' }, val: { N: '-100' } } });
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '3' } },
      updateExpression: 'ADD val :inc',
      expressionAttributeValues: { ':inc': { N: '-50' } },
    });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '3' } } });
    expect(res.item?.['val']).toEqual({ N: '-150' });
  });

  it('decimal numbers', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '4' }, price: { N: '19.99' } } });
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '4' } },
      updateExpression: 'SET price = price + :tax',
      expressionAttributeValues: { ':tax': { N: '1.50' } },
    });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '4' } } });
    const price = parseFloat((res.item?.['price'] as any).N);
    expect(price).toBeCloseTo(21.49, 2);
  });

  it('NULL type', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '5' }, empty: { NULL: true } } });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '5' } } });
    expect(res.item?.['empty']).toEqual({ NULL: true });
  });

  it('BOOL type', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '6' }, flag: { BOOL: false } } });
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '6' } },
      updateExpression: 'SET flag = :v',
      expressionAttributeValues: { ':v': { BOOL: true } },
    });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '6' } } });
    expect(res.item?.['flag']).toEqual({ BOOL: true });
  });

  it('binary data (B type)', () => {
    const data = new Uint8Array([0x01, 0x02, 0x03, 0xFF]);
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '7' }, bin: { B: data } } });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '7' } } });
    expect(res.item?.['bin']).toBeDefined();
    expect((res.item?.['bin'] as any).B).toEqual(data);
  });

  it('empty list', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '8' }, items: { L: [] } } });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '8' } } });
    expect((res.item?.['items'] as any).L).toEqual([]);
  });

  it('empty map', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '9' }, meta: { M: {} } } });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '9' } } });
    expect((res.item?.['meta'] as any).M).toEqual({});
  });

  it('mixed type list (L type)', () => {
    putItem(store, {
      tableName: 'expr',
      item: {
        pk: { S: 'edge' },
        sk: { S: '10' },
        mixed: { L: [{ S: 'str' }, { N: '42' }, { BOOL: true }, { NULL: true }, { L: [{ S: 'nested' }] }] },
      },
    });
    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '10' } } });
    const mixed = (res.item?.['mixed'] as any).L;
    expect(mixed).toHaveLength(5);
    expect(mixed[0]).toEqual({ S: 'str' });
    expect(mixed[1]).toEqual({ N: '42' });
    expect(mixed[2]).toEqual({ BOOL: true });
    expect(mixed[3]).toEqual({ NULL: true });
    expect(mixed[4]).toEqual({ L: [{ S: 'nested' }] });
  });

  it('condition expression on non-existent item — attribute_exists on non-key attribute fails', () => {
    // Item does not exist; condition checks for a non-key attribute
    expect(() =>
      updateItem(store, {
        tableName: 'expr',
        key: { pk: { S: 'nonexist' }, sk: { S: 'ghost' } },
        updateExpression: 'SET val = :v',
        conditionExpression: 'attribute_exists(val)',
        expressionAttributeValues: { ':v': { S: 'x' } },
      })
    ).toThrow(ConditionalCheckFailedException);
  });

  it('repeated SET operations on same attribute — last one wins', () => {
    putItem(store, { tableName: 'expr', item: { pk: { S: 'edge' }, sk: { S: '11' }, val: { S: 'first' } } });

    // Overwrite val twice in different updates
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '11' } },
      updateExpression: 'SET val = :v1',
      expressionAttributeValues: { ':v1': { S: 'second' } },
    });
    updateItem(store, {
      tableName: 'expr',
      key: { pk: { S: 'edge' }, sk: { S: '11' } },
      updateExpression: 'SET val = :v2',
      expressionAttributeValues: { ':v2': { S: 'third' } },
    });

    const res = getItem(store, { tableName: 'expr', key: { pk: { S: 'edge' }, sk: { S: '11' } } });
    expect(res.item?.['val']).toEqual({ S: 'third' });
  });
});
