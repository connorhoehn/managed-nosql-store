/**
 * PartiQL grammar coverage — operators + functions + UPDATE REMOVE.
 *
 * Locks down the AWS PartiQL features added beyond the original
 * equality-only parser:
 *   - Comparison: <, <=, >, >=, <>, !=
 *   - BETWEEN x AND y
 *   - IN (a, b, c)
 *   - BEGINS_WITH(attr, val)
 *   - contains(attr, val)
 *   - attribute_exists(attr) / attribute_not_exists(attr)
 *   - UPDATE … REMOVE attr [, attr]
 *
 * Each test runs against an in-process ItemStore via executeStatement.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { executeStatement } from '../src/operations/partiql';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'records',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  // Seed a partition with a range of items so we can exercise the operators.
  await putItem(store, { tableName: 'records', item: { pk: { S: 'p1' }, sk: { S: 'a' }, n: { N: '1' }, status: { S: 'pending' } } });
  await putItem(store, { tableName: 'records', item: { pk: { S: 'p1' }, sk: { S: 'b' }, n: { N: '5' }, status: { S: 'shipped' } } });
  await putItem(store, { tableName: 'records', item: { pk: { S: 'p1' }, sk: { S: 'c' }, n: { N: '10' }, status: { S: 'shipped' } } });
  await putItem(store, { tableName: 'records', item: { pk: { S: 'p1' }, sk: { S: 'd' }, n: { N: '20' }, status: { S: 'cancelled' }, optional: { S: 'present' } } });
});

describe('PartiQL: comparison operators', () => {
  it('< on a numeric attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n < 10`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b']);
  });

  it('<= includes the boundary', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n <= 10`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });

  it('> excludes the boundary', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n > 5`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['c', 'd']);
  });

  it('>= includes the boundary', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n >= 10`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['c', 'd']);
  });

  it('<> excludes the matching value', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND status <> 'shipped'`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });

  it('!= is an alias for <>', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND status != 'shipped'`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });
});

describe('PartiQL: BETWEEN', () => {
  it('BETWEEN x AND y on a numeric attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n BETWEEN 5 AND 15`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });

  it('BETWEEN x AND y on a string attribute (lexical)', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND sk BETWEEN 'b' AND 'c'`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });
});

describe('PartiQL: IN', () => {
  it('IN with multiple values', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND status IN ('pending', 'cancelled')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });

  it('IN with one value', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND status IN ('cancelled')`,
    });
    expect(out.Items?.map(i => i.sk?.S)).toEqual(['d']);
  });
});

describe('PartiQL: BEGINS_WITH', () => {
  it('BEGINS_WITH on a string attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND BEGINS_WITH(status, 'ship')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });
});

describe('PartiQL: contains', () => {
  it('contains on a string attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND contains(status, 'shipp')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });
});

describe('PartiQL: attribute_exists / attribute_not_exists', () => {
  it('attribute_exists matches items that have the attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND attribute_exists(optional)`,
    });
    expect(out.Items?.map(i => i.sk?.S)).toEqual(['d']);
  });

  it('attribute_not_exists matches items that lack the attribute', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND attribute_not_exists(optional)`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });
});

describe('PartiQL: UPDATE REMOVE', () => {
  it('REMOVE drops an attribute', () => {
    executeStatement(store, {
      Statement: `UPDATE "records" REMOVE optional WHERE pk = 'p1' AND sk = 'd'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'd' } });
    expect(item).toBeDefined();
    expect(item!.optional).toBeUndefined();
    expect(item!.status?.S).toBe('cancelled'); // other attributes intact
  });

  it('SET + REMOVE in the same UPDATE', () => {
    executeStatement(store, {
      Statement: `UPDATE "records" SET status = 'archived' REMOVE optional WHERE pk = 'p1' AND sk = 'd'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'd' } });
    expect(item!.status?.S).toBe('archived');
    expect(item!.optional).toBeUndefined();
  });

  it('REMOVE multiple attributes', () => {
    executeStatement(store, {
      Statement: `UPDATE "records" REMOVE n, optional WHERE pk = 'p1' AND sk = 'd'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'd' } });
    expect(item!.n).toBeUndefined();
    expect(item!.optional).toBeUndefined();
    expect(item!.status?.S).toBe('cancelled');
  });
});

describe('PartiQL: combined operators in one WHERE', () => {
  it('range + IN + function', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n >= 5 AND status IN ('shipped', 'cancelled') AND BEGINS_WITH(sk, 'b')`,
    });
    expect(out.Items?.map(i => i.sk?.S)).toEqual(['b']);
  });
});

describe('PartiQL: parameter placeholders work with new operators', () => {
  it('BETWEEN with parameters', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = ? AND n BETWEEN ? AND ?`,
      Parameters: [{ S: 'p1' }, { N: '5' }, { N: '15' }],
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });

  it('IN with parameters', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = ? AND status IN (?, ?)`,
      Parameters: [{ S: 'p1' }, { S: 'pending' }, { S: 'shipped' }],
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });
});
