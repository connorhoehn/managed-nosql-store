/**
 * KeyConditionExpression parser tests.
 *
 * Covers bug fixes:
 *  - Bug #1: Hash key must use only `=` operator
 *  - Bug #2: Decimal precision in sort key comparisons (38-digit numbers)
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { parseKeyCondition } from '../src/expressions/key-condition';
import { ValidationException } from '../src/errors';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';
import { ExpressionContext } from '../src/types';

// ─────────────────────────────────────────────────────────────────────────────
// Bug #1: Hash key must use only `=` operator
// ─────────────────────────────────────────────────────────────────────────────
describe('Hash key operator enforcement (Bug #1)', () => {
  const ctx: ExpressionContext = {
    expressionAttributeValues: {
      ':v': { S: 'hello' },
      ':lo': { S: 'a' },
      ':hi': { S: 'z' },
    },
  };

  it('hash key with = is valid', () => {
    expect(() => parseKeyCondition('pk = :v', ctx)).not.toThrow();
  });

  it('hash key with <> throws ValidationException', () => {
    expect(() => parseKeyCondition('pk <> :v', ctx)).toThrow(ValidationException);
    expect(() => parseKeyCondition('pk <> :v', ctx)).toThrow('Query key condition not supported');
  });

  it('hash key with BETWEEN throws ValidationException', () => {
    expect(() => parseKeyCondition('pk BETWEEN :lo AND :hi', ctx)).toThrow(ValidationException);
    expect(() => parseKeyCondition('pk BETWEEN :lo AND :hi', ctx)).toThrow('Query key condition not supported');
  });

  it('hash key with < throws ValidationException', () => {
    const ctx2: ExpressionContext = { expressionAttributeValues: { ':v': { S: 'hello' } } };
    expect(() => parseKeyCondition('pk < :v', ctx2)).toThrow(ValidationException);
  });

  it('hash key with > throws ValidationException', () => {
    const ctx2: ExpressionContext = { expressionAttributeValues: { ':v': { S: 'hello' } } };
    expect(() => parseKeyCondition('pk > :v', ctx2)).toThrow(ValidationException);
  });

  it('hash key with <= throws ValidationException', () => {
    const ctx2: ExpressionContext = { expressionAttributeValues: { ':v': { S: 'hello' } } };
    expect(() => parseKeyCondition('pk <= :v', ctx2)).toThrow(ValidationException);
  });

  it('hash key with >= throws ValidationException', () => {
    const ctx2: ExpressionContext = { expressionAttributeValues: { ':v': { S: 'hello' } } };
    expect(() => parseKeyCondition('pk >= :v', ctx2)).toThrow(ValidationException);
  });

  it('two-part condition: hash = AND sort BETWEEN is valid', () => {
    const ctx2: ExpressionContext = {
      expressionAttributeValues: { ':pk': { S: 'user#1' }, ':lo': { S: 'a' }, ':hi': { S: 'z' } },
    };
    expect(() => parseKeyCondition('pk = :pk AND sk BETWEEN :lo AND :hi', ctx2)).not.toThrow();
  });

  it('two-part condition: hash BETWEEN AND sort = throws on the hash key', () => {
    const ctx2: ExpressionContext = {
      expressionAttributeValues: { ':pk': { S: 'user#1' }, ':lo': { S: 'a' }, ':hi': { S: 'z' } },
    };
    // The BETWEEN applies to the hash key (first predicate), which is invalid
    expect(() => parseKeyCondition('pk BETWEEN :lo AND :hi AND sk = :pk', ctx2)).toThrow(ValidationException);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Bug #2: Decimal precision in sort key comparisons
// ─────────────────────────────────────────────────────────────────────────────
describe('Decimal precision in sort key comparisons (Bug #2)', () => {
  let store: ItemStore;

  beforeEach(async () => {
    store = new ItemStore();
    await createTable(store, {
      tableName: 'prec-test',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'N' },
    });
  });

  it('BETWEEN on 38-digit sort key numbers selects correct items', async () => {
    // These numbers differ only in the last digit — float would see them as equal
    const n1 = '99999999999999999999999999999999999981';
    const n2 = '99999999999999999999999999999999999982';
    const n3 = '99999999999999999999999999999999999983';
    const n4 = '99999999999999999999999999999999999984';
    const n5 = '99999999999999999999999999999999999985';

    for (const n of [n1, n2, n3, n4, n5]) {
      await putItem(store, {
        tableName: 'prec-test',
        item: { pk: { S: 'p1' }, sk: { N: n }, label: { S: n.slice(-4) } },
      });
    }

    const result = await query(store, {
      tableName: 'prec-test',
      keyConditionExpression: 'pk = :pk AND sk BETWEEN :lo AND :hi',
      expressionAttributeValues: {
        ':pk': { S: 'p1' },
        ':lo': { N: n2 },
        ':hi': { N: n4 },
      },
    });

    // Should include n2, n3, n4 (3 items) — not n1 or n5
    expect(result.items).toHaveLength(3);
    const labels = result.items.map(i => i.label?.S).sort();
    expect(labels).toEqual(['9982', '9983', '9984']);
  });

  it('range query > on 38-digit sort key excludes correctly', async () => {
    const n1 = '99999999999999999999999999999999999991';
    const n2 = '99999999999999999999999999999999999992';
    const n3 = '99999999999999999999999999999999999993';

    for (const n of [n1, n2, n3]) {
      await putItem(store, {
        tableName: 'prec-test',
        item: { pk: { S: 'p2' }, sk: { N: n }, label: { S: n.slice(-4) } },
      });
    }

    const result = await query(store, {
      tableName: 'prec-test',
      keyConditionExpression: 'pk = :pk AND sk > :boundary',
      expressionAttributeValues: {
        ':pk': { S: 'p2' },
        ':boundary': { N: n1 },
      },
    });

    // Should include n2 and n3 only
    expect(result.items).toHaveLength(2);
    const labels = result.items.map(i => i.label?.S).sort();
    expect(labels).toEqual(['9992', '9993']);
  });

  it('sort ordering with 38-digit numbers is correct', async () => {
    const nums = [
      '99999999999999999999999999999999999999',
      '99999999999999999999999999999999999998',
      '99999999999999999999999999999999999997',
    ];
    for (const n of nums) {
      await putItem(store, {
        tableName: 'prec-test',
        item: { pk: { S: 'p3' }, sk: { N: n }, label: { S: n.slice(-2) } },
      });
    }

    const asc = await query(store, {
      tableName: 'prec-test',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'p3' } },
      scanIndexForward: true,
    });
    const ascLabels = asc.items.map(i => i.label?.S);
    expect(ascLabels).toEqual(['97', '98', '99']);

    const desc = await query(store, {
      tableName: 'prec-test',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'p3' } },
      scanIndexForward: false,
    });
    const descLabels = desc.items.map(i => i.label?.S);
    expect(descLabels).toEqual(['99', '98', '97']);
  });
});
