/**
 * Tests for DynamoDB type parity fixes:
 * 1. Number precision (38 significant digits, no floating point)
 * 2. Binary (B) type comparison
 * 3. Binary Set (BS) in DELETE clause
 * 4. size() function completeness for B and BS
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { getItem } from '../src/operations/get-item';
import { evaluateCondition } from '../src/expressions/condition';
import { applyUpdateExpression } from '../src/expressions/update';
import { Item, ExpressionContext } from '../src/types';

let store: ItemStore;
beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'precision-test',
    hashKey: { name: 'id', type: 'S' },
  });
});

describe('Number Precision - Comparison', () => {
  it('compares large numbers beyond 2^53 correctly', () => {
    const item: Item = { id: { S: '1' }, val: { N: '99999999999999999999999999999999999999' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: {
        ':threshold': { N: '99999999999999999999999999999999999998' },
      },
    };
    expect(evaluateCondition('val > :threshold', item, ctx)).toBe(true);
  });

  it('treats numbers with same value but different representations as equal', () => {
    const item: Item = { id: { S: '1' }, val: { N: '100.00' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { N: '100' } },
    };
    expect(evaluateCondition('val = :cmp', item, ctx)).toBe(true);
  });

  it('compares negative numbers correctly', () => {
    const item: Item = { id: { S: '1' }, val: { N: '-50' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':zero': { N: '0' } },
    };
    expect(evaluateCondition('val < :zero', item, ctx)).toBe(true);
  });

  it('compares two negative numbers correctly', () => {
    const item: Item = { id: { S: '1' }, val: { N: '-10' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':other': { N: '-20' } },
    };
    expect(evaluateCondition('val > :other', item, ctx)).toBe(true);
  });

  it('compares decimal fractions without floating point error', () => {
    // 0.1 + 0.2 != 0.3 in floating point, but our string comparison handles it
    const item: Item = { id: { S: '1' }, val: { N: '0.3' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { N: '0.30' } },
    };
    expect(evaluateCondition('val = :cmp', item, ctx)).toBe(true);
  });

  it('handles very small decimals', () => {
    const item: Item = { id: { S: '1' }, val: { N: '0.00000000000000000000000000000000000001' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':zero': { N: '0' } },
    };
    expect(evaluateCondition('val > :zero', item, ctx)).toBe(true);
  });

  it('distinguishes adjacent large integers', () => {
    const item: Item = { id: { S: '1' }, val: { N: '12345678901234567890' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { N: '12345678901234567891' } },
    };
    expect(evaluateCondition('val < :cmp', item, ctx)).toBe(true);
  });

  it('treats -0 and 0 as equal', () => {
    const item: Item = { id: { S: '1' }, val: { N: '-0' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':zero': { N: '0' } },
    };
    expect(evaluateCondition('val = :zero', item, ctx)).toBe(true);
  });
});

describe('Number Precision - Arithmetic', () => {
  it('adds large numbers without precision loss', async () => {
    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'big' }, counter: { N: '99999999999999999999999999999999999998' } },
    });
    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'big' } },
      updateExpression: 'SET counter = counter + :one',
      expressionAttributeValues: { ':one': { N: '1' } },
    });
    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'big' } } })).item;
    expect(result?.['counter']).toEqual({ N: '99999999999999999999999999999999999999' });
  });

  it('subtracts large numbers without precision loss', async () => {
    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'big2' }, counter: { N: '10000000000000000000000000000000000000' } },
    });
    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'big2' } },
      updateExpression: 'SET counter = counter - :one',
      expressionAttributeValues: { ':one': { N: '1' } },
    });
    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'big2' } } })).item;
    expect(result?.['counter']).toEqual({ N: '9999999999999999999999999999999999999' });
  });

  it('adds decimal numbers precisely', () => {
    const item: Item = { id: { S: '1' }, val: { N: '0.1' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':inc': { N: '0.2' } },
    };
    const result = applyUpdateExpression('SET val = val + :inc', item, ctx);
    expect(result['val']).toEqual({ N: '0.3' });
  });

  it('subtracts to produce negative result', () => {
    const item: Item = { id: { S: '1' }, val: { N: '5' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':sub': { N: '10' } },
    };
    const result = applyUpdateExpression('SET val = val - :sub', item, ctx);
    expect(result['val']).toEqual({ N: '-5' });
  });

  it('adds negative numbers', () => {
    const item: Item = { id: { S: '1' }, val: { N: '-3' } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':inc': { N: '-7' } },
    };
    const result = applyUpdateExpression('SET val = val + :inc', item, ctx);
    expect(result['val']).toEqual({ N: '-10' });
  });

  it('handles ADD clause with large numbers', async () => {
    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'add1' }, counter: { N: '12345678901234567890' } },
    });
    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'add1' } },
      updateExpression: 'ADD counter :delta',
      expressionAttributeValues: { ':delta': { N: '98765432109876543210' } },
    });
    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'add1' } } })).item;
    expect(result?.['counter']).toEqual({ N: '111111111011111111100' });
  });
});

describe('Binary (B) Type Comparison', () => {
  it('compares equal binary values', () => {
    const buf = new Uint8Array([1, 2, 3]);
    const item: Item = { id: { S: '1' }, data: { B: buf } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { B: new Uint8Array([1, 2, 3]) } },
    };
    expect(evaluateCondition('data = :cmp', item, ctx)).toBe(true);
  });

  it('compares binary values less than', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([1, 2, 3]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { B: new Uint8Array([1, 2, 4]) } },
    };
    expect(evaluateCondition('data < :cmp', item, ctx)).toBe(true);
  });

  it('compares binary values greater than', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([5, 0, 0]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { B: new Uint8Array([4, 255, 255]) } },
    };
    expect(evaluateCondition('data > :cmp', item, ctx)).toBe(true);
  });

  it('compares binary values of different lengths', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([1, 2]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':cmp': { B: new Uint8Array([1, 2, 0]) } },
    };
    // [1,2] < [1,2,0] in lexicographic comparison
    expect(evaluateCondition('data < :cmp', item, ctx)).toBe(true);
  });

  it('binary BETWEEN works', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([5]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: {
        ':lo': { B: new Uint8Array([3]) },
        ':hi': { B: new Uint8Array([10]) },
      },
    };
    expect(evaluateCondition('data BETWEEN :lo AND :hi', item, ctx)).toBe(true);
  });
});

describe('Binary Set (BS) in DELETE Clause', () => {
  it('removes matching binary values from set', async () => {
    const buf1 = new Uint8Array([1, 2, 3]);
    const buf2 = new Uint8Array([4, 5, 6]);
    const buf3 = new Uint8Array([7, 8, 9]);

    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'bs1' }, binSet: { BS: [buf1, buf2, buf3] } },
    });

    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'bs1' } },
      updateExpression: 'DELETE binSet :rm',
      expressionAttributeValues: { ':rm': { BS: [new Uint8Array([4, 5, 6])] } },
    });

    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'bs1' } } })).item;
    const bs = result?.['binSet'] as { BS: Uint8Array[] };
    expect(bs.BS.length).toBe(2);
    // Verify buf1 and buf3 remain
    expect(bs.BS.some(b => Buffer.from(b).equals(Buffer.from(buf1)))).toBe(true);
    expect(bs.BS.some(b => Buffer.from(b).equals(Buffer.from(buf3)))).toBe(true);
  });

  it('DELETE with no matching elements leaves set unchanged', async () => {
    const buf1 = new Uint8Array([1, 2, 3]);
    const buf2 = new Uint8Array([4, 5, 6]);

    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'bs2' }, binSet: { BS: [buf1, buf2] } },
    });

    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'bs2' } },
      updateExpression: 'DELETE binSet :rm',
      expressionAttributeValues: { ':rm': { BS: [new Uint8Array([99, 99, 99])] } },
    });

    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'bs2' } } })).item;
    const bs = result?.['binSet'] as { BS: Uint8Array[] };
    expect(bs.BS.length).toBe(2);
  });

  it('DELETE removes multiple binary values at once', async () => {
    const buf1 = new Uint8Array([10]);
    const buf2 = new Uint8Array([20]);
    const buf3 = new Uint8Array([30]);

    await putItem(store, {
      tableName: 'precision-test',
      item: { id: { S: 'bs3' }, binSet: { BS: [buf1, buf2, buf3] } },
    });

    await updateItem(store, {
      tableName: 'precision-test',
      key: { id: { S: 'bs3' } },
      updateExpression: 'DELETE binSet :rm',
      expressionAttributeValues: { ':rm': { BS: [new Uint8Array([10]), new Uint8Array([30])] } },
    });

    const result = (await getItem(store, { tableName: 'precision-test', key: { id: { S: 'bs3' } } })).item;
    const bs = result?.['binSet'] as { BS: Uint8Array[] };
    expect(bs.BS.length).toBe(1);
    expect(Buffer.from(bs.BS[0]).equals(Buffer.from(buf2))).toBe(true);
  });
});

describe('size() Function Completeness', () => {
  it('size(B) returns byte length', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([10, 20, 30, 40, 50]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':len': { N: '5' } },
    };
    expect(evaluateCondition('size(data) = :len', item, ctx)).toBe(true);
  });

  it('size(B) returns 0 for empty binary', () => {
    const item: Item = { id: { S: '1' }, data: { B: new Uint8Array([]) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':len': { N: '0' } },
    };
    expect(evaluateCondition('size(data) = :len', item, ctx)).toBe(true);
  });

  it('size(BS) returns number of elements in set', () => {
    const item: Item = {
      id: { S: '1' },
      data: { BS: [new Uint8Array([1]), new Uint8Array([2]), new Uint8Array([3])] },
    };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':len': { N: '3' } },
    };
    expect(evaluateCondition('size(data) = :len', item, ctx)).toBe(true);
  });

  it('size(BS) with empty set returns 0', () => {
    const item: Item = { id: { S: '1' }, data: { BS: [] } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':len': { N: '0' } },
    };
    expect(evaluateCondition('size(data) = :len', item, ctx)).toBe(true);
  });

  it('size(B) works in comparison with >', () => {
    const item: Item = { id: { S: '1' }, payload: { B: new Uint8Array(1024) } };
    const ctx: ExpressionContext = {
      expressionAttributeValues: { ':limit': { N: '100' } },
    };
    expect(evaluateCondition('size(payload) > :limit', item, ctx)).toBe(true);
  });
});
