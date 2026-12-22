/** DynamoDB's rules for numbers: one spelling, 38 digits, order and arithmetic. */
import { describe, it, expect } from 'vitest';
import { dispatch } from '../src/server/handlers';
import { ItemStore } from '../src/store/ItemStore';
import { canonicalNumber, compareDecimalStrings, normalizeNumber } from '../src/expressions/decimal';

const call = async (store: ItemStore, op: string, body: object) =>
  await dispatch(store, `DynamoDB_20120810.${op}`, body as Record<string, unknown>) as { status: number; body: any };

function makeStore(): ItemStore {
  const store = new ItemStore();
  store.createTable({
    tableName: 'nums',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'n', type: 'N' },
    gsis: [{ indexName: 'byG', hashKey: { name: 'g', type: 'N' }, projection: { type: 'ALL' } }],
  } as any);
  return store;
}
const key = (n: string) => ({ pk: { S: 'p' }, n: { N: n } });

describe('normalizeNumber', () => {
  it.each([
    ['1.0', '1'], ['01', '1'], ['+1', '1'], ['1e0', '1'], ['-0', '0'], ['0.00', '0'], ['.5', '0.5'], ['5.', '5'],
    ['1e-7', '0.0000001'], ['1E+21', '1000000000000000000000'], ['-12.340e1', '-123.4'], ['100', '100'],
    ['0e999', '0'], ['1e125', `1${'0'.repeat(125)}`], ['1e-130', `0.${'0'.repeat(129)}1`],
    [`${'9'.repeat(38)}000`, `${'9'.repeat(38)}000`],
  ])('%s is %s', (input, expected) => {
    expect(normalizeNumber(input)).toBe(expected);
    expect(normalizeNumber(expected)).toBe(expected);
  });

  it.each(['', ' 5 ', '0x10', 'abc', 'NaN', 'Infinity', '1e', '.', '1.2.3', '1'.repeat(39), '1e126', '1e-131'])(
    'rejects "%s"',
    input => expect(() => normalizeNumber(input)).toThrow(),
  );

  it('reads what earlier versions stored', () => {
    expect(canonicalNumber(' 5 ')).toBe('5');
    expect(canonicalNumber('0x10')).toBe('16');
    expect(compareDecimalStrings('1e-7', '5')).toBe(-1);
    expect(compareDecimalStrings('1e+21', '5')).toBe(1);
  });
});

describe('numbers over the wire', () => {
  it('orders exponent notation by value', async () => {
    const store = makeStore();
    for (const n of ['5', '1e+21', '0.5', '1e-7', '-1e3']) {
      await call(store, 'PutItem', { TableName: 'nums', Item: key(n) });
    }
    const out = await call(store, 'Query', {
      TableName: 'nums', KeyConditionExpression: 'pk = :p', ExpressionAttributeValues: { ':p': { S: 'p' } },
    });
    expect(out.body.Items.map((i: any) => i.n.N)).toEqual(['-1000', '0.0000001', '0.5', '5', '1000000000000000000000']);
  });

  it('adds to a number in exponent notation', async () => {
    const store = makeStore();
    await call(store, 'PutItem', { TableName: 'nums', Item: { ...key('1'), x: { N: '1e-7' } } });
    const out = await call(store, 'UpdateItem', {
      TableName: 'nums', Key: key('1'), UpdateExpression: 'SET x = x + :one',
      ExpressionAttributeValues: { ':one': { N: '1' } }, ReturnValues: 'UPDATED_NEW',
    });
    expect(out.body.Attributes).toEqual({ x: { N: '1.0000001' } });
  });

  it('rejects invalid numbers, also in sets', async () => {
    const store = makeStore();
    for (const x of [{ N: '' }, { N: '0x10' }, { N: '1'.repeat(39) }, { NS: ['1', ' 2'] }, { L: [{ N: '' }] }]) {
      const out = await call(store, 'PutItem', { TableName: 'nums', Item: { ...key('1'), x } });
      expect(out).toMatchObject({ status: 400, body: { __type: 'ValidationException' } });
    }
  });
});

describe('items stored under another spelling by earlier versions', () => {
  function legacyStore(): ItemStore {
    const store = makeStore();
    store.restore('nums', { ...key('1.0'), g: { N: '2.0' }, tags: { NS: ['3.0', '4'] } });
    return store;
  }

  it('are found by key, query and index', async () => {
    const store = legacyStore();
    expect((await call(store, 'GetItem', { TableName: 'nums', Key: key('1') })).body.Item).toBeDefined();
    const byIndex = await call(store, 'Query', {
      TableName: 'nums', IndexName: 'byG', KeyConditionExpression: 'g = :g', ExpressionAttributeValues: { ':g': { N: '2' } },
    });
    expect(byIndex.body.Count).toBe(1);
    const batch = await call(store, 'BatchGetItem', { RequestItems: { nums: { Keys: [key('1')] } } });
    expect(batch.body.Responses.nums).toHaveLength(1);
    const transact = await call(store, 'TransactGetItems', { TransactItems: [{ Get: { TableName: 'nums', Key: key('1') } }] });
    expect(transact.body.Responses[0].Item).toBeDefined();
  });

  it('are updated in place, not duplicated', async () => {
    const store = legacyStore();
    const out = await call(store, 'UpdateItem', {
      TableName: 'nums', Key: key('1'), UpdateExpression: 'DELETE tags :t SET seen = :s',
      ExpressionAttributeValues: { ':t': { NS: ['3'] }, ':s': { BOOL: true } },
    });
    expect(out.status).toBe(200);
    expect(store.scan('nums')).toEqual([{ ...key('1'), g: { N: '2.0' }, tags: { NS: ['4'] }, seen: { BOOL: true } }]);
    expect(store.getGSIItemCount('nums', 'byG')).toBe(1);
  });

  it('are deleted by either spelling', async () => {
    const store = legacyStore();
    await call(store, 'DeleteItem', { TableName: 'nums', Key: key('1') });
    expect(store.scan('nums')).toEqual([]);
    expect(store.getGSIItemCount('nums', 'byG')).toBe(0);
  });

  it('do not stop pagination', async () => {
    const store = makeStore();
    for (const n of ['1.0', '2.50', '03', '4']) store.restore('nums', key(n));
    const seen: string[] = [];
    let start: any;
    do {
      const out = await call(store, 'Scan', { TableName: 'nums', Limit: 1, ExclusiveStartKey: start });
      seen.push(...out.body.Items.map((i: any) => i.n.N));
      // The SDK's document client turns numbers into JavaScript numbers.
      start = out.body.LastEvaluatedKey && key(String(Number(out.body.LastEvaluatedKey.n.N)));
    } while (start && seen.length < 10);
    expect(seen.sort()).toEqual(['03', '1.0', '2.50', '4']);
  });
});
