import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { batchWriteItem, batchGetItem } from '../src/operations/batch';
import { transactWriteItems, transactGetItems } from '../src/operations/transact';
import { ValidationException, TransactionCanceledException } from '../src/errors';
import { evaluateCondition } from '../src/expressions/condition';
import { applyUpdateExpression } from '../src/expressions/update';
import { Item } from '../src/types';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'sec',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  // Seed an item we can target for update/get attacks.
  await putItem(store, { tableName: 'sec', item: { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'ok' } } });
});

afterEach(async () => {
  // Belt-and-suspenders cleanup: even if a test mutated Object.prototype,
  // strip any test-injected properties before the next test runs so the
  // *next* test's "is prototype clean?" assertion is a true post-test check.
  for (const k of ['polluted', 'evil', 'rce', 'pwned']) {
    if (Object.prototype.hasOwnProperty.call(Object.prototype, k)) {
      delete (Object.prototype as Record<string, unknown>)[k];
    }
  }
});

function expectProtoClean(): void {
  // Every reserved name we could have polluted with: re-check in a fresh
  // object-literal that none of them resolved to a value via the prototype
  // chain. (`{}.polluted` would be defined if `Object.prototype.polluted`
  // had been set.)
  const probe: Record<string, unknown> = {};
  expect((probe as Record<string, unknown>).polluted).toBeUndefined();
  expect((probe as Record<string, unknown>).evil).toBeUndefined();
  expect((probe as Record<string, unknown>).rce).toBeUndefined();
  expect((probe as Record<string, unknown>).pwned).toBeUndefined();
  // The shape of Object.prototype itself should not have grown new own keys.
  for (const k of Object.getOwnPropertyNames(Object.prototype)) {
    expect(['polluted', 'evil', 'rce', 'pwned']).not.toContain(k);
  }
}

describe('H-3: prototype pollution defense', () => {
  describe('PutItem rejects reserved attribute names', () => {
    it('rejects __proto__', async () => {
      await expect(async () => await putItem(store, {
          tableName: 'sec',
          item: { pk: { S: 'a' }, sk: { S: '2' }, ['__proto__']: { S: 'evil' } } as unknown as Item,
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects constructor', async () => {
      await expect(async () => await putItem(store, {
          tableName: 'sec',
          item: { pk: { S: 'a' }, sk: { S: '2' }, constructor: { S: 'evil' } } as unknown as Item,
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects prototype', async () => {
      await expect(async () => await putItem(store, {
          tableName: 'sec',
          item: { pk: { S: 'a' }, sk: { S: '2' }, prototype: { S: 'evil' } } as unknown as Item,
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects any name starting with __', async () => {
      await expect(async () => await putItem(store, {
          tableName: 'sec',
          item: { pk: { S: 'a' }, sk: { S: '2' }, __weird: { S: 'evil' } } as unknown as Item,
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects __proto__ injected via Object.defineProperty (own enumerable)', async () => {
      const item = { pk: { S: 'a' }, sk: { S: '2' } } as Item;
      Object.defineProperty(item, '__proto__', {
        value: { S: 'evil' },
        enumerable: true,
        configurable: true,
        writable: true,
      });
      await expect(async () => await putItem(store, { tableName: 'sec', item })).rejects.toThrow(ValidationException);
      expectProtoClean();
    });
  });

  describe('UpdateItem rejects reserved names via ExpressionAttributeNames', () => {
    it('rejects EAN value of __proto__', async () => {
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #p = :v',
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects EAN value of constructor', async () => {
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #c = :v',
          expressionAttributeNames: { '#c': 'constructor' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects EAN value of prototype', async () => {
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #x = :v',
          expressionAttributeNames: { '#x': 'prototype' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects EAN value with leading __', async () => {
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #x = :v',
          expressionAttributeNames: { '#x': '__hidden' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects EAN value even when the placeholder is unused in the expression', async () => {
      // Defense in depth: a malicious EAN map should fail validation even if
      // the corresponding placeholder is never referenced by the expression.
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET val = :v',
          expressionAttributeNames: { '#unused': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'safe' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('rejects raw __proto__ in UpdateExpression text (no EAN)', async () => {
      await expect(async () => await updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET __proto__ = :v',
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });
  });

  describe('Other operations also reject reserved names', () => {
    it('Query rejects EAN value of __proto__', async () => {
      await expect(async () => await query(store, {
          tableName: 'sec',
          keyConditionExpression: '#p = :v',
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'a' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('Scan rejects EAN value of __proto__', async () => {
      await expect(async () => await scan(store, {
          tableName: 'sec',
          filterExpression: '#p = :v',
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'x' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('GetItem rejects EAN value of __proto__ in projectionExpression', async () => {
      await expect(async () => await getItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          projectionExpression: '#p',
          expressionAttributeNames: { '#p': '__proto__' },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('DeleteItem rejects EAN value of constructor', async () => {
      await expect(async () => await deleteItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          conditionExpression: '#c = :v',
          expressionAttributeNames: { '#c': 'constructor' },
          expressionAttributeValues: { ':v': { S: 'x' } },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('BatchWriteItem rejects __proto__ on a Put request', async () => {
      await expect(async () => await batchWriteItem(store, {
          requestItems: {
            sec: [
              {
                PutRequest: {
                  item: { pk: { S: 'b' }, sk: { S: '1' }, ['__proto__']: { S: 'evil' } } as unknown as Item,
                },
              },
            ],
          },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('BatchGetItem rejects EAN __proto__ in projection', async () => {
      await expect(async () => await batchGetItem(store, {
          requestItems: {
            sec: {
              keys: [{ pk: { S: 'a' }, sk: { S: '1' } }],
              projectionExpression: '#p',
              expressionAttributeNames: { '#p': '__proto__' },
            },
          },
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('TransactWriteItems rejects __proto__ on a Put request', async () => {
      // Note: transact's own validation throws synchronously up the stack,
      // not as a per-item cancellation.
      await expect(async () => await transactWriteItems(store, {
          transactItems: [
            {
              Put: {
                tableName: 'sec',
                item: { pk: { S: 'b' }, sk: { S: '1' }, ['__proto__']: { S: 'evil' } } as unknown as Item,
              },
            },
          ],
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });

    it('TransactWriteItems rejects EAN __proto__ on a ConditionCheck', async () => {
      await expect(async () => await transactWriteItems(store, {
          transactItems: [
            {
              ConditionCheck: {
                tableName: 'sec',
                key: { pk: { S: 'a' }, sk: { S: '1' } },
                conditionExpression: '#p = :v',
                expressionAttributeNames: { '#p': '__proto__' },
                expressionAttributeValues: { ':v': { S: 'x' } },
              },
            },
          ],
        }),).rejects.toThrow(); // Either ValidationException or TransactionCanceledException is acceptable
      expectProtoClean();
    });

    it('TransactGetItems rejects EAN __proto__ in projection', async () => {
      await expect(async () => await transactGetItems(store, {
          transactItems: [
            {
              tableName: 'sec',
              key: { pk: { S: 'a' }, sk: { S: '1' } },
              projectionExpression: '#p',
              expressionAttributeNames: { '#p': '__proto__' },
            },
          ],
        }),).rejects.toThrow(ValidationException);
      expectProtoClean();
    });
  });

  describe('Direct expression evaluator entry points are also defended', () => {
    it('evaluateCondition rejects EAN __proto__', async () => {
      expect(() =>
        evaluateCondition('#p = :v', {} as Item, {
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'x' } },
        }),
      ).toThrow(ValidationException);
      expectProtoClean();
    });

    it('applyUpdateExpression rejects EAN __proto__', async () => {
      expect(() =>
        applyUpdateExpression('SET #p = :v', {} as Item, {
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'evil' } },
        }),
      ).toThrow(ValidationException);
      expectProtoClean();
    });
  });

  describe('Sanity: legitimate attribute names still work', () => {
    it('legitimate names (alphanumeric, underscore, dot, hyphen) succeed', async () => {
      // Single-underscore prefix is fine; only double-underscore is denied.
      await putItem(store, {
        tableName: 'sec',
        item: {
          pk: { S: 'b' },
          sk: { S: '1' },
          _legit: { S: 'ok' },
          'has.dot': { S: 'ok' },
          'has-dash': { S: 'ok' },
          name123: { S: 'ok' },
        } as unknown as Item,
      });
      const got = await getItem(store, { tableName: 'sec', key: { pk: { S: 'b' }, sk: { S: '1' } } });
      expect(got.item?.['_legit']).toEqual({ S: 'ok' });
      expect(got.item?.['name123']).toEqual({ S: 'ok' });
    });

    it('legitimate EAN substitutions still work', async () => {
      await putItem(store, { tableName: 'sec', item: { pk: { S: 'c' }, sk: { S: '1' }, status: { S: 'open' } } });
      await updateItem(store, {
        tableName: 'sec',
        key: { pk: { S: 'c' }, sk: { S: '1' } },
        updateExpression: 'SET #s = :v',
        expressionAttributeNames: { '#s': 'status' },
        expressionAttributeValues: { ':v': { S: 'closed' } },
      });
      const got = await getItem(store, { tableName: 'sec', key: { pk: { S: 'c' }, sk: { S: '1' } } });
      expect(got.item?.['status']).toEqual({ S: 'closed' });
    });
  });

  describe('Final sanity: Object.prototype is still clean', () => {
    it('after running all attack attempts, ({}).polluted is undefined', async () => {
      // Attempt every attack one more time, ignore the (expected) errors,
      // then assert prototype cleanliness.
      const attempts: Array<() => unknown> = [
        () => putItem(store, { tableName: 'sec', item: { pk: { S: 'z' }, sk: { S: '1' }, ['__proto__']: { S: 'evil' } } as unknown as Item }),
        () => updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #p = :v',
          expressionAttributeNames: { '#p': '__proto__' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),
        () => updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET #c = :v',
          expressionAttributeNames: { '#c': 'constructor' },
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),
        () => updateItem(store, {
          tableName: 'sec',
          key: { pk: { S: 'a' }, sk: { S: '1' } },
          updateExpression: 'SET prototype = :v',
          expressionAttributeValues: { ':v': { S: 'pwned' } },
        }),
      ];
      for (const fn of attempts) {
        try { fn(); } catch { /* expected */ }
      }
      expect(({} as Record<string, unknown>).polluted).toBeUndefined();
      expect(({} as Record<string, unknown>).evil).toBeUndefined();
      expect(({} as Record<string, unknown>).pwned).toBeUndefined();
      // Confirm Object.prototype hasn't grown attacker-controlled own props.
      for (const k of Object.getOwnPropertyNames(Object.prototype)) {
        expect(['polluted', 'evil', 'rce', 'pwned']).not.toContain(k);
      }
    });
  });
});
