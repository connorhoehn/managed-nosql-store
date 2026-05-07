/**
 * Transaction stress tests: max capacity, conflicts, mixed operations,
 * cross-table gets, and idempotency validation.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { transactWriteItems, transactGetItems } from '../src/operations/transact';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { TransactionCanceledException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'accounts',
    hashKey: { name: 'accountId', type: 'S' },
  });
  await createTable(store, {
    tableName: 'ledger',
    hashKey: { name: 'txId', type: 'S' },
  });
  await createTable(store, {
    tableName: 'inventory',
    hashKey: { name: 'productId', type: 'S' },
    sortKey: { name: 'warehouseId', type: 'S' },
  });
  await createTable(store, {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'lineItem', type: 'S' },
  });
});

describe('TransactWriteItems at max capacity (100 items)', () => {
  it('100 puts in a single transaction — all applied', async () => {
    const transactItems = Array.from({ length: 100 }, (_, i) => ({
      Put: {
        tableName: 'ledger',
        item: { txId: { S: `tx${i.toString().padStart(3, '0')}` }, amount: { N: String(i * 10) } },
      },
    }));

    await transactWriteItems(store, { transactItems });

    // Verify all 100 items exist
    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'ledger', key: { txId: { S: `tx${i.toString().padStart(3, '0')}` } } });
      expect(res.item).toBeDefined();
      expect(res.item?.['amount']).toEqual({ N: String(i * 10) });
    }
  });

  it('100 updates in a single transaction — all applied atomically', async () => {
    // Seed 100 accounts
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'accounts',
        item: { accountId: { S: `acc${i}` }, balance: { N: '1000' } },
      });
    }

    const transactItems = Array.from({ length: 100 }, (_, i) => ({
      Update: {
        tableName: 'accounts',
        key: { accountId: { S: `acc${i}` } },
        updateExpression: 'SET balance = balance - :amt',
        expressionAttributeValues: { ':amt': { N: '10' } },
      },
    }));

    await transactWriteItems(store, { transactItems });

    // All accounts should have 990
    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'accounts', key: { accountId: { S: `acc${i}` } } });
      expect(res.item?.['balance']).toEqual({ N: '990' });
    }
  });

  it('100 deletes in a single transaction — all removed', async () => {
    // Seed items
    for (let i = 0; i < 100; i++) {
      await putItem(store, { tableName: 'ledger', item: { txId: { S: `del${i}` }, data: { S: 'x' } } });
    }

    const transactItems = Array.from({ length: 100 }, (_, i) => ({
      Delete: {
        tableName: 'ledger',
        key: { txId: { S: `del${i}` } },
      },
    }));

    await transactWriteItems(store, { transactItems });

    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'ledger', key: { txId: { S: `del${i}` } } });
      expect(res.item).toBeUndefined();
    }
  });

  it('100 mixed operations across multiple tables', async () => {
    // Seed
    for (let i = 0; i < 25; i++) {
      await putItem(store, { tableName: 'accounts', item: { accountId: { S: `del-acc${i}` }, balance: { N: '100' } } });
    }
    for (let i = 0; i < 25; i++) {
      await putItem(store, { tableName: 'accounts', item: { accountId: { S: `upd-acc${i}` }, balance: { N: '500' } } });
    }

    const transactItems = [
      // 25 Puts to ledger
      ...Array.from({ length: 25 }, (_, i) => ({
        Put: { tableName: 'ledger', item: { txId: { S: `new-tx${i}` }, amount: { N: String(i) } } },
      })),
      // 25 Updates to accounts
      ...Array.from({ length: 25 }, (_, i) => ({
        Update: {
          tableName: 'accounts',
          key: { accountId: { S: `upd-acc${i}` } },
          updateExpression: 'SET balance = balance + :inc',
          expressionAttributeValues: { ':inc': { N: '100' } },
        },
      })),
      // 25 Deletes from accounts
      ...Array.from({ length: 25 }, (_, i) => ({
        Delete: { tableName: 'accounts', key: { accountId: { S: `del-acc${i}` } } },
      })),
      // 25 ConditionChecks
      ...Array.from({ length: 25 }, (_, i) => ({
        ConditionCheck: {
          tableName: 'accounts',
          key: { accountId: { S: `upd-acc${i}` } },
          conditionExpression: 'attribute_exists(accountId)',
        },
      })),
    ];

    await transactWriteItems(store, { transactItems });

    // Verify puts
    for (let i = 0; i < 25; i++) {
      expect((await getItem(store, { tableName: 'ledger', key: { txId: { S: `new-tx${i}` } } })).item).toBeDefined();
    }
    // Verify updates
    for (let i = 0; i < 25; i++) {
      const res = await getItem(store, { tableName: 'accounts', key: { accountId: { S: `upd-acc${i}` } } });
      expect(res.item?.['balance']).toEqual({ N: '600' });
    }
    // Verify deletes
    for (let i = 0; i < 25; i++) {
      expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: `del-acc${i}` } } })).item).toBeUndefined();
    }
  });
});

describe('Conflicting transactions (same keys)', () => {
  it('transaction fails when one condition check fails — nothing applied', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'shared' }, balance: { N: '100' } } });

    await expect(async () => await transactWriteItems(store, {
        transactItems: [
          { Put: { tableName: 'ledger', item: { txId: { S: 'should-not-exist' }, amount: { N: '50' } } } },
          {
            ConditionCheck: {
              tableName: 'accounts',
              key: { accountId: { S: 'shared' } },
              conditionExpression: 'balance > :min',
              expressionAttributeValues: { ':min': { N: '9999' } }, // Will fail
            },
          },
        ],
      })).rejects.toThrow(TransactionCanceledException);

    // Neither operation should have been applied
    expect((await getItem(store, { tableName: 'ledger', key: { txId: { S: 'should-not-exist' } } })).item).toBeUndefined();
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'shared' } } })).item?.['balance']).toEqual({ N: '100' });
  });

  it('sequential conflicting transactions — first succeeds, second fails', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'contested' }, version: { N: '1' } } });

    // First transaction: increment version from 1 to 2
    await transactWriteItems(store, {
      transactItems: [
        {
          Update: {
            tableName: 'accounts',
            key: { accountId: { S: 'contested' } },
            updateExpression: 'SET version = :new',
            conditionExpression: 'version = :expected',
            expressionAttributeValues: { ':new': { N: '2' }, ':expected': { N: '1' } },
          },
        },
      ],
    });

    // Second transaction: also tries to increment from 1 to 2 — should fail
    await expect(async () => await transactWriteItems(store, {
        transactItems: [
          {
            Update: {
              tableName: 'accounts',
              key: { accountId: { S: 'contested' } },
              updateExpression: 'SET version = :new',
              conditionExpression: 'version = :expected',
              expressionAttributeValues: { ':new': { N: '2' }, ':expected': { N: '1' } },
            },
          },
        ],
      })).rejects.toThrow(TransactionCanceledException);

    // Version should be 2 (first transaction's result)
    const res = await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'contested' } } });
    expect(res.item?.['version']).toEqual({ N: '2' });
  });

  it('many sequential conditional transactions — only valid ones succeed', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'serial' }, version: { N: '0' } } });

    let successCount = 0;
    for (let i = 0; i < 100; i++) {
      try {
        await transactWriteItems(store, {
          transactItems: [
            {
              Update: {
                tableName: 'accounts',
                key: { accountId: { S: 'serial' } },
                updateExpression: 'SET version = version + :one',
                conditionExpression: 'version = :expected',
                expressionAttributeValues: { ':one': { N: '1' }, ':expected': { N: String(i) } },
              },
            },
          ],
        });
        successCount++;
      } catch (e) {
        if (!(e instanceof TransactionCanceledException)) throw e;
      }
    }

    // All should succeed since we always expect the current version
    expect(successCount).toBe(100);
    const res = await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'serial' } } });
    expect(res.item?.['version']).toEqual({ N: '100' });
  });

  it('put with attribute_not_exists condition — first succeeds, second fails', async () => {
    // First transaction creates the item
    await transactWriteItems(store, {
      transactItems: [
        {
          Put: {
            tableName: 'accounts',
            item: { accountId: { S: 'unique-create' }, balance: { N: '100' } },
            conditionExpression: 'attribute_not_exists(accountId)',
          },
        },
      ],
    });

    // Second transaction tries to create same item — fails
    await expect(async () => await transactWriteItems(store, {
        transactItems: [
          {
            Put: {
              tableName: 'accounts',
              item: { accountId: { S: 'unique-create' }, balance: { N: '200' } },
              conditionExpression: 'attribute_not_exists(accountId)',
            },
          },
        ],
      })).rejects.toThrow(TransactionCanceledException);

    // Original item remains unchanged
    const res = await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'unique-create' } } });
    expect(res.item?.['balance']).toEqual({ N: '100' });
  });
});

describe('Mixed ConditionCheck + Put + Update + Delete in single transaction', () => {
  it('bank transfer: debit one account, credit another, write ledger entry', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'sender' }, balance: { N: '1000' }, status: { S: 'active' } } });
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'receiver' }, balance: { N: '500' }, status: { S: 'active' } } });

    await transactWriteItems(store, {
      transactItems: [
        // Check sender is active and has enough funds
        {
          ConditionCheck: {
            tableName: 'accounts',
            key: { accountId: { S: 'sender' } },
            conditionExpression: 'status = :active AND balance >= :amount',
            expressionAttributeValues: { ':active': { S: 'active' }, ':amount': { N: '200' } },
          },
        },
        // Debit sender
        {
          Update: {
            tableName: 'accounts',
            key: { accountId: { S: 'sender' } },
            updateExpression: 'SET balance = balance - :amt',
            expressionAttributeValues: { ':amt': { N: '200' } },
          },
        },
        // Credit receiver
        {
          Update: {
            tableName: 'accounts',
            key: { accountId: { S: 'receiver' } },
            updateExpression: 'SET balance = balance + :amt',
            expressionAttributeValues: { ':amt': { N: '200' } },
          },
        },
        // Write ledger entry
        {
          Put: {
            tableName: 'ledger',
            item: {
              txId: { S: 'transfer-001' },
              from: { S: 'sender' },
              to: { S: 'receiver' },
              amount: { N: '200' },
            },
          },
        },
      ],
    });

    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'sender' } } })).item?.['balance']).toEqual({ N: '800' });
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'receiver' } } })).item?.['balance']).toEqual({ N: '700' });
    expect((await getItem(store, { tableName: 'ledger', key: { txId: { S: 'transfer-001' } } })).item).toBeDefined();
  });

  it('failed condition check rolls back entire transaction', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'poor' }, balance: { N: '50' }, status: { S: 'active' } } });
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'payee' }, balance: { N: '100' } } });

    await expect(async () => await transactWriteItems(store, {
        transactItems: [
          {
            ConditionCheck: {
              tableName: 'accounts',
              key: { accountId: { S: 'poor' } },
              conditionExpression: 'balance >= :amount',
              expressionAttributeValues: { ':amount': { N: '1000' } }, // Will fail — not enough funds
            },
          },
          {
            Update: {
              tableName: 'accounts',
              key: { accountId: { S: 'poor' } },
              updateExpression: 'SET balance = balance - :amt',
              expressionAttributeValues: { ':amt': { N: '1000' } },
            },
          },
          {
            Update: {
              tableName: 'accounts',
              key: { accountId: { S: 'payee' } },
              updateExpression: 'SET balance = balance + :amt',
              expressionAttributeValues: { ':amt': { N: '1000' } },
            },
          },
        ],
      })).rejects.toThrow(TransactionCanceledException);

    // Nothing should have changed
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'poor' } } })).item?.['balance']).toEqual({ N: '50' });
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'payee' } } })).item?.['balance']).toEqual({ N: '100' });
  });

  it('delete + put + condition check across three tables', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'closer' }, balance: { N: '0' }, status: { S: 'active' } } });
    await putItem(store, { tableName: 'inventory', item: { productId: { S: 'widget' }, warehouseId: { S: 'w1' }, qty: { N: '100' } } });

    await transactWriteItems(store, {
      transactItems: [
        // Condition: account exists and is active
        {
          ConditionCheck: {
            tableName: 'accounts',
            key: { accountId: { S: 'closer' } },
            conditionExpression: 'status = :active',
            expressionAttributeValues: { ':active': { S: 'active' } },
          },
        },
        // Close the account
        {
          Delete: {
            tableName: 'accounts',
            key: { accountId: { S: 'closer' } },
          },
        },
        // Write a closure record
        {
          Put: {
            tableName: 'ledger',
            item: { txId: { S: 'closure-closer' }, action: { S: 'account_closed' } },
          },
        },
      ],
    });

    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'closer' } } })).item).toBeUndefined();
    expect((await getItem(store, { tableName: 'ledger', key: { txId: { S: 'closure-closer' } } })).item).toBeDefined();
  });

  it('cancellation reasons array matches transaction items', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'x' }, balance: { N: '10' } } });

    let err: TransactionCanceledException | undefined;
    try {
      await transactWriteItems(store, {
        transactItems: [
          // This will pass
          { Put: { tableName: 'ledger', item: { txId: { S: 'ok-tx' }, data: { S: 'x' } } } },
          // This will fail
          {
            ConditionCheck: {
              tableName: 'accounts',
              key: { accountId: { S: 'x' } },
              conditionExpression: 'balance > :min',
              expressionAttributeValues: { ':min': { N: '9999' } },
            },
          },
        ],
      });
    } catch (e) {
      if (e instanceof TransactionCanceledException) err = e;
    }

    expect(err).toBeDefined();
    expect(err!.cancellationReasons).toHaveLength(2);
    // First item (Put) should have no failure reason
    expect(err!.cancellationReasons[0].code).toBe('None');
    // Second item (ConditionCheck) should have failed
    expect(err!.cancellationReasons[1].code).toBe('ConditionalCheckFailed');
  });
});

describe('TransactGetItems across many tables', () => {
  it('get items from 4 different tables in one transaction', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'a1' }, balance: { N: '100' } } });
    await putItem(store, { tableName: 'ledger', item: { txId: { S: 't1' }, amount: { N: '50' } } });
    await putItem(store, { tableName: 'inventory', item: { productId: { S: 'p1' }, warehouseId: { S: 'w1' }, qty: { N: '10' } } });
    await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, lineItem: { S: 'l1' }, total: { N: '99' } } });

    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'a1' } } },
        { tableName: 'ledger', key: { txId: { S: 't1' } } },
        { tableName: 'inventory', key: { productId: { S: 'p1' }, warehouseId: { S: 'w1' } } },
        { tableName: 'orders', key: { orderId: { S: 'o1' }, lineItem: { S: 'l1' } } },
      ],
    });

    expect(out.responses).toHaveLength(4);
    expect(out.responses[0].item?.['balance']).toEqual({ N: '100' });
    expect(out.responses[1].item?.['amount']).toEqual({ N: '50' });
    expect(out.responses[2].item?.['qty']).toEqual({ N: '10' });
    expect(out.responses[3].item?.['total']).toEqual({ N: '99' });
  });

  it('get 25 items from the same table in one transact get', async () => {
    for (let i = 0; i < 25; i++) {
      await putItem(store, { tableName: 'accounts', item: { accountId: { S: `batch-g${i}` }, idx: { N: String(i) } } });
    }

    const out = await transactGetItems(store, {
      transactItems: Array.from({ length: 25 }, (_, i) => ({
        tableName: 'accounts',
        key: { accountId: { S: `batch-g${i}` } },
      })),
    });

    expect(out.responses).toHaveLength(25);
    for (let i = 0; i < 25; i++) {
      expect(out.responses[i].item?.['idx']).toEqual({ N: String(i) });
    }
  });

  it('missing items return undefined in correct positions', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'exists' }, data: { S: 'yes' } } });

    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'missing1' } } },
        { tableName: 'accounts', key: { accountId: { S: 'exists' } } },
        { tableName: 'accounts', key: { accountId: { S: 'missing2' } } },
      ],
    });

    expect(out.responses[0].item).toBeUndefined();
    expect(out.responses[1].item?.['data']).toEqual({ S: 'yes' });
    expect(out.responses[2].item).toBeUndefined();
  });

  it('projection expression limits returned attributes', async () => {
    await putItem(store, {
      tableName: 'accounts',
      item: { accountId: { S: 'proj' }, balance: { N: '500' }, status: { S: 'active' }, email: { S: 'x@y.com' } },
    });

    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'proj' } }, projectionExpression: 'accountId, balance' },
      ],
    });

    expect(out.responses[0].item?.['accountId']).toBeDefined();
    expect(out.responses[0].item?.['balance']).toBeDefined();
    expect(out.responses[0].item?.['status']).toBeUndefined();
    expect(out.responses[0].item?.['email']).toBeUndefined();
  });
});

describe('Transaction stress: repeated transactions', () => {
  it('50 sequential bank transfers — balances always consistent', async () => {
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'alice' }, balance: { N: '10000' } } });
    await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'bob' }, balance: { N: '10000' } } });

    for (let i = 0; i < 50; i++) {
      await transactWriteItems(store, {
        transactItems: [
          {
            Update: {
              tableName: 'accounts',
              key: { accountId: { S: 'alice' } },
              updateExpression: 'SET balance = balance - :amt',
              conditionExpression: 'balance >= :amt',
              expressionAttributeValues: { ':amt': { N: '100' } },
            },
          },
          {
            Update: {
              tableName: 'accounts',
              key: { accountId: { S: 'bob' } },
              updateExpression: 'SET balance = balance + :amt',
              expressionAttributeValues: { ':amt': { N: '100' } },
            },
          },
          {
            Put: {
              tableName: 'ledger',
              item: { txId: { S: `transfer-${i}` }, from: { S: 'alice' }, to: { S: 'bob' }, amount: { N: '100' } },
            },
          },
        ],
      });
    }

    const alice = await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'alice' } } });
    const bob = await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'bob' } } });

    expect(alice.item?.['balance']).toEqual({ N: '5000' }); // 10000 - 50*100
    expect(bob.item?.['balance']).toEqual({ N: '15000' }); // 10000 + 50*100

    // Total money in system is preserved
    const aliceBalance = parseInt((alice.item?.['balance'] as any).N, 10);
    const bobBalance = parseInt((bob.item?.['balance'] as any).N, 10);
    expect(aliceBalance + bobBalance).toBe(20000);

    // All 50 ledger entries should exist
    const allLedger: any[] = [];
    let exclusiveStartKey: any;
    do {
      const res = await scan(store, { tableName: 'ledger', limit: 100, exclusiveStartKey });
      allLedger.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);
    expect(allLedger).toHaveLength(50);
  });

  it('inventory reservation — concurrent-like conditional transactions', async () => {
    // 10 products, each with qty=50
    for (let p = 0; p < 10; p++) {
      await putItem(store, {
        tableName: 'inventory',
        item: { productId: { S: `prod${p}` }, warehouseId: { S: 'main' }, qty: { N: '50' } },
      });
    }

    // 200 orders, each reserving 1 unit of a random product
    let successCount = 0;
    let failCount = 0;

    for (let i = 0; i < 200; i++) {
      const productIdx = i % 10;
      try {
        await transactWriteItems(store, {
          transactItems: [
            {
              Update: {
                tableName: 'inventory',
                key: { productId: { S: `prod${productIdx}` }, warehouseId: { S: 'main' } },
                updateExpression: 'SET qty = qty - :one',
                conditionExpression: 'qty > :zero',
                expressionAttributeValues: { ':one': { N: '1' }, ':zero': { N: '0' } },
              },
            },
            {
              Put: {
                tableName: 'orders',
                item: {
                  orderId: { S: `order${i}` },
                  lineItem: { S: `line1` },
                  productId: { S: `prod${productIdx}` },
                },
              },
            },
          ],
        });
        successCount++;
      } catch (e) {
        if (e instanceof TransactionCanceledException) failCount++;
        else throw e;
      }
    }

    // Each product had 50 units, 20 orders per product = all succeed
    expect(successCount).toBe(200);
    expect(failCount).toBe(0);

    // All products should have qty=30 (50-20)
    for (let p = 0; p < 10; p++) {
      const res = await getItem(store, { tableName: 'inventory', key: { productId: { S: `prod${p}` }, warehouseId: { S: 'main' } } });
      expect(res.item?.['qty']).toEqual({ N: '30' });
    }
  });

  it('inventory depletion — transactions start failing when stock runs out', async () => {
    await putItem(store, {
      tableName: 'inventory',
      item: { productId: { S: 'limited' }, warehouseId: { S: 'w1' }, qty: { N: '10' } },
    });

    let successCount = 0;
    for (let i = 0; i < 20; i++) {
      try {
        await transactWriteItems(store, {
          transactItems: [
            {
              Update: {
                tableName: 'inventory',
                key: { productId: { S: 'limited' }, warehouseId: { S: 'w1' } },
                updateExpression: 'SET qty = qty - :one',
                conditionExpression: 'qty > :zero',
                expressionAttributeValues: { ':one': { N: '1' }, ':zero': { N: '0' } },
              },
            },
          ],
        });
        successCount++;
      } catch (e) {
        if (!(e instanceof TransactionCanceledException)) throw e;
      }
    }

    expect(successCount).toBe(10); // Only 10 units available
    const res = await getItem(store, { tableName: 'inventory', key: { productId: { S: 'limited' }, warehouseId: { S: 'w1' } } });
    expect(res.item?.['qty']).toEqual({ N: '0' });
  });
});
