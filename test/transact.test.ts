import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { transactWriteItems, transactGetItems } from '../src/operations/transact';
import { TransactionCanceledException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'accounts', hashKey: { name: 'accountId', type: 'S' } });
  await createTable(store, { tableName: 'ledger', hashKey: { name: 'txId', type: 'S' } });

  await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'acc1' }, balance: { N: '1000' }, status: { S: 'active' } } });
  await putItem(store, { tableName: 'accounts', item: { accountId: { S: 'acc2' }, balance: { N: '500' }, status: { S: 'active' } } });
});

describe('TransactWriteItems', () => {
  it('all-or-nothing: all succeed → all writes applied', async () => {
    await transactWriteItems(store, {
      transactItems: [
        { Put: { tableName: 'ledger', item: { txId: { S: 'tx1' }, amount: { N: '100' } } } },
        { Update: {
          tableName: 'accounts',
          key: { accountId: { S: 'acc1' } },
          updateExpression: 'SET balance = balance - :amt',
          expressionAttributeValues: { ':amt': { N: '100' } },
        }},
      ],
    });
    const acc = (await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'acc1' } } })).item;
    expect(acc?.['balance']).toEqual({ N: '900' });
    const tx = (await getItem(store, { tableName: 'ledger', key: { txId: { S: 'tx1' } } })).item;
    expect(tx).toBeDefined();
  });

  it('all-or-nothing: one condition fails → none applied', async () => {
    await expect(async () => await transactWriteItems(store, {
      transactItems: [
        { Put: { tableName: 'ledger', item: { txId: { S: 'tx2' }, amount: { N: '50' } } } },
        { ConditionCheck: {
          tableName: 'accounts',
          key: { accountId: { S: 'acc1' } },
          conditionExpression: 'balance > :min',
          expressionAttributeValues: { ':min': { N: '9999' } }, // will fail
        }},
      ],
    })).rejects.toThrow(TransactionCanceledException);
    // ledger item should NOT have been written
    expect((await getItem(store, { tableName: 'ledger', key: { txId: { S: 'tx2' } } })).item).toBeUndefined();
  });

  it('ConditionCheck passes → transaction proceeds', async () => {
    await transactWriteItems(store, {
      transactItems: [
        { ConditionCheck: {
          tableName: 'accounts',
          key: { accountId: { S: 'acc2' } },
          conditionExpression: 'status = :s',
          expressionAttributeValues: { ':s': { S: 'active' } },
        }},
        { Update: {
          tableName: 'accounts',
          key: { accountId: { S: 'acc1' } },
          updateExpression: 'SET balance = balance + :amt',
          expressionAttributeValues: { ':amt': { N: '200' } },
        }},
      ],
    });
    const acc = (await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'acc1' } } })).item;
    expect(acc?.['balance']).toEqual({ N: '1200' });
  });

  it('TransactCanceledException includes per-item reasons', async () => {
    let err: TransactionCanceledException | undefined;
    try {
      await transactWriteItems(store, {
        transactItems: [
          { ConditionCheck: {
            tableName: 'accounts',
            key: { accountId: { S: 'acc1' } },
            conditionExpression: 'balance > :min',
            expressionAttributeValues: { ':min': { N: '9999' } },
          }},
        ],
      });
    } catch (e) {
      if (e instanceof TransactionCanceledException) err = e;
    }
    expect(err).toBeDefined();
    expect(err!.cancellationReasons[0].Code).toBe('ConditionalCheckFailed');
  });

  it('Delete in transaction removes item', async () => {
    await transactWriteItems(store, {
      transactItems: [
        { Delete: { tableName: 'accounts', key: { accountId: { S: 'acc2' } } } },
      ],
    });
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'acc2' } } })).item).toBeUndefined();
  });

  it('Put with condition succeeds when condition met', async () => {
    await transactWriteItems(store, {
      transactItems: [
        { Put: {
          tableName: 'accounts',
          item: { accountId: { S: 'acc3' }, balance: { N: '0' }, status: { S: 'new' } },
          conditionExpression: 'attribute_not_exists(accountId)',
        }},
      ],
    });
    expect((await getItem(store, { tableName: 'accounts', key: { accountId: { S: 'acc3' } } })).item).toBeDefined();
  });

  it('Put with condition fails when condition not met', async () => {
    await expect(async () => await transactWriteItems(store, {
      transactItems: [
        { Put: {
          tableName: 'accounts',
          item: { accountId: { S: 'acc1' }, balance: { N: '0' }, status: { S: 'new' } },
          conditionExpression: 'attribute_not_exists(accountId)', // acc1 already exists
        }},
      ],
    })).rejects.toThrow(TransactionCanceledException);
  });

  it('CancellationReasons use PascalCase Code/Message (wire shape)', async () => {
    let err: TransactionCanceledException | undefined;
    try {
      await transactWriteItems(store, {
        transactItems: [
          { ConditionCheck: {
            tableName: 'accounts',
            key: { accountId: { S: 'acc1' } },
            conditionExpression: 'balance > :min',
            expressionAttributeValues: { ':min': { N: '9999' } },
          }},
        ],
      });
    } catch (e) {
      if (e instanceof TransactionCanceledException) err = e;
    }
    expect(err).toBeDefined();
    // AWS wire shape: PascalCase Code and Message, NOT lowercase code/message
    const reason = err!.cancellationReasons[0];
    expect(reason).toHaveProperty('Code', 'ConditionalCheckFailed');
    expect(reason).toHaveProperty('Message');
    expect(reason).not.toHaveProperty('code');
    expect(reason).not.toHaveProperty('message');
  });
});

describe('TransactGetItems', () => {
  it('fetches multiple items in order', async () => {
    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'acc1' } } },
        { tableName: 'accounts', key: { accountId: { S: 'acc2' } } },
      ],
    });
    expect(out.responses).toHaveLength(2);
    expect(out.responses[0].item?.['balance']).toEqual({ N: '1000' });
    expect(out.responses[1].item?.['balance']).toEqual({ N: '500' });
  });

  it('missing item returns undefined', async () => {
    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'acc1' } } },
        { tableName: 'accounts', key: { accountId: { S: 'nonexistent' } } },
      ],
    });
    expect(out.responses[0].item).toBeDefined();
    expect(out.responses[1].item).toBeUndefined();
  });

  it('ProjectionExpression limits returned attributes', async () => {
    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'acc1' } }, projectionExpression: 'accountId' },
      ],
    });
    expect(out.responses[0].item?.['accountId']).toBeDefined();
    expect(out.responses[0].item?.['balance']).toBeUndefined();
  });

  it('cross-table get', async () => {
    await putItem(store, { tableName: 'ledger', item: { txId: { S: 'tx99' }, amount: { N: '50' } } });
    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'accounts', key: { accountId: { S: 'acc1' } } },
        { tableName: 'ledger', key: { txId: { S: 'tx99' } } },
      ],
    });
    expect(out.responses[0].item).toBeDefined();
    expect(out.responses[1].item?.['amount']).toEqual({ N: '50' });
  });
});
