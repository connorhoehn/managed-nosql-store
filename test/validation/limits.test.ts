/**
 * Phase E1-E3 acceptance tests: DynamoDB validation limits.
 *
 * Verifies:
 * - E1: Item size > 400KB rejected
 * - E2: Batch limits (BatchWriteItem max 25, BatchGetItem max 100)
 * - E3: TransactWriteItems max 100 items
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { putItem } from '../../src/operations/put-item';
import { batchGetItem, batchWriteItem } from '../../src/operations/batch';
import { transactWriteItems } from '../../src/operations/transact';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/validation-limits';

describe('DynamoDB validation limits (E1-E3)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    store = new DurableItemStore(TEST_DATA_DIR);
    await store.start();

    await store.createTable({
      tableName: 'TestTable',
      hashKey: { name: 'id', type: 'S' },
    });
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('E1: rejects items over 400KB', async () => {
    // Create item > 400KB (use large string attribute)
    const largeData = 'x'.repeat(401 * 1024);

    await expect(
      putItem(store, {
        tableName: 'TestTable',
        item: {
          id: { S: 'oversized' },
          data: { S: largeData },
        },
      })
    ).rejects.toThrow('Item size has exceeded the maximum allowed size of 400 KB');
  });

  it('E1: allows items under 400KB', async () => {
    // Create item ~300KB (should succeed)
    const okData = 'x'.repeat(300 * 1024);

    await expect(
      putItem(store, {
        tableName: 'TestTable',
        item: {
          id: { S: 'ok-size' },
          data: { S: okData },
        },
      })
    ).resolves.not.toThrow();
  });

  it('E2: BatchWriteItem rejects > 25 items', () => {
    const requests = [];
    for (let i = 0; i < 26; i++) {
      requests.push({
        PutRequest: {
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    expect(() =>
      batchWriteItem(store, {
        requestItems: { TestTable: requests },
      })
    ).toThrow('Too many items requested for the BatchWriteItem call');
  });

  it('E2: BatchWriteItem allows <= 25 items', () => {
    const requests = [];
    for (let i = 0; i < 25; i++) {
      requests.push({
        PutRequest: {
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    expect(() =>
      batchWriteItem(store, {
        requestItems: { TestTable: requests },
      })
    ).not.toThrow();
  });

  it('E2: BatchGetItem rejects > 100 keys', () => {
    const keys = [];
    for (let i = 0; i < 101; i++) {
      keys.push({ id: { S: `item-${i}` } });
    }

    expect(() =>
      batchGetItem(store, {
        requestItems: {
          TestTable: { keys },
        },
      })
    ).toThrow('Too many items requested for the BatchGetItem call');
  });

  it('E2: BatchGetItem allows <= 100 keys', () => {
    const keys = [];
    for (let i = 0; i < 100; i++) {
      keys.push({ id: { S: `item-${i}` } });
    }

    expect(() =>
      batchGetItem(store, {
        requestItems: {
          TestTable: { keys },
        },
      })
    ).not.toThrow();
  });

  it('E3: TransactWriteItems rejects > 100 items', () => {
    const transactItems = [];
    for (let i = 0; i < 101; i++) {
      transactItems.push({
        Put: {
          tableName: 'TestTable',
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    expect(() =>
      transactWriteItems(store, { transactItems })
    ).toThrow('Member must have length less than or equal to 100');
  });

  it('E3: TransactWriteItems allows <= 100 items', () => {
    const transactItems = [];
    for (let i = 0; i < 100; i++) {
      transactItems.push({
        Put: {
          tableName: 'TestTable',
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    expect(() =>
      transactWriteItems(store, { transactItems })
    ).not.toThrow();
  });

  it('E2: BatchWriteItem counts items across all tables', async () => {
    // Create second table
    await store.createTable({
      tableName: 'TestTable2',
      hashKey: { name: 'id', type: 'S' },
    });

    // 15 items in TestTable + 11 items in TestTable2 = 26 > 25
    const requests1 = [];
    for (let i = 0; i < 15; i++) {
      requests1.push({
        PutRequest: {
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    const requests2 = [];
    for (let i = 0; i < 11; i++) {
      requests2.push({
        PutRequest: {
          item: { id: { S: `item-${i}` } },
        },
      });
    }

    expect(() =>
      batchWriteItem(store, {
        requestItems: {
          TestTable: requests1,
          TestTable2: requests2,
        },
      })
    ).toThrow('Too many items requested for the BatchWriteItem call');
  });
});
