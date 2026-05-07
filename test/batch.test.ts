import { describe, it, expect, beforeEach, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { batchGetItem, batchWriteItem, WriteCapacityChecker } from '../src/operations/batch';
import { dispatch } from '../src/server/handlers';
import { HttpServer } from '../src/server/HttpServer';
import { CapacityManager } from '../src/capacity';
import { ProvisionedThroughputExceededException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  await createTable(store, { tableName: 'orders', hashKey: { name: 'orderId', type: 'S' } });

  await putItem(store, { tableName: 'users', item: { userId: { S: 'u1' }, name: { S: 'Alice' } } });
  await putItem(store, { tableName: 'users', item: { userId: { S: 'u2' }, name: { S: 'Bob' } } });
  await putItem(store, { tableName: 'users', item: { userId: { S: 'u3' }, name: { S: 'Carol' } } });
  await putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, total: { N: '100' } } });
});

describe('BatchGetItem', () => {
  it('fetches multiple items from one table', async () => {
    const out = await batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'u2' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(2);
    expect(out.unprocessedKeys).toEqual({});
  });

  it('missing keys are omitted from response', async () => {
    const out = await batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'missing' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
  });

  it('fetches from multiple tables', async () => {
    const out = await batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }] },
        orders: { keys: [{ orderId: { S: 'o1' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
    expect(out.responses['orders']).toHaveLength(1);
  });

  it('ProjectionExpression limits returned attributes', async () => {
    const out = await batchGetItem(store, {
      requestItems: {
        users: {
          keys: [{ userId: { S: 'u1' } }],
          projectionExpression: 'userId',
        },
      },
    });
    expect(out.responses['users'][0]['name']).toBeUndefined();
    expect(out.responses['users'][0]['userId']).toBeDefined();
  });
});

describe('BatchWriteItem', () => {
  it('puts multiple items', async () => {
    await batchWriteItem(store, {
      requestItems: {
        users: [
          { PutRequest: { item: { userId: { S: 'u4' }, name: { S: 'Dave' } } } },
          { PutRequest: { item: { userId: { S: 'u5' }, name: { S: 'Eve' } } } },
        ],
      },
    });
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u4' } } })).item).toBeDefined();
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u5' } } })).item).toBeDefined();
  });

  it('deletes items', async () => {
    await batchWriteItem(store, {
      requestItems: {
        users: [
          { DeleteRequest: { key: { userId: { S: 'u1' } } } },
          { DeleteRequest: { key: { userId: { S: 'u2' } } } },
        ],
      },
    });
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u1' } } })).item).toBeUndefined();
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u2' } } })).item).toBeUndefined();
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u3' } } })).item).toBeDefined();
  });

  it('mixes puts and deletes across tables', async () => {
    await batchWriteItem(store, {
      requestItems: {
        users: [{ PutRequest: { item: { userId: { S: 'u6' }, name: { S: 'Frank' } } } }],
        orders: [{ DeleteRequest: { key: { orderId: { S: 'o1' } } } }],
      },
    });
    expect((await getItem(store, { tableName: 'users', key: { userId: { S: 'u6' } } })).item).toBeDefined();
    expect((await getItem(store, { tableName: 'orders', key: { orderId: { S: 'o1' } } })).item).toBeUndefined();
  });

  it('returns empty unprocessedItems', async () => {
    const out = await batchWriteItem(store, {
      requestItems: {
        users: [{ PutRequest: { item: { userId: { S: 'u7' }, name: { S: 'Grace' } } } }],
      },
    });
    expect(out.unprocessedItems).toEqual({});
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DDB wire-protocol shape regression tests.
//
// Per the DynamoDB API contract:
//   * BatchWriteItem responses ALWAYS include `UnprocessedItems` (empty `{}`
//     on success).
//   * BatchGetItem responses ALWAYS include `Responses` and `UnprocessedKeys`
//     (both `{}` on success when there are no items).
//
// SDK consumers (e.g. websocket-gateway) destructure these fields directly:
//   `const { UnprocessedItems } = await ddb.batchWrite(...)`
// Returning `undefined` breaks them at runtime — the bug fixed here.
// ─────────────────────────────────────────────────────────────────────────────

describe('BatchWriteItem wire shape (handler dispatch)', () => {
  let s: ItemStore;
  beforeEach(async () => {
    s = new ItemStore();
    await createTable(s, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  });

  it('all-success response includes UnprocessedItems: {}', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: {
        users: [{ PutRequest: { Item: { userId: { S: 'a' }, name: { S: 'Alice' } } } }],
      },
    });
    expect(result.status).toBe(200);
    const body = result.body as Record<string, unknown>;
    expect(body).toHaveProperty('UnprocessedItems');
    expect(body.UnprocessedItems).toEqual({});
  });

  it('empty request still returns UnprocessedItems', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', { RequestItems: {} });
    expect(result.status).toBe(200);
    expect((result.body as any).UnprocessedItems).toEqual({});
  });

  it('SDK destructure pattern works on success', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: {
        users: [
          { PutRequest: { Item: { userId: { S: 'b' }, name: { S: 'Bob' } } } },
          { DeleteRequest: { Key: { userId: { S: 'a' } } } },
        ],
      },
    });
    // Mimic websocket-gateway: const { UnprocessedItems } = response
    const { UnprocessedItems } = result.body as { UnprocessedItems: Record<string, unknown> };
    expect(UnprocessedItems).toBeDefined();
    expect(typeof UnprocessedItems).toBe('object');
    expect(Object.keys(UnprocessedItems)).toHaveLength(0);
  });
});

describe('BatchGetItem wire shape (handler dispatch)', () => {
  let s: ItemStore;
  beforeEach(async () => {
    s = new ItemStore();
    await createTable(s, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
    await dispatch(s, 'DynamoDB_20120810.PutItem', {
      TableName: 'users',
      Item: { userId: { S: 'u1' }, name: { S: 'Alice' } },
    });
  });

  it('all-success response includes both Responses and UnprocessedKeys', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchGetItem', {
      RequestItems: { users: { Keys: [{ userId: { S: 'u1' } }] } },
    });
    expect(result.status).toBe(200);
    const body = result.body as Record<string, unknown>;
    expect(body).toHaveProperty('Responses');
    expect(body).toHaveProperty('UnprocessedKeys');
    expect(body.UnprocessedKeys).toEqual({});
    expect((body.Responses as any).users).toHaveLength(1);
  });

  it('empty request still returns Responses and UnprocessedKeys', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchGetItem', { RequestItems: {} });
    expect(result.status).toBe(200);
    const body = result.body as any;
    expect(body.Responses).toEqual({});
    expect(body.UnprocessedKeys).toEqual({});
  });

  it('SDK destructure pattern works on success', async () => {
    const result = await dispatch(s, 'DynamoDB_20120810.BatchGetItem', {
      RequestItems: { users: { Keys: [{ userId: { S: 'u1' } }] } },
    });
    const { Responses, UnprocessedKeys } = result.body as {
      Responses: Record<string, unknown[]>;
      UnprocessedKeys: Record<string, unknown>;
    };
    expect(Responses).toBeDefined();
    expect(UnprocessedKeys).toBeDefined();
    expect(Object.keys(UnprocessedKeys)).toHaveLength(0);
  });
});

describe('Batch wire shape over HTTP (end-to-end)', () => {
  let server: HttpServer;
  let baseUrl: string;

  function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const url = new URL(baseUrl);
      const options: http.RequestOptions = {
        hostname: url.hostname,
        port: parseInt(url.port),
        path: '/',
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(payload),
        },
      };
      const req = http.request(options, res => {
        let raw = '';
        res.on('data', d => { raw += d; });
        res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
      });
      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  }

  beforeAll(async () => {
    server = new HttpServer(undefined, { port: 0 });
    await server.start();
    const addr = (server as any).server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
    await ddbPost('CreateTable', {
      TableName: 'wire_users',
      KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
  });

  afterAll(async () => { await server.stop(); });

  it('BatchWriteItem over HTTP returns UnprocessedItems on success', async () => {
    const res = await ddbPost('BatchWriteItem', {
      RequestItems: {
        wire_users: [
          { PutRequest: { Item: { userId: { S: 'w1' }, name: { S: 'Wendy' } } } },
        ],
      },
    });
    expect(res.status).toBe(200);
    expect(res.data).toHaveProperty('UnprocessedItems');
    expect(res.data.UnprocessedItems).toEqual({});
  });

  it('BatchGetItem over HTTP returns Responses and UnprocessedKeys on success', async () => {
    const res = await ddbPost('BatchGetItem', {
      RequestItems: { wire_users: { Keys: [{ userId: { S: 'w1' } }] } },
    });
    expect(res.status).toBe(200);
    expect(res.data).toHaveProperty('Responses');
    expect(res.data).toHaveProperty('UnprocessedKeys');
    expect(res.data.UnprocessedKeys).toEqual({});
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Partial failure / throttling tests for BatchWriteItem
// ─────────────────────────────────────────────────────────────────────────────

describe('BatchWriteItem partial failure (capacity throttling)', () => {
  let s: ItemStore;

  beforeEach(async () => {
    s = new ItemStore();
    await createTable(s, { tableName: 'throttled', hashKey: { name: 'pk', type: 'S' } });
  });

  it('returns throttled items in unprocessedItems at the operation level', async () => {
    // Capacity checker that throttles after 2 items
    let callCount = 0;
    const checker: WriteCapacityChecker = () => {
      callCount++;
      if (callCount > 2) {
        throw new ProvisionedThroughputExceededException();
      }
    };

    const out = batchWriteItem(s, {
      requestItems: {
        throttled: [
          { PutRequest: { item: { pk: { S: 'a' } } } },
          { PutRequest: { item: { pk: { S: 'b' } } } },
          { PutRequest: { item: { pk: { S: 'c' } } } },
          { PutRequest: { item: { pk: { S: 'd' } } } },
        ],
      },
    }, checker);

    // First 2 items succeed, items 3 and 4 are unprocessed
    expect(out.unprocessedItems['throttled']).toHaveLength(2);
    expect(out.unprocessedItems['throttled'][0]).toEqual({ PutRequest: { item: { pk: { S: 'c' } } } });
    expect(out.unprocessedItems['throttled'][1]).toEqual({ PutRequest: { item: { pk: { S: 'd' } } } });

    // Items a and b were written
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'a' } } })).item).toBeDefined();
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'b' } } })).item).toBeDefined();
    // Items c and d were NOT written
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'c' } } })).item).toBeUndefined();
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'd' } } })).item).toBeUndefined();
  });

  it('items after first throttle all appear in UnprocessedItems', async () => {
    // Throttle on the very first item
    const checker: WriteCapacityChecker = () => {
      throw new ProvisionedThroughputExceededException();
    };

    const out = batchWriteItem(s, {
      requestItems: {
        throttled: [
          { PutRequest: { item: { pk: { S: 'x' } } } },
          { PutRequest: { item: { pk: { S: 'y' } } } },
          { DeleteRequest: { key: { pk: { S: 'z' } } } },
        ],
      },
    }, checker);

    // All 3 items unprocessed
    expect(out.unprocessedItems['throttled']).toHaveLength(3);
    // No items were written
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'x' } } })).item).toBeUndefined();
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'y' } } })).item).toBeUndefined();
  });

  it('under no throttling, unprocessedItems is empty {}', async () => {
    const out = batchWriteItem(s, {
      requestItems: {
        throttled: [
          { PutRequest: { item: { pk: { S: 'a' } } } },
          { PutRequest: { item: { pk: { S: 'b' } } } },
        ],
      },
    });

    expect(out.unprocessedItems).toEqual({});
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'a' } } })).item).toBeDefined();
    expect((await getItem(s, { tableName: 'throttled', key: { pk: { S: 'b' } } })).item).toBeDefined();
  });
});

describe('BatchWriteItem partial failure via dispatch (handler-level)', () => {
  let s: ItemStore;
  let cm: CapacityManager;

  beforeEach(async () => {
    s = new ItemStore();
    // Create table with very low provisioned capacity (1 WCU).
    // All items share the same partition key 'shared' so they use one token bucket.
    // With 1 WCU and burst of 300s, initial tokens = 300.
    await createTable(s, {
      tableName: 'limited',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });
    cm = new CapacityManager();
    cm.registerTable('limited', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 1 },
    });
  });

  it('batch with items exceeding capacity returns partial results + UnprocessedItems', async () => {
    // Drain the burst capacity for partition key '{"S":"shared"}'.
    // extractPartitionKeyString uses JSON.stringify on the attribute value.
    // Initial burst = 1 WCU * 300 seconds = 300 tokens.
    // Drain them all (each consumes 1 WCU).
    const pkString = JSON.stringify({ S: 'shared' });
    for (let i = 0; i < 300; i++) {
      try {
        cm.consumeWrite('limited', pkString, 100);
      } catch {
        break;
      }
    }

    // Now submit a batch of 5 items all in the 'shared' partition.
    // Each costs 1 WCU. Capacity should be exhausted so at least some fail.
    const items = Array.from({ length: 5 }, (_, i) => ({
      PutRequest: { Item: { pk: { S: 'shared' }, sk: { S: `item${i}` } } },
    }));

    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: { limited: items },
    }, cm);

    expect(result.status).toBe(200);
    const body = result.body as any;
    expect(body).toHaveProperty('UnprocessedItems');
    // At least some items should be unprocessed since capacity is exhausted
    expect(Object.keys(body.UnprocessedItems).length).toBeGreaterThan(0);
    expect(body.UnprocessedItems['limited'].length).toBeGreaterThan(0);

    // Verify wire format: each unprocessed item has PutRequest.Item (not .item)
    for (const req of body.UnprocessedItems['limited']) {
      expect(req).toHaveProperty('PutRequest');
      expect(req.PutRequest).toHaveProperty('Item');
      expect(req.PutRequest.Item).toHaveProperty('pk');
    }
  });

  it('no throttling returns empty UnprocessedItems', async () => {
    // With fresh burst capacity (300 WCU), 2 items should succeed easily
    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: {
        limited: [
          { PutRequest: { Item: { pk: { S: 'shared' }, sk: { S: 'ok1' } } } },
          { PutRequest: { Item: { pk: { S: 'shared' }, sk: { S: 'ok2' } } } },
        ],
      },
    }, cm);

    expect(result.status).toBe(200);
    const body = result.body as any;
    expect(body.UnprocessedItems).toEqual({});
  });

  it('UnprocessedItems wire format matches DDB spec', async () => {
    // Drain all capacity for 'shared' partition
    const pkString = JSON.stringify({ S: 'shared' });
    for (let i = 0; i < 300; i++) {
      try {
        cm.consumeWrite('limited', pkString, 100);
      } catch {
        break;
      }
    }

    const result = await dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: {
        limited: [
          { PutRequest: { Item: { pk: { S: 'shared' }, sk: { S: 'p1' }, val: { N: '42' } } } },
          { DeleteRequest: { Key: { pk: { S: 'shared' }, sk: { S: 'del1' } } } },
        ],
      },
    }, cm);

    expect(result.status).toBe(200);
    const body = result.body as any;
    const unprocessed = body.UnprocessedItems['limited'];
    expect(unprocessed).toBeDefined();
    expect(unprocessed.length).toBeGreaterThan(0);

    // Each item should be in DDB wire format
    for (const req of unprocessed) {
      if (req.PutRequest) {
        expect(req.PutRequest).toHaveProperty('Item');
        expect(req.PutRequest).not.toHaveProperty('item');
      }
      if (req.DeleteRequest) {
        expect(req.DeleteRequest).toHaveProperty('Key');
        expect(req.DeleteRequest).not.toHaveProperty('key');
      }
    }
  });
});
