import { describe, it, expect, beforeEach, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { batchGetItem, batchWriteItem } from '../src/operations/batch';
import { dispatch } from '../src/server/handlers';
import { HttpServer } from '../src/server/HttpServer';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  createTable(store, { tableName: 'orders', hashKey: { name: 'orderId', type: 'S' } });

  putItem(store, { tableName: 'users', item: { userId: { S: 'u1' }, name: { S: 'Alice' } } });
  putItem(store, { tableName: 'users', item: { userId: { S: 'u2' }, name: { S: 'Bob' } } });
  putItem(store, { tableName: 'users', item: { userId: { S: 'u3' }, name: { S: 'Carol' } } });
  putItem(store, { tableName: 'orders', item: { orderId: { S: 'o1' }, total: { N: '100' } } });
});

describe('BatchGetItem', () => {
  it('fetches multiple items from one table', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'u2' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(2);
    expect(out.unprocessedKeys).toEqual({});
  });

  it('missing keys are omitted from response', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }, { userId: { S: 'missing' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
  });

  it('fetches from multiple tables', () => {
    const out = batchGetItem(store, {
      requestItems: {
        users: { keys: [{ userId: { S: 'u1' } }] },
        orders: { keys: [{ orderId: { S: 'o1' } }] },
      },
    });
    expect(out.responses['users']).toHaveLength(1);
    expect(out.responses['orders']).toHaveLength(1);
  });

  it('ProjectionExpression limits returned attributes', () => {
    const out = batchGetItem(store, {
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
  it('puts multiple items', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [
          { PutRequest: { item: { userId: { S: 'u4' }, name: { S: 'Dave' } } } },
          { PutRequest: { item: { userId: { S: 'u5' }, name: { S: 'Eve' } } } },
        ],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u4' } } }).item).toBeDefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u5' } } }).item).toBeDefined();
  });

  it('deletes items', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [
          { DeleteRequest: { key: { userId: { S: 'u1' } } } },
          { DeleteRequest: { key: { userId: { S: 'u2' } } } },
        ],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u1' } } }).item).toBeUndefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u2' } } }).item).toBeUndefined();
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u3' } } }).item).toBeDefined();
  });

  it('mixes puts and deletes across tables', () => {
    batchWriteItem(store, {
      requestItems: {
        users: [{ PutRequest: { item: { userId: { S: 'u6' }, name: { S: 'Frank' } } } }],
        orders: [{ DeleteRequest: { key: { orderId: { S: 'o1' } } } }],
      },
    });
    expect(getItem(store, { tableName: 'users', key: { userId: { S: 'u6' } } }).item).toBeDefined();
    expect(getItem(store, { tableName: 'orders', key: { orderId: { S: 'o1' } } }).item).toBeUndefined();
  });

  it('returns empty unprocessedItems', () => {
    const out = batchWriteItem(store, {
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
  beforeEach(() => {
    s = new ItemStore();
    createTable(s, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
  });

  it('all-success response includes UnprocessedItems: {}', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
      RequestItems: {
        users: [{ PutRequest: { Item: { userId: { S: 'a' }, name: { S: 'Alice' } } } }],
      },
    });
    expect(result.status).toBe(200);
    const body = result.body as Record<string, unknown>;
    expect(body).toHaveProperty('UnprocessedItems');
    expect(body.UnprocessedItems).toEqual({});
  });

  it('empty request still returns UnprocessedItems', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchWriteItem', { RequestItems: {} });
    expect(result.status).toBe(200);
    expect((result.body as any).UnprocessedItems).toEqual({});
  });

  it('SDK destructure pattern works on success', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchWriteItem', {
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
  beforeEach(() => {
    s = new ItemStore();
    createTable(s, { tableName: 'users', hashKey: { name: 'userId', type: 'S' } });
    dispatch(s, 'DynamoDB_20120810.PutItem', {
      TableName: 'users',
      Item: { userId: { S: 'u1' }, name: { S: 'Alice' } },
    });
  });

  it('all-success response includes both Responses and UnprocessedKeys', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchGetItem', {
      RequestItems: { users: { Keys: [{ userId: { S: 'u1' } }] } },
    });
    expect(result.status).toBe(200);
    const body = result.body as Record<string, unknown>;
    expect(body).toHaveProperty('Responses');
    expect(body).toHaveProperty('UnprocessedKeys');
    expect(body.UnprocessedKeys).toEqual({});
    expect((body.Responses as any).users).toHaveLength(1);
  });

  it('empty request still returns Responses and UnprocessedKeys', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchGetItem', { RequestItems: {} });
    expect(result.status).toBe(200);
    const body = result.body as any;
    expect(body.Responses).toEqual({});
    expect(body.UnprocessedKeys).toEqual({});
  });

  it('SDK destructure pattern works on success', () => {
    const result = dispatch(s, 'DynamoDB_20120810.BatchGetItem', {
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
