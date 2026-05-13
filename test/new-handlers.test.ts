import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';
import { CrossPartitionTransactionCoordinator } from '../src/cluster/CrossPartitionTransaction';

// ─── Test Helpers ────────────────────────────────────────────────────────────

let server: HttpServer;
let baseUrl: string;
let store: ItemStore;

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

// ─── Gap 1: Global Tables ────────────────────────────────────────────────────
describe('Cross-Partition TransactWriteItems', () => {
  let cpServer: HttpServer;
  let cpBaseUrl: string;

  beforeAll(async () => {
    const cpStore = new ItemStore();
    const coordinator = new CrossPartitionTransactionCoordinator(cpStore);

    cpServer = new HttpServer(cpStore, {
      port: 0,
      crossPartitionCoordinator: coordinator,
    });
    await cpServer.start();
    const addr = (cpServer as any).server.address();
    cpBaseUrl = `http://127.0.0.1:${addr.port}`;

    // Create two tables for cross-partition testing
    await ddbPostTo(cpBaseUrl, 'CreateTable', {
      TableName: 'orders',
      KeySchema: [{ AttributeName: 'orderId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'orderId', AttributeType: 'S' }],
    });
    await ddbPostTo(cpBaseUrl, 'CreateTable', {
      TableName: 'inventory',
      KeySchema: [{ AttributeName: 'productId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'productId', AttributeType: 'S' }],
    });

    // Pre-populate inventory
    await ddbPostTo(cpBaseUrl, 'PutItem', {
      TableName: 'inventory',
      Item: { productId: { S: 'prod-1' }, quantity: { N: '100' } },
    });
  });

  afterAll(async () => { await cpServer.stop(); });

  function ddbPostTo(url: string, target: string, body: object): Promise<{ status: number; data: any }> {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const parsedUrl = new URL(url);
      const options: http.RequestOptions = {
        hostname: parsedUrl.hostname,
        port: parseInt(parsedUrl.port),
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

  it('TransactWriteItems across multiple tables succeeds', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-1' }, product: { S: 'prod-1' }, qty: { N: '5' } },
          },
        },
        {
          Update: {
            TableName: 'inventory',
            Key: { productId: { S: 'prod-1' } },
            UpdateExpression: 'SET quantity = quantity - :dec',
            ExpressionAttributeValues: { ':dec': { N: '5' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);

    // Verify both writes applied
    const orderRes = await ddbPostTo(cpBaseUrl, 'GetItem', {
      TableName: 'orders',
      Key: { orderId: { S: 'order-1' } },
    });
    expect(orderRes.data.Item.orderId).toEqual({ S: 'order-1' });

    const invRes = await ddbPostTo(cpBaseUrl, 'GetItem', {
      TableName: 'inventory',
      Key: { productId: { S: 'prod-1' } },
    });
    expect(invRes.data.Item.quantity).toEqual({ N: '95' });
  });

  it('TransactWriteItems with condition check works across partitions', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          ConditionCheck: {
            TableName: 'inventory',
            Key: { productId: { S: 'prod-1' } },
            ConditionExpression: 'quantity > :min',
            ExpressionAttributeValues: { ':min': { N: '0' } },
          },
        },
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-2' }, product: { S: 'prod-1' }, qty: { N: '1' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);
  });

  it('Single-partition transaction still works normally', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-3' }, product: { S: 'prod-2' }, qty: { N: '1' } },
          },
        },
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-4' }, product: { S: 'prod-3' }, qty: { N: '2' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);
  });
});


describe('CrossPartitionTransactionCoordinator unit tests', () => {
  it('detects single-partition transactions', () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'tbl', hashKey: { name: 'pk', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    const items = [
      { Put: { tableName: 'tbl', item: { pk: { S: 'a' }, val: { N: '1' } } } },
      { Put: { tableName: 'tbl', item: { pk: { S: 'a' }, val: { N: '2' } } } },
    ] as any[];

    expect(coord.needsCrossPartition(items)).toBe(false);
  });

  it('detects cross-partition transactions', () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'tbl1', hashKey: { name: 'pk', type: 'S' } });
    s.createTable({ tableName: 'tbl2', hashKey: { name: 'id', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    const items = [
      { Put: { tableName: 'tbl1', item: { pk: { S: 'a' } } } },
      { Put: { tableName: 'tbl2', item: { id: { S: 'b' } } } },
    ] as any[];

    expect(coord.needsCrossPartition(items)).toBe(true);
  });

  it('executes cross-partition transaction successfully', async () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'A', hashKey: { name: 'id', type: 'S' } });
    s.createTable({ tableName: 'B', hashKey: { name: 'id', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    await coord.execute([
      { Put: { tableName: 'A', item: { id: { S: '1' }, x: { N: '10' } } } },
      { Put: { tableName: 'B', item: { id: { S: '2' }, y: { N: '20' } } } },
    ]);

    expect(s.get('A', { id: { S: '1' } })).toMatchObject({ id: { S: '1' }, x: { N: '10' } });
    expect(s.get('B', { id: { S: '2' } })).toMatchObject({ id: { S: '2' }, y: { N: '20' } });
  });
});
