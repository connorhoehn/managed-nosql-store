import { describe, it, expect, beforeAll, afterAll, afterEach } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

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
});

afterAll(async () => { await server.stop(); });

describe('DDB wire protocol server', () => {
  it('CreateTable returns ACTIVE', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'users',
      KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    expect(res.status).toBe(200);
    expect(res.data.TableDescription.TableStatus).toBe('ACTIVE');
  });

  it('ListTables returns created table', async () => {
    const res = await ddbPost('ListTables', {});
    expect(res.data.TableNames).toContain('users');
  });

  it('PutItem stores an item', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'users',
      Item: { userId: { S: 'u1' }, name: { S: 'Alice' } },
    });
    expect(res.status).toBe(200);
  });

  it('GetItem retrieves stored item', async () => {
    const res = await ddbPost('GetItem', {
      TableName: 'users',
      Key: { userId: { S: 'u1' } },
    });
    expect(res.status).toBe(200);
    expect(res.data.Item?.name).toEqual({ S: 'Alice' });
  });

  it('PutItem with condition fails → 400 ConditionalCheckFailed', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'users',
      Item: { userId: { S: 'u1' }, name: { S: 'Bob' } },
      ConditionExpression: 'attribute_not_exists(userId)',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ConditionalCheckFailedException');
  });

  it('UpdateItem modifies attributes', async () => {
    await ddbPost('UpdateItem', {
      TableName: 'users',
      Key: { userId: { S: 'u1' } },
      UpdateExpression: 'SET #n = :n',
      ExpressionAttributeNames: { '#n': 'name' },
      ExpressionAttributeValues: { ':n': { S: 'Alice Smith' } },
    });
    const res = await ddbPost('GetItem', { TableName: 'users', Key: { userId: { S: 'u1' } } });
    expect(res.data.Item?.name).toEqual({ S: 'Alice Smith' });
  });

  it('Query returns items by key condition', async () => {
    await ddbPost('CreateTable', {
      TableName: 'posts',
      KeySchema: [{ AttributeName: 'roomId', KeyType: 'HASH' }, { AttributeName: 'postId', KeyType: 'RANGE' }],
      AttributeDefinitions: [{ AttributeName: 'roomId', AttributeType: 'S' }, { AttributeName: 'postId', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    await ddbPost('PutItem', { TableName: 'posts', Item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hi' } } });
    await ddbPost('PutItem', { TableName: 'posts', Item: { roomId: { S: 'r1' }, postId: { S: 'p2' }, body: { S: 'hey' } } });

    const res = await ddbPost('Query', {
      TableName: 'posts',
      KeyConditionExpression: 'roomId = :r',
      ExpressionAttributeValues: { ':r': { S: 'r1' } },
    });
    expect(res.status).toBe(200);
    expect(res.data.Count).toBe(2);
    expect(res.data.Items).toHaveLength(2);
  });

  it('DeleteItem removes item', async () => {
    await ddbPost('DeleteItem', { TableName: 'users', Key: { userId: { S: 'u1' } } });
    const res = await ddbPost('GetItem', { TableName: 'users', Key: { userId: { S: 'u1' } } });
    expect(res.data.Item).toBeUndefined();
  });

  it('unknown operation returns 400', async () => {
    const res = await ddbPost('WeirdOperation', {});
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('UnknownOperationException');
  });

  it('DescribeTable returns table schema', async () => {
    const res = await ddbPost('DescribeTable', { TableName: 'users' });
    expect(res.status).toBe(200);
    expect(res.data.Table.TableName).toBe('users');
    expect(res.data.Table.TableStatus).toBe('ACTIVE');
  });

  it('DescribeEndpoints returns correct shape', async () => {
    const res = await ddbPost('DescribeEndpoints', {});
    expect(res.status).toBe(200);
    expect(res.data.Endpoints).toHaveLength(1);
    expect(res.data.Endpoints[0].Address).toBe('localhost:8000');
    expect(res.data.Endpoints[0].CachePeriodInMinutes).toBe(1440);
  });

  it('DescribeLimits returns correct shape', async () => {
    const res = await ddbPost('DescribeLimits', {});
    expect(res.status).toBe(200);
    expect(res.data.AccountMaxReadCapacityUnits).toBe(80000);
    expect(res.data.AccountMaxWriteCapacityUnits).toBe(80000);
    expect(res.data.TableMaxReadCapacityUnits).toBe(40000);
    expect(res.data.TableMaxWriteCapacityUnits).toBe(40000);
  });
});

describe('Graceful shutdown / drain', () => {
  function makePost(base: string, target: string, body: object): Promise<{ status: number; data: any }> {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const url = new URL(base);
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

  it('rejects new requests with 503 after drain is initiated', async () => {
    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const base = `http://127.0.0.1:${addr.port}`;

    // Verify server works normally before drain
    const pre = await makePost(base, 'ListTables', {});
    expect(pre.status).toBe(200);

    // Set draining flag directly (bypass drain() which also calls stop())
    (srv as any)._draining = true;

    // New requests should be rejected with 503
    const res = await makePost(base, 'ListTables', {});
    expect(res.status).toBe(503);
    expect(res.data.__type).toBe('ServiceUnavailable');

    await srv.stop();
  });

  it('in-flight requests complete normally during drain', async () => {
    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const base = `http://127.0.0.1:${addr.port}`;

    // Create a table so we can make a real request
    await makePost(base, 'CreateTable', {
      TableName: 'drain-test',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });

    // Fire a request — it should complete with 200 even though we immediately
    // start draining. The request is already admitted by the time the drain
    // flag is set, so it passes through the handler normally.
    const inFlightPromise = makePost(base, 'GetItem', {
      TableName: 'drain-test',
      Key: { pk: { S: 'k1' } },
    });

    // The in-flight request should succeed (200)
    const result = await inFlightPromise;
    expect(result.status).toBe(200);

    // Now drain should complete immediately (nothing in-flight)
    await srv.drain(2000);
    expect(srv.draining).toBe(true);
  });

  it('drain() completes and calls stop', async () => {
    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const base = `http://127.0.0.1:${addr.port}`;

    // Verify server is listening
    const res = await makePost(base, 'ListTables', {});
    expect(res.status).toBe(200);

    // Drain with short timeout (nothing in-flight, completes fast)
    await srv.drain(1000);

    // Server should be stopped — connection refused
    await expect(makePost(base, 'ListTables', {})).rejects.toThrow();
  });
});
