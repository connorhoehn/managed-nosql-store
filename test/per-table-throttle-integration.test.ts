/**
 * Per-table backpressure wire-level integration.
 *
 * Verifies that:
 *   1. A saturated `TableA` does NOT block requests for `TableB` (the
 *      noisy-neighbor / starvation property).
 *   2. Over-quota requests receive HTTP 429 with the DDB-shaped
 *      `ProvisionedThroughputExceededException` envelope.
 *   3. Table-less ops (`ListTables`) share the "unknown" bucket and do
 *      not consume per-table quota.
 *   4. Batch / Transact ops acquire per-table slots for every referenced
 *      table.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

let server: HttpServer;
let baseUrl: string;

function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const req = http.request({
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    }, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

beforeAll(async () => {
  server = new HttpServer(undefined, {
    port: 0,
    perTableThrottle: {
      enabled: true,
      // Very low ceilings so the test can drive the throttle deterministically
      // without race conditions on lower-volume runners. The unknown bucket is
      // generous so `ListTables` / `CreateTable` paths don't bottleneck setup.
      defaultMaxInFlight: 2,
      unknownTableMaxInFlight: 64,
    },
  });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
  await ddbPost('CreateTable', {
    TableName: 'tableA',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
  });
  await ddbPost('CreateTable', {
    TableName: 'tableB',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
  });
});

afterAll(async () => { await server.stop(); });

describe('per-table backpressure — wire-level', () => {
  it('over-quota requests receive 429 ProvisionedThroughputExceededException', async () => {
    // Saturate tableA by pre-acquiring its slots manually. We reach in via
    // the test-only `perTableBackpressure` getter rather than racing real
    // requests (deterministic + fast).
    const t = server.perTableBackpressure;
    const a = t.tryAcquire('tableA');
    const b = t.tryAcquire('tableA');
    expect(a.admitted && b.admitted).toBe(true);

    const res = await ddbPost('PutItem', {
      TableName: 'tableA',
      Item: { pk: { S: 'over' } },
    });
    expect(res.status).toBe(429);
    expect(res.data.__type).toBe('ProvisionedThroughputExceededException');

    a.release();
    b.release();
  });

  it('saturating one table does not block another (no noisy-neighbor starvation)', async () => {
    const t = server.perTableBackpressure;
    const a = t.tryAcquire('tableA');
    const b = t.tryAcquire('tableA');
    expect(a.admitted && b.admitted).toBe(true);

    // A request for tableA must be throttled.
    const blocked = await ddbPost('PutItem', {
      TableName: 'tableA',
      Item: { pk: { S: 'starved' } },
    });
    expect(blocked.status).toBe(429);

    // But tableB must keep working.
    const ok = await ddbPost('PutItem', {
      TableName: 'tableB',
      Item: { pk: { S: 'unaffected' } },
    });
    expect(ok.status).toBe(200);

    a.release();
    b.release();
  });

  it('table-less ops (ListTables) do not consume per-table quota', async () => {
    const t = server.perTableBackpressure;
    // Saturate tableA fully.
    const a = t.tryAcquire('tableA');
    const b = t.tryAcquire('tableA');
    expect(a.admitted && b.admitted).toBe(true);

    // ListTables uses the unknown bucket (max 64) so it should still succeed.
    const res = await ddbPost('ListTables', {});
    expect(res.status).toBe(200);
    expect(Array.isArray(res.data.TableNames)).toBe(true);

    a.release();
    b.release();
  });

  it('Batch* acquires a slot per referenced table', async () => {
    // Saturate tableB completely; BatchWriteItem touching {tableA, tableB}
    // must fail on the tableB sub-acquire and roll back the tableA slot.
    const t = server.perTableBackpressure;
    const x = t.tryAcquire('tableB');
    const y = t.tryAcquire('tableB');
    expect(x.admitted && y.admitted).toBe(true);

    const res = await ddbPost('BatchWriteItem', {
      RequestItems: {
        tableA: [{ PutRequest: { Item: { pk: { S: 'batchA' } } } }],
        tableB: [{ PutRequest: { Item: { pk: { S: 'batchB' } } } }],
      },
    });
    expect(res.status).toBe(429);
    // After the multi-acquire rollback, tableA's inFlight must be 0 again
    // so subsequent single-table requests work.
    const snap = t.stats();
    expect(snap.perTable['tableA']?.inFlight ?? 0).toBe(0);

    x.release();
    y.release();
  });
});
