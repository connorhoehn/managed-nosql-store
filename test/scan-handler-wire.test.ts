/**
 * Regression tests for the Scan HTTP handler (parity gap #1, 2026-05-06).
 *
 * Before the fix, src/server/handlers.ts:handleScan called store.scan() directly,
 * silently dropping Limit, ExclusiveStartKey, Segment, TotalSegments,
 * ProjectionExpression, and never emitting LastEvaluatedKey. These tests
 * confirm the handler now wires the full ScanInput through to operations/scan.ts.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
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

const TABLE = 'scan_wire_items';

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => { await server.stop(); });

beforeEach(async () => {
  // Tear down (best-effort) and re-create to give every test a fresh 20-item table.
  await ddbPost('DeleteTable', { TableName: TABLE }).catch(() => undefined);
  const created = await ddbPost('CreateTable', {
    TableName: TABLE,
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  });
  expect(created.status).toBe(200);
  for (let i = 0; i < 20; i++) {
    const id = `item-${String(i).padStart(2, '0')}`;
    const r = await ddbPost('PutItem', {
      TableName: TABLE,
      Item: {
        pk: { S: id },
        cat: { S: i % 2 === 0 ? 'even' : 'odd' },
        n: { N: String(i) },
        payload: { S: `payload-${id}` },
      },
    });
    expect(r.status).toBe(200);
  }
});

describe('Scan HTTP handler — wire protocol regression (parity gap #1)', () => {
  it('Limit=5 returns 5 items and a LastEvaluatedKey', async () => {
    const res = await ddbPost('Scan', { TableName: TABLE, Limit: 5 });
    expect(res.status).toBe(200);
    expect(res.data.Items).toHaveLength(5);
    expect(res.data.Count).toBe(5);
    expect(res.data.ScannedCount).toBe(5);
    expect(res.data.LastEvaluatedKey).toBeDefined();
    expect(res.data.LastEvaluatedKey.pk).toBeDefined();
  });

  it('ExclusiveStartKey from previous response resumes correctly', async () => {
    const first = await ddbPost('Scan', { TableName: TABLE, Limit: 5 });
    expect(first.data.LastEvaluatedKey).toBeDefined();
    const firstPks = new Set<string>((first.data.Items as any[]).map(i => i.pk.S));

    const second = await ddbPost('Scan', {
      TableName: TABLE,
      Limit: 5,
      ExclusiveStartKey: first.data.LastEvaluatedKey,
    });
    expect(second.status).toBe(200);
    expect(second.data.Items).toHaveLength(5);
    // No overlap with the first page.
    for (const item of second.data.Items as any[]) {
      expect(firstPks.has(item.pk.S)).toBe(false);
    }
    expect(second.data.LastEvaluatedKey).toBeDefined();
  });

  it('ProjectionExpression returns only the projected attributes', async () => {
    const res = await ddbPost('Scan', {
      TableName: TABLE,
      ProjectionExpression: 'pk, cat',
    });
    expect(res.status).toBe(200);
    expect(res.data.Items).toHaveLength(20);
    for (const item of res.data.Items as any[]) {
      expect(Object.keys(item).sort()).toEqual(['cat', 'pk']);
      expect(item.n).toBeUndefined();
      expect(item.payload).toBeUndefined();
    }
  });

  it('Segment=0/TotalSegments=2 returns a parallel-scan partition', async () => {
    const seg0 = await ddbPost('Scan', { TableName: TABLE, Segment: 0, TotalSegments: 2 });
    const seg1 = await ddbPost('Scan', { TableName: TABLE, Segment: 1, TotalSegments: 2 });
    expect(seg0.status).toBe(200);
    expect(seg1.status).toBe(200);

    // Each segment must be a strict subset of the table and the union must cover it,
    // with no overlap between segments.
    const pks0 = new Set<string>((seg0.data.Items as any[]).map(i => i.pk.S));
    const pks1 = new Set<string>((seg1.data.Items as any[]).map(i => i.pk.S));
    expect(pks0.size + pks1.size).toBe(20);
    for (const k of pks0) expect(pks1.has(k)).toBe(false);
    // Segments are assigned by a hash of the key: both get a share, not exactly half.
    expect(pks0.size).toBeGreaterThan(0);
    expect(pks1.size).toBeGreaterThan(0);
  });

  it('FilterExpression applies post-scan and ScannedCount reports the pre-filter total', async () => {
    const res = await ddbPost('Scan', {
      TableName: TABLE,
      FilterExpression: 'cat = :c',
      ExpressionAttributeValues: { ':c': { S: 'even' } },
    });
    expect(res.status).toBe(200);
    expect(res.data.Items).toHaveLength(10);
    expect(res.data.Count).toBe(10);
    expect(res.data.ScannedCount).toBe(20);
    for (const item of res.data.Items as any[]) {
      expect(item.cat).toEqual({ S: 'even' });
    }
  });
});
