/**
 * CreateTable / UpdateTable → per-table backpressure quota derivation.
 *
 * When a caller creates a table with PROVISIONED billing + ProvisionedThroughput,
 * the per-table throttle ceiling is derived from WCU automatically so noisy-
 * neighbor isolation reflects operator intent without a separate config call.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import { deriveCeilingFromWCU } from '../src/server/PerTableThrottle';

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
      defaultMaxInFlight: 32,
      unknownTableMaxInFlight: 64,
    },
  });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => { await server.stop(); });

describe('deriveCeilingFromWCU — unit', () => {
  it('floors at 64 for low WCU', () => {
    expect(deriveCeilingFromWCU(1, 32)).toBe(64);
    expect(deriveCeilingFromWCU(500, 32)).toBe(64);
  });

  it('scales roughly as ceil(WCU / 10) above the floor', () => {
    expect(deriveCeilingFromWCU(1000, 32)).toBe(100);
    expect(deriveCeilingFromWCU(2500, 32)).toBe(250);
  });

  it('caps at defaultMaxInFlight × 10 to bound runaway provisioning', () => {
    // default=32 → cap=320
    expect(deriveCeilingFromWCU(50_000, 32)).toBe(320);
    expect(deriveCeilingFromWCU(Number.MAX_SAFE_INTEGER, 32)).toBe(320);
  });

  it('returns default when WCU is invalid or zero', () => {
    expect(deriveCeilingFromWCU(0, 32)).toBe(32);
    expect(deriveCeilingFromWCU(NaN, 32)).toBe(32);
    expect(deriveCeilingFromWCU(-1, 32)).toBe(32);
  });
});

describe('CreateTable wires per-table quota from ProvisionedThroughput', () => {
  it('PROVISIONED table with WCU=3000 sets ceiling = 300 (below the safety cap)', async () => {
    // With defaultMaxInFlight=32 the runaway cap is 320; 3000 WCU → ceil/10
    // = 300, which is below cap. WCU>3200 in this config would clamp to 320.
    const res = await ddbPost('CreateTable', {
      TableName: 'qtbl1',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 3000, WriteCapacityUnits: 3000 },
    });
    expect(res.status).toBe(200);
    const stats = server.perTableBackpressure.stats();
    expect(stats.perTable.qtbl1.maxInFlight).toBe(300);
  });

  it('PAY_PER_REQUEST table gets default ceiling (no explicit quota)', async () => {
    await ddbPost('CreateTable', {
      TableName: 'qtbl2',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    // Touch the table once so the slot materializes with the default.
    await ddbPost('PutItem', { TableName: 'qtbl2', Item: { pk: { S: 'x' } } });
    const stats = server.perTableBackpressure.stats();
    expect(stats.perTable.qtbl2.maxInFlight).toBe(32);  // matches defaultMaxInFlight
  });

  it('DeleteTable drops the per-table quota override', async () => {
    await ddbPost('CreateTable', {
      TableName: 'qtbl3',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 1000, WriteCapacityUnits: 1000 },
    });
    expect(server.perTableBackpressure.stats().perTable.qtbl3.maxInFlight).toBe(100);
    await ddbPost('DeleteTable', { TableName: 'qtbl3' });
    // After delete the slot might be gone OR present with default — assert
    // the override is no longer 100.
    const stats = server.perTableBackpressure.stats();
    if (stats.perTable.qtbl3) {
      expect(stats.perTable.qtbl3.maxInFlight).not.toBe(100);
    }
  });
});

describe('UpdateTable resyncs the per-table quota', () => {
  it('changing ProvisionedThroughput updates the ceiling', async () => {
    await ddbPost('CreateTable', {
      TableName: 'qtbl4',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 1000, WriteCapacityUnits: 1000 },
    });
    expect(server.perTableBackpressure.stats().perTable.qtbl4.maxInFlight).toBe(100);

    await ddbPost('UpdateTable', {
      TableName: 'qtbl4',
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 3000, WriteCapacityUnits: 3000 },
    });
    expect(server.perTableBackpressure.stats().perTable.qtbl4.maxInFlight).toBe(300);
  });
});
