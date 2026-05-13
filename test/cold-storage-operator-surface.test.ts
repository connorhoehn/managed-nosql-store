/**
 * Operator-facing surface for tiered cold storage — wire-level test.
 *
 * Drives the full env-driven path:
 *   - Set COLD_STORAGE_DATA_DIR / hot-budget / sweep-interval in env.
 *   - Boot an HttpServer; CreateTable auto-enables a cold tier per table.
 *   - dashboard/metrics surfaces the coldStorage block.
 *   - Periodic sweeper evicts hot overflow to cold.
 *   - Reads after eviction round-trip through prefetch.
 *
 * Uses a real on-disk `DiskKVStore` (tmpdir) so we exercise the LSM path
 * rather than a fake. Cleans up its data dir afterwards.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { HttpServer } from '../src/server/HttpServer';

let server: HttpServer;
let baseUrl: string;
let dataDir: string;
const prevEnv: Record<string, string | undefined> = {};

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
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-cold-'));
  // Save and override env. A very tight hot budget so a handful of puts
  // overflows; a fast sweep so we don't have to wait long for eviction.
  for (const k of [
    'COLD_STORAGE_DATA_DIR',
    'COLD_STORAGE_HOT_BUDGET_BYTES',
    'COLD_STORAGE_SWEEP_INTERVAL_MS',
  ]) prevEnv[k] = process.env[k];
  process.env.COLD_STORAGE_DATA_DIR = dataDir;
  process.env.COLD_STORAGE_HOT_BUDGET_BYTES = '128';
  process.env.COLD_STORAGE_SWEEP_INTERVAL_MS = '50';

  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => {
  await server.stop();
  // Restore env.
  for (const [k, v] of Object.entries(prevEnv)) {
    if (v === undefined) delete process.env[k]; else process.env[k] = v;
  }
  // Best-effort cleanup of the tmp tree.
  try { fs.rmSync(dataDir, { recursive: true, force: true }); } catch { /* ignore */ }
});

describe('Cold storage — env-driven operator surface', () => {
  it('CreateTable auto-enables a cold tier visible on the dashboard', async () => {
    const cr = await ddbPost('CreateTable', {
      TableName: 'coldops',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(cr.status).toBe(200);
    expect(server.itemStore.hasColdStorage('coldops')).toBe(true);

    const snap = server.metrics.dashboardSnapshot();
    expect(snap.coldStorage).toBeDefined();
    expect(snap.coldStorage!.perTable.coldops.enabled).toBe(true);
    expect(snap.coldStorage!.perTable.coldops.hotItems).toBe(0);
    expect(snap.coldStorage!.perTable.coldops.hotBytes).toBe(0);
    expect(snap.coldStorage!.perTable.coldops.coldFaultsTotal).toBe(0);
  });

  it('sweeper evicts overflow hot items; reads still round-trip via prefetch', async () => {
    // Push ~10 items, each well above the 128-byte hot budget. Sweeper
    // fires every 50ms.
    for (let i = 0; i < 10; i++) {
      const r = await ddbPost('PutItem', {
        TableName: 'coldops',
        Item: { pk: { S: `key-${i}` }, payload: { S: 'X'.repeat(200) } },
      });
      expect(r.status).toBe(200);
    }
    // Give the sweeper enough time to fire at least twice.
    await new Promise(r => setTimeout(r, 200));

    const snap = server.metrics.dashboardSnapshot();
    // At least one eviction should have happened.
    expect(snap.coldStorage!.evictionsTotal).toBeGreaterThan(0);

    // A previously-written item must still be readable via TransactGetItems
    // (prefetch faults from cold when hot has been evicted).
    const tgi = await ddbPost('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'coldops', Key: { pk: { S: 'key-0' } } } },
      ],
    });
    expect(tgi.status).toBe(200);
    expect(tgi.data.Responses).toHaveLength(1);
    expect(tgi.data.Responses[0].Item).toBeDefined();
    const payload = tgi.data.Responses[0].Item.payload as { S: string };
    expect(payload.S).toBe('X'.repeat(200));
  });

  it('aggregate cold counters appear in the Prometheus registry after activity', async () => {
    // Capture a baseline of the snapshot, then drive eviction + fault
    // activity and assert the counters move.
    await ddbPost('CreateTable', {
      TableName: 'promtbl',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    // Burst writes to trip eviction.
    for (let i = 0; i < 20; i++) {
      await ddbPost('PutItem', {
        TableName: 'promtbl',
        Item: { pk: { S: `kp-${i}` }, payload: { S: 'P'.repeat(200) } },
      });
    }
    // Read one back via TransactGetItems → forces a prefetch cold-fault.
    await new Promise(r => setTimeout(r, 100));
    await ddbPost('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'promtbl', Key: { pk: { S: 'kp-0' } } } },
      ],
    });
    // Trigger a snapshot so syncColdCounters runs.
    server.metrics.dashboardSnapshot();

    const promSnap = server.metrics.snapshot();
    const samples = (promSnap.metrics ?? []) as Array<{ name: string; value: number | unknown }>;
    // Names use the dot-form convention (e.g. `ddb.cold_storage.evictions.total`);
    // the Prometheus exporter mangles dots → underscores at the wire boundary.
    const evictions = samples.find(s => s.name === 'ddb.cold_storage.evictions.total');
    const faults = samples.find(s => s.name === 'ddb.cold_storage.faults.total');
    expect(evictions).toBeDefined();
    expect(faults).toBeDefined();
    // Eviction counter must have moved (burst writes tripped the budget).
    expect(evictions!.value as number).toBeGreaterThan(0);
  });

  it('DeleteTable detaches the cold tier and removes it from the snapshot', async () => {
    await ddbPost('CreateTable', {
      TableName: 'colddrop',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(server.itemStore.hasColdStorage('colddrop')).toBe(true);

    await ddbPost('DeleteTable', { TableName: 'colddrop' });
    expect(server.itemStore.hasColdStorage('colddrop')).toBe(false);
    const snap = server.metrics.dashboardSnapshot();
    expect(snap.coldStorage!.perTable.colddrop).toBeUndefined();
  });
});
