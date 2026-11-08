/**
 * End-to-end HTTP transport for Global Tables.
 *
 * Spins up two HttpServer instances on real ports, configures each to
 * use makeHttpReplicationTransport pointing at the other's URL, and
 * verifies that a PutItem on server A appears on server B via the wire.
 *
 * Closes the loop on Fix 4 — without an inbound endpoint and real HTTP
 * transport, the global-tables wiring would be in-process-only.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { makeHttpReplicationTransport } from '../src/global-tables/HttpReplicationTransport';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';

interface Region {
  store: ItemStore;
  registry: GlobalTablesRegistry;
  server: HttpServer;
  baseUrl: string;
  close: () => Promise<void>;
}

const TOKEN = 'gt-test-admin-token';
const AUTH_JSON = { 'Content-Type': 'application/json', Authorization: `Bearer ${TOKEN}` };

async function startRegion(regionId: string): Promise<Region> {
  const store = new ItemStore();
  store.streams.defaultInitialShards = 1;
  const registry = new GlobalTablesRegistry(store, regionId, (_, endpoint) =>
    makeHttpReplicationTransport(_, endpoint, { timeoutMs: 5_000, authToken: TOKEN }),
  );
  const server = new HttpServer(store, { port: 0, globalTablesRegistry: registry, adminToken: TOKEN });
  await server.start();
  const addr = server.server.address();
  if (!addr || typeof addr === 'string') throw new Error('failed to bind server');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  return {
    store,
    registry,
    server,
    baseUrl,
    close: async () => {
      await registry.stop();
      await server.stop();
    },
  };
}

let regionA: Region;
let regionB: Region;

beforeEach(async () => {
  regionA = await startRegion('us-east-1');
  regionB = await startRegion('eu-west-1');
});

afterEach(async () => {
  await regionA?.close();
  await regionB?.close();
}, 30_000);

describe('Global Tables HTTP transport', () => {
  it('propagates a write from region A to region B via real HTTP', async () => {
    await createTable(regionA.store, { tableName: 'http-gt', hashKey: { name: 'id', type: 'S' } });
    await createTable(regionB.store, { tableName: 'http-gt', hashKey: { name: 'id', type: 'S' } });

    await regionA.registry.createGlobalTable({
      globalTableName: 'http-gt',
      localRegionId: 'us-east-1',
      replicationGroup: [
        { regionName: 'us-east-1' },
        { regionName: 'eu-west-1', endpoint: regionB.baseUrl },
      ],
    });
    await regionB.registry.createGlobalTable({
      globalTableName: 'http-gt',
      localRegionId: 'eu-west-1',
      replicationGroup: [
        { regionName: 'us-east-1', endpoint: regionA.baseUrl },
        { regionName: 'eu-west-1' },
      ],
    });

    await putItem(regionA.store, {
      tableName: 'http-gt',
      item: { id: { S: 'k1' }, data: { S: 'replicated-via-http' } },
    });

    // Poll region B for the replicated item.
    const deadline = Date.now() + 3_000;
    let onB: { id?: { S?: string }; data?: { S?: string } } | undefined;
    while (Date.now() < deadline) {
      onB = regionB.store.get('http-gt', { id: { S: 'k1' } });
      if (onB?.data?.S === 'replicated-via-http') break;
      await new Promise(r => setTimeout(r, 25));
    }
    expect(onB).toBeDefined();
    expect(onB!.data?.S).toBe('replicated-via-http');
  });

  it('inbound endpoint rejects malformed payloads', async () => {
    const res = await fetch(`${regionA.baseUrl}/replication/inbound`, {
      method: 'POST',
      headers: AUTH_JSON,
      body: 'not-json',
    });
    expect(res.status).toBe(400);
    const body = await res.json() as { error: string };
    expect(body.error).toBe('malformed-replication-event');
  });

  it('inbound endpoint returns 404 when global tables are not enabled', async () => {
    const noGtStore = new ItemStore();
    const noGtServer = new HttpServer(noGtStore, { port: 0, adminToken: TOKEN });
    await noGtServer.start();
    const addr = noGtServer.server.address();
    if (!addr || typeof addr === 'string') throw new Error('failed to bind');
    try {
      const res = await fetch(`http://127.0.0.1:${addr.port}/replication/inbound`, {
        method: 'POST',
        headers: AUTH_JSON,
        body: JSON.stringify({ tableName: 'x', mutation: { type: 'put' }, hlcTimestamp: { l: 0, c: 0, nodeId: 'x' }, originRegion: 'x' }),
      });
      expect(res.status).toBe(404);
      const body = await res.json() as { error: string };
      expect(body.error).toBe('global-tables-not-enabled');
    } finally {
      await noGtServer.stop();
    }
  });
});
