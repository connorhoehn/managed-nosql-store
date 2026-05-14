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
import * as fs from 'fs/promises';
import * as path from 'path';
import * as os from 'os';
import { DurableItemStore } from '../src/store/DurableItemStore';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { makeHttpReplicationTransport } from '../src/global-tables/HttpReplicationTransport';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';

interface Region {
  store: DurableItemStore;
  itemStore: ItemStore;
  registry: GlobalTablesRegistry;
  server: HttpServer;
  baseUrl: string;
  close: () => Promise<void>;
}

async function startRegion(regionId: string, dataDir: string): Promise<Region> {
  const store = new DurableItemStore(dataDir);
  await store.start();
  const itemStore = new ItemStore();
  const registry = new GlobalTablesRegistry(store, regionId, (_, endpoint) =>
    makeHttpReplicationTransport(_, endpoint, { timeoutMs: 5_000 }),
  );
  const server = new HttpServer(itemStore, { port: 0, globalTablesRegistry: registry });
  await server.start();
  // Resolve OS-assigned port after listen completes.
  const addr = server.server.address();
  if (!addr || typeof addr === 'string') throw new Error('failed to bind server');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  return {
    store,
    itemStore,
    registry,
    server,
    baseUrl,
    close: async () => {
      await server.stop();
      await registry.stop();
      await store.stop();
    },
  };
}

let tmpDir: string;
let regionA: Region;
let regionB: Region;

beforeEach(async () => {
  tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'gt-http-test-'));
  regionA = await startRegion('us-east-1', path.join(tmpDir, 'A'));
  regionB = await startRegion('eu-west-1', path.join(tmpDir, 'B'));
});

afterEach(async () => {
  // Order matters: stop registries first to halt the replicator's outbound
  // HTTP fan-out (otherwise the admission stop() can race with in-flight
  // connections and the hook times out).
  await regionA?.registry.stop();
  await regionB?.registry.stop();
  await regionA?.server.stop();
  await regionB?.server.stop();
  await regionA?.store.stop();
  await regionB?.store.stop();
  await fs.rm(tmpDir, { recursive: true, force: true });
}, 30_000);

describe('Global Tables HTTP transport', () => {
  it('propagates a write from region A to region B via real HTTP', async () => {
    // Set up the table on both sides.
    await regionA.store.createTable({ tableName: 'http-gt', hashKey: { name: 'id', type: 'S' } });
    await regionB.store.createTable({ tableName: 'http-gt', hashKey: { name: 'id', type: 'S' } });

    // Register on both registries with the other side's endpoint.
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

    // Write on region A.
    await regionA.store.put('http-gt', {
      id: { S: 'k1' },
      data: { S: 'replicated-via-http' },
    });

    // Poll region B for the replicated record (HTTP transport is async).
    const deadline = Date.now() + 3_000;
    let onB: { id?: { S?: string }; data?: { S?: string } } | undefined;
    while (Date.now() < deadline) {
      onB = await regionB.store.get('http-gt', { id: { S: 'k1' } });
      if (onB?.data?.S === 'replicated-via-http') break;
      await new Promise(r => setTimeout(r, 25));
    }
    expect(onB).toBeDefined();
    expect(onB!.data?.S).toBe('replicated-via-http');
  });

  it('inbound endpoint rejects malformed payloads', async () => {
    const res = await fetch(`${regionA.baseUrl}/replication/inbound`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: 'not-json',
    });
    expect(res.status).toBe(400);
    const body = await res.json() as { error: string };
    expect(body.error).toBe('malformed-replication-event');
  });

  it('inbound endpoint returns 404 when global tables are not enabled', async () => {
    // Start a server WITHOUT a registry.
    const noGtStore = new ItemStore();
    const noGtServer = new HttpServer(noGtStore, { port: 0 });
    await noGtServer.start();
    const addr = noGtServer.server.address();
    if (!addr || typeof addr === 'string') throw new Error('failed to bind');
    try {
      const res = await fetch(`http://127.0.0.1:${addr.port}/replication/inbound`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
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
