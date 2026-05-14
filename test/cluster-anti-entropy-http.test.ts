/**
 * HTTP-backed anti-entropy acceptance tests. Validates the
 * `HttpMerkleTransport` + `HttpAntiEntropyServer` adoption from
 * distributed-core (handoff #361) end-to-end:
 *
 *   1. Plain client/server round-trip via the wire format.
 *   2. Divergence is repaired across the wire (the production path).
 *   3. Per-call timeouts surface `MerkleTransportTimeoutError`.
 *   4. Non-2xx responses surface `MerkleTransportError` with HTTP status.
 *
 * In-process callback tests live in `cluster-anti-entropy.test.ts`; this
 * suite exists to lock down the HTTP path so we don't regress the new
 * production wiring.
 */
import { describe, it, expect } from 'vitest';
import { createServer, type Server } from 'http';
import { AddressInfo } from 'net';
import {
  HttpMerkleTransport,
  MerkleTransportError,
  MerkleTransportTimeoutError,
} from 'distributed-core/dist/cluster/antientropy/HttpMerkleTransport';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { HttpAntiEntropyServer } from '../src/cluster/antientropy';
import type { Item } from '../src/types';

const NODES = ['node-0', 'node-1', 'node-2'];

async function withListener(
  handler: (req: any, res: any) => void,
): Promise<{ server: Server; port: number; close: () => Promise<void> }> {
  const server = createServer(handler);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
  const addr = server.address() as AddressInfo;
  return {
    server,
    port: addr.port,
    close: () =>
      new Promise<void>((res, rej) =>
        server.close((err) => (err ? rej(err) : res())),
      ),
  };
}

describe('Anti-entropy HTTP transport (handoff #361)', () => {
  it('client/server round-trip: subtree + values over the wire', async () => {
    // Spin up an HttpAntiEntropyServer in front of a populated ItemStore.
    const store = new ItemStore();
    await createTable(store, {
      tableName: 'rt',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });
    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'rt',
        item: { pk: { S: `k-${i}` }, sk: { S: 'x' }, v: { N: String(i) } },
      });
    }
    const aes = new HttpAntiEntropyServer({ store });
    const port = await aes.listen(0, '127.0.0.1');

    try {
      const transport = new HttpMerkleTransport<string, Item>({
        peerEndpoints: { peer: `http://127.0.0.1:${port}` },
        timeoutMs: 5_000,
        subtreePath: `/antientropy/${encodeURIComponent('rt')}/subtree`,
        valuesPath: `/antientropy/${encodeURIComponent('rt')}/values`,
      });

      const subtree = await transport.fetchSubtree('peer', { lo: null, hi: null });
      // Subtree is a Merkle tree shape — the relevant invariant is that
      // it covers the full range and is non-empty.
      expect(subtree).toBeDefined();
      expect(subtree.range).toEqual({ lo: null, hi: null });

      const values = await transport.fetchValues('peer', [
        JSON.stringify([{ S: 'k-0' }, { S: 'x' }]),
        JSON.stringify([{ S: 'k-3' }, { S: 'x' }]),
      ]);
      expect(values).toHaveLength(2);
      const got = new Map(values.map((e) => [e.key, e.value as Item]));
      expect((got.get(JSON.stringify([{ S: 'k-0' }, { S: 'x' }]))!.v as any).N).toBe('0');
      expect((got.get(JSON.stringify([{ S: 'k-3' }, { S: 'x' }]))!.v as any).N).toBe('3');
    } finally {
      await aes.close();
    }
  });

  it('repairs a divergent range end-to-end via HTTP', async () => {
    // Allocate three concrete ports up-front so the cluster's transport
    // factory can use them at construct time. (The standalone listener
    // expects to bind a known port; we reserve them by binding then
    // releasing with a tiny ephemeral server.)
    const reservedPorts: Record<string, number> = {};
    const reservers: Server[] = [];
    for (const id of NODES) {
      const r = await withListener(() => undefined);
      reservedPorts[id] = r.port;
      reservers.push(r.server);
    }
    // Release the reservers so the real listeners can grab the ports.
    await Promise.all(
      reservers.map(
        (s) => new Promise<void>((res) => s.close(() => res())),
      ),
    );

    const peerEndpoints: Record<string, string> = {};
    for (const id of NODES) {
      peerEndpoints[id] = `http://127.0.0.1:${reservedPorts[id]}`;
    }

    const cluster = new MultiNodeCluster({
      nodes: NODES,
      antiEntropy: { alertOnDivergence: false },
      http: { enabled: true, peerEndpoints, timeoutMs: 5_000 },
    });
    await cluster.createTable({
      tableName: 'items',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });
    await cluster.startHttpAntiEntropyServers(reservedPorts);

    try {
      // Seed and inject divergence on a non-leader replica.
      await cluster.put('items', {
        pk: { S: 'drift' },
        sk: { S: 'k' },
        v: { N: '100' },
      });
      cluster.getNode('node-1')!.store.put('items', {
        pk: { S: 'drift' },
        sk: { S: 'k' },
        v: { N: '999' },
      });

      await cluster.runAntiEntropySweep();

      // Every replica should converge to the leader's value (100).
      for (const id of NODES) {
        const item = cluster.getNode(id)!.store.get('items', {
          pk: { S: 'drift' },
          sk: { S: 'k' },
        });
        expect((item as Item).v).toEqual({ N: '100' });
      }
      expect(cluster.antiEntropySweeper!.stats().repairs).toBeGreaterThan(0);
    } finally {
      await cluster.stopHttpAntiEntropyServers();
    }
  });

  it('per-call timeout surfaces MerkleTransportTimeoutError', async () => {
    // Stand up a slow listener that never responds.
    const slow = await withListener((_req, _res) => {
      // do nothing — let the request hang.
    });
    try {
      const transport = new HttpMerkleTransport<string, Item>({
        peerEndpoints: { slow: `http://127.0.0.1:${slow.port}` },
        timeoutMs: 50,
      });
      await expect(
        transport.fetchSubtree('slow', { lo: null, hi: null }),
      ).rejects.toBeInstanceOf(MerkleTransportTimeoutError);
    } finally {
      await slow.close();
    }
  });

  it('non-2xx HTTP response surfaces MerkleTransportError with status', async () => {
    // Listener that always returns 503.
    const bad = await withListener((_req, res) => {
      res.statusCode = 503;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'service unavailable' }));
    });
    try {
      const transport = new HttpMerkleTransport<string, Item>({
        peerEndpoints: { bad: `http://127.0.0.1:${bad.port}` },
        timeoutMs: 5_000,
      });
      await expect(
        transport.fetchValues('bad', ['k']),
      ).rejects.toMatchObject({
        name: expect.stringMatching(/MerkleTransportError/),
        status: 503,
      });
      // Also confirm it's the right error class instance.
      try {
        await transport.fetchValues('bad', ['k']);
      } catch (err) {
        expect(err).toBeInstanceOf(MerkleTransportError);
      }
    } finally {
      await bad.close();
    }
  });
});

describe('parsePeersEnv (handoff #361 env wiring)', () => {
  it('parses comma-separated nodeId=url pairs', async () => {
    const { parsePeersEnv } = await import('../src/cluster/antientropy');
    expect(
      parsePeersEnv('node-a=http://a:1, node-b=http://b:2'),
    ).toEqual({ 'node-a': 'http://a:1', 'node-b': 'http://b:2' });
  });

  it('rejects malformed entries', async () => {
    const { parsePeersEnv } = await import('../src/cluster/antientropy');
    expect(() => parsePeersEnv('bare-no-equals')).toThrow();
    expect(() => parsePeersEnv('=missing-id')).toThrow();
    expect(() => parsePeersEnv('only-id=')).toThrow();
  });
});

