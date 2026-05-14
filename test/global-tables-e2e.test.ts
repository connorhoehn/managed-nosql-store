/**
 * Global Tables end-to-end — two real RaftClusterServer clusters.
 *
 * Two independent 3-node Raft clusters ("us-east-1" and "us-west-2") run on
 * randomly-bound HTTP ports. Each cluster has a GlobalTablesRegistry wired
 * with makeHttpReplicationTransport pointing at the OTHER cluster's leader
 * endpoint. All intra-cluster Raft consensus uses the in-memory adapter so
 * tests complete in seconds without disk I/O.
 *
 * Bug fixed here: RaftClusterServer previously had no /replication/inbound
 * handler (only HttpServer did). Peer POST requests from the remote cluster
 * would be unrouted, so Global Tables replication was dead in cluster mode.
 * The fix adds handleReplicationInbound in RaftClusterServer — see
 * src/cluster/raft/RaftClusterServer.ts.
 *
 * Test cases:
 *   1. Bidirectional propagation — PutItem on A appears on B, and vice-versa.
 *   2. Eventual consistency under concurrent writes — 50 items per region, all
 *      100 visible on both sides after a settle window.
 *   3. Loop prevention — a write replicated from A to B must NOT cause B to
 *      re-ship back to A (originRegion guard in WriteObserver).
 *   4. One-region failure tolerates — cluster B stops; A writes succeed;
 *      after B restarts, new writes propagate normally.
 *   5. LWW conflict resolution — concurrent conflicting writes converge to
 *      the same winner on both clusters (HLC tie-break; both must agree).
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { makeHttpReplicationTransport } from '../src/global-tables/HttpReplicationTransport';
import type { ReplicationTransport } from '../src/cluster/GlobalTables';

// ─── constants ────────────────────────────────────────────────────────────────

const TIMEOUT_MS = 45_000;
/** How long to poll for cross-region propagation before failing. */
const PROP_DEADLINE_MS = 5_000;
/** Replication settle after writes finish. */
const SETTLE_MS = 1_500;

// ─── helpers ──────────────────────────────────────────────────────────────────

let prefixCounter = 0;

interface ClusterHandle {
  servers: RaftClusterServer[];
  registries: GlobalTablesRegistry[];
  /** HTTP port of the current leader. */
  leaderPort(): number;
  /** Base URL for the current leader. */
  leaderUrl(): string;
  stop(): Promise<void>;
}

function getPort(s: RaftClusterServer): number {
  const srv = s.httpServer;
  if (!srv) throw new Error('server not started');
  const addr = srv.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no address');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[], timeoutMs = 12_000): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => {
      try { return s.getRaftNode().isLeader(); } catch { return false; }
    });
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('No leader elected within timeout');
}

/**
 * Spin up a 3-node cluster with a GlobalTablesRegistry on each node.
 *
 * transportFactory captures a mutable cell (object with `.url`) so the
 * caller can update it after both clusters are started. The cell value
 * is read at replication time (lazy), not at construction time.
 */
async function startCluster(
  regionId: string,
  transportFactory: (rId: string, endpoint: string) => ReplicationTransport,
): Promise<ClusterHandle> {
  const prefix = `e2e-${regionId.replace(/-/g, '')}-${prefixCounter++}`;
  const nodeIds = [0, 1, 2].map(i => `${prefix}-n${i}`);

  const servers = nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-gt-e2e-${Date.now()}-${nodeId}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 350,
      heartbeatIntervalMs: 50,
    },
  }));

  // Start before creating registries — getStore() requires the Raft state machine
  // to be initialized, which only happens inside start(). attachGlobalTablesRegistry
  // also works post-start since it checks for an existing stateMachine internally.
  await Promise.all(servers.map(s => s.start()));

  // One GlobalTablesRegistry per node. The transport factory is shared — all
  // three nodes capture the same closure so transport gate changes (Test 5)
  // affect every node.
  const registries = servers.map(s => {
    const reg = new GlobalTablesRegistry(
      s.getRaftNode().getStore(),
      regionId,
      transportFactory,
    );
    s.attachGlobalTablesRegistry(reg);
    return reg;
  });

  let _leader: RaftClusterServer = await findLeader(servers);

  return {
    servers,
    registries,
    leaderPort: () => getPort(_leader),
    leaderUrl: () => `http://127.0.0.1:${getPort(_leader)}`,
    stop: async () => {
      await Promise.allSettled(registries.map(r => r.stop()));
      await Promise.allSettled(servers.map(s => s.stop()));
    },
  };
}

/** HTTP helper matching the cluster-capacity test style. */
function request(
  port: number,
  target: string,
  body: Record<string, unknown>,
): Promise<{ status: number; body: unknown }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: '/',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(data),
        },
      },
      res => {
        let raw = '';
        res.on('data', c => { raw += c; });
        res.on('end', () => {
          try { resolve({ status: res.statusCode!, body: JSON.parse(raw) }); }
          catch { resolve({ status: res.statusCode!, body: raw }); }
        });
      },
    );
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

/**
 * Retry a request on 503 (NotLeaderException / election in progress).
 * Needed for burst tests where a fresh election may be underway.
 */
async function requestRetry(
  portFn: () => number,
  target: string,
  body: Record<string, unknown>,
  retries = 5,
): Promise<{ status: number; body: unknown }> {
  for (let i = 0; i < retries; i++) {
    const res = await request(portFn(), target, body);
    if (res.status !== 503) return res;
    // Brief back-off: let the election settle.
    await new Promise(r => setTimeout(r, 200 + i * 100));
  }
  return request(portFn(), target, body);
}

/** Poll until predicate returns truthy or deadline passes. */
async function pollUntil(
  fn: () => boolean | Promise<boolean>,
  timeoutMs = PROP_DEADLINE_MS,
  intervalMs = 50,
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return true;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  return false;
}

/**
 * Create the underlying DynamoDB table and register it as a global table on
 * both clusters. Both clusters point at each other's leader endpoint.
 */
async function setupGlobalTable(
  tableName: string,
  a: ClusterHandle,
  b: ClusterHandle,
): Promise<void> {
  const r1 = await request(a.leaderPort(), 'CreateTable', {
    TableName: tableName,
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  });
  expect(r1.status, `CreateTable on A: ${JSON.stringify(r1.body)}`).toBe(200);

  const r2 = await request(b.leaderPort(), 'CreateTable', {
    TableName: tableName,
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  });
  expect(r2.status, `CreateTable on B: ${JSON.stringify(r2.body)}`).toBe(200);

  // Wait for Raft apply on both clusters.
  await new Promise(r => setTimeout(r, 300));

  const cgA = await request(a.leaderPort(), 'CreateGlobalTable', {
    GlobalTableName: tableName,
    ReplicationGroup: [
      { RegionName: 'us-east-1', Endpoint: a.leaderUrl() },
      { RegionName: 'us-west-2', Endpoint: b.leaderUrl() },
    ],
  });
  expect(cgA.status, `CreateGlobalTable on A: ${JSON.stringify(cgA.body)}`).toBe(200);

  const cgB = await request(b.leaderPort(), 'CreateGlobalTable', {
    GlobalTableName: tableName,
    ReplicationGroup: [
      { RegionName: 'us-east-1', Endpoint: a.leaderUrl() },
      { RegionName: 'us-west-2', Endpoint: b.leaderUrl() },
    ],
  });
  expect(cgB.status, `CreateGlobalTable on B: ${JSON.stringify(cgB.body)}`).toBe(200);

  // Wait for Raft apply on both clusters.
  await new Promise(r => setTimeout(r, 400));
}

// ─── Tests 1–3: shared cluster pair ───────────────────────────────────────────

/**
 * Clusters A and B are started once for the first three tests. The transport
 * uses real HTTP (makeHttpReplicationTransport) so the wire path is genuine.
 * Each cluster's transport factory reads from a mutable URL cell updated
 * after both clusters are up.
 */
let clusterA: ClusterHandle;
let clusterB: ClusterHandle;

describe('Global Tables E2E: two-cluster validation', () => {
  beforeAll(async () => {
    // Mutable URL cells — transport reads these lazily so they can be set
    // after both clusters are up.
    const cellA = { url: '' }; // A's leader URL, used by B to ship to A
    const cellB = { url: '' }; // B's leader URL, used by A to ship to B

    clusterA = await startCluster(
      'us-east-1',
      (_rId, endpoint) => makeHttpReplicationTransport(_rId, endpoint, { timeoutMs: 5_000 }),
    );
    clusterB = await startCluster(
      'us-west-2',
      (_rId, endpoint) => makeHttpReplicationTransport(_rId, endpoint, { timeoutMs: 5_000 }),
    );

    // Now both clusters are up — populate URL cells (used only if any test
    // uses cell-based transport; the real endpoint is in the replica info).
    cellA.url = clusterA.leaderUrl();
    cellB.url = clusterB.leaderUrl();
  }, TIMEOUT_MS);

  afterAll(async () => {
    await clusterA?.stop();
    await clusterB?.stop();
  }, TIMEOUT_MS);

  // ─── Test 1: Bidirectional propagation ──────────────────────────────────────

  describe('Test 1: bidirectional propagation', () => {
    const TABLE = 'gt-e2e-bidir';

    beforeAll(async () => {
      await setupGlobalTable(TABLE, clusterA, clusterB);
    }, TIMEOUT_MS);

    it('PutItem on cluster A propagates to cluster B', async () => {
      const res = await request(clusterA.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: 'item-from-A' }, origin: { S: 'us-east-1' } },
      });
      expect(res.status, `PutItem on A: ${JSON.stringify(res.body)}`).toBe(200);

      const found = await pollUntil(async () => {
        const g = await request(clusterB.leaderPort(), 'GetItem', {
          TableName: TABLE,
          Key: { pk: { S: 'item-from-A' } },
        });
        return (g.body as { Item?: unknown }).Item !== undefined;
      });
      expect(found, 'item-from-A should appear on cluster B').toBe(true);

      const getRes = await request(clusterB.leaderPort(), 'GetItem', {
        TableName: TABLE,
        Key: { pk: { S: 'item-from-A' } },
      });
      const item = (getRes.body as { Item: Record<string, { S?: string }> }).Item;
      expect(item.origin.S).toBe('us-east-1');
    }, TIMEOUT_MS);

    it('PutItem on cluster B propagates to cluster A', async () => {
      const res = await request(clusterB.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: 'item-from-B' }, origin: { S: 'us-west-2' } },
      });
      expect(res.status, `PutItem on B: ${JSON.stringify(res.body)}`).toBe(200);

      const found = await pollUntil(async () => {
        const g = await request(clusterA.leaderPort(), 'GetItem', {
          TableName: TABLE,
          Key: { pk: { S: 'item-from-B' } },
        });
        return (g.body as { Item?: unknown }).Item !== undefined;
      });
      expect(found, 'item-from-B should appear on cluster A').toBe(true);

      const getRes = await request(clusterA.leaderPort(), 'GetItem', {
        TableName: TABLE,
        Key: { pk: { S: 'item-from-B' } },
      });
      const item = (getRes.body as { Item: Record<string, { S?: string }> }).Item;
      expect(item.origin.S).toBe('us-west-2');
    }, TIMEOUT_MS);
  });

  // ─── Test 2: Eventual consistency under concurrent writes ───────────────────

  describe('Test 2: eventual consistency under concurrent writes', () => {
    const TABLE = 'gt-e2e-concurrent';

    beforeAll(async () => {
      await setupGlobalTable(TABLE, clusterA, clusterB);
    }, TIMEOUT_MS);

    it('50 writes to A and 50 writes to B concurrently all propagate to both clusters', async () => {
      // Fire all 100 puts — intentionally interleaved across both leaders.
      // Use requestRetry to handle transient 503 (election in progress) when
      // multiple test files run concurrently and cause resource contention.
      const puts: Promise<{ status: number; body: unknown }>[] = [];
      for (let i = 0; i < 50; i++) {
        puts.push(requestRetry(() => clusterA.leaderPort(), 'PutItem', {
          TableName: TABLE,
          Item: { pk: { S: `a-item-${i}` }, src: { S: 'A' } },
        }));
        puts.push(requestRetry(() => clusterB.leaderPort(), 'PutItem', {
          TableName: TABLE,
          Item: { pk: { S: `b-item-${i}` }, src: { S: 'B' } },
        }));
      }
      const results = await Promise.all(puts);
      const failed = results.filter(r => r.status !== 200);
      expect(failed.length, `${failed.length} puts failed`).toBe(0);

      // Allow replication to settle.
      await new Promise(r => setTimeout(r, SETTLE_MS));

      // Verify all 100 items appear on cluster A.
      const scanA = await request(clusterA.leaderPort(), 'Scan', { TableName: TABLE });
      const countA = (scanA.body as { Count?: number }).Count ?? 0;

      // Verify all 100 items appear on cluster B.
      const scanB = await request(clusterB.leaderPort(), 'Scan', { TableName: TABLE });
      const countB = (scanB.body as { Count?: number }).Count ?? 0;

      expect(countA).toBe(100);
      expect(countB).toBe(100);
    }, TIMEOUT_MS);
  });

  // ─── Test 3: Loop prevention via originRegion ───────────────────────────────

  describe('Test 3: loop prevention via originRegion', () => {
    const TABLE = 'gt-e2e-loop';

    // Track outbound replication calls from cluster B's nodes. The spy wraps
    // the real HTTP transport so the actual wire path still executes.
    let outboundFromB = 0;
    let clusterBSpy: ClusterHandle;

    beforeAll(async () => {
      // Fresh cluster B with a spy transport so we can count outbound sends.
      // The spy increments the counter BEFORE actually calling the real transport,
      // so any loop would show up as additional increments after the first send.
      const spyFactory: (rId: string, endpoint: string) => ReplicationTransport =
        (rId, endpoint) => {
          const real = makeHttpReplicationTransport(rId, endpoint, { timeoutMs: 5_000 });
          return async (targetRegion, event) => {
            outboundFromB++;
            return real(targetRegion, event);
          };
        };

      clusterBSpy = await startCluster('us-west-2', spyFactory);

      // NOTE: clusterA is reused from the outer describe. We need to add a new
      // table — but clusterA already exists. We create this global table pair
      // fresh so the loop counter starts from 0.
      const r1 = await request(clusterA.leaderPort(), 'CreateTable', {
        TableName: TABLE,
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      });
      expect(r1.status).toBe(200);

      const r2 = await request(clusterBSpy.leaderPort(), 'CreateTable', {
        TableName: TABLE,
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      });
      expect(r2.status).toBe(200);

      await new Promise(r => setTimeout(r, 300));

      const cgA = await request(clusterA.leaderPort(), 'CreateGlobalTable', {
        GlobalTableName: TABLE,
        ReplicationGroup: [
          { RegionName: 'us-east-1', Endpoint: clusterA.leaderUrl() },
          { RegionName: 'us-west-2', Endpoint: clusterBSpy.leaderUrl() },
        ],
      });
      expect(cgA.status).toBe(200);

      const cgB = await request(clusterBSpy.leaderPort(), 'CreateGlobalTable', {
        GlobalTableName: TABLE,
        ReplicationGroup: [
          { RegionName: 'us-east-1', Endpoint: clusterA.leaderUrl() },
          { RegionName: 'us-west-2', Endpoint: clusterBSpy.leaderUrl() },
        ],
      });
      expect(cgB.status).toBe(200);

      await new Promise(r => setTimeout(r, 400));
    }, TIMEOUT_MS);

    afterAll(async () => {
      await clusterBSpy?.stop();
    }, TIMEOUT_MS);

    it('inbound replicated write from A does NOT cause B to re-ship (no ping-pong)', async () => {
      const beforeCount = outboundFromB;

      // Write on A — B will receive this via /replication/inbound (applyInbound).
      // The WriteObserver on B fires but must skip re-shipping because originRegion
      // is set to 'us-east-1' (not B's local region).
      const res = await request(clusterA.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: 'loop-test' }, val: { S: 'from-A' } },
      });
      expect(res.status, `PutItem on A: ${JSON.stringify(res.body)}`).toBe(200);

      // Wait for item to appear on B (confirms inbound was applied).
      const appeared = await pollUntil(async () => {
        const g = await request(clusterBSpy.leaderPort(), 'GetItem', {
          TableName: TABLE,
          Key: { pk: { S: 'loop-test' } },
        });
        return (g.body as { Item?: unknown }).Item !== undefined;
      });
      expect(appeared, 'item should appear on clusterBSpy').toBe(true);

      // Extra settle time so any erroneous async re-ship would fire.
      await new Promise(r => setTimeout(r, 300));

      // B's spy transport must not have been called for the inbound apply.
      // If the loop guard is broken, outboundFromB > beforeCount here.
      expect(outboundFromB, 'cluster B must not re-ship inbound replication events').toBe(beforeCount);
    }, TIMEOUT_MS);
  });

  // ─── Test 4: One-region failure tolerates ───────────────────────────────────

  describe('Test 4: one-region failure tolerates; new writes propagate after restart', () => {
    const TABLE = 'gt-e2e-failover';

    let clusterAFail: ClusterHandle;
    let clusterBFail: ClusterHandle | null = null;

    beforeAll(async () => {
      // Both clusters use real HTTP transport. The replica endpoint stored in
      // the registry (set during CreateGlobalTable) will be used for shipping,
      // which is the leader URL captured at setup time.
      clusterAFail = await startCluster(
        'us-east-1',
        (rId, endpoint) => makeHttpReplicationTransport(rId, endpoint, { timeoutMs: 5_000 }),
      );
      clusterBFail = await startCluster(
        'us-west-2',
        (rId, endpoint) => makeHttpReplicationTransport(rId, endpoint, { timeoutMs: 5_000 }),
      );

      await setupGlobalTable(TABLE, clusterAFail, clusterBFail);
    }, TIMEOUT_MS);

    afterAll(async () => {
      await clusterAFail?.stop();
      if (clusterBFail) await clusterBFail.stop();
    }, TIMEOUT_MS);

    it('PutItems on A succeed while all B nodes are stopped', async () => {
      // Stop cluster B entirely.
      await clusterBFail!.stop();
      clusterBFail = null;

      // Writes on A must still succeed — A's Raft quorum is independent of B.
      for (let i = 0; i < 5; i++) {
        const res = await request(clusterAFail.leaderPort(), 'PutItem', {
          TableName: TABLE,
          Item: { pk: { S: `while-B-down-${i}` }, val: { S: String(i) } },
        });
        expect(res.status, `PutItem ${i} while B is down: ${JSON.stringify(res.body)}`).toBe(200);
      }

      // Confirm items are on A.
      const scan = await request(clusterAFail.leaderPort(), 'Scan', { TableName: TABLE });
      expect((scan.body as { Count?: number }).Count).toBeGreaterThanOrEqual(5);
    }, TIMEOUT_MS);

    it('new writes propagate to B after it restarts', async () => {
      // Restart cluster B as a fresh cluster (fresh state, no persistence in tests).
      const newB = await startCluster(
        'us-west-2',
        (rId, endpoint) => makeHttpReplicationTransport(rId, endpoint, { timeoutMs: 5_000 }),
      );
      clusterBFail = newB;

      // Re-create the table on fresh B and register the global table.
      await request(newB.leaderPort(), 'CreateTable', {
        TableName: TABLE,
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      });
      await new Promise(r => setTimeout(r, 300));

      await request(newB.leaderPort(), 'CreateGlobalTable', {
        GlobalTableName: TABLE,
        ReplicationGroup: [
          { RegionName: 'us-east-1', Endpoint: clusterAFail.leaderUrl() },
          { RegionName: 'us-west-2', Endpoint: newB.leaderUrl() },
        ],
      });
      await new Promise(r => setTimeout(r, 300));

      // Update A's registry to use the new B leader endpoint. Without this,
      // A still ships to the old (down) port and replication fails silently.
      await request(clusterAFail.leaderPort(), 'UpdateGlobalTable', {
        GlobalTableName: TABLE,
        ReplicaUpdates: [{ Delete: { RegionName: 'us-west-2' } }],
      });
      await request(clusterAFail.leaderPort(), 'UpdateGlobalTable', {
        GlobalTableName: TABLE,
        ReplicaUpdates: [{ Create: { RegionName: 'us-west-2', Endpoint: newB.leaderUrl() } }],
      });
      await new Promise(r => setTimeout(r, 300));

      // Write a NEW item on A and verify it propagates to the restarted B.
      await request(clusterAFail.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: 'after-restart' }, val: { S: 'new-write' } },
      });

      const found = await pollUntil(async () => {
        const g = await request(newB.leaderPort(), 'GetItem', {
          TableName: TABLE,
          Key: { pk: { S: 'after-restart' } },
        });
        return (g.body as { Item?: unknown }).Item !== undefined;
      });
      expect(found, 'post-restart write should propagate to B').toBe(true);

      // NOTE: Historical writes from when B was down are NOT expected to catch up
      // automatically — the registry has no catch-up / back-fill mechanism.
      // This is documented behaviour: only new writes (after UpdateGlobalTable
      // re-wires the endpoint) are replicated.
    }, TIMEOUT_MS);
  });

  // ─── Test 5: LWW conflict resolution (HLC timestamps) ──────────────────────

  describe('Test 5: LWW conflict resolution — concurrent conflicting writes converge', () => {
    const TABLE = 'gt-e2e-lww';
    const KEY = 'contested-key';

    // Capture events so we can replay them in order (simulates partition + heal).
    // A and B each write while the other's events are buffered (not applied).
    // After "healing", we manually applyInbound the buffered events from each
    // cluster's leader registry. This gives us deterministic control over the
    // merge order without a retry-capable transport.
    let clusterALww: ClusterHandle;
    let clusterBLww: ClusterHandle;

    // Buffered events: collected while the transport gate is closed.
    const bufferedAtoB: import('../src/cluster/GlobalTables').ReplicationEvent[] = [];
    const bufferedBtoA: import('../src/cluster/GlobalTables').ReplicationEvent[] = [];
    let gateAtoB = false;
    let gateBtoA = false;

    beforeAll(async () => {
      // Transport A→B: buffers events when gate is false, drains when true.
      const transportAtoB = (_rId: string, endpoint: string): ReplicationTransport => {
        const real = makeHttpReplicationTransport(_rId, endpoint, { timeoutMs: 5_000 });
        return async (target, event) => {
          if (!gateAtoB) {
            bufferedAtoB.push(event);
            return;
          }
          return real(target, event);
        };
      };

      const transportBtoA = (_rId: string, endpoint: string): ReplicationTransport => {
        const real = makeHttpReplicationTransport(_rId, endpoint, { timeoutMs: 5_000 });
        return async (target, event) => {
          if (!gateBtoA) {
            bufferedBtoA.push(event);
            return;
          }
          return real(target, event);
        };
      };

      clusterALww = await startCluster('us-east-1', transportAtoB);
      clusterBLww = await startCluster('us-west-2', transportBtoA);

      await setupGlobalTable(TABLE, clusterALww, clusterBLww);
    }, TIMEOUT_MS);

    afterAll(async () => {
      await clusterALww?.stop();
      await clusterBLww?.stop();
    }, TIMEOUT_MS);

    it('both clusters converge to the same winner after concurrent conflicting writes', async () => {
      // Partition: buffer all replication events — neither cluster sees the other's writes.
      gateAtoB = false;
      gateBtoA = false;
      bufferedAtoB.length = 0;
      bufferedBtoA.length = 0;

      // Conflicting writes: A writes 'A-version', B writes 'B-version'.
      await request(clusterALww.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: KEY }, val: { S: 'A-version' } },
      });
      // Tiny delay so HLC timestamps are strictly ordered (monotonic per-node).
      await new Promise(r => setTimeout(r, 10));
      await request(clusterBLww.leaderPort(), 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: KEY }, val: { S: 'B-version' } },
      });

      // Wait for the WriteObserver ships to fire (they're async fire-and-forget).
      await new Promise(r => setTimeout(r, 100));

      // Verify that events were buffered (transport gate was respected).
      expect(bufferedAtoB.length, 'A should have buffered events for B').toBeGreaterThan(0);
      expect(bufferedBtoA.length, 'B should have buffered events for A').toBeGreaterThan(0);

      // Heal partition: apply each cluster's buffered events to the other.
      // We call applyInbound directly on the leader registry to simulate receiving
      // the events that were dropped while the partition was active.
      const leaderARegistry = clusterALww.registries[
        clusterALww.servers.indexOf(clusterALww.servers.find(s => {
          try { return s.getRaftNode().isLeader(); } catch { return false; }
        })!)
      ];
      const leaderBRegistry = clusterBLww.registries[
        clusterBLww.servers.indexOf(clusterBLww.servers.find(s => {
          try { return s.getRaftNode().isLeader(); } catch { return false; }
        })!)
      ];

      // Apply B's events (buffered by A→B transport) to cluster B's leader registry.
      for (const event of bufferedAtoB) {
        await leaderBRegistry.applyInbound(event).catch(() => undefined);
      }
      // Apply A's events (buffered by B→A transport) to cluster A's leader registry.
      for (const event of bufferedBtoA) {
        await leaderARegistry.applyInbound(event).catch(() => undefined);
      }

      // Short settle: Raft apply for the store.put triggered by applyInbound is synchronous
      // within the in-memory state machine, but give a tick for observers to propagate.
      await new Promise(r => setTimeout(r, 100));

      const getA = await request(clusterALww.leaderPort(), 'GetItem', {
        TableName: TABLE,
        Key: { pk: { S: KEY } },
      });
      const getB = await request(clusterBLww.leaderPort(), 'GetItem', {
        TableName: TABLE,
        Key: { pk: { S: KEY } },
      });

      const valA = (getA.body as { Item?: { val?: { S?: string } } }).Item?.val?.S;
      const valB = (getB.body as { Item?: { val?: { S?: string } } }).Item?.val?.S;

      // Both clusters must have resolved to a value.
      expect(valA, 'cluster A must have the contested item').toBeDefined();
      expect(valB, 'cluster B must have the contested item').toBeDefined();

      // Both clusters must agree on the SAME winner. We don't mandate which
      // version wins — per-attribute LWW with (HLC, regionId) tie-break is
      // deterministic given the same set of events, but the winner depends on
      // HLC timing and the order merge was called.
      expect(valA, 'both clusters must converge to the same value').toBe(valB);
    }, TIMEOUT_MS);
  });
});
