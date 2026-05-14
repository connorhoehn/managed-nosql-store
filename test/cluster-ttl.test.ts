/**
 * Clustered-mode TTL eviction via Raft.
 *
 * Locks down the Week-1 distributed fix: TTLSweeper runs on every node
 * (index stays warm via the WriteObserver) but only the leader actually
 * sweeps, and the leader proposes `delete` commands through Raft so
 * every replica's REMOVE stream event carries the AWS TTL userIdentity
 * marker and is sequence-identical.
 *
 * Pre-this-fix the cluster path simply never instantiated a sweeper —
 * items past their TTL stayed live forever.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 30000;
let testCounter = 10000;

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `ttl-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-ttl-${Date.now()}-${prefix}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

function getPort(s: RaftClusterServer): number {
  const httpServer = s.httpServer;
  if (!httpServer) throw new Error('not started');
  const addr = httpServer.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('no leader');
}

function request(port: number, target: string, body: Record<string, unknown>): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      method: 'POST',
      path: '/',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(data),
      },
    }, (res) => {
      let raw = '';
      res.on('data', c => { raw += c; });
      res.on('end', () => {
        try { resolve({ status: res.statusCode!, body: JSON.parse(raw) }); }
        catch { resolve({ status: res.statusCode!, body: raw }); }
      });
    });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

/** Reach into RaftClusterServer to trigger a manual sweep (test-only). */
async function manualSweep(s: RaftClusterServer): Promise<void> {
  const ttl = (s as any).ttlSweeper;
  if (!ttl) throw new Error('ttlSweeper missing');
  await ttl.sweepNow();
}

describe('Clustered TTL', () => {
  let servers: RaftClusterServer[] = [];
  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  it('leader sweeps expired items and the delete replicates to followers', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Create a table with TTL on attribute 'exp'.
    await request(leaderPort, 'CreateTable', {
      TableName: 'sessions',
      KeySchema: [{ AttributeName: 'sid', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'sid', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 100));
    await request(leaderPort, 'UpdateTimeToLive', {
      TableName: 'sessions',
      TimeToLiveSpecification: { Enabled: true, AttributeName: 'exp' },
    });
    await new Promise(r => setTimeout(r, 100));

    // Two items: one already expired, one still alive.
    const past = Math.floor((Date.now() - 60_000) / 1000);
    const future = Math.floor((Date.now() + 3600_000) / 1000);
    await request(leaderPort, 'PutItem', {
      TableName: 'sessions',
      Item: { sid: { S: 'expired' }, exp: { N: String(past) } },
    });
    await request(leaderPort, 'PutItem', {
      TableName: 'sessions',
      Item: { sid: { S: 'alive' }, exp: { N: String(future) } },
    });
    // Apply propagation.
    await new Promise(r => setTimeout(r, 200));

    // Sweep on the leader. Without this fix the cluster has no sweeper.
    await manualSweep(leader);
    // Wait for the resulting delete proposal to apply on followers.
    await new Promise(r => setTimeout(r, 300));

    // Every node sees the expired item gone; live item stays.
    for (const s of servers) {
      const port = getPort(s);
      const expired = await request(port, 'GetItem', { TableName: 'sessions', Key: { sid: { S: 'expired' } }, ConsistentRead: false });
      const alive = await request(port, 'GetItem', { TableName: 'sessions', Key: { sid: { S: 'alive' } }, ConsistentRead: false });
      expect(expired.body.Item).toBeUndefined();
      expect(alive.body.Item).toBeDefined();
      expect(alive.body.Item.sid.S).toBe('alive');
    }
  }, TIMEOUT_MS);

  it('follower sweep is a no-op (the leader is the only sweeper)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'sess2',
      KeySchema: [{ AttributeName: 'sid', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'sid', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 100));
    await request(leaderPort, 'UpdateTimeToLive', {
      TableName: 'sess2',
      TimeToLiveSpecification: { Enabled: true, AttributeName: 'exp' },
    });
    await new Promise(r => setTimeout(r, 100));

    const past = Math.floor((Date.now() - 60_000) / 1000);
    await request(leaderPort, 'PutItem', {
      TableName: 'sess2',
      Item: { sid: { S: 'gone' }, exp: { N: String(past) } },
    });
    await new Promise(r => setTimeout(r, 200));

    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    // Follower sweep should not delete anything (gated by isLeader()).
    await manualSweep(follower);
    await new Promise(r => setTimeout(r, 200));

    // Item still there on every node because nothing was proposed.
    for (const s of servers) {
      const port = getPort(s);
      const r = await request(port, 'GetItem', { TableName: 'sess2', Key: { sid: { S: 'gone' } } });
      expect(r.body.Item).toBeDefined();
    }
  }, TIMEOUT_MS);
});
