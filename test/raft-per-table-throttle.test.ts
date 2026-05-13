/**
 * Per-table backpressure in Raft cluster mode — role-aware behavior.
 *
 * On a follower, write ops bounce to the leader with NotLeaderException
 * before any state-machine work. There's no point spending a per-table
 * slot on something the follower will refuse anyway, so the follower's
 * per-table throttle skips writes and only gates reads. Leaders gate
 * everything.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 20000;
let testCounter = 9000;

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `raft-ptt-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return nodeIds.map(nodeId => {
    const peers = nodeIds.filter(id => id !== nodeId);
    return new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      raft: {
        nodeId,
        peers,
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-ptt-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
      perTableThrottle: {
        enabled: true,
        defaultMaxInFlight: 2,
        unknownTableMaxInFlight: 64,
      },
    });
  });
}

function getPort(s: RaftClusterServer): number {
  const addr = s.httpServer!.address() as AddressInfo;
  return addr.port;
}

function post(port: number, target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      method: 'POST',
      path: '/',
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
        resolve({ status: res.statusCode!, data });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('No leader elected');
}

describe('RaftClusterServer — per-table backpressure role-aware behavior', () => {
  let servers: RaftClusterServer[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  it('leader returns 429 when a table is at quota; follower bounces writes to leader regardless of quota', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const follower = servers.find(s => s !== leader)!;

    // Create the table on the leader (no quota yet, only the default of 2).
    const create = await post(getPort(leader), 'CreateTable', {
      TableName: 'tbl',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(create.status).toBe(200);

    // Saturate the leader's per-table slots for `tbl`.
    const t = leader.perTableBackpressure;
    const a = t.tryAcquire('tbl');
    const b = t.tryAcquire('tbl');
    expect(a.admitted && b.admitted).toBe(true);

    // Write on the leader: 429.
    const onLeader = await post(getPort(leader), 'PutItem', {
      TableName: 'tbl',
      Item: { pk: { S: 'x' } },
    });
    expect(onLeader.status).toBe(429);
    expect(onLeader.data.__type).toBe('ProvisionedThroughputExceededException');

    // Same write on a follower: must NOT be 429 (role-aware skip). It
    // should be NotLeaderException (503) — the follower didn't consume
    // a per-table slot for a write it was going to bounce anyway.
    // Use a different follower's per-table state to be sure: saturate
    // it too so a 429 would happen if the skip is broken.
    const ft = follower.perTableBackpressure;
    const x = ft.tryAcquire('tbl');
    const y = ft.tryAcquire('tbl');
    expect(x.admitted && y.admitted).toBe(true);

    const onFollower = await post(getPort(follower), 'PutItem', {
      TableName: 'tbl',
      Item: { pk: { S: 'x' } },
    });
    expect(onFollower.status).toBe(503);
    expect(onFollower.data.__type).toBe('NotLeaderException');

    a.release(); b.release(); x.release(); y.release();
  }, TIMEOUT_MS);

  it('follower DOES throttle reads when per-table quota is exceeded', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const follower = servers.find(s => s !== leader)!;

    // Create table + an item via the leader so the follower can read it.
    await post(getPort(leader), 'CreateTable', {
      TableName: 'r',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await post(getPort(leader), 'PutItem', {
      TableName: 'r',
      Item: { pk: { S: 'k' }, v: { N: '1' } },
    });
    // Wait for replication.
    await new Promise(r => setTimeout(r, 250));

    // Saturate the follower's per-table slots for `r`.
    const ft = follower.perTableBackpressure;
    const a = ft.tryAcquire('r');
    const b = ft.tryAcquire('r');
    expect(a.admitted && b.admitted).toBe(true);

    // GetItem on the follower with quota saturated MUST 429 — reads are
    // real work that the follower will perform, so the throttle applies.
    const read = await post(getPort(follower), 'GetItem', {
      TableName: 'r',
      Key: { pk: { S: 'k' } },
    });
    expect(read.status).toBe(429);

    a.release(); b.release();
  }, TIMEOUT_MS);
});
