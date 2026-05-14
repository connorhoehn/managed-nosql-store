/**
 * Dynamic Raft membership tests.
 *
 * Covers the HTTP admin surface wired in RaftClusterServer and the
 * MembershipAdapter → RaftMembershipManager joint-consensus path.
 *
 * All tests use in-memory transport. When testing "add 4th node", we start
 * the new node as a solo Raft instance (peers: []) so it's NOT in the
 * initial 3-node Raft config. The InMemoryAdapter still registers it so
 * the leader can reach it by nodeId once the config-change is committed.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 30_000;
let testCounter = 20000;

// ─── Helpers ──────────────────────────────────────────────────────────────────

function makePrefix(): string {
  return `mem-t${testCounter++}`;
}

/** Build `count` RaftClusterServer instances that form a single cluster. */
function createCluster(count: number, prefix: string): RaftClusterServer[] {
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-mem-${Date.now()}-${nodeId}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

/** Like createCluster but every node requires a shared adminToken. */
function createClusterWithToken(count: number, prefix: string, adminToken: string): RaftClusterServer[] {
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    adminToken,
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-mem-${Date.now()}-${nodeId}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

/**
 * Build a single node that is NOT in the initial BASE cluster's Raft config.
 *
 * We give node4 the base node IDs as `peers` for in-memory transport routing.
 * With `preVoteEnabled: true` (default), node4 runs pre-vote before bumping
 * its term. The base cluster's nodes reject the pre-vote (they have a fresh
 * leader), so node4 never wins an election and never disrupts the base cluster.
 *
 * The base cluster starts with only its own 3 `clusterMembers`, so it won't
 * send heartbeats to node4 until addServer() commits the config-change.
 */
function createExtraNode(nodeId: string, baseNodeIds: string[]): RaftClusterServer {
  return new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: baseNodeIds,
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-mem-${Date.now()}-${nodeId}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  });
}

function getPort(s: RaftClusterServer): number {
  const srv = s.httpServer;
  if (!srv) throw new Error('not started');
  const addr = srv.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(
  servers: RaftClusterServer[],
  timeoutMs = 10_000,
): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await pause(100);
  }
  throw new Error('no leader elected');
}

function pause(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

/** HTTP helper for DynamoDB-wire requests. */
function ddbRequest(
  port: number,
  target: string,
  body: Record<string, unknown>,
): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1', port, method: 'POST', path: '/',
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

/** HTTP helper for membership admin endpoints. */
function membershipRequest(
  port: number,
  action: 'add' | 'remove',
  nodeId: string,
  authToken?: string,
): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify({ nodeId });
    const extraHeaders: Record<string, string | number> = authToken
      ? { Authorization: `Bearer ${authToken}` }
      : {};
    const req = http.request({
      hostname: '127.0.0.1', port, method: 'POST',
      path: `/cluster/membership/${action}`,
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(data),
        ...extraHeaders,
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

// ─── Tests ────────────────────────────────────────────────────────────────────

describe('Dynamic Raft membership', () => {
  let servers: RaftClusterServer[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  // ── Test 1: Add 4th node mid-write ──────────────────────────────────────
  it('Add 4th node mid-write: new node joins and replicates successive writes', async () => {
    const prefix = makePrefix();
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];
    const newId = `${prefix}-3`;

    // Start the base 3-node cluster first and wait for leader election.
    // Only then start node4, so node4's pre-votes hit an established cluster
    // (base nodes have fresh-leader heartbeats and will deny the pre-vote).
    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    // Write before the add.
    await ddbRequest(leaderPort, 'CreateTable', {
      TableName: 'tbl-add', KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await ddbRequest(leaderPort, 'PutItem', { TableName: 'tbl-add', Item: { pk: { S: 'before-add' } } });
    await pause(100);

    // Add the 4th node via the admin endpoint.
    const addRes = await membershipRequest(leaderPort, 'add', newId);
    expect(addRes.status).toBe(200);
    expect(addRes.body.added).toBe(newId);
    expect(addRes.body.config.members).toContain(newId);

    // Write after the add — should replicate to node4 too.
    const putRes = await ddbRequest(leaderPort, 'PutItem', { TableName: 'tbl-add', Item: { pk: { S: 'after-add' } } });
    expect(putRes.status).toBe(200);

    // Wait until node4 has applied enough log entries to have both the table
    // schema (CreateTable) and the post-add item. The node started solo so the
    // leader must replicate the full log — budget up to 5s.
    const node4Store = node4.getRaftNode().getStore();
    const deadline = Date.now() + 5000;
    let item: unknown;
    while (Date.now() < deadline) {
      try {
        item = node4Store.get('tbl-add', { pk: { S: 'after-add' } });
        if (item !== undefined) break;
      } catch { /* table not applied yet */ }
      await pause(100);
    }
    expect(item).toBeDefined();
  }, TIMEOUT_MS);

  // ── Test 2: Remove a node ────────────────────────────────────────────────
  it('Remove a node: writes still work with quorum 2-of-2', async () => {
    const prefix = makePrefix();
    servers = createCluster(3, prefix);
    await Promise.all(servers.map(s => s.start()));

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const removedId = follower.getRaftNode().config.nodeId;

    const removeRes = await membershipRequest(leaderPort, 'remove', removedId);
    expect(removeRes.status).toBe(200);
    expect(removeRes.body.removed).toBe(removedId);
    expect(removeRes.body.config.members).not.toContain(removedId);

    // Cluster should still handle writes (quorum = 2-of-2 after remove).
    await ddbRequest(leaderPort, 'CreateTable', {
      TableName: 'tbl-remove', KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    const putRes = await ddbRequest(leaderPort, 'PutItem', { TableName: 'tbl-remove', Item: { pk: { S: 'post-remove' } } });
    expect(putRes.status).toBe(200);
  }, TIMEOUT_MS);

  // ── Test 3: Joint-consensus quorum during transition ─────────────────────
  it('Joint-consensus quorum: add succeeds even with one base-cluster node stopped', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];

    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    // Stop one follower — 2-of-3 in C_old still forms a majority, and
    // joint-new ([node0..3] minus stopped one) also reaches majority.
    const followers = baseServers.filter(s => !s.getRaftNode().isLeader());
    const stopped = followers[0];
    await stopped.stop();
    servers = servers.filter(s => s !== stopped);

    const addRes = await membershipRequest(leaderPort, 'add', newId);
    expect(addRes.status).toBe(200);
    expect(addRes.body.config.members).toContain(newId);
  }, TIMEOUT_MS);

  // ── Test 4: Leader change during transition ───────────────────────────────
  it('Leader change during transition: addServer returns clean error or success', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];

    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    // Issue the add and concurrently stop the leader after a short delay.
    // Wrap errors so TCP close events surface as a sentinel response.
    const addPromise = membershipRequest(leaderPort, 'add', newId)
      .catch(() => ({ status: 503, body: { __type: 'ConnectionError' } }));

    await pause(80);
    await leader.stop();
    servers = servers.filter(s => s !== leader);

    // The proposal has a 5s internal timeout; allow 6s for the full path.
    const timedAdd = await Promise.race([
      addPromise,
      pause(6000).then(() => ({ status: 504, body: { timedOut: true } })),
    ]) as { status: number; body: any };

    // Acceptable: success (committed before stop) or any error status.
    // NOT acceptable: the 6s sentinel (would indicate a hang).
    expect([200, 500, 503]).toContain(timedAdd.status);
    expect(timedAdd.body?.timedOut).not.toBe(true);
  }, TIMEOUT_MS);

  // ── Test 5: Double-add idempotency ────────────────────────────────────────
  it('Double-add: second call returns 409 ConflictException', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];

    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    const first = await membershipRequest(leaderPort, 'add', newId);
    expect(first.status).toBe(200);

    // Second add of the same nodeId must be 409.
    const second = await membershipRequest(leaderPort, 'add', newId);
    expect(second.status).toBe(409);
    expect(second.body.__type).toBe('ConflictException');
  }, TIMEOUT_MS);

  // ── Test 6: Restart after add picks up new config ────────────────────────
  it('Restart after add: restarted node reads 4-member config from Raft log', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];

    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    await membershipRequest(leaderPort, 'add', newId);
    await pause(300); // let config-change entries apply on all nodes

    // Stop one base-cluster follower (not the leader, keep quorum up).
    const toRestart = servers.find(
      s => !s.getRaftNode().isLeader() && s.getRaftNode().config.nodeId !== newId,
    )!;
    await toRestart.stop();
    servers = servers.filter(s => s !== toRestart);

    // Restart with the same config so it replays the Raft log from disk.
    const restarted = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      raft: toRestart.getRaftNode().config,
    });
    servers.push(restarted);
    await restarted.start();
    await pause(400); // allow log replay

    // After replaying the config-change entries, the state machine must
    // show 4 members — not the 3 it started with from the env list.
    const cfg = restarted.getRaftNode().getClusterConfigFromStateMachine();
    expect(cfg.members).toContain(newId);
    expect(cfg.members.length).toBe(4);
  }, TIMEOUT_MS);

  // ── Test 7: Add+remove same node ──────────────────────────────────────────
  it('Add+remove same node: cluster ends with original 3 members', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];

    const baseServers = createCluster(3, prefix);
    servers = baseServers;
    await Promise.all(baseServers.map(s => s.start()));
    const leader = await findLeader(baseServers);
    const leaderPort = getPort(leader);

    const node4 = createExtraNode(newId, baseIds);
    servers = [...baseServers, node4];
    await node4.start();

    const addRes = await membershipRequest(leaderPort, 'add', newId);
    expect(addRes.status).toBe(200);
    expect(addRes.body.config.members.length).toBe(4);

    const removeRes = await membershipRequest(leaderPort, 'remove', newId);
    expect(removeRes.status).toBe(200);
    expect(removeRes.body.config.members).not.toContain(newId);
    expect(removeRes.body.config.members.length).toBe(3);

    // Cluster must still accept writes after the round-trip.
    await ddbRequest(leaderPort, 'CreateTable', {
      TableName: 'tbl-roundtrip', KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    const putRes = await ddbRequest(leaderPort, 'PutItem', {
      TableName: 'tbl-roundtrip', Item: { pk: { S: 'after-remove' } },
    });
    expect(putRes.status).toBe(200);
  }, TIMEOUT_MS);

  // ── Auth: missing token → 401 ─────────────────────────────────────────────
  it('Admin auth: missing Authorization header returns 400 when adminToken is set', async () => {
    const prefix = makePrefix();
    servers = createClusterWithToken(3, prefix, 'secret-token');
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // No token in the request — should be rejected with 400 (AWS DynamoDB SDK
    // treats 401 as a credential-refresh signal causing infinite retries;
    // 400 is the correct status for AccessDeniedException).
    const res = await membershipRequest(leaderPort, 'add', `${prefix}-999`);
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('AccessDeniedException');
  }, TIMEOUT_MS);

  // ── Auth: wrong token → 400 ───────────────────────────────────────────────
  it('Admin auth: wrong Authorization token returns 400 when adminToken is set', async () => {
    const prefix = makePrefix();
    servers = createClusterWithToken(3, prefix, 'real-token');
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    const res = await membershipRequest(leaderPort, 'add', `${prefix}-999`, 'wrong-token');
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('AccessDeniedException');
  }, TIMEOUT_MS);

  // ── Auth: correct token → succeeds ───────────────────────────────────────
  it('Admin auth: correct Authorization token is accepted when adminToken is set', async () => {
    const prefix = makePrefix();
    const newId = `${prefix}-3`;
    const baseIds = [`${prefix}-0`, `${prefix}-1`, `${prefix}-2`];
    servers = createClusterWithToken(3, prefix, 'my-secret');
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Start a 4th node so addServer has a valid target.
    const node4 = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      adminToken: 'my-secret',
      raft: {
        nodeId: newId,
        peers: baseIds,
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-mem-${Date.now()}-${newId}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
    });
    servers.push(node4);
    await node4.start();

    const res = await membershipRequest(leaderPort, 'add', newId, 'my-secret');
    expect(res.status).toBe(200);
    expect(res.body.added).toBe(newId);
  }, TIMEOUT_MS);
});
