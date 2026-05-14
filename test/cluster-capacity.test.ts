/**
 * Clustered-mode capacity accounting.
 *
 * Locks down the Week-1 distributed fix: `RaftClusterServer` constructs a
 * per-node `CapacityManager`, threads it through `DispatchContext`, and
 * registers tables on apply. Without this wiring the `ConsumedCapacity`
 * response field collapses to no-op in cluster mode and the adaptive
 * partition-rebalancing sweep is dead.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 20000;
let testCounter = 9000;

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `cap-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-capacity-${Date.now()}-${prefix}`,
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

describe('Clustered capacity', () => {
  let servers: RaftClusterServer[] = [];
  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  it('PutItem on leader returns ConsumedCapacity (capacity manager is wired)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'cap-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    // Apply propagation
    await new Promise(r => setTimeout(r, 100));

    const res = await request(port, 'PutItem', {
      TableName: 'cap-table',
      Item: { pk: { S: 'k1' }, val: { S: 'v1' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    // The hard ask: in standalone mode this field is populated. In the
    // pre-Week-1 cluster path the handlers see capacityManager=undefined
    // and skip it entirely — so its presence here proves the wiring.
    expect(res.body.ConsumedCapacity).toBeDefined();
    expect(res.body.ConsumedCapacity.TableName).toBe('cap-table');
    expect(res.body.ConsumedCapacity.CapacityUnits).toBeGreaterThan(0);
  }, TIMEOUT_MS);

  it('GetItem returns ConsumedCapacity on followers too (per-node accounting)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'cap-table-2',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await request(leaderPort, 'PutItem', {
      TableName: 'cap-table-2',
      Item: { pk: { S: 'k1' }, val: { S: 'v1' } },
    });
    // Wait for the write to apply on followers.
    await new Promise(r => setTimeout(r, 200));

    // GetItem on a follower (any non-leader). Capacity must be charged
    // locally — that's how real DDB reports it too (per-router buckets,
    // not shared consensus state).
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const followerPort = getPort(follower);
    const res = await request(followerPort, 'GetItem', {
      TableName: 'cap-table-2',
      Key: { pk: { S: 'k1' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    expect(res.body.ConsumedCapacity).toBeDefined();
    expect(res.body.ConsumedCapacity.TableName).toBe('cap-table-2');
  }, TIMEOUT_MS);
});
