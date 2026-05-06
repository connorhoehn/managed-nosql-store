/**
 * Integration tests for RaftClusterServer — the production HTTP server
 * that routes DynamoDB API requests through Raft consensus.
 *
 * Tests the full stack: HTTP request -> Raft consensus -> state machine -> response.
 * Uses in-memory transport for fast, deterministic testing.
 */

import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import { InMemoryAdapter } from 'distributed-core';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 20000;
let testCounter = 100;

/**
 * Helper: create a cluster of RaftClusterServers using in-memory transport.
 */
function createClusterServers(count = 3, basePort = 18000): RaftClusterServer[] {
  const prefix = `http-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return nodeIds.map((nodeId, i) => {
    const peers = nodeIds.filter(id => id !== nodeId);
    return new RaftClusterServer({
      httpPort: basePort + i,
      httpHost: '127.0.0.1',
      raft: {
        nodeId,
        peers,
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-cluster-server-test-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
    });
  });
}

/**
 * Helper: make an HTTP request to a RaftClusterServer.
 */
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
      res.on('data', chunk => { raw += chunk; });
      res.on('end', () => {
        try {
          resolve({ status: res.statusCode!, body: JSON.parse(raw) });
        } catch {
          resolve({ status: res.statusCode!, body: raw });
        }
      });
    });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

/**
 * Helper: GET request to cluster status endpoint.
 */
function getStatus(port: number): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    http.get(`http://127.0.0.1:${port}/cluster/status`, (res) => {
      let raw = '';
      res.on('data', chunk => { raw += chunk; });
      res.on('end', () => {
        try {
          resolve({ status: res.statusCode!, body: JSON.parse(raw) });
        } catch {
          resolve({ status: res.statusCode!, body: raw });
        }
      });
    }).on('error', reject);
  });
}

/**
 * Helper: wait for a condition with timeout.
 */
async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 5000,
  intervalMs = 50,
  label = 'condition'
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await predicate();
    if (result) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out waiting for ${label} after ${timeoutMs}ms`);
}

/**
 * Find the leader server among the cluster.
 */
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
  throw new Error('No leader elected');
}

/**
 * Get the HTTP port of a server. Since we constructed them with sequential ports,
 * use the index + base offset.
 */
function getPort(servers: RaftClusterServer[], server: RaftClusterServer, basePort: number): number {
  const idx = servers.indexOf(server);
  return basePort + idx;
}

describe('RaftClusterServer — HTTP Integration', () => {
  let servers: RaftClusterServer[] = [];
  let basePort: number;

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  describe('Cluster Status Endpoint', () => {
    it('returns node role, leader, and term', async () => {
      basePort = 18100 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      await findLeader(servers);

      const resp = await getStatus(basePort);
      expect(resp.status).toBe(200);
      expect(resp.body).toHaveProperty('nodeId');
      expect(resp.body).toHaveProperty('role');
      expect(resp.body).toHaveProperty('leader');
      expect(resp.body).toHaveProperty('term');
      expect(['leader', 'follower', 'candidate']).toContain(resp.body.role);
    }, TIMEOUT_MS);
  });

  describe('Write Operations Through Consensus', () => {
    it('CreateTable on leader succeeds and replicates', async () => {
      basePort = 18200 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(servers, leader, basePort);

      const resp = await request(leaderPort, 'CreateTable', {
        TableName: 'TestTable',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });

      expect(resp.status).toBe(200);
      expect(resp.body.TableDescription.TableName).toBe('TestTable');
      expect(resp.body.TableDescription.TableStatus).toBe('ACTIVE');

      // Verify replication to all nodes
      await waitFor(() => {
        return servers.every(s => {
          try {
            s.getRaftNode().getStore().getSchema('TestTable');
            return true;
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'table replicated to all nodes');
    }, TIMEOUT_MS);

    it('PutItem on leader replicates to followers', async () => {
      basePort = 18300 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(servers, leader, basePort);

      // Create table first
      await request(leaderPort, 'CreateTable', {
        TableName: 'Items',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      });

      // Wait for table to replicate
      await waitFor(() => servers.every(s => {
        try { s.getRaftNode().getStore().getSchema('Items'); return true; } catch { return false; }
      }), 3000, 50, 'table replicated');

      // Put item via leader HTTP
      const putResp = await request(leaderPort, 'PutItem', {
        TableName: 'Items',
        Item: { id: { S: 'item-1' }, data: { S: 'hello-world' } },
      });
      expect(putResp.status).toBe(200);

      // Verify replication
      await waitFor(() => {
        return servers.every(s => {
          const item = s.getRaftNode().getStore().get('Items', { id: { S: 'item-1' } });
          return item !== undefined && (item.data as any)?.S === 'hello-world';
        });
      }, 5000, 100, 'item replicated to all nodes');
    }, TIMEOUT_MS);

    it('write on follower returns NotLeaderException', async () => {
      basePort = 18400 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);

      // Find a follower
      const follower = servers.find(s => s !== leader)!;
      const followerPort = getPort(servers, follower, basePort);

      const resp = await request(followerPort, 'PutItem', {
        TableName: 'Items',
        Item: { id: { S: 'item-1' } },
      });

      expect(resp.status).toBe(503);
      expect(resp.body.__type).toBe('NotLeaderException');
      expect(resp.body.leader).toBeTruthy();
    }, TIMEOUT_MS);
  });

  describe('Read Operations', () => {
    it('GetItem from follower returns eventually consistent data', async () => {
      basePort = 18500 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(servers, leader, basePort);

      // Setup: create table and put item via leader
      await request(leaderPort, 'CreateTable', {
        TableName: 'ReadTest',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });
      await waitFor(() => servers.every(s => {
        try { s.getRaftNode().getStore().getSchema('ReadTest'); return true; } catch { return false; }
      }), 3000, 50, 'table replicated');

      await request(leaderPort, 'PutItem', {
        TableName: 'ReadTest',
        Item: { pk: { S: 'key-1' }, value: { N: '42' } },
      });

      // Wait for replication
      await waitFor(() => {
        return servers.every(s => {
          const item = s.getRaftNode().getStore().get('ReadTest', { pk: { S: 'key-1' } });
          return item !== undefined;
        });
      }, 5000, 100, 'item replicated');

      // Read from follower (eventual consistency)
      const follower = servers.find(s => s !== leader)!;
      const followerPort = getPort(servers, follower, basePort);

      const resp = await request(followerPort, 'GetItem', {
        TableName: 'ReadTest',
        Key: { pk: { S: 'key-1' } },
      });

      expect(resp.status).toBe(200);
      expect(resp.body.Item).toBeDefined();
      expect(resp.body.Item.pk).toEqual({ S: 'key-1' });
      expect(resp.body.Item.value).toEqual({ N: '42' });
    }, TIMEOUT_MS);

    it('consistent read on follower returns NotLeaderException', async () => {
      basePort = 18600 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);

      const follower = servers.find(s => s !== leader)!;
      const followerPort = getPort(servers, follower, basePort);

      const resp = await request(followerPort, 'GetItem', {
        TableName: 'ReadTest',
        Key: { pk: { S: 'key-1' } },
        ConsistentRead: true,
      });

      expect(resp.status).toBe(503);
      expect(resp.body.__type).toBe('NotLeaderException');
    }, TIMEOUT_MS);
  });

  describe('Failover via HTTP', () => {
    it('new leader accepts writes after old leader stops', async () => {
      basePort = 18700 + testCounter * 10;
      servers = createClusterServers(3, basePort);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(servers, leader, basePort);

      // Write data via old leader
      await request(leaderPort, 'CreateTable', {
        TableName: 'FailoverTest',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });
      await waitFor(() => servers.every(s => {
        try { s.getRaftNode().getStore().getSchema('FailoverTest'); return true; } catch { return false; }
      }), 3000, 50, 'table replicated');

      await request(leaderPort, 'PutItem', {
        TableName: 'FailoverTest',
        Item: { pk: { S: 'before-failover' }, val: { S: 'survived' } },
      });
      await waitFor(() => servers.every(s => {
        return s.getRaftNode().getStore().get('FailoverTest', { pk: { S: 'before-failover' } }) !== undefined;
      }), 3000, 50, 'item replicated');

      // Partition + stop old leader
      const nodeId = leader.getRaftNode().config.nodeId;
      for (const s of servers) {
        if (s !== leader) {
          InMemoryAdapter.addPartition(nodeId, s.getRaftNode().config.nodeId);
        }
      }
      await leader.stop();

      // Wait for new leader among remaining servers
      const remainingServers = servers.filter(s => s !== leader);
      const newLeader = await findLeader(remainingServers);
      const newLeaderPort = getPort(servers, newLeader, basePort);

      // Verify pre-failover data is accessible
      const getResp = await request(newLeaderPort, 'GetItem', {
        TableName: 'FailoverTest',
        Key: { pk: { S: 'before-failover' } },
      });
      expect(getResp.status).toBe(200);
      expect(getResp.body.Item.val).toEqual({ S: 'survived' });

      // Write new data via new leader (may need a brief retry while leader stabilizes)
      let putResp: { status: number; body: any } = { status: 0, body: {} };
      const putDeadline = Date.now() + 5000;
      while (Date.now() < putDeadline) {
        putResp = await request(newLeaderPort, 'PutItem', {
          TableName: 'FailoverTest',
          Item: { pk: { S: 'after-failover' }, val: { S: 'new-write' } },
        });
        if (putResp.status === 200) break;
        // Leader may not be fully ready yet — brief wait and retry
        await new Promise(r => setTimeout(r, 200));
      }
      expect(putResp.status).toBe(200);

      // Verify new write is accessible
      const getResp2 = await request(newLeaderPort, 'GetItem', {
        TableName: 'FailoverTest',
        Key: { pk: { S: 'after-failover' } },
      });
      expect(getResp2.status).toBe(200);
      expect(getResp2.body.Item.val).toEqual({ S: 'new-write' });
    }, TIMEOUT_MS);
  });
});
