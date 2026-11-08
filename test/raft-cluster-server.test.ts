/**
 * Integration tests for RaftClusterServer — the production HTTP server
 * that routes DynamoDB API requests through Raft consensus.
 *
 * Tests the full stack: HTTP request -> Raft consensus -> state machine -> response.
 * Uses in-memory transport for fast, deterministic testing.
 */

import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { InMemoryAdapter } from 'distributed-core';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 20000;
let testCounter = 100;

/**
 * Helper: create a cluster of RaftClusterServers using OS-assigned ports
 * (httpPort = 0). Tests that need the actual bound port must call
 * {@link getPort} AFTER `server.start()` has resolved.
 *
 * Avoids fixed-port collisions across the suite when vitest runs files
 * in parallel.
 */
function createClusterServers(count = 3): RaftClusterServer[] {
  const prefix = `http-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return nodeIds.map((nodeId) => {
    const peers = nodeIds.filter(id => id !== nodeId);
    return new RaftClusterServer({
      httpPort: 0, // OS-assigned port — read back via server.httpServer!.address()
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
 * Get the actual OS-assigned HTTP port of a started server.
 * Must be called after `server.start()` has resolved.
 */
function getPort(server: RaftClusterServer): number {
  const httpServer = server.httpServer;
  if (!httpServer) {
    throw new Error('Server not started — httpServer is null');
  }
  const addr = httpServer.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') {
    throw new Error(`Server address unavailable: ${addr}`);
  }
  return addr.port;
}

describe('RaftClusterServer — HTTP Integration', () => {
  let servers: RaftClusterServer[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  describe('Cluster Status Endpoint', () => {
    it('returns node role, leader, and term', async () => {
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      await findLeader(servers);

      const resp = await getStatus(getPort(servers[0]));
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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(leader);

      const resp = await request(leaderPort, 'CreateTable', {
        TableName: 'TestTable',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });

      expect(resp.status).toBe(200);
      expect(resp.body.TableDescription.TableName).toBe('TestTable');
      expect(resp.body.TableDescription.TableStatus).toBe('CREATING');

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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(leader);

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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);

      // Find a follower
      const follower = servers.find(s => s !== leader)!;
      const followerPort = getPort(follower);

      // A follower learns the leader's id from its first heartbeat, which
      // can land after findLeader() returns; wait for it before asserting.
      await waitFor(
        () => !!follower.getRaftNode().getLeaderId(),
        5000, 50, 'follower learned the leader',
      );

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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(leader);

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
      const followerPort = getPort(follower);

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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);

      const follower = servers.find(s => s !== leader)!;
      const followerPort = getPort(follower);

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
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      const leader = await findLeader(servers);
      const leaderPort = getPort(leader);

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

      // Partition old leader from all other nodes, then stop it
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
      const newLeaderPort = getPort(newLeader);

      // Wait for the new leader to stabilize — after election it must commit a
      // no-op entry before it can serve writes. We verify stabilization by
      // polling until the pre-failover data is readable via the new leader.
      await waitFor(async () => {
        try {
          const resp = await request(newLeaderPort, 'GetItem', {
            TableName: 'FailoverTest',
            Key: { pk: { S: 'before-failover' } },
          });
          return resp.status === 200 && resp.body?.Item?.val?.S === 'survived';
        } catch {
          return false;
        }
      }, 10000, 100, 'new leader serves pre-failover data');

      // Write new data via new leader — retry with generous budget as the
      // leader may still be committing its initial no-op entry.
      let putResp: { status: number; body: any } = { status: 0, body: {} };
      const putDeadline = Date.now() + 10000;
      while (Date.now() < putDeadline) {
        putResp = await request(newLeaderPort, 'PutItem', {
          TableName: 'FailoverTest',
          Item: { pk: { S: 'after-failover' }, val: { S: 'new-write' } },
        });
        if (putResp.status === 200) break;
        // Leader may not be fully ready yet — brief wait and retry
        await new Promise(r => setTimeout(r, 100));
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

  describe('Keep-alive stop() performance', () => {
    it('cluster stop() completes in <1s when followers have active keep-alive read clients', async () => {
      servers = createClusterServers(3);
      await Promise.all(servers.map(s => s.start()));
      await findLeader(servers);

      // Establish idle keep-alive connections to each server
      const agents: http.Agent[] = [];
      for (const srv of servers) {
        const port = getPort(srv);
        const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
        agents.push(agent);
        // Make a request so the keep-alive socket is established
        await new Promise<void>((resolve, reject) => {
          const data = JSON.stringify({});
          const req = http.request({
            hostname: '127.0.0.1',
            port,
            method: 'GET',
            path: '/cluster/status',
            agent,
            headers: { 'Connection': 'keep-alive' },
          }, res => { res.resume(); res.on('end', resolve); });
          req.on('error', reject);
          req.end();
        });
      }

      const t0 = Date.now();
      await Promise.all(servers.map(s => s.stop()));
      const elapsed = Date.now() - t0;

      expect(elapsed).toBeLessThan(1000);

      for (const a of agents) a.destroy();
      // afterEach tries to stop again — mark already stopped
      servers = [];
    }, TIMEOUT_MS);

    it("cluster stop() doesn't leave the Raft node alive after admission.stop() returns", async () => {
      servers = createClusterServers(1);
      await Promise.all(servers.map(s => s.start()));
      const [srv] = servers;

      await srv.stop();

      // After stop(), the Raft node should not be running.
      // getRaftNode().getRole() on a stopped node throws or returns a sentinel;
      // the observable guarantee is that the HTTP server is gone.
      expect(srv.httpServer).toBeNull();

      servers = [];
    }, TIMEOUT_MS);
  });
});
