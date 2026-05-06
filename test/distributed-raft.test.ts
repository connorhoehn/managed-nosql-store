/**
 * Integration tests for the distributed Raft consensus layer.
 *
 * Uses InMemoryAdapter for fast in-process network simulation with
 * real Raft consensus (leader election, log replication, failover).
 */

import { describe, it, expect, afterEach } from 'vitest';
import { InMemoryAdapter } from 'distributed-core';
import { DistributedRaftNode } from '../src/cluster/raft/DistributedRaftNode';

const TIMEOUT_MS = 15000;

// Use unique node IDs per test to avoid InMemoryAdapter collisions between tests
let testCounter = 0;

/**
 * Helper: create a 3-node Raft cluster using in-memory transport.
 */
function createClusterNodes(count = 3): DistributedRaftNode[] {
  const prefix = `t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return nodeIds.map(nodeId => {
    const peers = nodeIds.filter(id => id !== nodeId);
    return new DistributedRaftNode({
      nodeId,
      peers,
      useInMemoryTransport: true,
      dataDir: `/tmp/managed-nosql-raft-test-${Date.now()}-${prefix}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    });
  });
}

/**
 * Helper: wait for a condition with timeout.
 */
async function waitFor(
  predicate: () => boolean,
  timeoutMs = 5000,
  intervalMs = 50,
  label = 'condition'
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out waiting for ${label} after ${timeoutMs}ms`);
}

/**
 * Helper: partition a node from all its peers and then stop it.
 * This ensures the remaining nodes quickly detect the loss and re-elect.
 */
async function killNode(node: DistributedRaftNode, allNodes: DistributedRaftNode[]): Promise<void> {
  const nodeId = node.config.nodeId;
  // Partition from all other nodes so messages stop immediately
  for (const other of allNodes) {
    if (other !== node) {
      InMemoryAdapter.addPartition(nodeId, other.config.nodeId);
    }
  }
  await node.stop();
}

/**
 * Helper: wait for at least one leader across the cluster.
 * Returns the leader with the highest term (handles transient dual-leader during term transitions).
 */
async function waitForLeader(nodes: DistributedRaftNode[], timeoutMs = 10000): Promise<DistributedRaftNode> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = nodes.filter(n => n.isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      // Transient dual-leader during term transition — pick highest term
      leaders.sort((a, b) => b.getCurrentTerm() - a.getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  const roles = nodes.map(n => `${(n as any).config.nodeId}=${n.getRole()}(term=${n.getCurrentTerm()})`);
  throw new Error(`No leader elected within ${timeoutMs}ms. Roles: ${roles.join(', ')}`);
}

describe('Distributed Raft Consensus', () => {
  let nodes: DistributedRaftNode[] = [];

  afterEach(async () => {
    // Stop all nodes
    await Promise.allSettled(nodes.map(n => n.stop()));
    nodes = [];
  });

  describe('Leader Election', () => {
    it('elects a single leader in a 3-node cluster', async () => {
      nodes = createClusterNodes();

      // Start all nodes
      await Promise.all(nodes.map(n => n.start()));

      // Wait for leader election
      const leader = await waitForLeader(nodes);

      expect(leader.isLeader()).toBe(true);
      expect(leader.getRole()).toBe('leader');

      // All nodes should agree on who the leader is
      const leaderId = leader.getLeaderId();
      expect(leaderId).toBeTruthy();

      // Followers should see the same leader (eventually)
      await waitFor(
        () => nodes.every(n => n.getLeaderId() === leaderId),
        5000, 100, 'all nodes agree on leader'
      );
    }, TIMEOUT_MS);

    it('completes election within 5 seconds', async () => {
      nodes = createClusterNodes();

      const t0 = Date.now();
      await Promise.all(nodes.map(n => n.start()));
      await waitForLeader(nodes);
      const elapsed = Date.now() - t0;

      expect(elapsed).toBeLessThan(5000);
    }, TIMEOUT_MS);
  });

  describe('Write Replication', () => {
    it('replicates writes from leader to all followers', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);

      // Create table via Raft
      await leader.createTable({
        tableName: 'users',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      // Put an item via Raft
      await leader.put('users', {
        pk: { S: 'user-1' },
        sk: { S: 'profile' },
        name: { S: 'Alice' },
      });

      // Verify the write is visible on all nodes (replicated via Raft log)
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const store = n.getStore();
            const item = store.get('users', { pk: { S: 'user-1' }, sk: { S: 'profile' } });
            return item !== undefined && (item.name as any)?.S === 'Alice';
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'write replicated to all nodes');

      // Verify on each node
      for (const node of nodes) {
        const item = node.getStore().get('users', { pk: { S: 'user-1' }, sk: { S: 'profile' } });
        expect(item).toBeDefined();
        expect(item!.name).toEqual({ S: 'Alice' });
      }
    }, TIMEOUT_MS);

    it('replicates multiple writes in order', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);

      await leader.createTable({
        tableName: 'counters',
        hashKey: { name: 'id', type: 'S' },
        gsis: [],
        lsis: [],
      });

      // Write 10 items
      for (let i = 0; i < 10; i++) {
        await leader.put('counters', {
          id: { S: `item-${i}` },
          value: { N: String(i) },
        });
      }

      // Verify all writes replicated
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const store = n.getStore();
            for (let i = 0; i < 10; i++) {
              const item = store.get('counters', { id: { S: `item-${i}` } });
              if (!item || (item.value as any)?.N !== String(i)) return false;
            }
            return true;
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'all 10 writes replicated');
    }, TIMEOUT_MS);
  });

  describe('Leader Failover', () => {
    it('promotes a new leader after old leader stops', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);
      const oldLeaderId = leader.getLeaderId();

      // Write some data before failover
      await leader.createTable({
        tableName: 'data',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      for (let i = 0; i < 5; i++) {
        await leader.put('data', { pk: { S: `key-${i}` }, val: { N: String(i) } });
      }

      // Wait for replication to complete
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const store = n.getStore();
            return store.get('data', { pk: { S: 'key-4' } }) !== undefined;
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'pre-failover replication');

      // Kill the leader (partition + stop)
      await killNode(leader, nodes);

      // Remove the stopped leader from the active nodes list
      const remainingNodes = nodes.filter(n => n !== leader);

      // Wait for new leader election among remaining nodes
      const newLeader = await waitForLeader(remainingNodes);
      expect(newLeader.isLeader()).toBe(true);
      expect(newLeader.getLeaderId()).not.toBe(oldLeaderId);
    }, TIMEOUT_MS);

    it('data survives leader failover', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);

      // Write data
      await leader.createTable({
        tableName: 'persist',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      for (let i = 0; i < 20; i++) {
        await leader.put('persist', {
          pk: { S: `item-${i}` },
          data: { S: `value-${i}` },
        });
      }

      // Wait for replication
      await waitFor(() => {
        return nodes.every(n => {
          try {
            return n.getStore().get('persist', { pk: { S: 'item-19' } }) !== undefined;
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'pre-failover replication complete');

      // Kill the leader (partition + stop)
      await killNode(leader, nodes);
      const remainingNodes = nodes.filter(n => n !== leader);

      // Wait for new leader
      const newLeader = await waitForLeader(remainingNodes);

      // Verify ALL data is still accessible on the new leader
      for (let i = 0; i < 20; i++) {
        const item = newLeader.getStore().get('persist', { pk: { S: `item-${i}` } });
        expect(item).toBeDefined();
        expect(item!.data).toEqual({ S: `value-${i}` });
      }
    }, TIMEOUT_MS);
  });

  describe('Consistency After Failover', () => {
    it('reads remain consistent after failover', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);

      // Create table and write data
      await leader.createTable({
        tableName: 'consistent',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      // Write multiple items
      for (let i = 0; i < 10; i++) {
        await leader.put('consistent', {
          pk: { S: `key-${i}` },
          version: { N: String(i) },
        });
      }

      // Wait for replication to all nodes
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const item = n.getStore().get('consistent', { pk: { S: 'key-9' } });
            return item !== undefined && (item.version as any)?.N === '9';
          } catch {
            return false;
          }
        });
      }, 5000, 100, 'pre-failover replication');

      // Kill old leader (partition + stop)
      await killNode(leader, nodes);
      const remainingNodes = nodes.filter(n => n !== leader);

      // Wait for new leader
      const newLeader = await waitForLeader(remainingNodes);

      // All data written before failover should be consistently readable
      // on the new leader
      for (let i = 0; i < 10; i++) {
        const item = await newLeader.get('consistent', { pk: { S: `key-${i}` } }, true);
        expect(item).toBeDefined();
        expect(item!.version).toEqual({ N: String(i) });
      }

      // Also verify on the follower (eventual read)
      const follower = remainingNodes.find(n => n !== newLeader)!;
      for (let i = 0; i < 10; i++) {
        const item = await follower.get('consistent', { pk: { S: `key-${i}` } }, false);
        expect(item).toBeDefined();
        expect(item!.version).toEqual({ N: String(i) });
      }
    }, TIMEOUT_MS);

    it('eventual reads from follower return committed data', async () => {
      nodes = createClusterNodes();
      await Promise.all(nodes.map(n => n.start()));
      const leader = await waitForLeader(nodes);

      await leader.createTable({
        tableName: 'eventual',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      await leader.put('eventual', {
        pk: { S: 'test' },
        value: { S: 'hello' },
      });

      // Eventually the follower should have the data
      const follower = nodes.find(n => !n.isLeader())!;
      await waitFor(() => {
        try {
          const item = follower.getStore().get('eventual', { pk: { S: 'test' } });
          return item !== undefined && (item.value as any)?.S === 'hello';
        } catch {
          return false;
        }
      }, 5000, 100, 'eventual read consistency');

      // Eventually consistent read (no readIndex overhead)
      const item = await follower.get('eventual', { pk: { S: 'test' } }, false);
      expect(item).toBeDefined();
      expect(item!.value).toEqual({ S: 'hello' });
    }, TIMEOUT_MS);
  });
});
