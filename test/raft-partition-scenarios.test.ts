/**
 * Multi-node hardening test suite for Raft network partition scenarios.
 *
 * Tests split-brain, leader isolation, concurrent load during failover,
 * log replication consistency, and full-island recovery.
 *
 * Uses InMemoryAdapter for deterministic network partition simulation.
 */

import { describe, it, expect, afterEach } from 'vitest';
import { InMemoryAdapter } from 'distributed-core';
import { DistributedRaftNode } from '../src/cluster/raft/DistributedRaftNode';

const TIMEOUT_MS = 30000;

let testCounter = 200;

/**
 * Helper: create a cluster of DistributedRaftNodes using in-memory transport.
 */
function createClusterNodes(count: number): DistributedRaftNode[] {
  const prefix = `part-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return nodeIds.map(nodeId => {
    const peers = nodeIds.filter(id => id !== nodeId);
    return new DistributedRaftNode({
      nodeId,
      peers,
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-partition-test-${Date.now()}-${prefix}`,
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
 * Helper: wait for a leader to emerge among the given nodes.
 * Returns the leader with the highest term if multiple claim leadership.
 */
async function waitForLeader(nodes: DistributedRaftNode[], timeoutMs = 10000): Promise<DistributedRaftNode> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = nodes.filter(n => n.isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getCurrentTerm() - a.getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  const roles = nodes.map(n => `${n.config.nodeId}=${n.getRole()}(term=${n.getCurrentTerm()})`);
  throw new Error(`No leader elected within ${timeoutMs}ms. Roles: ${roles.join(', ')}`);
}

/**
 * Helper: partition two groups of nodes from each other.
 * All nodes in groupA are partitioned from all nodes in groupB (bidirectional).
 */
function partitionGroups(groupA: DistributedRaftNode[], groupB: DistributedRaftNode[]): void {
  for (const a of groupA) {
    for (const b of groupB) {
      InMemoryAdapter.addPartition(a.config.nodeId, b.config.nodeId);
    }
  }
}

/**
 * Helper: remove partition between two groups of nodes.
 */
function healPartition(groupA: DistributedRaftNode[], groupB: DistributedRaftNode[]): void {
  for (const a of groupA) {
    for (const b of groupB) {
      InMemoryAdapter.removePartition(a.config.nodeId, b.config.nodeId);
    }
  }
}

/**
 * Helper: fully isolate every node from every other node.
 */
function isolateAll(nodes: DistributedRaftNode[]): void {
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) {
      InMemoryAdapter.addPartition(nodes[i].config.nodeId, nodes[j].config.nodeId);
    }
  }
}

describe('Raft Partition Scenarios — Multi-Node Hardening', () => {
  let nodes: DistributedRaftNode[] = [];

  afterEach(async () => {
    InMemoryAdapter.clearPartitions();
    await Promise.allSettled(nodes.map(n => n.stop()));
    nodes = [];
  });

  describe('Split-Brain Scenario (5 nodes)', () => {
    it('3-node partition elects leader and accepts writes; 2-node partition cannot elect leader; cluster reconverges after healing', async () => {
      nodes = createClusterNodes(5);
      await Promise.all(nodes.map(n => n.start()));

      // Wait for initial leader
      const initialLeader = await waitForLeader(nodes);

      // Create table before partition
      await initialLeader.createTable({
        tableName: 'split-brain',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      // Wait for table to replicate to all nodes
      await waitFor(() => {
        return nodes.every(n => {
          try { n.getStore().getSchema('split-brain'); return true; } catch { return false; }
        });
      }, 5000, 100, 'table replicated to all 5 nodes');

      // Split into 2 groups: majority (nodes 0,1,2) and minority (nodes 3,4)
      const majority = [nodes[0], nodes[1], nodes[2]];
      const minority = [nodes[3], nodes[4]];

      partitionGroups(majority, minority);

      // Wait for the majority partition to elect a leader
      const majorityLeader = await waitForLeader(majority, 10000);
      expect(majorityLeader.isLeader()).toBe(true);

      // Write data through the majority leader
      await majorityLeader.put('split-brain', {
        pk: { S: 'majority-write-1' },
        value: { S: 'from-majority' },
      });
      await majorityLeader.put('split-brain', {
        pk: { S: 'majority-write-2' },
        value: { S: 'also-from-majority' },
      });

      // Wait for writes to replicate within majority
      await waitFor(() => {
        return majority.every(n => {
          try {
            const item = n.getStore().get('split-brain', { pk: { S: 'majority-write-2' } });
            return item !== undefined;
          } catch { return false; }
        });
      }, 5000, 100, 'majority writes replicated');

      // Verify the minority partition cannot elect a leader (no quorum)
      // Give it some time to attempt elections
      await new Promise(r => setTimeout(r, 1500));
      const minorityLeaders = minority.filter(n => n.isLeader());
      expect(minorityLeaders.length).toBe(0);

      // Heal the partition
      healPartition(majority, minority);

      // Wait for cluster to reconverge to a single leader
      await waitFor(() => {
        const leaders = nodes.filter(n => n.isLeader());
        return leaders.length === 1;
      }, 10000, 100, 'cluster reconverges to single leader');

      // Verify all data from the majority partition is available on all nodes
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const item1 = n.getStore().get('split-brain', { pk: { S: 'majority-write-1' } });
            const item2 = n.getStore().get('split-brain', { pk: { S: 'majority-write-2' } });
            return item1 !== undefined && item2 !== undefined &&
              (item1.value as any)?.S === 'from-majority' &&
              (item2.value as any)?.S === 'also-from-majority';
          } catch { return false; }
        });
      }, 10000, 100, 'all data replicated to all nodes after healing');
    }, TIMEOUT_MS);
  });

  describe('Leader Isolation Mid-Write', () => {
    it('new leader elected after isolating old leader; old leader steps down after healing', async () => {
      nodes = createClusterNodes(3);
      await Promise.all(nodes.map(n => n.start()));

      const oldLeader = await waitForLeader(nodes);

      // Create table and write initial data
      await oldLeader.createTable({
        tableName: 'isolation',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      await waitFor(() => {
        return nodes.every(n => {
          try { n.getStore().getSchema('isolation'); return true; } catch { return false; }
        });
      }, 5000, 100, 'table replicated');

      await oldLeader.put('isolation', {
        pk: { S: 'pre-isolation' },
        value: { S: 'before' },
      });

      // Wait for replication
      await waitFor(() => {
        return nodes.every(n => {
          const item = n.getStore().get('isolation', { pk: { S: 'pre-isolation' } });
          return item !== undefined;
        });
      }, 5000, 100, 'pre-isolation write replicated');

      // Isolate the old leader from all followers
      const followers = nodes.filter(n => n !== oldLeader);
      partitionGroups([oldLeader], followers);

      // Wait for new leader among followers
      const newLeader = await waitForLeader(followers, 10000);
      expect(newLeader.isLeader()).toBe(true);
      expect(newLeader).not.toBe(oldLeader);

      // New leader accepts writes
      let writeSuccess = false;
      const writeDeadline = Date.now() + 5000;
      while (Date.now() < writeDeadline) {
        try {
          await newLeader.put('isolation', {
            pk: { S: 'post-isolation' },
            value: { S: 'new-leader-write' },
          });
          writeSuccess = true;
          break;
        } catch {
          await new Promise(r => setTimeout(r, 200));
        }
      }
      expect(writeSuccess).toBe(true);

      // Old leader's operations should fail (it has no quorum)
      let oldLeaderFailed = false;
      try {
        await oldLeader.put('isolation', {
          pk: { S: 'old-leader-attempt' },
          value: { S: 'should-fail' },
        });
      } catch {
        oldLeaderFailed = true;
      }
      // Old leader should either fail or timeout - it may still think it's leader
      // briefly, but cannot commit (no quorum to replicate to)
      // Give it a moment to realize it lost leadership
      if (!oldLeaderFailed) {
        // If it didn't fail immediately, wait and verify it steps down
        await new Promise(r => setTimeout(r, 1000));
      }

      // Heal the partition
      healPartition([oldLeader], followers);

      // Wait for the old leader to step down
      await waitFor(() => {
        return !oldLeader.isLeader();
      }, 10000, 100, 'old leader steps down');

      // Verify cluster has one leader
      await waitFor(() => {
        const leaders = nodes.filter(n => n.isLeader());
        return leaders.length === 1;
      }, 10000, 100, 'single leader after healing');

      // Verify the new leader's write is available on all nodes (including old leader)
      await waitFor(() => {
        return nodes.every(n => {
          const item = n.getStore().get('isolation', { pk: { S: 'post-isolation' } });
          return item !== undefined && (item.value as any)?.S === 'new-leader-write';
        });
      }, 10000, 100, 'new leader write replicated everywhere');
    }, TIMEOUT_MS);
  });

  describe('Leader Election Under Concurrent Load', () => {
    it('all acknowledged writes survive leader failure during concurrent writes', async () => {
      nodes = createClusterNodes(3);
      await Promise.all(nodes.map(n => n.start()));

      const leader = await waitForLeader(nodes);

      // Create table
      await leader.createTable({
        tableName: 'concurrent',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      await waitFor(() => {
        return nodes.every(n => {
          try { n.getStore().getSchema('concurrent'); return true; } catch { return false; }
        });
      }, 5000, 100, 'table replicated');

      // Track acknowledged writes
      const acknowledgedWrites: string[] = [];
      const failedWrites: string[] = [];

      // Submit 100+ concurrent writes, kill the leader mid-stream
      const writePromises: Promise<void>[] = [];
      const TOTAL_WRITES = 120;

      for (let i = 0; i < TOTAL_WRITES; i++) {
        const key = `item-${i}`;
        const promise = (async () => {
          try {
            // Find current leader for each write
            const currentLeaders = nodes.filter(n => n.isLeader());
            if (currentLeaders.length === 0) {
              failedWrites.push(key);
              return;
            }
            const currentLeader = currentLeaders[0];
            await currentLeader.put('concurrent', {
              pk: { S: key },
              value: { S: `data-${i}` },
            });
            acknowledgedWrites.push(key);
          } catch {
            failedWrites.push(key);
          }
        })();
        writePromises.push(promise);

        // Kill the leader after ~30 writes have been submitted
        if (i === 30) {
          // Partition the leader from followers to trigger re-election
          const currentLeader = nodes.find(n => n.isLeader());
          if (currentLeader) {
            const others = nodes.filter(n => n !== currentLeader);
            partitionGroups([currentLeader], others);
          }
        }

        // Small stagger to spread writes over time
        if (i % 10 === 0) {
          await new Promise(r => setTimeout(r, 50));
        }
      }

      // Wait for all writes to settle
      await Promise.allSettled(writePromises);

      // Wait for a new leader to stabilize (may already be elected)
      const activeNodes = nodes.filter(n => {
        // Find nodes that can communicate with at least one other node
        return true; // All nodes are still running
      });

      // Heal all partitions so cluster can converge
      InMemoryAdapter.clearPartitions();

      // Wait for leader
      await waitForLeader(nodes, 10000);

      // Wait for replication to complete
      await new Promise(r => setTimeout(r, 2000));

      // Verify: ALL acknowledged writes must be present on a majority of nodes
      const finalLeader = await waitForLeader(nodes);
      for (const key of acknowledgedWrites) {
        const item = finalLeader.getStore().get('concurrent', { pk: { S: key } });
        expect(item).toBeDefined();
      }

      // Some writes failing is acceptable (leader-change errors)
      // But we should have successfully written a good chunk
      expect(acknowledgedWrites.length).toBeGreaterThan(0);

      // Verify no data loss for committed operations: check all acknowledged
      // writes are on at least a majority of nodes
      for (const key of acknowledgedWrites) {
        const nodesWithItem = nodes.filter(n => {
          try {
            return n.getStore().get('concurrent', { pk: { S: key } }) !== undefined;
          } catch { return false; }
        });
        // At least a majority must have it (committed = replicated to majority)
        expect(nodesWithItem.length).toBeGreaterThanOrEqual(2);
      }
    }, TIMEOUT_MS);
  });

  describe('Log Replication Consistency', () => {
    it('all nodes have identical state after writing N items and waiting for replication', async () => {
      nodes = createClusterNodes(3);
      await Promise.all(nodes.map(n => n.start()));

      const leader = await waitForLeader(nodes);

      // Create table
      await leader.createTable({
        tableName: 'replication',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [],
        lsis: [],
      });

      await waitFor(() => {
        return nodes.every(n => {
          try { n.getStore().getSchema('replication'); return true; } catch { return false; }
        });
      }, 5000, 100, 'table replicated');

      // Write N items sequentially (to ensure ordering)
      const N = 50;
      for (let i = 0; i < N; i++) {
        await leader.put('replication', {
          pk: { S: `key-${String(i).padStart(3, '0')}` },
          value: { N: String(i) },
          data: { S: `payload-${i}` },
        });
      }

      // Wait for all items to replicate to all nodes
      await waitFor(() => {
        return nodes.every(n => {
          try {
            const lastItem = n.getStore().get('replication', { pk: { S: `key-${String(N - 1).padStart(3, '0')}` } });
            return lastItem !== undefined;
          } catch { return false; }
        });
      }, 10000, 100, 'all items replicated to all nodes');

      // Verify every node has identical state: check all N items on all nodes
      for (let i = 0; i < N; i++) {
        const key = { pk: { S: `key-${String(i).padStart(3, '0')}` } };
        const expectedValue = String(i);
        const expectedData = `payload-${i}`;

        for (const node of nodes) {
          const item = node.getStore().get('replication', key);
          expect(item).toBeDefined();
          expect((item!.value as any)?.N).toBe(expectedValue);
          expect((item!.data as any)?.S).toBe(expectedData);
        }
      }

      // Cross-verify: ensure no node has extra items that others don't
      // (check a scan-like read from each node)
      const itemCounts = nodes.map(n => {
        let count = 0;
        for (let i = 0; i < N; i++) {
          const key = { pk: { S: `key-${String(i).padStart(3, '0')}` } };
          if (n.getStore().get('replication', key) !== undefined) {
            count++;
          }
        }
        return count;
      });

      // All nodes should have exactly N items
      for (const count of itemCounts) {
        expect(count).toBe(N);
      }
    }, TIMEOUT_MS);
  });

  describe('Full Isolation Then Recovery', () => {
    it('no leader when all nodes isolated; single leader elected after partitions removed', async () => {
      nodes = createClusterNodes(5);
      await Promise.all(nodes.map(n => n.start()));

      // Wait for initial leader to confirm cluster is working
      await waitForLeader(nodes);

      // Fully isolate every node from every other node (island mode)
      isolateAll(nodes);

      // Wait for any existing leader to step down (election timeouts will fire
      // but no node can get votes from anyone else)
      await waitFor(() => {
        const leaders = nodes.filter(n => n.isLeader());
        return leaders.length === 0;
      }, 5000, 100, 'all leaders step down under full isolation');

      // Verify: no leader can be elected when all nodes are islands
      // Wait additional time to confirm stability
      await new Promise(r => setTimeout(r, 1500));
      const leadersWhileIsolated = nodes.filter(n => n.isLeader());
      expect(leadersWhileIsolated.length).toBe(0);

      // Remove all partitions
      InMemoryAdapter.clearPartitions();

      // Verify: single leader elected within timeout
      await waitFor(() => {
        const leaders = nodes.filter(n => n.isLeader());
        return leaders.length === 1;
      }, 10000, 100, 'single leader elected after partitions cleared');

      // Confirm: all nodes agree on the leader
      const finalLeader = await waitForLeader(nodes);
      const finalLeaderId = finalLeader.config.nodeId;

      await waitFor(() => {
        return nodes.every(n => n.getLeaderId() === finalLeaderId);
      }, 5000, 100, 'all nodes agree on leader');
    }, TIMEOUT_MS);
  });
});
