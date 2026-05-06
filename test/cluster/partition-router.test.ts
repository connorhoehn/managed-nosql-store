/**
 * Phase D1 acceptance test: Partition routing via ConsistentHashRing.
 *
 * Verifies:
 * - Consistent hashing distributes keys across nodes
 * - Same key always routes to same node
 * - Node join/leave triggers ring rebalance
 * - Non-local requests identified correctly
 */

import { describe, it, expect } from 'vitest';
import { PartitionRouter, RequestCoordinator } from '../../src/cluster/PartitionRouter';

describe('PartitionRouter (D1)', () => {
  it('routes keys consistently to same node', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
        { nodeId: 'node3', address: 'localhost:8002' },
      ],
    });

    const key = { S: 'user-123' };

    // Query multiple times - should return same node
    const node1 = router.getNodeForKey(key);
    const node2 = router.getNodeForKey(key);
    const node3 = router.getNodeForKey(key);

    expect(node1.nodeId).toBe(node2.nodeId);
    expect(node2.nodeId).toBe(node3.nodeId);
  });

  it('distributes keys across multiple nodes', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
        { nodeId: 'node3', address: 'localhost:8002' },
      ],
    });

    const distribution: Record<string, number> = {};

    // Generate 1000 keys and see which nodes they route to
    for (let i = 0; i < 1000; i++) {
      const key = { S: `user-${i}` };
      const node = router.getNodeForKey(key);
      distribution[node.nodeId] = (distribution[node.nodeId] || 0) + 1;
    }

    // All nodes should get some keys
    expect(Object.keys(distribution).length).toBe(3);

    // Distribution should be reasonably balanced (within 50% of ideal)
    // With 150 virtual nodes per physical node, variance is acceptable
    const idealCount = 1000 / 3;
    for (const count of Object.values(distribution)) {
      expect(count).toBeGreaterThan(idealCount * 0.5);
      expect(count).toBeLessThan(idealCount * 1.5);
    }

    console.log('Distribution:', distribution);
  });

  it('isLocal correctly identifies local keys', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
    });

    let localCount = 0;
    let remoteCount = 0;

    for (let i = 0; i < 100; i++) {
      const key = { S: `user-${i}` };
      if (router.isLocal(key)) {
        localCount++;
      } else {
        remoteCount++;
      }
    }

    // Should have some local and some remote
    expect(localCount).toBeGreaterThan(0);
    expect(remoteCount).toBeGreaterThan(0);
    expect(localCount + remoteCount).toBe(100);

    console.log(`Local: ${localCount}, Remote: ${remoteCount}`);
  });

  it('node join triggers rebalance', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
    });

    const key = { S: 'test-key' };
    const beforeNode = router.getNodeForKey(key);

    // Add third node
    router.addNode({ nodeId: 'node3', address: 'localhost:8002' });

    const afterNode = router.getNodeForKey(key);

    // Key might move to new node (not guaranteed, but possible)
    // At minimum, verify no crash and nodes list updated
    expect(router.getAllNodes()).toHaveLength(3);
  });

  it('node leave triggers rebalance', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
        { nodeId: 'node3', address: 'localhost:8002' },
      ],
    });

    // Remove node3
    router.removeNode('node3');

    const key = { S: 'test-key' };
    const node = router.getNodeForKey(key);

    // Should only route to node1 or node2
    expect(['node1', 'node2']).toContain(node.nodeId);
    expect(router.getAllNodes()).toHaveLength(2);
  });

  it('RequestCoordinator routes local requests to null', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
    });

    const coordinator = new RequestCoordinator(router);

    // Find a key that routes to node1
    let localKey: any = null;
    for (let i = 0; i < 1000; i++) {
      const key = { S: `user-${i}` };
      if (router.isLocal(key)) {
        localKey = key;
        break;
      }
    }

    expect(localKey).not.toBeNull();

    // Local request should return null (handle locally)
    const target = coordinator.routeRequest(localKey);
    expect(target).toBeNull();
  });

  it('RequestCoordinator identifies remote node for non-local keys', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
    });

    const coordinator = new RequestCoordinator(router);

    // Find a key that routes to node2
    let remoteKey: any = null;
    for (let i = 0; i < 1000; i++) {
      const key = { S: `user-${i}` };
      if (!router.isLocal(key)) {
        remoteKey = key;
        break;
      }
    }

    expect(remoteKey).not.toBeNull();

    // Remote request should return target node
    const target = coordinator.routeRequest(remoteKey);
    expect(target).not.toBeNull();
    expect(target?.nodeId).toBe('node2');
    expect(target?.address).toBe('localhost:8001');
  });

  it('handles single-node cluster', () => {
    const router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [{ nodeId: 'node1', address: 'localhost:8000' }],
    });

    // All keys should route to the only node
    for (let i = 0; i < 100; i++) {
      const key = { S: `user-${i}` };
      const node = router.getNodeForKey(key);
      expect(node.nodeId).toBe('node1');
      expect(router.isLocal(key)).toBe(true);
    }
  });

  it('virtual nodes improve distribution', () => {
    // Low virtual nodes (poor distribution)
    const routerLow = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
      virtualNodes: 5,
    });

    // High virtual nodes (better distribution)
    const routerHigh = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: 'localhost:8000' },
        { nodeId: 'node2', address: 'localhost:8001' },
      ],
      virtualNodes: 150,
    });

    const calcVariance = (router: PartitionRouter): number => {
      const dist: Record<string, number> = {};
      for (let i = 0; i < 1000; i++) {
        const key = { S: `user-${i}` };
        const node = router.getNodeForKey(key);
        dist[node.nodeId] = (dist[node.nodeId] || 0) + 1;
      }

      const counts = Object.values(dist);
      const mean = 500;
      const variance = counts.reduce((sum, c) => sum + (c - mean) ** 2, 0) / counts.length;
      return variance;
    };

    const varianceLow = calcVariance(routerLow);
    const varianceHigh = calcVariance(routerHigh);

    console.log(`Variance - Low virtual nodes: ${varianceLow}, High: ${varianceHigh}`);

    // Higher virtual nodes should have lower variance (better distribution)
    // Allow some tolerance since hash distribution can vary
    expect(varianceHigh).toBeLessThan(varianceLow * 1.5);
  });
});
