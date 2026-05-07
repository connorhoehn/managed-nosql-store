/**
 * Tests for inline read repair during quorum reads.
 *
 * Covers:
 *   - Read repair detects stale replicas and writes back fresh value
 *   - Read repair is fire-and-forget (does not block read response)
 *   - Read repair is not triggered for R=1 (local) reads
 *   - Read repair stats tracking
 *   - Read repair can be disabled
 */

import { describe, it, expect, afterEach } from 'vitest';
import {
  QuorumReplicationLayer,
  InProcessReplicaTransport,
  createInProcessQuorumCluster,
  LWWResponseAggregator,
} from '../src/cluster/QuorumIntegration';
import {
  ReadRepairManager,
  CapturingAggregator,
} from '../src/cluster/ReadRepairManager';
import type { QuorumReplicationOptions } from '../src/cluster/ReplicationConfig';
import { ItemStore } from '../src/store/ItemStore';

const TIMEOUT_MS = 15000;

// ─── Helpers ────────────────────────────────────────────────────────────────

function defaultQuorumOptions(overrides?: Partial<QuorumReplicationOptions>): QuorumReplicationOptions {
  return {
    replicationFactor: 3,
    writeQuorum: 2,
    readQuorum: 2,
    replicaTimeoutMs: 5000,
    hintRetentionMs: 4 * 60 * 60 * 1000,
    maxHintsPerTarget: 10_000,
    ...overrides,
  };
}

async function createAndStartCluster(
  nodeIds: string[],
  options?: Partial<QuorumReplicationOptions>,
  readRepairEnabled = true,
): Promise<{ layers: Map<string, QuorumReplicationLayer>; transport: InProcessReplicaTransport }> {
  const opts = defaultQuorumOptions(options);
  const transport = new InProcessReplicaTransport();
  const layers = new Map<string, QuorumReplicationLayer>();

  for (const nodeId of nodeIds) {
    const store = new ItemStore();
    transport.registerStore(nodeId, store);

    const layer = new QuorumReplicationLayer({
      nodeId,
      replicas: nodeIds,
      quorumOptions: opts,
      store,
      replicaTransport: transport,
      readRepairEnabled,
    });
    layers.set(nodeId, layer);
  }

  // Create table on all nodes
  for (const [, layer] of layers) {
    layer.getStore().createTable({
      tableName: 'test-table',
      hashKey: { name: 'pk', type: 'S' },
    });
  }

  // Start all layers
  for (const [, layer] of layers) {
    await layer.start();
  }

  return { layers, transport };
}

// ─── CapturingAggregator Unit Tests ─────────────────────────────────────────

describe('CapturingAggregator', () => {
  it('should capture individual responses from aggregation', () => {
    const inner = new LWWResponseAggregator();
    const capturing = new CapturingAggregator(inner);

    const responses = [
      { nodeId: 'a', success: true, timestamp: 100, item: { pk: { S: 'old' } } },
      { nodeId: 'b', success: true, timestamp: 200, item: { pk: { S: 'new' } } },
    ];

    const result = capturing.aggregate(responses);

    expect(result.nodeId).toBe('b');
    expect(result.timestamp).toBe(200);
    expect(capturing.lastResponses).toHaveLength(2);
    expect(capturing.lastResponses[0].nodeId).toBe('a');
    expect(capturing.lastResponses[1].nodeId).toBe('b');
  });

  it('should clear captured responses', () => {
    const inner = new LWWResponseAggregator();
    const capturing = new CapturingAggregator(inner);

    capturing.aggregate([
      { nodeId: 'a', success: true, timestamp: 100 },
    ]);
    expect(capturing.lastResponses).toHaveLength(1);

    capturing.clear();
    expect(capturing.lastResponses).toHaveLength(0);
  });

  it('should overwrite previous responses on new aggregate call', () => {
    const inner = new LWWResponseAggregator();
    const capturing = new CapturingAggregator(inner);

    capturing.aggregate([
      { nodeId: 'a', success: true, timestamp: 100 },
      { nodeId: 'b', success: true, timestamp: 200 },
    ]);
    expect(capturing.lastResponses).toHaveLength(2);

    capturing.aggregate([
      { nodeId: 'c', success: true, timestamp: 300 },
    ]);
    expect(capturing.lastResponses).toHaveLength(1);
    expect(capturing.lastResponses[0].nodeId).toBe('c');
  });
});

// ─── ReadRepairManager Unit Tests ───────────────────────────────────────────

describe('ReadRepairManager', () => {
  it('should not repair when disabled', () => {
    const transport = new InProcessReplicaTransport();
    const manager = new ReadRepairManager(transport, 'node-0', { enabled: false });

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
      [
        { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
        { nodeId: 'node-1', success: true, timestamp: 100, item: { pk: { S: 'old' } } },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(0);
  });

  it('should not repair when winner has no item', () => {
    const transport = new InProcessReplicaTransport();
    const manager = new ReadRepairManager(transport, 'node-0');

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200 },
      [
        { nodeId: 'node-0', success: true, timestamp: 200 },
        { nodeId: 'node-1', success: true, timestamp: 100 },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(0);
  });

  it('should not repair when all replicas have same timestamp', () => {
    const transport = new InProcessReplicaTransport();
    const manager = new ReadRepairManager(transport, 'node-0');

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
      [
        { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
        { nodeId: 'node-1', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(0);
  });

  it('should attempt repair for stale replicas', async () => {
    const transport = new InProcessReplicaTransport();
    const store = new ItemStore();
    store.createTable({ tableName: 'test-table', hashKey: { name: 'pk', type: 'S' } });
    transport.registerStore('node-1', store);

    const manager = new ReadRepairManager(transport, 'node-0');

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' }, val: { S: 'fresh' } } },
      [
        { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' }, val: { S: 'fresh' } } },
        { nodeId: 'node-1', success: true, timestamp: 100, item: { pk: { S: 'x' }, val: { S: 'stale' } } },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(1);

    // Wait for async repair to complete
    await new Promise(resolve => setTimeout(resolve, 50));

    expect(manager.getStats().repairsSucceeded).toBe(1);

    // Verify the stale replica got the fresh value
    const repaired = await store.get('test-table', { pk: { S: 'x' } });
    expect(repaired).toBeDefined();
    expect((repaired as any).val).toEqual({ S: 'fresh' });
  });

  it('should handle repair failures gracefully', async () => {
    const transport = new InProcessReplicaTransport();
    // node-1 is partitioned — repair will fail
    transport.partitionNode('node-1');

    const manager = new ReadRepairManager(transport, 'node-0');

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
      [
        { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
        { nodeId: 'node-1', success: true, timestamp: 100, item: { pk: { S: 'old' } } },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(1);

    await new Promise(resolve => setTimeout(resolve, 50));
    expect(manager.getStats().repairsFailed).toBe(1);
    expect(manager.getStats().repairsSucceeded).toBe(0);
  });

  it('should reset stats', () => {
    const transport = new InProcessReplicaTransport();
    const manager = new ReadRepairManager(transport, 'node-0');

    manager.maybeRepair(
      { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
      [
        { nodeId: 'node-0', success: true, timestamp: 200, item: { pk: { S: 'x' } } },
        { nodeId: 'node-1', success: true, timestamp: 100, item: { pk: { S: 'old' } } },
      ],
      'test-table',
      { pk: { S: 'x' } },
    );

    expect(manager.getStats().repairsAttempted).toBe(1);
    manager.resetStats();
    expect(manager.getStats().repairsAttempted).toBe(0);
  });
});

// ─── Integration: Read Repair with QuorumReplicationLayer ───────────────────

describe('Read Repair — Integration with QuorumReplicationLayer', () => {
  let layers: Map<string, QuorumReplicationLayer>;
  let transport: InProcessReplicaTransport;

  afterEach(async () => {
    if (layers) {
      for (const [, layer] of layers) {
        await layer.stop();
      }
    }
  });

  it('should repair stale replica after quorum read detects divergence', async () => {
    // Use readQuorum=3 (ALL) to ensure all replicas respond before aggregation,
    // which guarantees the stale replica is included in the response set for
    // read repair detection.
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
      readQuorum: 3,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;

    // Write normally (all 3 get the data)
    await writer.put('test-table', { pk: { S: 'key1' }, val: { S: 'v1' } });

    // Now simulate divergence: partition node-2 and write a newer value
    transport.partitionNode('node-2');
    await writer.put('test-table', { pk: { S: 'key1' }, val: { S: 'v2' } });

    // Heal the partition
    transport.healNode('node-2');

    // At this point node-2 has val=v1, nodes 0 and 1 have val=v2
    const staleItem = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'key1' } });
    expect((staleItem as any).val).toEqual({ S: 'v1' });

    // Perform a quorum read from node-0 — should return v2 and repair node-2
    const readResult = await writer.get('test-table', { pk: { S: 'key1' } }, 'QUORUM');
    expect((readResult as any).val).toEqual({ S: 'v2' });

    // Give the async repair time to complete
    await new Promise(resolve => setTimeout(resolve, 100));

    // Verify node-2 was repaired
    const repaired = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'key1' } });
    expect((repaired as any).val).toEqual({ S: 'v2' });

    // Verify repair stats
    const repairManager = writer.getReadRepairManager();
    expect(repairManager).not.toBeNull();
    const stats = repairManager!.getStats();
    expect(stats.repairsAttempted).toBeGreaterThanOrEqual(1);
    expect(stats.repairsSucceeded).toBeGreaterThanOrEqual(1);
  }, TIMEOUT_MS);

  it('should not trigger read repair for R=1 (local) reads', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
      readQuorum: 1,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    await writer.put('test-table', { pk: { S: 'key1' }, val: { S: 'v1' } });

    // Local read (R=1) should not trigger read repair
    await writer.get('test-table', { pk: { S: 'key1' } }, 'ONE');

    const repairManager = writer.getReadRepairManager();
    expect(repairManager!.getStats().repairsAttempted).toBe(0);
  }, TIMEOUT_MS);

  it('should expose ReadRepairManager as null when disabled', async () => {
    const result = await createAndStartCluster(
      ['node-0', 'node-1', 'node-2'],
      { replicationFactor: 3, writeQuorum: 2, readQuorum: 2 },
      false, // readRepairEnabled = false
    );
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    expect(writer.getReadRepairManager()).toBeNull();
  }, TIMEOUT_MS);

  it('should not block read response while repair is in progress', async () => {
    // Use readQuorum=3 so the stale replica is included in aggregation
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
      readQuorum: 3,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    await writer.put('test-table', { pk: { S: 'key1' }, val: { S: 'v1' } });

    // Partition node-2 and write newer value
    transport.partitionNode('node-2');
    await writer.put('test-table', { pk: { S: 'key1' }, val: { S: 'v2' } });
    transport.healNode('node-2');

    // The read should return quickly even if repair would take time
    const start = Date.now();
    const readResult = await writer.get('test-table', { pk: { S: 'key1' } }, 'QUORUM');
    const elapsed = Date.now() - start;

    expect((readResult as any).val).toEqual({ S: 'v2' });
    // The read should complete well under 1 second (repair is async)
    expect(elapsed).toBeLessThan(2000);
  }, TIMEOUT_MS);
});
