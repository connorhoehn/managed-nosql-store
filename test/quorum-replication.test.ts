/**
 * Tests for quorum-based replication (Stream A — eventual consistency path).
 *
 * Covers:
 *   - Tunable R+W: verify writes succeed with W acks and reads with R acks
 *   - Hinted handoff on partition: writes to unavailable replicas are queued
 *   - Eventual convergence after partition heal: hints drain and data syncs
 *   - Replication config: mode selection and parameter validation
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import {
  QuorumReplicationLayer,
  InProcessReplicaTransport,
  createInProcessQuorumCluster,
  LWWResponseAggregator,
} from '../src/cluster/QuorumIntegration';
import {
  ReplicationConfig,
  resolveReplicationConfig,
  replicationConfigFromEnv,
  DEFAULT_REPLICATION_CONFIG,
} from '../src/cluster/ReplicationConfig';
import type { QuorumReplicationOptions } from '../src/cluster/ReplicationConfig';
import { ItemStore } from '../src/store/ItemStore';

const TIMEOUT_MS = 15000;

// ─── Helpers ────────────────────────────────────────────────────────────────

function defaultQuorumOptions(overrides?: Partial<QuorumReplicationOptions>): QuorumReplicationOptions {
  return {
    replicationFactor: 3,
    writeQuorum: 2,
    readQuorum: 1,
    replicaTimeoutMs: 5000,
    hintRetentionMs: 4 * 60 * 60 * 1000,
    maxHintsPerTarget: 10_000,
    ...overrides,
  };
}

async function createAndStartCluster(
  nodeIds: string[],
  options?: Partial<QuorumReplicationOptions>
): Promise<{ layers: Map<string, QuorumReplicationLayer>; transport: InProcessReplicaTransport }> {
  const opts = defaultQuorumOptions(options);
  const { layers, transport } = createInProcessQuorumCluster(nodeIds, opts);

  // Create table on all nodes before starting quorum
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

// ─── ReplicationConfig Tests ────────────────────────────────────────────────

describe('ReplicationConfig', () => {
  it('should have "raft" as default mode', () => {
    const config = resolveReplicationConfig();
    expect(config.mode).toBe('raft');
  });

  it('should resolve partial config with defaults', () => {
    const config = resolveReplicationConfig({ mode: 'quorum' });
    expect(config.mode).toBe('quorum');
    expect(config.quorum.replicationFactor).toBe(3);
    expect(config.quorum.writeQuorum).toBe(2);
    expect(config.quorum.readQuorum).toBe(1);
  });

  it('should override specific quorum options', () => {
    const config = resolveReplicationConfig({
      mode: 'quorum',
      quorum: { writeQuorum: 3, readQuorum: 2 },
    });
    expect(config.quorum.writeQuorum).toBe(3);
    expect(config.quorum.readQuorum).toBe(2);
    expect(config.quorum.replicationFactor).toBe(3); // default preserved
  });

  it('should load from environment variables', () => {
    const originalEnv = { ...process.env };
    try {
      process.env['REPLICATION_MODE'] = 'quorum';
      process.env['QUORUM_RF'] = '5';
      process.env['QUORUM_W'] = '3';
      process.env['QUORUM_R'] = '2';

      const config = replicationConfigFromEnv();
      expect(config.mode).toBe('quorum');
      expect(config.quorum.replicationFactor).toBe(5);
      expect(config.quorum.writeQuorum).toBe(3);
      expect(config.quorum.readQuorum).toBe(2);
    } finally {
      Object.assign(process.env, originalEnv);
      // Clean up added keys
      delete process.env['REPLICATION_MODE'];
      delete process.env['QUORUM_RF'];
      delete process.env['QUORUM_W'];
      delete process.env['QUORUM_R'];
    }
  });

  it('should throw on invalid replication mode from env', () => {
    const originalEnv = { ...process.env };
    try {
      process.env['REPLICATION_MODE'] = 'invalid';
      expect(() => replicationConfigFromEnv()).toThrow('Invalid REPLICATION_MODE');
    } finally {
      Object.assign(process.env, originalEnv);
      delete process.env['REPLICATION_MODE'];
    }
  });

  it('should expose DEFAULT_REPLICATION_CONFIG', () => {
    expect(DEFAULT_REPLICATION_CONFIG.mode).toBe('raft');
    expect(DEFAULT_REPLICATION_CONFIG.quorum.replicationFactor).toBe(3);
    expect(DEFAULT_REPLICATION_CONFIG.quorum.writeQuorum).toBe(2);
    expect(DEFAULT_REPLICATION_CONFIG.quorum.readQuorum).toBe(1);
  });
});

// ─── LWWResponseAggregator Tests ────────────────────────────────────────────

describe('LWWResponseAggregator', () => {
  const aggregator = new LWWResponseAggregator();

  it('should pick the response with highest timestamp', () => {
    const responses = [
      { nodeId: 'a', success: true, timestamp: 100, item: { pk: { S: 'old' } } },
      { nodeId: 'b', success: true, timestamp: 200, item: { pk: { S: 'new' } } },
      { nodeId: 'c', success: true, timestamp: 150, item: { pk: { S: 'mid' } } },
    ];
    const result = aggregator.aggregate(responses);
    expect(result.nodeId).toBe('b');
    expect(result.timestamp).toBe(200);
  });

  it('should throw on empty responses', () => {
    expect(() => aggregator.aggregate([])).toThrow('no responses to aggregate');
  });

  it('should handle single response', () => {
    const responses = [
      { nodeId: 'a', success: true, timestamp: 100 },
    ];
    const result = aggregator.aggregate(responses);
    expect(result.nodeId).toBe('a');
  });
});

// ─── Tunable R+W Tests ──────────────────────────────────────────────────────

describe('Quorum Replication — Tunable R+W', () => {
  let layers: Map<string, QuorumReplicationLayer>;
  let transport: InProcessReplicaTransport;

  afterEach(async () => {
    if (layers) {
      for (const [, layer] of layers) {
        await layer.stop();
      }
    }
  });

  it('should succeed write with W=2 out of RF=3 replicas', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    await writer.put('test-table', { pk: { S: 'key1' }, value: { S: 'hello' } });

    // Verify data is on at least 2 replicas (the quorum)
    let foundCount = 0;
    for (const [, layer] of layers) {
      const item = await layer.getStore().get('test-table', { pk: { S: 'key1' } });
      if (item && (item.value as any)?.S === 'hello') foundCount++;
    }
    expect(foundCount).toBeGreaterThanOrEqual(2);
  }, TIMEOUT_MS);

  it('should succeed write with W=1 (fire-and-forget style)', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 1,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    await writer.put('test-table', { pk: { S: 'key1' }, value: { S: 'fast' } });

    // At minimum the local node has it
    const local = await writer.getStore().get('test-table', { pk: { S: 'key1' } });
    expect(local).toBeDefined();
    expect((local!.value as any).S).toBe('fast');
  }, TIMEOUT_MS);

  it('should succeed write with W=RF (all replicas)', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 3,
    });
    layers = result.layers;
    transport = result.transport;

    const writer = layers.get('node-0')!;
    await writer.put('test-table', { pk: { S: 'key1' }, value: { S: 'all' } });

    // All replicas must have it
    for (const [, layer] of layers) {
      const item = await layer.getStore().get('test-table', { pk: { S: 'key1' } });
      expect(item).toBeDefined();
      expect((item!.value as any).S).toBe('all');
    }
  }, TIMEOUT_MS);

  it('should read from local store with R=1 (eventual consistency)', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2']);
    layers = result.layers;
    transport = result.transport;

    // Write directly to node-0's store (bypassing quorum)
    await layers.get('node-0')!.getStore().put('test-table', {
      pk: { S: 'local' },
      value: { S: 'local-only' },
    });

    // Read with R=1 should return local data immediately
    const item = await layers.get('node-0')!.get('test-table', { pk: { S: 'local' } }, 'ONE');
    expect(item).toBeDefined();
    expect((item!.value as any).S).toBe('local-only');
  }, TIMEOUT_MS);

  it('should return undefined for missing keys', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2']);
    layers = result.layers;
    transport = result.transport;

    const reader = layers.get('node-0')!;
    const item = await reader.get('test-table', { pk: { S: 'nonexistent' } }, 'ONE');
    expect(item).toBeUndefined();
  }, TIMEOUT_MS);
});

// ─── Hinted Handoff on Partition Tests ──────────────────────────────────────

describe('Quorum Replication — Hinted Handoff on Partition', () => {
  let layers: Map<string, QuorumReplicationLayer>;
  let transport: InProcessReplicaTransport;

  afterEach(async () => {
    if (layers) {
      for (const [, layer] of layers) {
        await layer.stop();
      }
    }
  });

  it('should enqueue hints when a replica is partitioned', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-2
    transport.partitionNode('node-2');

    const writer = layers.get('node-0')!;
    // Write should still succeed (W=2, and node-0 + node-1 are reachable)
    await writer.put('test-table', { pk: { S: 'key1' }, value: { S: 'during-partition' } });

    // Verify node-2 does NOT have the data
    const node2Item = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'key1' } });
    expect(node2Item).toBeUndefined();

    // Verify hints were enqueued for node-2
    const hintCount = writer.getPendingHintCountFor('node-2');
    expect(hintCount).toBeGreaterThanOrEqual(1);
  }, TIMEOUT_MS);

  it('should succeed write with W=2 even when one replica is down', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-1
    transport.partitionNode('node-1');

    const writer = layers.get('node-0')!;
    // Should succeed: node-0 (local) + node-2 = 2 acks >= W=2
    await writer.put('test-table', { pk: { S: 'survived' }, value: { S: 'yes' } });

    // Verify data on the reachable replicas
    const node0Item = await layers.get('node-0')!.getStore().get('test-table', { pk: { S: 'survived' } });
    expect(node0Item).toBeDefined();

    const node2Item = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'survived' } });
    expect(node2Item).toBeDefined();
  }, TIMEOUT_MS);

  it('should accumulate hints for multiple writes during partition', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-2
    transport.partitionNode('node-2');

    const writer = layers.get('node-0')!;
    const writeCount = 5;
    for (let i = 0; i < writeCount; i++) {
      await writer.put('test-table', {
        pk: { S: `key-${i}` },
        value: { S: `value-${i}` },
      });
    }

    // All writes to node-2 should be hinted
    const hintCount = writer.getPendingHintCountFor('node-2');
    expect(hintCount).toBe(writeCount);
  }, TIMEOUT_MS);

  it('should report total pending hint count', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition both node-1 and node-2
    transport.partitionNode('node-1');
    transport.partitionNode('node-2');

    const writer = layers.get('node-0')!;
    // W=2 means this needs node-0 + one other. Since both are down,
    // the write should fail unless W allows local-only.
    // Actually with W=2 and only node-0 available, the QuorumProtocol
    // should throw QuorumNotReachedError. Let's use W=1 instead.
    await writer.stop();

    // Recreate with W=1 to allow writes even when others are down
    const opts = defaultQuorumOptions({ writeQuorum: 1 });
    const store = writer.getStore();
    const layer = new QuorumReplicationLayer({
      nodeId: 'node-0',
      replicas: ['node-0', 'node-1', 'node-2'],
      quorumOptions: opts,
      store,
      replicaTransport: transport,
    });
    await layer.start();
    layers.set('node-0', layer);

    await layer.put('test-table', { pk: { S: 'test' }, value: { S: 'v' } });

    const totalHints = layer.getPendingHintCount();
    expect(totalHints).toBeGreaterThanOrEqual(1);
  }, TIMEOUT_MS);
});

// ─── Convergence After Partition Heal Tests ─────────────────────────────────

describe('Quorum Replication — Convergence After Partition Heal', () => {
  let layers: Map<string, QuorumReplicationLayer>;
  let transport: InProcessReplicaTransport;

  afterEach(async () => {
    if (layers) {
      for (const [, layer] of layers) {
        await layer.stop();
      }
    }
  });

  it('should converge after partition heals via hint drain', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-2
    transport.partitionNode('node-2');

    const writer = layers.get('node-0')!;
    await writer.put('test-table', {
      pk: { S: 'converge' },
      value: { S: 'after-heal' },
    });

    // Verify node-2 does NOT have the data
    const beforeHeal = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'converge' } });
    expect(beforeHeal).toBeUndefined();

    // Heal the partition
    transport.healNode('node-2');

    // Drain hints for node-2
    const drained = await writer.drainHintsForTarget('node-2');
    expect(drained).toBeGreaterThanOrEqual(1);

    // Verify node-2 now has the data
    const afterHeal = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'converge' } });
    expect(afterHeal).toBeDefined();
    expect((afterHeal!.value as any).S).toBe('after-heal');
  }, TIMEOUT_MS);

  it('should converge multiple writes after partition heals', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-2
    transport.partitionNode('node-2');

    const writer = layers.get('node-0')!;
    const writeCount = 10;
    for (let i = 0; i < writeCount; i++) {
      await writer.put('test-table', {
        pk: { S: `multi-${i}` },
        value: { S: `val-${i}` },
      });
    }

    // Verify hints accumulated
    expect(writer.getPendingHintCountFor('node-2')).toBe(writeCount);

    // Heal and drain
    transport.healNode('node-2');
    const drained = await writer.drainHintsForTarget('node-2');
    expect(drained).toBe(writeCount);

    // Verify all data converged to node-2
    for (let i = 0; i < writeCount; i++) {
      const item = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: `multi-${i}` } });
      expect(item).toBeDefined();
      expect((item!.value as any).S).toBe(`val-${i}`);
    }

    // Hints should be cleared
    expect(writer.getPendingHintCountFor('node-2')).toBe(0);
  }, TIMEOUT_MS);

  it('should stop draining if target becomes unavailable again', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Partition node-2 and write multiple items
    transport.partitionNode('node-2');
    const writer = layers.get('node-0')!;
    for (let i = 0; i < 5; i++) {
      await writer.put('test-table', {
        pk: { S: `flap-${i}` },
        value: { S: `val-${i}` },
      });
    }
    expect(writer.getPendingHintCountFor('node-2')).toBe(5);

    // Don't heal — try to drain (should fail and stop)
    const drained = await writer.drainHintsForTarget('node-2');
    expect(drained).toBe(0);

    // Hints should still be pending
    expect(writer.getPendingHintCountFor('node-2')).toBe(5);
  }, TIMEOUT_MS);

  it('should handle delete operations through hint drain', async () => {
    const result = await createAndStartCluster(['node-0', 'node-1', 'node-2'], {
      replicationFactor: 3,
      writeQuorum: 2,
    });
    layers = result.layers;
    transport = result.transport;

    // Write an item to all replicas first
    const writer = layers.get('node-0')!;
    await writer.put('test-table', {
      pk: { S: 'to-delete' },
      value: { S: 'exists' },
    });

    // Verify all replicas have it
    for (const [, layer] of layers) {
      const item = await layer.getStore().get('test-table', { pk: { S: 'to-delete' } });
      expect(item).toBeDefined();
    }

    // Partition node-2, then delete
    transport.partitionNode('node-2');
    await writer.delete('test-table', { pk: { S: 'to-delete' } });

    // node-2 still has it
    const node2Before = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'to-delete' } });
    expect(node2Before).toBeDefined();

    // Heal and drain
    transport.healNode('node-2');
    await writer.drainHintsForTarget('node-2');

    // node-2 should now also have deleted it
    const node2After = await layers.get('node-2')!.getStore().get('test-table', { pk: { S: 'to-delete' } });
    expect(node2After).toBeUndefined();
  }, TIMEOUT_MS);
});

// ─── QuorumReplicationLayer Lifecycle Tests ─────────────────────────────────

describe('QuorumReplicationLayer — Lifecycle', () => {
  it('should throw when operations are called before start()', async () => {
    const layer = new QuorumReplicationLayer({
      nodeId: 'node-0',
      replicas: ['node-0', 'node-1'],
      quorumOptions: defaultQuorumOptions(),
    });

    await expect(
      layer.put('test-table', { pk: { S: 'key' } })
    ).rejects.toThrow('not started');

    await expect(
      layer.get('test-table', { pk: { S: 'key' } })
    ).rejects.toThrow('not started');
  });

  it('should handle start/stop lifecycle cleanly', async () => {
    const layer = new QuorumReplicationLayer({
      nodeId: 'node-0',
      replicas: ['node-0'],
      quorumOptions: defaultQuorumOptions(),
    });

    await layer.start();
    expect(layer.getHandoffQueue()).not.toBeNull();

    await layer.stop();
    expect(layer.getHandoffQueue()).toBeNull();
  });

  it('should be idempotent on repeated start()', async () => {
    const layer = new QuorumReplicationLayer({
      nodeId: 'node-0',
      replicas: ['node-0'],
      quorumOptions: defaultQuorumOptions(),
    });

    await layer.start();
    await layer.start(); // should not throw
    await layer.stop();
  });

  it('should be idempotent on repeated stop()', async () => {
    const layer = new QuorumReplicationLayer({
      nodeId: 'node-0',
      replicas: ['node-0'],
      quorumOptions: defaultQuorumOptions(),
    });

    await layer.start();
    await layer.stop();
    await layer.stop(); // should not throw
  });
});

// ─── InProcessReplicaTransport Tests ────────────────────────────────────────

describe('InProcessReplicaTransport', () => {
  it('should route operations to registered stores', async () => {
    const transport = new InProcessReplicaTransport();
    const store = new ItemStore();
    store.createTable({ tableName: 'test', hashKey: { name: 'pk', type: 'S' } });
    transport.registerStore('node-0', store);

    const op = {
      kind: 'put' as const,
      tableName: 'test',
      item: { pk: { S: 'key1' }, value: { S: 'val1' } },
      timestamp: Date.now(),
    };

    const response = await transport.send('node-0', op, new AbortController().signal);
    expect(response.success).toBe(true);

    const item = await store.get('test', { pk: { S: 'key1' } });
    expect(item).toBeDefined();
  });

  it('should throw on unknown replica', async () => {
    const transport = new InProcessReplicaTransport();
    const op = {
      kind: 'put' as const,
      tableName: 'test',
      item: { pk: { S: 'key1' } },
      timestamp: Date.now(),
    };

    await expect(
      transport.send('unknown', op, new AbortController().signal)
    ).rejects.toThrow('Unknown replica');
  });

  it('should throw on partitioned node', async () => {
    const transport = new InProcessReplicaTransport();
    const store = new ItemStore();
    transport.registerStore('node-0', store);
    transport.partitionNode('node-0');

    const op = {
      kind: 'get' as const,
      tableName: 'test',
      key: { pk: { S: 'key1' } },
      timestamp: Date.now(),
    };

    await expect(
      transport.send('node-0', op, new AbortController().signal)
    ).rejects.toThrow('Network partition');
  });

  it('should allow communication after healing', async () => {
    const transport = new InProcessReplicaTransport();
    const store = new ItemStore();
    store.createTable({ tableName: 'test', hashKey: { name: 'pk', type: 'S' } });
    transport.registerStore('node-0', store);

    transport.partitionNode('node-0');
    expect(transport.isPartitioned('node-0')).toBe(true);

    transport.healNode('node-0');
    expect(transport.isPartitioned('node-0')).toBe(false);

    const op = {
      kind: 'put' as const,
      tableName: 'test',
      item: { pk: { S: 'key1' }, value: { S: 'healed' } },
      timestamp: Date.now(),
    };

    const response = await transport.send('node-0', op, new AbortController().signal);
    expect(response.success).toBe(true);
  });
});
