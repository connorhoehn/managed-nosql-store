/**
 * Tests for PartitionSplitIntegration — verifies that sustained high
 * utilization on a partition triggers a split callback.
 */

import { describe, it, expect, beforeEach } from 'vitest';
import { PartitionSplitIntegration } from '../../src/cluster/PartitionSplitIntegration';
import { PartitionRouter } from '../../src/cluster/PartitionRouter';
import { CapacityManager } from '../../src/capacity/CapacityManager';

describe('PartitionSplitIntegration', () => {
  let router: PartitionRouter;
  let capacityManager: CapacityManager;
  let currentTime: number;

  beforeEach(() => {
    currentTime = 1_000_000;

    router = new PartitionRouter({
      localNodeId: 'node1',
      nodes: [
        { nodeId: 'node1', address: '127.0.0.1:8000' },
        { nodeId: 'node2', address: '127.0.0.1:8001' },
      ],
    });

    capacityManager = new CapacityManager({ nowFn: () => currentTime });

    // Register a provisioned table with known capacity
    capacityManager.registerTable('TestTable', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: {
        ReadCapacityUnits: 100,
        WriteCapacityUnits: 100,
      },
    });
  });

  it('does not split when utilization is below threshold', async () => {
    const integration = new PartitionSplitIntegration(
      router,
      capacityManager,
      {
        tableName: 'TestTable',
        trigger: {
          hotThreshold: 0.90,
          sustainedDurationMs: 1000,
          evaluationIntervalMs: 500,
          cooldownMs: 2000,
        },
      },
      { nowFn: () => currentTime },
    );

    // Generate low load on node1 partition (well below 90%)
    capacityManager.consumeWrite('TestTable', 'node1', 100); // ~1 WCU

    const splits = await integration.evaluate();
    expect(splits).toHaveLength(0);
    expect(router.getAllNodes()).toHaveLength(2); // no new node added
  });

  it('splits a partition after sustained high utilization', async () => {
    const integration = new PartitionSplitIntegration(
      router,
      capacityManager,
      {
        tableName: 'TestTable',
        trigger: {
          hotThreshold: 0.80,
          sustainedDurationMs: 500, // short for testing
          evaluationIntervalMs: 100,
          cooldownMs: 1000,
        },
      },
      { nowFn: () => currentTime },
    );

    // Hammer partition "node1" with heavy writes to push utilization above 80%.
    // Each WCU = ceil(itemSize/1024) = 1. The first partition created gets
    // effectiveWriteRate = 100 (full table capacity since partitionCount starts
    // at 1). Load tracker window = 60s, so provisioned in window = 100 * 60 =
    // 6000. We need > 80% of 6000 = 4800 WCU consumed.
    for (let i = 0; i < 5000; i++) {
      capacityManager.consumeWrite('TestTable', 'node1', 1024); // 1 WCU each
    }

    // First evaluation — partition is hot but not yet sustained
    const splits1 = await integration.evaluate();
    expect(splits1).toHaveLength(0);
    expect(integration.getHotCount()).toBe(1);

    // Advance time past sustainedDurationMs (500ms)
    currentTime += 600;

    // Keep it hot
    for (let i = 0; i < 100; i++) {
      capacityManager.consumeWrite('TestTable', 'node1', 1024);
    }

    // Second evaluation — sustained duration exceeded, should trigger split
    const splits2 = await integration.evaluate();
    expect(splits2).toHaveLength(1);
    expect(splits2[0]).toBe('node1');

    // Verify the new node was added to the router
    const allNodes = router.getAllNodes();
    expect(allNodes).toHaveLength(3);
    const newNode = allNodes.find(n => n.nodeId.startsWith('node1-split-'));
    expect(newNode).toBeDefined();
    expect(newNode!.address).toMatch(/^127\.0\.0\.1:\d+$/);
  });

  it('respects cooldown after a split', async () => {
    const integration = new PartitionSplitIntegration(
      router,
      capacityManager,
      {
        tableName: 'TestTable',
        trigger: {
          hotThreshold: 0.80,
          sustainedDurationMs: 200,
          evaluationIntervalMs: 100,
          cooldownMs: 5000,
        },
      },
      { nowFn: () => currentTime },
    );

    // Push node1 utilization high (need > 80% of 6000 = 4800 WCU in window)
    for (let i = 0; i < 5000; i++) {
      capacityManager.consumeWrite('TestTable', 'node1', 1024);
    }

    // First eval — detect hot
    await integration.evaluate();

    // Past sustained duration
    currentTime += 300;
    for (let i = 0; i < 100; i++) {
      capacityManager.consumeWrite('TestTable', 'node1', 1024);
    }

    // Should split
    const splits1 = await integration.evaluate();
    expect(splits1).toHaveLength(1);

    // Immediately try again — still hot but within cooldown
    currentTime += 100;
    for (let i = 0; i < 5000; i++) {
      capacityManager.consumeWrite('TestTable', 'node1', 1024);
    }
    await integration.evaluate(); // detect hot again
    currentTime += 300;
    const splits2 = await integration.evaluate();
    expect(splits2).toHaveLength(0); // cooldown blocks it
  });

  it('start/stop lifecycle controls the trigger', () => {
    const integration = new PartitionSplitIntegration(
      router,
      capacityManager,
      {
        tableName: 'TestTable',
        trigger: { evaluationIntervalMs: 60_000 },
      },
      { nowFn: () => currentTime },
    );

    expect(integration.isRunning()).toBe(false);
    integration.start();
    expect(integration.isRunning()).toBe(true);
    integration.stop();
    expect(integration.isRunning()).toBe(false);
  });
});
