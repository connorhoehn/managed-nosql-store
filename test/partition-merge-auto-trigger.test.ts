/**
 * Tests for PartitionMergeAutoTrigger — automatic merging of adjacent
 * underutilized partitions.
 *
 * Covers:
 *   - Adjacent partitions below 20% threshold are tracked as candidates
 *   - Merge is only triggered after sustained 15+ minutes underutilization
 *   - Partitions that recover above threshold are removed from candidates
 *   - Merged partition has correct key range (combined A+B)
 *   - Merge history is recorded
 *   - Background check can be started/stopped
 *   - No merge when fewer than 2 partitions exist
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { InMemoryPartitionMap, makePartition } from 'distributed-core';
import type { Partition } from 'distributed-core';
import { CapacityManager } from '../src/capacity/CapacityManager';
import { PartitionMergeAutoTrigger } from '../src/cluster/PartitionMergeAutoTrigger';

// ─── Helpers ────────────────────────────────────────────────────────────────

function createPartitionMap(partitions: Partition<string>[]): InMemoryPartitionMap<string> {
  const map = new InMemoryPartitionMap<string>({
    compare: (a, b) => a.localeCompare(b),
    partitions,
  });
  return map;
}

function makeTestPartition(id: string, lo: string | null, hi: string | null): Partition<string> {
  return makePartition<string>({
    id,
    keyRange: { lo, hi },
    owner: 'node-1',
    replicas: ['node-2', 'node-3'],
    replicationPolicy: { kind: 'quorum', rf: 3, r: 2, w: 2 },
    version: 1,
  });
}

// ─── Tests ──────────────────────────────────────────────────────────────────

describe('PartitionMergeAutoTrigger', () => {
  let capacityManager: CapacityManager;
  let currentTime: number;
  let trigger: PartitionMergeAutoTrigger;

  beforeEach(() => {
    currentTime = 1000000;
    capacityManager = new CapacityManager({ nowFn: () => currentTime });
  });

  afterEach(() => {
    if (trigger) {
      trigger.stop();
    }
  });

  it('should not trigger merge with fewer than 2 partitions', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 15 * 60 * 1000,
    }, { nowFn: () => currentTime });

    const events = trigger.evaluateAndMerge();
    expect(events).toHaveLength(0);
  });

  it('should detect adjacent underutilized partitions as candidates', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    // No traffic = 0% utilization (below 20% threshold)
    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 15 * 60 * 1000,
    }, { nowFn: () => currentTime });

    // First evaluation — should register the pair as a candidate
    trigger.evaluateAndMerge();
    const candidates = trigger.getPendingCandidates();
    expect(candidates).toHaveLength(1);
    expect(candidates[0].partitionA.id).toBe('p1');
    expect(candidates[0].partitionB.id).toBe('p2');
  });

  it('should not merge before sustained duration has elapsed', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 15 * 60 * 1000,
    }, { nowFn: () => currentTime });

    // First evaluation at t=0
    trigger.evaluateAndMerge();

    // Advance 10 minutes (not enough)
    currentTime += 10 * 60 * 1000;
    const events = trigger.evaluateAndMerge();
    expect(events).toHaveLength(0);
    expect(map.list()).toHaveLength(2); // Partitions still separate
  });

  it('should merge after sustained duration has elapsed', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 15 * 60 * 1000,
    }, { nowFn: () => currentTime });

    // First evaluation at t=0
    trigger.evaluateAndMerge();

    // Advance 16 minutes (past threshold)
    currentTime += 16 * 60 * 1000;
    const events = trigger.evaluateAndMerge();

    expect(events).toHaveLength(1);
    expect(events[0].sourcePartitionA).toBe('p1');
    expect(events[0].sourcePartitionB).toBe('p2');
    expect(events[0].mergedPartitionId).toBe('p1+p2');

    // Partition map should now have 1 merged partition
    const partitions = map.list();
    expect(partitions).toHaveLength(1);
    expect(partitions[0].id).toBe('p1+p2');
    expect(partitions[0].keyRange.lo).toBeNull(); // from p1
    expect(partitions[0].keyRange.hi).toBeNull(); // from p2
    expect(partitions[0].owner).toBe('node-1');
  });

  it('should cancel pending merge when partition utilization recovers', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 15 * 60 * 1000,
    }, { nowFn: () => currentTime });

    // First evaluation — both underutilized
    trigger.evaluateAndMerge();
    expect(trigger.getPendingCandidates()).toHaveLength(1);

    // Advance 10 minutes
    currentTime += 10 * 60 * 1000;

    // Now generate traffic on p1 to push it above 20% utilization.
    // The CapacityManager assigns the full provisioned rate to the first
    // partition created (100 WCU/sec). Window is 60s.
    // Need consumed > 0.20 * 100 * 60 = 1200 WCU to exceed 20%.
    for (let i = 0; i < 1300; i++) {
      capacityManager.consumeWrite('my-table', 'p1', 1024);
    }

    // Evaluate again — p1 is no longer underutilized, candidate should be removed
    trigger.evaluateAndMerge();
    expect(trigger.getPendingCandidates()).toHaveLength(0);

    // Advance to 16 minutes total — should NOT merge since candidate was removed
    currentTime += 6 * 60 * 1000;
    const events = trigger.evaluateAndMerge();
    expect(events).toHaveLength(0);
    expect(map.list()).toHaveLength(2);
  });

  it('should record merge history', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'g'),
      makeTestPartition('p2', 'g', 'm'),
      makeTestPartition('p3', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 5 * 60 * 1000, // shorter for test
    }, { nowFn: () => currentTime });

    // First evaluation
    trigger.evaluateAndMerge();

    // Advance past threshold
    currentTime += 6 * 60 * 1000;
    trigger.evaluateAndMerge();

    const history = trigger.getMergeHistory();
    expect(history).toHaveLength(1);
    expect(history[0].timestamp).toBe(currentTime);
  });

  it('should handle three adjacent underutilized partitions (merges first pair)', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'f'),
      makeTestPartition('p2', 'f', 'm'),
      makeTestPartition('p3', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 5 * 60 * 1000,
    }, { nowFn: () => currentTime });

    // First evaluation — all three are underutilized
    trigger.evaluateAndMerge();

    // Advance past threshold
    currentTime += 6 * 60 * 1000;
    const events = trigger.evaluateAndMerge();

    // Should merge the first adjacent pair found
    expect(events).toHaveLength(1);
    expect(events[0].sourcePartitionA).toBe('p1');
    expect(events[0].sourcePartitionB).toBe('p2');

    // Now 2 partitions remain: p1+p2 and p3
    expect(map.list()).toHaveLength(2);
  });

  it('should properly combine key ranges in merged partition', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', 'a', 'f'),
      makeTestPartition('p2', 'f', 'z'),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 1000, // 1 second for fast test
    }, { nowFn: () => currentTime });

    trigger.evaluateAndMerge();
    currentTime += 2000;
    trigger.evaluateAndMerge();

    const merged = map.list();
    expect(merged).toHaveLength(1);
    expect(merged[0].keyRange.lo).toBe('a'); // from p1
    expect(merged[0].keyRange.hi).toBe('z'); // from p2
  });

  it('should start and stop background check', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      checkIntervalMs: 100,
    }, { nowFn: () => currentTime });

    expect(trigger.isRunning()).toBe(false);
    trigger.start();
    expect(trigger.isRunning()).toBe(true);
    trigger.stop();
    expect(trigger.isRunning()).toBe(false);
  });

  it('should not start twice', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
    }, { nowFn: () => currentTime });

    trigger.start();
    trigger.start(); // Should not error
    expect(trigger.isRunning()).toBe(true);
    trigger.stop();
  });

  it('should use configurable utilization threshold', () => {
    const map = createPartitionMap([
      makeTestPartition('p1', null, 'm'),
      makeTestPartition('p2', 'm', null),
    ]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    // Use a very low threshold (5%) — with no traffic both are at 0% which is below 5%
    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      utilizationThreshold: 0.05,
      sustainedDurationMs: 1000,
    }, { nowFn: () => currentTime });

    trigger.evaluateAndMerge();
    currentTime += 2000;
    const events = trigger.evaluateAndMerge();
    expect(events).toHaveLength(1);
  });

  it('should deduplicate replicas in merged partition', () => {
    // Both partitions have same replicas
    const p1 = makePartition<string>({
      id: 'p1',
      keyRange: { lo: null, hi: 'm' },
      owner: 'node-1',
      replicas: ['node-2', 'node-3'],
      replicationPolicy: { kind: 'quorum', rf: 3, r: 2, w: 2 },
      version: 1,
    });
    const p2 = makePartition<string>({
      id: 'p2',
      keyRange: { lo: 'm', hi: null },
      owner: 'node-1',
      replicas: ['node-2', 'node-3'],
      replicationPolicy: { kind: 'quorum', rf: 3, r: 2, w: 2 },
      version: 1,
    });

    const map = createPartitionMap([p1, p2]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 1000,
    }, { nowFn: () => currentTime });

    trigger.evaluateAndMerge();
    currentTime += 2000;
    trigger.evaluateAndMerge();

    const merged = map.list();
    expect(merged).toHaveLength(1);
    // Replicas should be deduplicated
    expect(merged[0].replicas).toHaveLength(2);
    expect(merged[0].replicas).toContain('node-2');
    expect(merged[0].replicas).toContain('node-3');
    // Owner should not be in replicas
    expect(merged[0].replicas).not.toContain('node-1');
  });

  it('should bump version of merged partition above both sources', () => {
    const p1 = makePartition<string>({
      id: 'p1',
      keyRange: { lo: null, hi: 'm' },
      owner: 'node-1',
      replicas: [],
      replicationPolicy: { kind: 'quorum', rf: 3, r: 2, w: 2 },
      version: 5,
    });
    const p2 = makePartition<string>({
      id: 'p2',
      keyRange: { lo: 'm', hi: null },
      owner: 'node-1',
      replicas: [],
      replicationPolicy: { kind: 'quorum', rf: 3, r: 2, w: 2 },
      version: 8,
    });

    const map = createPartitionMap([p1, p2]);

    capacityManager.registerTable('my-table', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });

    trigger = new PartitionMergeAutoTrigger(map, capacityManager, {
      tableName: 'my-table',
      sustainedDurationMs: 1000,
    }, { nowFn: () => currentTime });

    trigger.evaluateAndMerge();
    currentTime += 2000;
    trigger.evaluateAndMerge();

    const merged = map.list();
    expect(merged[0].version).toBe(9); // max(5, 8) + 1
  });
});
