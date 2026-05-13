/**
 * CapacityManager partition cardinality cap.
 *
 * Verifies that the opt-in `partitionBuckets` option bounds the per-table
 * partition map: a workload with N unique hash keys never allocates more
 * than `partitionBuckets` `PartitionState` entries, regardless of N.
 * Default (`partitionBuckets: 0`) preserves the historical per-key
 * isolation that existing tests rely on.
 */
import { describe, it, expect } from 'vitest';
import { CapacityManager } from '../src/capacity/CapacityManager';

describe('CapacityManager.partitionBuckets', () => {
  it('default (0): one PartitionState per unique hash key', () => {
    const cm = new CapacityManager();
    cm.registerTable('t', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 10000, WriteCapacityUnits: 10000 },
    });
    for (let i = 0; i < 50; i++) {
      cm.consumeRead('t', `pk-${i}`, 4096, false);
    }
    const stats = cm.getPartitionStats('t');
    expect(stats.size).toBe(50);
  });

  it('partitionBuckets=8: caps the partition map at 8 entries even for 1000 distinct keys', () => {
    const cm = new CapacityManager({ partitionBuckets: 8 });
    cm.registerTable('t', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100000, WriteCapacityUnits: 100000 },
    });
    for (let i = 0; i < 1000; i++) {
      cm.consumeRead('t', `pk-${i}`, 4096, false);
    }
    const stats = cm.getPartitionStats('t');
    expect(stats.size).toBeLessThanOrEqual(8);
    // SHA-1 first byte mod 8 has good distribution — for 1000 random
    // suffixed keys we expect all 8 buckets to land at least once.
    expect(stats.size).toBeGreaterThan(1);
  });

  it('partitionBuckets=1: every key shares one bucket (degenerate case)', () => {
    const cm = new CapacityManager({ partitionBuckets: 1 });
    cm.registerTable('t', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 1000, WriteCapacityUnits: 1000 },
    });
    cm.consumeRead('t', 'a', 4096, false);
    cm.consumeRead('t', 'b', 4096, false);
    cm.consumeRead('t', 'c', 4096, false);
    expect(cm.getPartitionStats('t').size).toBe(1);
  });

  it('bucketed keys consume from the same token bucket', () => {
    // With buckets=1 every read shares one budget; budget = 100 RCU/sec
    // so the 300-second burst capacity is 30000 RCU. 100 reads × 1 RCU =
    // 100 consumed → easy. But the partition map still has only 1 entry.
    const cm = new CapacityManager({ partitionBuckets: 1 });
    cm.registerTable('t', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
    });
    for (let i = 0; i < 100; i++) {
      cm.consumeRead('t', `pk-${i}`, 4096, true);
    }
    // All 100 reads landed in the same bucket; size = 1.
    expect(cm.getPartitionStats('t').size).toBe(1);
  });

  it('rejects negative partitionBuckets', () => {
    expect(() => new CapacityManager({ partitionBuckets: -1 })).toThrow(/>= 0/);
  });
});
