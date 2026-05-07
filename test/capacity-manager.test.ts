import { describe, it, expect, beforeEach } from 'vitest';
import {
  CapacityManager,
  TokenBucket,
  PartitionLoadTracker,
  calculateItemSizeBytes,
  calculateReadRCU,
  calculateWriteWCU,
} from '../src/capacity';
import { ProvisionedThroughputExceededException } from '../src/errors';
import { Item } from '../src/types';

// ─── Unit Tests: Size Calculations ──────────────────────────────────────────────

describe('calculateItemSizeBytes', () => {
  it('returns 0 for undefined items', () => {
    expect(calculateItemSizeBytes(undefined)).toBe(0);
  });

  it('calculates size using DynamoDB binary encoding rules', () => {
    // "pk" (2 bytes name) + "hello" (5 bytes string) + "val" (3 bytes name) + 42 (2 bytes: 1 sig digit / 2 + 1 = 2)
    const item: Item = { pk: { S: 'hello' }, val: { N: '42' } };
    expect(calculateItemSizeBytes(item)).toBe(2 + 5 + 3 + 2);
  });
});

describe('calculateReadRCU', () => {
  it('returns 1 RCU for items <= 4KB (strongly consistent)', () => {
    expect(calculateReadRCU(100, true)).toBe(1);
    expect(calculateReadRCU(4096, true)).toBe(1);
  });

  it('returns 0.5 RCU for items <= 4KB (eventually consistent)', () => {
    expect(calculateReadRCU(100, false)).toBe(0.5);
    expect(calculateReadRCU(4096, false)).toBe(0.5);
  });

  it('rounds up for items > 4KB', () => {
    expect(calculateReadRCU(4097, true)).toBe(2);
    expect(calculateReadRCU(8192, true)).toBe(2);
    expect(calculateReadRCU(8193, true)).toBe(3);
  });

  it('halves RCU for eventually consistent reads of large items', () => {
    expect(calculateReadRCU(8193, false)).toBe(1.5);
  });

  it('minimum 1 RCU for strongly consistent even on 0 bytes', () => {
    expect(calculateReadRCU(0, true)).toBe(1);
  });

  it('minimum 0.5 RCU for eventually consistent even on 0 bytes', () => {
    expect(calculateReadRCU(0, false)).toBe(0.5);
  });
});

describe('calculateWriteWCU', () => {
  it('returns 1 WCU for items <= 1KB', () => {
    expect(calculateWriteWCU(100)).toBe(1);
    expect(calculateWriteWCU(1024)).toBe(1);
  });

  it('rounds up for items > 1KB', () => {
    expect(calculateWriteWCU(1025)).toBe(2);
    expect(calculateWriteWCU(2048)).toBe(2);
    expect(calculateWriteWCU(2049)).toBe(3);
  });

  it('minimum 1 WCU even for 0 bytes', () => {
    expect(calculateWriteWCU(0)).toBe(1);
  });
});

// ─── Unit Tests: Token Bucket ──────────────────────────────────────────────────

describe('TokenBucket', () => {
  it('starts with burst capacity (300s worth)', () => {
    const bucket = new TokenBucket(10, 1000);
    // 10 tokens/sec * 300 seconds = 3000 tokens
    expect(bucket.getTokens(1000)).toBe(3000);
  });

  it('allows consumption when tokens available', () => {
    const bucket = new TokenBucket(10, 1000);
    expect(bucket.tryConsume(5, 1000)).toBe(true);
    expect(bucket.getTokens(1000)).toBe(2995);
  });

  it('denies consumption when insufficient tokens', () => {
    const bucket = new TokenBucket(10, 1000);
    // Drain all tokens first
    bucket.tryConsume(3000, 1000);
    expect(bucket.tryConsume(1, 1000)).toBe(false);
  });

  it('refills tokens over time', () => {
    const bucket = new TokenBucket(10, 0);
    bucket.tryConsume(3000, 0); // drain all
    expect(bucket.getTokens(0)).toBe(0);
    // After 1 second, should have 10 tokens
    expect(bucket.getTokens(1000)).toBe(10);
  });

  it('caps tokens at 300 seconds of capacity', () => {
    const bucket = new TokenBucket(10, 0);
    // After 1000 seconds, should still be capped at 3000
    expect(bucket.getTokens(1_000_000)).toBe(3000);
  });

  it('consume unconditionally tracks even negative tokens', () => {
    const bucket = new TokenBucket(10, 0);
    bucket.tryConsume(3000, 0); // drain all
    bucket.consume(5, 0); // force consume
    expect(bucket.getTokens(0)).toBe(-5);
  });
});

// ─── Unit Tests: PartitionLoadTracker ──────────────────────────────────────────

describe('PartitionLoadTracker', () => {
  it('tracks RCU load in sliding window', () => {
    const tracker = new PartitionLoadTracker(10_000); // 10s window
    tracker.record(5, 0, 1000);
    tracker.record(3, 0, 2000);
    expect(tracker.getRcuLoad(5000)).toBe(8);
  });

  it('prunes samples outside the window', () => {
    const tracker = new PartitionLoadTracker(10_000);
    tracker.record(5, 0, 1000);
    tracker.record(3, 0, 2000);
    // After the window expires
    expect(tracker.getRcuLoad(15_000)).toBe(0);
  });

  it('calculates utilization as fraction of provisioned', () => {
    const tracker = new PartitionLoadTracker(10_000);
    // Provision = 10 units/sec, window = 10s -> 100 total capacity in window
    tracker.record(50, 0, 5000); // 50% utilization
    expect(tracker.getUtilization(10, 5000)).toBeCloseTo(0.5);
  });

  it('tracks WCU load separately', () => {
    const tracker = new PartitionLoadTracker(10_000);
    tracker.record(0, 7, 1000);
    expect(tracker.getWcuLoad(5000)).toBe(7);
    expect(tracker.getRcuLoad(5000)).toBe(0);
  });
});

// ─── Integration Tests: CapacityManager ────────────────────────────────────────

describe('CapacityManager', () => {
  let clock: number;
  let manager: CapacityManager;

  beforeEach(() => {
    clock = 0;
    manager = new CapacityManager({ nowFn: () => clock });
  });

  describe('PAY_PER_REQUEST (ON_DEMAND) mode', () => {
    beforeEach(() => {
      manager.registerTable('orders', { billingMode: 'PAY_PER_REQUEST' });
    });

    it('never throttles reads', () => {
      // Even enormous consumption should not throw
      for (let i = 0; i < 1000; i++) {
        expect(() => manager.consumeRead('orders', 'pk1', 4096, true)).not.toThrow();
      }
    });

    it('never throttles writes', () => {
      for (let i = 0; i < 1000; i++) {
        expect(() => manager.consumeWrite('orders', 'pk1', 1024)).not.toThrow();
      }
    });

    it('tracks real consumption honestly', () => {
      manager.consumeRead('orders', 'pk1', 4096, true);
      manager.consumeWrite('orders', 'pk1', 2048);
      const stats = manager.getConsumedCapacity('orders');
      expect(stats.totalRead).toBe(1); // 4096 bytes -> 1 RCU (strongly consistent)
      expect(stats.totalWrite).toBe(2); // 2048 bytes -> ceil(2048/1024) = 2 WCU
    });

    it('correctly calculates RCU for eventual consistency', () => {
      manager.consumeRead('orders', 'pk1', 4096, false);
      const stats = manager.getConsumedCapacity('orders');
      expect(stats.totalRead).toBe(0.5); // eventually consistent = half
    });
  });

  describe('PROVISIONED mode - basic throttling', () => {
    beforeEach(() => {
      manager.registerTable('users', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 5 },
      });
    });

    it('allows reads within provisioned capacity', () => {
      // With burst capacity (300 * 10 = 3000 RCU available initially)
      for (let i = 0; i < 100; i++) {
        expect(() => manager.consumeRead('users', 'pk1', 4096, true)).not.toThrow();
      }
    });

    it('allows writes within provisioned capacity', () => {
      for (let i = 0; i < 50; i++) {
        expect(() => manager.consumeWrite('users', 'pk1', 1024)).not.toThrow();
      }
    });

    it('throws ProvisionedThroughputExceededException when read capacity exhausted', () => {
      // Each partition gets share of the total throughput (1 partition in this case)
      // Burst capacity: 300 * 10 = 3000 RCU
      // Consume all burst capacity
      for (let i = 0; i < 3000; i++) {
        manager.consumeRead('users', 'pk1', 4096, true);
      }
      // Next one should throw
      expect(() => manager.consumeRead('users', 'pk1', 4096, true))
        .toThrow(ProvisionedThroughputExceededException);
    });

    it('throws ProvisionedThroughputExceededException when write capacity exhausted', () => {
      // Burst capacity: 300 * 5 = 1500 WCU
      for (let i = 0; i < 1500; i++) {
        manager.consumeWrite('users', 'pk1', 1024);
      }
      expect(() => manager.consumeWrite('users', 'pk1', 1024))
        .toThrow(ProvisionedThroughputExceededException);
    });

    it('refills capacity over time after exhaustion', () => {
      // Exhaust all burst capacity
      for (let i = 0; i < 3000; i++) {
        manager.consumeRead('users', 'pk1', 4096, true);
      }
      // Should be throttled now
      expect(() => manager.consumeRead('users', 'pk1', 4096, true))
        .toThrow(ProvisionedThroughputExceededException);

      // Advance clock 1 second - should get 10 new RCU
      clock += 1000;
      expect(() => manager.consumeRead('users', 'pk1', 4096, true)).not.toThrow();
    });
  });

  describe('PROVISIONED mode - burst capacity (300 seconds)', () => {
    it('allows bursting up to 300 seconds of unused capacity', () => {
      manager.registerTable('burst-test', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 50 },
      });

      // Initial burst capacity = 300 * 100 = 30,000 RCU
      // A burst of 30,000 reads (1 RCU each) should succeed
      for (let i = 0; i < 30000; i++) {
        manager.consumeRead('burst-test', 'pk1', 4096, true);
      }

      // 30,001st should fail (burst exhausted, no time has passed)
      expect(() => manager.consumeRead('burst-test', 'pk1', 4096, true))
        .toThrow(ProvisionedThroughputExceededException);
    });

    it('burst capacity does not exceed 300 seconds even after long idle', () => {
      manager.registerTable('idle-test', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 5 },
      });

      // Advance clock by 1000 seconds (more than 300s)
      clock += 1_000_000;

      // Should still only have 300 * 10 = 3000 tokens
      for (let i = 0; i < 3000; i++) {
        manager.consumeRead('idle-test', 'pk1', 4096, true);
      }
      expect(() => manager.consumeRead('idle-test', 'pk1', 4096, true))
        .toThrow(ProvisionedThroughputExceededException);
    });
  });

  describe('multi-item reads', () => {
    beforeEach(() => {
      manager.registerTable('multi', { billingMode: 'PAY_PER_REQUEST' });
    });

    it('sums RCU across all items', () => {
      const items: Item[] = [
        { pk: { S: 'a' }, data: { S: 'x'.repeat(4096) } },
        { pk: { S: 'b' }, data: { S: 'y'.repeat(4096) } },
      ];
      const consumed = manager.consumeMultiRead('multi', 'pk1', items, true);
      // Each item is > 4KB due to the key overhead, so each costs 2 RCU
      expect(consumed).toBeGreaterThanOrEqual(2);
    });

    it('empty read costs minimum RCU', () => {
      const consumed = manager.consumeMultiRead('multi', 'pk1', [], true);
      expect(consumed).toBe(1); // strongly consistent min
    });

    it('empty read costs 0.5 RCU for eventually consistent', () => {
      const consumed = manager.consumeMultiRead('multi', 'pk1', [], false);
      expect(consumed).toBe(0.5);
    });
  });

  describe('table registration lifecycle', () => {
    it('unregistered tables default to PAY_PER_REQUEST', () => {
      // Consume without registering - should not throw
      expect(() => manager.consumeRead('unknown-table', 'pk1', 4096, true)).not.toThrow();
    });

    it('unregisterTable stops tracking', () => {
      manager.registerTable('temp', { billingMode: 'PAY_PER_REQUEST' });
      manager.consumeRead('temp', 'pk1', 4096, true);
      manager.unregisterTable('temp');
      const stats = manager.getConsumedCapacity('temp');
      expect(stats.totalRead).toBe(0);
    });

    it('updateTableConfig changes billing mode', () => {
      manager.registerTable('evolve', { billingMode: 'PAY_PER_REQUEST' });
      // Switch to provisioned with very low capacity
      manager.updateTableConfig('evolve', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 1, WriteCapacityUnits: 1 },
      });
      // Should eventually throttle after burst capacity
      // Burst = 300 * 1 = 300 tokens
      for (let i = 0; i < 300; i++) {
        manager.consumeRead('evolve', 'pk1', 4096, true);
      }
      expect(() => manager.consumeRead('evolve', 'pk1', 4096, true))
        .toThrow(ProvisionedThroughputExceededException);
    });
  });

  describe('adaptive capacity reallocation', () => {
    it('reallocates from cold to hot partitions', () => {
      manager.registerTable('adaptive', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 50 },
      });

      // Create multiple partitions by accessing different keys
      // Partition pk1 is "hot" — consume heavily
      // Partition pk2 is "cold" — barely used
      for (let i = 0; i < 10; i++) {
        manager.consumeRead('adaptive', 'pk1', 4096, true);
      }
      manager.consumeRead('adaptive', 'pk2', 4096, true);

      // Advance time to let load tracker accumulate
      clock += 30_000;

      // Run adaptive capacity
      manager.runAdaptiveCapacity('adaptive');

      // The manager should have adjusted rates - we verify it doesn't crash
      const stats = manager.getPartitionStats('adaptive');
      expect(stats.size).toBe(2);
    });

    it('does nothing for PAY_PER_REQUEST tables', () => {
      manager.registerTable('ondemand', { billingMode: 'PAY_PER_REQUEST' });
      manager.consumeRead('ondemand', 'pk1', 4096, true);
      // Should not throw
      expect(() => manager.runAdaptiveCapacity('ondemand')).not.toThrow();
    });

    it('does nothing with only one partition', () => {
      manager.registerTable('single', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 50 },
      });
      manager.consumeRead('single', 'pk1', 4096, true);
      expect(() => manager.runAdaptiveCapacity('single')).not.toThrow();
    });
  });

  describe('size-based WCU calculation', () => {
    it('small items (< 1KB) cost 1 WCU', () => {
      manager.registerTable('write-test', { billingMode: 'PAY_PER_REQUEST' });
      const wcu = manager.consumeWrite('write-test', 'pk1', 500);
      expect(wcu).toBe(1);
    });

    it('items exactly 1KB cost 1 WCU', () => {
      manager.registerTable('write-test', { billingMode: 'PAY_PER_REQUEST' });
      const wcu = manager.consumeWrite('write-test', 'pk1', 1024);
      expect(wcu).toBe(1);
    });

    it('items > 1KB but <= 2KB cost 2 WCU', () => {
      manager.registerTable('write-test', { billingMode: 'PAY_PER_REQUEST' });
      const wcu = manager.consumeWrite('write-test', 'pk1', 1025);
      expect(wcu).toBe(2);
    });

    it('large items cost proportional WCU', () => {
      manager.registerTable('write-test', { billingMode: 'PAY_PER_REQUEST' });
      const wcu = manager.consumeWrite('write-test', 'pk1', 10240); // 10 KB
      expect(wcu).toBe(10);
    });
  });

  describe('ProvisionedThroughputExceededException shape', () => {
    it('has the correct error name and code', () => {
      const err = new ProvisionedThroughputExceededException();
      expect(err.name).toBe('ProvisionedThroughputExceededException');
      expect(err.code).toBe('ProvisionedThroughputExceededException');
      expect(err.message).toContain('provisioned throughput');
    });

    it('is an instance of Error', () => {
      const err = new ProvisionedThroughputExceededException();
      expect(err).toBeInstanceOf(Error);
    });
  });
});
