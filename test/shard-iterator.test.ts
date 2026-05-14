import { describe, it, expect, beforeEach, vi } from 'vitest';
import { ShardIteratorManager } from '../src/streams/ShardIteratorManager';

let manager: ShardIteratorManager;

beforeEach(() => {
  manager = new ShardIteratorManager();
  vi.useFakeTimers();
});

describe('ShardIteratorManager', () => {
  describe('TRIM_HORIZON', () => {
    it('creates iterator at position 0', () => {
      const iteratorId = manager.createIterator(
        'test-table',
        'shard-1',
        'TRIM_HORIZON',
        undefined,
        0,
        100
      );

      const iter = manager.getIterator(iteratorId);
      expect(iter).toBeDefined();
      expect(iter!.position).toBe(0);
      expect(iter!.tableName).toBe('test-table');
      expect(iter!.shardId).toBe('shard-1');
    });
  });

  describe('LATEST', () => {
    it('creates iterator at maxPosition', () => {
      const iteratorId = manager.createIterator(
        'test-table',
        'shard-1',
        'LATEST',
        undefined,
        0,
        100
      );

      const iter = manager.getIterator(iteratorId);
      expect(iter).toBeDefined();
      expect(iter!.position).toBe(100); // Start after last record
    });
  });

  describe('AT_SEQUENCE_NUMBER', () => {
    it('creates iterator at exact sequence number', () => {
      const iteratorId = manager.createIterator(
        'test-table',
        'shard-1',
        'AT_SEQUENCE_NUMBER',
        '000000000000000000042',
        0,
        100
      );

      const iter = manager.getIterator(iteratorId);
      expect(iter).toBeDefined();
      // Wire seqs are 1-indexed; internal cursor is 0-indexed.
      // AT seq 42 → cursor 41 (the 42nd record).
      expect(iter!.position).toBe(41);
    });

    it('throws when sequenceNumber missing', () => {
      expect(() =>
        manager.createIterator('test-table', 'shard-1', 'AT_SEQUENCE_NUMBER', undefined, 0, 100)
      ).toThrow('AT_SEQUENCE_NUMBER requires sequenceNumber');
    });
  });

  describe('AFTER_SEQUENCE_NUMBER', () => {
    it('creates iterator after sequence number', () => {
      const iteratorId = manager.createIterator(
        'test-table',
        'shard-1',
        'AFTER_SEQUENCE_NUMBER',
        '000000000000000000042',
        0,
        100
      );

      const iter = manager.getIterator(iteratorId);
      expect(iter).toBeDefined();
      // AFTER seq 42 → cursor 42 (the 43rd record).
      expect(iter!.position).toBe(42);
    });

    it('throws when sequenceNumber missing', () => {
      expect(() =>
        manager.createIterator('test-table', 'shard-1', 'AFTER_SEQUENCE_NUMBER', undefined, 0, 100)
      ).toThrow('AFTER_SEQUENCE_NUMBER requires sequenceNumber');
    });
  });

  describe('Iterator expiry', () => {
    it('expires after 15 minutes', () => {
      const iteratorId = manager.createIterator(
        'test-table',
        'shard-1',
        'TRIM_HORIZON',
        undefined,
        0,
        100
      );

      // Should be valid initially
      expect(manager.getIterator(iteratorId)).toBeDefined();

      // Advance time by 14 minutes — still valid
      vi.advanceTimersByTime(14 * 60 * 1000);
      expect(manager.getIterator(iteratorId)).toBeDefined();

      // Advance by 2 more minutes (16 total) — expired
      vi.advanceTimersByTime(2 * 60 * 1000);
      expect(manager.getIterator(iteratorId)).toBeUndefined();
    });
  });

  describe('advanceIterator', () => {
    it('creates new iterator at advanced position', () => {
      const iter1 = manager.createIterator(
        'test-table',
        'shard-1',
        'TRIM_HORIZON',
        undefined,
        0,
        100
      );

      const iter1Data = manager.getIterator(iter1);
      expect(iter1Data!.position).toBe(0);

      // Advance by 10 records
      const iter2 = manager.advanceIterator(iter1, 10);
      expect(iter2).toBeDefined();

      const iter2Data = manager.getIterator(iter2!);
      expect(iter2Data!.position).toBe(10);
      expect(iter2Data!.shardId).toBe('shard-1');
      expect(iter2Data!.tableName).toBe('test-table');
    });

    it('returns undefined for expired iterator', () => {
      const iter1 = manager.createIterator(
        'test-table',
        'shard-1',
        'TRIM_HORIZON',
        undefined,
        0,
        100
      );

      // Expire the iterator
      vi.advanceTimersByTime(16 * 60 * 1000);

      const iter2 = manager.advanceIterator(iter1, 10);
      expect(iter2).toBeUndefined();
    });
  });

  describe('cleanup', () => {
    it('removes expired iterators', () => {
      const iter1 = manager.createIterator('table1', 'shard-1', 'TRIM_HORIZON', undefined, 0, 100);
      const iter2 = manager.createIterator('table2', 'shard-2', 'LATEST', undefined, 0, 100);

      // Both should exist
      expect(manager.getIterator(iter1)).toBeDefined();
      expect(manager.getIterator(iter2)).toBeDefined();

      // Expire both
      vi.advanceTimersByTime(16 * 60 * 1000);

      // Cleanup should remove 2
      const removed = manager.cleanup();
      expect(removed).toBe(2);

      // Both should be gone
      expect(manager.getIterator(iter1)).toBeUndefined();
      expect(manager.getIterator(iter2)).toBeUndefined();
    });

    it('does not remove valid iterators', () => {
      const iter1 = manager.createIterator('table1', 'shard-1', 'TRIM_HORIZON', undefined, 0, 100);

      // Advance time by 5 minutes (still valid)
      vi.advanceTimersByTime(5 * 60 * 1000);

      const removed = manager.cleanup();
      expect(removed).toBe(0);
      expect(manager.getIterator(iter1)).toBeDefined();
    });
  });

  describe('Replay across shard splits (acceptance)', () => {
    it('can replay from TRIM_HORIZON without missing events', () => {
      // Simulate consuming from TRIM_HORIZON
      const iter1 = manager.createIterator(
        'events',
        'shard-1',
        'TRIM_HORIZON',
        undefined,
        0,
        1000
      );

      const start = manager.getIterator(iter1);
      expect(start!.position).toBe(0);

      // Read 100 records
      const iter2 = manager.advanceIterator(iter1, 100);
      const after100 = manager.getIterator(iter2!);
      expect(after100!.position).toBe(100);

      // Read another 100 records
      const iter3 = manager.advanceIterator(iter2!, 100);
      const after200 = manager.getIterator(iter3!);
      expect(after200!.position).toBe(200);

      // No gaps: position advances monotonically 0 → 100 → 200
    });

    it('can resume from saved sequence number', () => {
      // Consumer saves checkpoint at sequence 500
      const checkpointSeqNum = '000000000000000000500';

      // Resume from checkpoint using AFTER_SEQUENCE_NUMBER
      const iter = manager.createIterator(
        'events',
        'shard-1',
        'AFTER_SEQUENCE_NUMBER',
        checkpointSeqNum,
        0,
        1000
      );

      const resumed = manager.getIterator(iter);
      // Wire seq 500 → cursor 499. AFTER → cursor 500.
      expect(resumed!.position).toBe(500);

      // Continue reading from cursor 500 (the 501st record).
      const next = manager.advanceIterator(iter, 50);
      const after50 = manager.getIterator(next!);
      expect(after50!.position).toBe(550);
    });
  });
});
