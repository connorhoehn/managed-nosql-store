import { describe, it, expect } from 'vitest';
import { StreamManager } from '../src/streams/StreamManager';
import { ChangeFeedEntry, StreamRecord } from '../src/streams/projections';
import { TableSchema } from '../src/types';

describe('Stream Consumer Integration (crash recovery)', () => {
  it('survives crash + restart with no lost writes', async () => {
    const manager = new StreamManager();
    const schema: TableSchema = {
      tableName: 'events',
      hashKey: { name: 'eventId', type: 'S' },
    };

    // Enable stream
    const streamArn = manager.enableStream('events', 'NEW_IMAGE');

    // Populate stream with 20 events. Wire sequence numbers are 1-indexed
    // (matches the AWS convention + StreamManager.addRecord's stream-wide
    // monotonic counter that starts at 1). The internal feed cursor for
    // the i-th publish is still i-1 — sequenceToPosition handles the offset.
    for (let i = 1; i <= 20; i++) {
      manager.appendToChangeFeed({
        tableName: 'events',
        eventName: 'INSERT',
        newImage: { eventId: { S: `event-${i - 1}` }, data: { S: `data-${i - 1}` } },
        sequenceNumber: String(i).padStart(21, '0'),
        approximateCreationDateTime: 1746489600 + i,
      });
    }

    const desc = manager.describeStream(streamArn);
    const shardId = desc.streamDescription.shards[0].shardId;

    // Consumer starts from TRIM_HORIZON
    let shardIterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'TRIM_HORIZON',
    });

    const processedEvents: string[] = [];
    let checkpoint: string | null = null;

    // Process first 10 records
    const batch1 = manager.getRecords({ shardIterator, limit: 10 }, schema);
    expect(batch1.records).toHaveLength(10);

    for (const record of batch1.records) {
      processedEvents.push(record.dynamodb.Keys.eventId.S!);
      checkpoint = record.dynamodb.SequenceNumber; // Save checkpoint after each record
    }

    expect(processedEvents).toEqual([
      'event-0', 'event-1', 'event-2', 'event-3', 'event-4',
      'event-5', 'event-6', 'event-7', 'event-8', 'event-9',
    ]);
    expect(checkpoint).toBe('000000000000000000010');

    // CRASH! Consumer stops here (doesn't process batch2)

    // Consumer restarts, resumes from checkpoint
    const resumedIterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'AFTER_SEQUENCE_NUMBER',
      sequenceNumber: checkpoint!,
    });

    // Process remaining 10 records
    const batch2 = manager.getRecords({ shardIterator: resumedIterator }, schema);
    expect(batch2.records.length).toBe(10);

    for (const record of batch2.records) {
      processedEvents.push(record.dynamodb.Keys.eventId.S!);
      checkpoint = record.dynamodb.SequenceNumber;
    }

    // Verify all 20 events processed, no duplicates, no gaps
    expect(processedEvents).toHaveLength(20);
    expect(processedEvents).toEqual([
      'event-0', 'event-1', 'event-2', 'event-3', 'event-4',
      'event-5', 'event-6', 'event-7', 'event-8', 'event-9',
      'event-10', 'event-11', 'event-12', 'event-13', 'event-14',
      'event-15', 'event-16', 'event-17', 'event-18', 'event-19',
    ]);

    // Verify checkpoint is at last record
    expect(checkpoint).toBe('000000000000000000020');
  });

  it('deduplicates on replay', async () => {
    const manager = new StreamManager();
    const schema: TableSchema = {
      tableName: 'orders',
      hashKey: { name: 'orderId', type: 'S' },
    };

    const streamArn = manager.enableStream('orders', 'NEW_IMAGE');

    // Add 5 events
    for (let i = 1; i <= 5; i++) {
      manager.appendToChangeFeed({
        tableName: 'orders',
        eventName: 'INSERT',
        newImage: { orderId: { S: `order-${i}` } },
        sequenceNumber: String(i).padStart(21, '0'),
        approximateCreationDateTime: 1746489600 + i,
      });
    }

    const desc = manager.describeStream(streamArn);
    const shardId = desc.streamDescription.shards[0].shardId;

    // First run: process all 5
    let iterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'TRIM_HORIZON',
    });

    const processedSet = new Set<string>();
    function dedupeKey(record: StreamRecord): string {
      return `${record.dynamodb.Keys.orderId.S}:${record.dynamodb.SequenceNumber}`;
    }

    const batch1 = manager.getRecords({ shardIterator: iterator }, schema);
    for (const record of batch1.records) {
      const key = dedupeKey(record);
      if (!processedSet.has(key)) {
        processedSet.add(key);
      }
    }
    expect(processedSet.size).toBe(5);

    // Simulate replay from TRIM_HORIZON (e.g., lost checkpoint)
    iterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'TRIM_HORIZON',
    });

    const batch2 = manager.getRecords({ shardIterator: iterator }, schema);
    let duplicates = 0;
    for (const record of batch2.records) {
      const key = dedupeKey(record);
      if (processedSet.has(key)) {
        duplicates++;
      } else {
        processedSet.add(key);
      }
    }

    // All 5 are duplicates
    expect(duplicates).toBe(5);
    expect(processedSet.size).toBe(5); // No new records added
  });
});
