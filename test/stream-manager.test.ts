import { describe, it, expect, beforeEach } from 'vitest';
import { StreamManager } from '../src/streams/StreamManager';
import { ChangeFeedEntry } from '../src/streams/projections';
import { TableSchema } from '../src/types';

let manager: StreamManager;

const schema: TableSchema = {
  tableName: 'test-table',
  hashKey: { name: 'pk', type: 'S' },
  sortKey: { name: 'sk', type: 'S' },
};

beforeEach(() => {
  manager = new StreamManager();
});

describe('StreamManager', () => {
  describe('enableStream', () => {
    it('creates stream with ARN and enables it', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_AND_OLD_IMAGES');
      expect(streamArn).toContain('arn:aws:dynamodb:local:000000000000:table/test-table/stream/');
    });
  });

  describe('describeStream', () => {
    it('returns stream description with shards', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');
      const desc = manager.describeStream(streamArn);

      expect(desc.streamDescription.streamArn).toBe(streamArn);
      expect(desc.streamDescription.tableName).toBe('test-table');
      expect(desc.streamDescription.streamStatus).toBe('ENABLED');
      expect(desc.streamDescription.streamViewType).toBe('NEW_IMAGE');
      // Multi-shard default: 4 shards per table-stream.
      expect(desc.streamDescription.shards).toHaveLength(4);
      expect(desc.streamDescription.shards[0].shardId).toContain('shardId-test-table');
    });

    it('throws when stream not found', () => {
      expect(() => manager.describeStream('invalid-arn')).toThrow('Stream not found');
    });
  });

  describe('getShardIterator', () => {
    it('creates iterator with TRIM_HORIZON', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');
      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      expect(iteratorId).toBeDefined();
      // Signed stateless token: <base64url-body>.<base64url-hmac>. The
      // legacy `iter-N` format was replaced when the manager moved off
      // its in-memory map onto cross-node-verifiable HMAC tokens.
      expect(typeof iteratorId).toBe('string');
      expect(iteratorId).toMatch(/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/);
    });

    it('creates iterator with AT_SEQUENCE_NUMBER', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');
      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'AT_SEQUENCE_NUMBER',
        sequenceNumber: '000000000000000000005',
      });

      expect(iteratorId).toBeDefined();
    });

    it('throws when stream not found', () => {
      expect(() =>
        manager.getShardIterator({
          streamArn: 'invalid-arn',
          shardId: 'shard-1',
          shardIteratorType: 'TRIM_HORIZON',
        })
      ).toThrow('Stream not found');
    });
  });

  describe('getRecords', () => {
    it('returns empty records for new stream', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');
      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      const result = manager.getRecords({ shardIterator: iteratorId }, schema);
      expect(result.records).toHaveLength(0);
      // AWS-correct: an OPEN shard with no records returns an iterator
      // (so consumers can poll). Only CLOSED-and-drained shards return
      // undefined ("end of shard, move to children").
      expect(result.nextShardIterator).toBeDefined();
    });

    it('returns records from change feed', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');

      // Append entries to change feed
      const entries: ChangeFeedEntry[] = [
        {
          tableName: 'test-table',
          eventName: 'INSERT',
          newImage: { pk: { S: 'item1' }, sk: { S: 'v1' }, data: { S: 'value1' } },
          sequenceNumber: '000000000000000000001',
          approximateCreationDateTime: 1746489600,
        },
        {
          tableName: 'test-table',
          eventName: 'MODIFY',
          newImage: { pk: { S: 'item1' }, sk: { S: 'v1' }, data: { S: 'value2' } },
          oldImage: { pk: { S: 'item1' }, sk: { S: 'v1' }, data: { S: 'value1' } },
          sequenceNumber: '000000000000000000002',
          approximateCreationDateTime: 1746489700,
        },
      ];

      for (const entry of entries) {
        manager.appendToChangeFeed(entry);
      }

      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      const result = manager.getRecords({ shardIterator: iteratorId }, schema);
      expect(result.records).toHaveLength(2);
      expect(result.records[0].eventName).toBe('INSERT');
      expect(result.records[0].dynamodb.NewImage).toEqual({
        pk: { S: 'item1' },
        sk: { S: 'v1' },
        data: { S: 'value1' },
      });
      expect(result.records[1].eventName).toBe('MODIFY');
      expect(result.nextShardIterator).toBeDefined();
    });

    it('respects limit parameter', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');

      for (let i = 1; i <= 10; i++) {
        manager.appendToChangeFeed({
          tableName: 'test-table',
          eventName: 'INSERT',
          newImage: { pk: { S: `item${i}` }, sk: { S: 'v1' } },
          sequenceNumber: `00000000000000000000${i}`.slice(-21),
          approximateCreationDateTime: 1746489600 + i,
        });
      }

      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      const result = manager.getRecords({ shardIterator: iteratorId, limit: 5 }, schema);
      expect(result.records).toHaveLength(5);
      expect(result.records[0].dynamodb.NewImage?.pk).toEqual({ S: 'item1' });
      expect(result.records[4].dynamodb.NewImage?.pk).toEqual({ S: 'item5' });
      expect(result.nextShardIterator).toBeDefined();

      // Get next batch
      const result2 = manager.getRecords({ shardIterator: result.nextShardIterator! }, schema);
      expect(result2.records).toHaveLength(5);
      expect(result2.records[0].dynamodb.NewImage?.pk).toEqual({ S: 'item6' });
    });

    it('applies stream view type projection', () => {
      const streamArn = manager.enableStream('test-table', 'KEYS_ONLY');

      manager.appendToChangeFeed({
        tableName: 'test-table',
        eventName: 'INSERT',
        newImage: { pk: { S: 'item1' }, sk: { S: 'v1' }, data: { S: 'value1' } },
        sequenceNumber: '000000000000000000001',
        approximateCreationDateTime: 1746489600,
      });

      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      const iteratorId = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      const result = manager.getRecords({ shardIterator: iteratorId }, schema);
      expect(result.records).toHaveLength(1);
      expect(result.records[0].dynamodb.Keys).toEqual({ pk: { S: 'item1' }, sk: { S: 'v1' } });
      expect(result.records[0].dynamodb.NewImage).toBeUndefined(); // KEYS_ONLY
    });

    it('throws for expired iterator', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');

      expect(() =>
        manager.getRecords({ shardIterator: 'invalid-or-expired' }, schema)
      ).toThrow('Iterator expired or invalid');
    });
  });

  describe('Pagination across batches', () => {
    it('can consume entire stream via pagination', () => {
      const streamArn = manager.enableStream('test-table', 'NEW_IMAGE');

      // Add 25 records
      for (let i = 1; i <= 25; i++) {
        manager.appendToChangeFeed({
          tableName: 'test-table',
          eventName: 'INSERT',
          newImage: { pk: { S: `item${i}` }, sk: { S: 'v1' } },
          sequenceNumber: String(i).padStart(21, '0'),
          approximateCreationDateTime: 1746489600 + i,
        });
      }

      const desc = manager.describeStream(streamArn);
      const shardId = desc.streamDescription.shards[0].shardId;

      let iteratorId: string | undefined = manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

      // AWS-correct: drain by iterating until records.length === 0 (open
      // shard returns the iterator even with no records so consumers can
      // poll for new data). The old "iteratorId becomes undefined when
      // empty" pattern produces an infinite poll loop on open shards.
      const allRecords = [];
      while (iteratorId) {
        const result = manager.getRecords({ shardIterator: iteratorId, limit: 10 }, schema);
        if (result.records.length === 0) break;
        allRecords.push(...result.records);
        iteratorId = result.nextShardIterator;
      }

      expect(allRecords).toHaveLength(25);
      expect(allRecords[0].dynamodb.NewImage?.pk).toEqual({ S: 'item1' });
      expect(allRecords[24].dynamodb.NewImage?.pk).toEqual({ S: 'item25' });
    });
  });
});
