/**
 * Phase C2 acceptance test: DynamoDB Streams HTTP API handlers.
 *
 * Verifies the operations layer (`src/operations/streams.ts`) which is the
 * thin DDB-wire-format adapter sitting in front of `StreamManager`. All
 * request/response payloads use PascalCase per the DDB JSON protocol.
 *
 * Coverage:
 * - DescribeStream returns stream metadata
 * - GetShardIterator creates valid iterators (TRIM_HORIZON, LATEST)
 * - GetRecords reads INSERT / MODIFY / REMOVE mutations from ChangeFeed
 * - GetRecords respects Limit
 * - Iterator expiry after 15 minutes
 * - Invalid iterator surfaces a validation error
 * - NextShardIterator pagination
 *
 * Notes:
 * - Operations are sync (the in-memory ItemStore is sync); no `await` needed
 *   on `describeStream` / `getShardIterator` / `getRecords`.
 * - The iterator returned by `GetShardIterator` is an opaque server-side ID
 *   (e.g. `iter-N`); it is NOT a base64-encoded JSON envelope. Tests should
 *   treat it as opaque and only feed it back into `GetRecords`.
 */

import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import { ItemStore } from '../../src/store/ItemStore';
import { describeStream, getShardIterator, getRecords } from '../../src/operations/streams';

const TABLE = 'Events';

function makeStore(): { store: ItemStore; streamArn: string } {
  const store = new ItemStore();
  store.createTable({
    tableName: TABLE,
    hashKey: { name: 'id', type: 'S' },
    sortKey: { name: 'timestamp', type: 'N' },
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
  });
  const streamArn = store.streams.getStreamArn(TABLE);
  if (!streamArn) throw new Error('stream not enabled');
  return { store, streamArn };
}

function makeSingleShardStore(): { store: ItemStore; streamArn: string } {
  const store = new ItemStore();
  // Single-shard mode for these durability tests — they pre-date multi-shard
  // and hardcode a single shardId; new multi-shard tests live in
  // test/streams-multishard.test.ts.
  store.streams.defaultInitialShards = 1;
  store.createTable({
    tableName: TABLE,
    hashKey: { name: 'id', type: 'S' },
    sortKey: { name: 'timestamp', type: 'N' },
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
  });
  const streamArn = store.streams.getStreamArn(TABLE);
  if (!streamArn) throw new Error('stream not enabled');
  return { store, streamArn };
}

describe('DynamoDB Streams API (C2)', () => {
  let store: ItemStore;
  let streamArn: string;
  let shardId: string;

  beforeEach(() => {
    ({ store, streamArn } = makeSingleShardStore());
    // Resolve the actual shardId rather than hardcoding it — the multi-
    // shard refactor (Fix 3) uses a per-stream id in the shard name.
    shardId = store.streams.describeStream(streamArn).streamDescription.shards[0].shardId;
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('DescribeStream returns stream metadata', () => {
    const result = describeStream(store, { StreamArn: streamArn }) as any;

    expect(result.StreamDescription.TableName).toBe(TABLE);
    expect(result.StreamDescription.StreamStatus).toBe('ENABLED');
    expect(result.StreamDescription.StreamViewType).toBe('NEW_AND_OLD_IMAGES');
    expect(result.StreamDescription.Shards).toHaveLength(1);
    expect(result.StreamDescription.Shards[0].ShardId).toBe(shardId);
  });

  it('GetShardIterator creates TRIM_HORIZON iterator', () => {
    const result = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as any;

    expect(result.ShardIterator).toBeTruthy();
    expect(typeof result.ShardIterator).toBe('string');
  });

  it('GetShardIterator creates LATEST iterator', () => {
    // Write something first so LATEST has a non-zero baseline position.
    store.put(TABLE, { id: { S: 'seed' }, timestamp: { N: '0' } });

    const result = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'LATEST',
    }) as any;

    expect(result.ShardIterator).toBeTruthy();

    // LATEST sits past existing records: a subsequent GetRecords should be empty.
    const records = getRecords(store, { ShardIterator: result.ShardIterator }) as any;
    expect(records.Records).toHaveLength(0);
  });

  it('GetRecords reads mutations from stream', () => {
    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as any;

    store.put(TABLE, { id: { S: 'evt-1' }, timestamp: { N: '1000' }, data: { S: 'test event' } });
    store.put(TABLE, { id: { S: 'evt-2' }, timestamp: { N: '2000' }, data: { S: 'second event' } });

    const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 10 }) as any;

    expect(result.Records.length).toBeGreaterThan(0);
    expect(result.Records.length).toBeLessThanOrEqual(2);

    const first = result.Records[0];
    expect(first.eventName).toBe('INSERT');
    expect(first.dynamodb.NewImage).toBeDefined();
    expect(first.dynamodb.NewImage.id).toEqual({ S: 'evt-1' });
    expect(first.dynamodb.OldImage).toBeUndefined();
  });

  it('GetRecords returns MODIFY event for updates', () => {
    // Insert initial item, then place iterator at LATEST so it skips the INSERT.
    store.put(TABLE, { id: { S: 'evt-update' }, timestamp: { N: '1000' }, version: { N: '1' } });

    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'LATEST',
    }) as any;

    // Update -> emits MODIFY with old/new images.
    store.put(TABLE, {
      id: { S: 'evt-update' },
      timestamp: { N: '1000' },
      version: { N: '2' },
      updated: { BOOL: true },
    });

    const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 10 }) as any;

    expect(result.Records.length).toBeGreaterThan(0);
    const modify = result.Records.find((r: any) => r.eventName === 'MODIFY');
    expect(modify).toBeDefined();
    expect(modify.dynamodb.NewImage.version).toEqual({ N: '2' });
    expect(modify.dynamodb.OldImage.version).toEqual({ N: '1' });
  });

  it('GetRecords returns REMOVE event for deletes', () => {
    store.put(TABLE, {
      id: { S: 'evt-delete' },
      timestamp: { N: '5000' },
      data: { S: 'will be deleted' },
    });

    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'LATEST',
    }) as any;

    store.delete(TABLE, { id: { S: 'evt-delete' }, timestamp: { N: '5000' } });

    const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 10 }) as any;

    expect(result.Records.length).toBeGreaterThan(0);
    const remove = result.Records.find((r: any) => r.eventName === 'REMOVE');
    expect(remove).toBeDefined();
    expect(remove.dynamodb.NewImage).toBeUndefined();
    expect(remove.dynamodb.OldImage).toBeDefined();
    expect(remove.dynamodb.OldImage.data).toEqual({ S: 'will be deleted' });
  });

  it('GetRecords respects Limit parameter', () => {
    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as any;

    for (let i = 0; i < 10; i++) {
      store.put(TABLE, { id: { S: `evt-${i}` }, timestamp: { N: String(i) } });
    }

    const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 3 }) as any;

    expect(result.Records.length).toBeLessThanOrEqual(3);
    expect(result.Records.length).toBeGreaterThan(0);
  });

  it('iterator expires after 15 minutes', () => {
    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as any;

    // Advance wall clock past the 15m TTL.
    vi.useFakeTimers({ shouldAdvanceTime: false });
    vi.setSystemTime(Date.now() + 16 * 60 * 1000);

    expect(() => getRecords(store, { ShardIterator: iter.ShardIterator })).toThrow(
      /Iterator expired or invalid/,
    );
  });

  it('invalid iterator throws validation error', () => {
    expect(() => getRecords(store, { ShardIterator: 'not-a-real-iterator' })).toThrow(
      /Iterator expired or invalid/,
    );
  });

  it('NextShardIterator allows pagination', () => {
    const iter = getShardIterator(store, {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as any;

    store.put(TABLE, { id: { S: 'e1' }, timestamp: { N: '1' } });
    store.put(TABLE, { id: { S: 'e2' }, timestamp: { N: '2' } });

    const batch1 = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 1 }) as any;

    expect(batch1.Records.length).toBeLessThanOrEqual(1);
    expect(batch1.Records.length).toBeGreaterThan(0);
    expect(batch1.NextShardIterator).toBeTruthy();

    // Resume from NextShardIterator and pick up the second mutation.
    const batch2 = getRecords(store, { ShardIterator: batch1.NextShardIterator, Limit: 10 }) as any;
    expect(batch2.Records.length).toBeGreaterThan(0);
    expect(batch2.Records[0].dynamodb.NewImage.id).toEqual({ S: 'e2' });
  });
});
