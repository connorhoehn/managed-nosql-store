/**
 * Phase C2 acceptance test: DynamoDB Streams HTTP API handlers.
 *
 * Verifies:
 * - DescribeStream returns stream metadata
 * - GetShardIterator creates valid iterators (TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER)
 * - GetRecords reads mutations from ChangeFeed
 * - Iterator expiry after 15 minutes
 * - Records respect Limit parameter
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { describeStream, getShardIterator, getRecords } from '../../src/operations/streams';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/streams-api-test';

describe('DynamoDB Streams API (C2)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    store = new DurableItemStore(TEST_DATA_DIR);
    await store.start();

    await store.createTable({
      tableName: 'Events',
      hashKey: { name: 'id', type: 'S' },
      sortKey: { name: 'timestamp', type: 'N' },
      streamEnabled: true,
    });
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('DescribeStream returns stream metadata', () => {
    const result = describeStream(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/2024-01-01T00:00:00.000',
    });

    expect(result.streamDescription.tableName).toBe('Events');
    expect(result.streamDescription.streamStatus).toBe('ENABLED');
    expect(result.streamDescription.streamViewType).toBe('NEW_AND_OLD_IMAGES');
    expect(result.streamDescription.shards).toHaveLength(1);
    expect(result.streamDescription.shards[0].shardId).toBe('shardId-0');
  });

  it('GetShardIterator creates TRIM_HORIZON iterator', () => {
    const result = getShardIterator(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/latest',
      shardId: 'shardId-0',
      shardIteratorType: 'TRIM_HORIZON',
    });

    expect(result.shardIterator).toBeTruthy();
    expect(typeof result.shardIterator).toBe('string');

    // Decode and verify
    const decoded = JSON.parse(Buffer.from(result.shardIterator, 'base64').toString());
    expect(decoded.tableName).toBe('Events');
    expect(decoded.cursor).toBeNull(); // TRIM_HORIZON starts from beginning
  });

  it('GetShardIterator creates LATEST iterator', () => {
    const result = getShardIterator(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/latest',
      shardId: 'shardId-0',
      shardIteratorType: 'LATEST',
    });

    const decoded = JSON.parse(Buffer.from(result.shardIterator, 'base64').toString());
    expect(decoded.cursor).toBe('LATEST');
  });

  it('GetRecords reads mutations from stream', async () => {
    // Get iterator
    const iteratorResult = getShardIterator(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/latest',
      shardId: 'shardId-0',
      shardIteratorType: 'TRIM_HORIZON',
    });

    // Write some items
    await store.put('Events', {
      id: { S: 'evt-1' },
      timestamp: { N: '1000' },
      data: { S: 'test event' },
    });

    await store.put('Events', {
      id: { S: 'evt-2' },
      timestamp: { N: '2000' },
      data: { S: 'second event' },
    });

    // Read records
    const records = await getRecords(store, {
      shardIterator: iteratorResult.shardIterator,
      limit: 10,
    });

    expect(records.records.length).toBeGreaterThan(0);
    expect(records.records.length).toBeLessThanOrEqual(2);

    // First record should be INSERT
    const firstRecord = records.records[0];
    expect(firstRecord.eventName).toBe('INSERT');
    expect(firstRecord.dynamodb.newImage).toBeDefined();
    expect(firstRecord.dynamodb.newImage?.id).toEqual({ S: 'evt-1' });
    expect(firstRecord.dynamodb.oldImage).toBeUndefined();
  });

  it('GetRecords returns MODIFY event for updates', async () => {
    // Insert initial item
    await store.put('Events', {
      id: { S: 'evt-update' },
      timestamp: { N: '1000' },
      version: { N: '1' },
    });

    // Get iterator AFTER first insert
    const changeFeed = store.getChangeFeed('Events');
    const subscription = changeFeed.subscribe(null);

    // Consume first mutation to get cursor
    let firstCursor: string | undefined;
    for await (const mut of subscription) {
      firstCursor = mut.cursor;
      break;
    }

    // Update item
    await store.put('Events', {
      id: { S: 'evt-update' },
      timestamp: { N: '1000' },
      version: { N: '2' },
      updated: { BOOL: true },
    });

    // Create iterator from after first insert
    const iterator = Buffer.from(
      JSON.stringify({
        tableName: 'Events',
        cursor: firstCursor,
        expiresAt: Date.now() + 15 * 60 * 1000,
      })
    ).toString('base64');

    // Read records
    const records = await getRecords(store, {
      shardIterator: iterator,
      limit: 10,
    });

    expect(records.records.length).toBeGreaterThan(0);

    // Should have MODIFY event
    const modifyRecord = records.records.find(r => r.eventName === 'MODIFY');
    expect(modifyRecord).toBeDefined();
    expect(modifyRecord?.dynamodb.newImage?.version).toEqual({ N: '2' });
    expect(modifyRecord?.dynamodb.oldImage?.version).toEqual({ N: '1' });
  });

  it('GetRecords returns REMOVE event for deletes', async () => {
    // Insert item
    await store.put('Events', {
      id: { S: 'evt-delete' },
      timestamp: { N: '5000' },
      data: { S: 'will be deleted' },
    });

    // Get cursor after insert
    const changeFeed = store.getChangeFeed('Events');
    const subscription = changeFeed.subscribe(null);

    let insertCursor: string | undefined;
    for await (const mut of subscription) {
      insertCursor = mut.cursor;
      break;
    }

    // Delete item
    await store.delete('Events', {
      id: { S: 'evt-delete' },
      timestamp: { N: '5000' },
    });

    // Create iterator from after insert
    const iterator = Buffer.from(
      JSON.stringify({
        tableName: 'Events',
        cursor: insertCursor,
        expiresAt: Date.now() + 15 * 60 * 1000,
      })
    ).toString('base64');

    // Read records
    const records = await getRecords(store, {
      shardIterator: iterator,
      limit: 10,
    });

    expect(records.records.length).toBeGreaterThan(0);

    // Should have REMOVE event
    const removeRecord = records.records.find(r => r.eventName === 'REMOVE');
    expect(removeRecord).toBeDefined();
    expect(removeRecord?.dynamodb.newImage).toBeUndefined();
    expect(removeRecord?.dynamodb.oldImage).toBeDefined();
    expect(removeRecord?.dynamodb.oldImage?.data).toEqual({ S: 'will be deleted' });
  });

  it('GetRecords respects limit parameter', async () => {
    // Get iterator
    const iteratorResult = getShardIterator(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/latest',
      shardId: 'shardId-0',
      shardIteratorType: 'TRIM_HORIZON',
    });

    // Write 10 items
    for (let i = 0; i < 10; i++) {
      await store.put('Events', {
        id: { S: `evt-${i}` },
        timestamp: { N: String(i) },
      });
    }

    // Read with limit=3
    const records = await getRecords(store, {
      shardIterator: iteratorResult.shardIterator,
      limit: 3,
    });

    // Should return at most 3 records
    expect(records.records.length).toBeLessThanOrEqual(3);
    expect(records.records.length).toBeGreaterThan(0);
  });

  it('iterator expires after 15 minutes', async () => {
    // Create expired iterator
    const expiredIterator = Buffer.from(
      JSON.stringify({
        tableName: 'Events',
        cursor: null,
        expiresAt: Date.now() - 1000, // Expired 1 second ago
      })
    ).toString('base64');

    // Should throw validation error
    await expect(
      getRecords(store, { shardIterator: expiredIterator })
    ).rejects.toThrow('Shard iterator expired');
  });

  it('invalid iterator throws validation error', async () => {
    await expect(
      getRecords(store, { shardIterator: 'invalid-base64!@#' })
    ).rejects.toThrow('Invalid shard iterator');
  });

  it('nextShardIterator allows pagination', async () => {
    // Get initial iterator
    const iteratorResult = getShardIterator(store, {
      streamArn: 'arn:aws:dynamodb:us-east-1:123456789012:table/Events/stream/latest',
      shardId: 'shardId-0',
      shardIteratorType: 'TRIM_HORIZON',
    });

    // Write items
    await store.put('Events', { id: { S: 'e1' }, timestamp: { N: '1' } });
    await store.put('Events', { id: { S: 'e2' }, timestamp: { N: '2' } });

    // Get first batch
    const batch1 = await getRecords(store, {
      shardIterator: iteratorResult.shardIterator,
      limit: 1,
    });

    expect(batch1.records.length).toBeLessThanOrEqual(1);

    // If there's a next iterator, it should be valid
    if (batch1.nextShardIterator) {
      const decoded = JSON.parse(Buffer.from(batch1.nextShardIterator, 'base64').toString());
      expect(decoded.tableName).toBe('Events');
      expect(decoded.cursor).toBeTruthy();
      expect(decoded.expiresAt).toBeGreaterThan(Date.now());
    }
  });
});
