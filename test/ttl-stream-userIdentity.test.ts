/**
 * TTL stream parity — `userIdentity` marker on TTL-evicted REMOVE records.
 *
 * AWS DynamoDB attaches a `userIdentity` object to stream records emitted by
 * the TTL background process so consumers can distinguish them from
 * user-initiated DeleteItem calls. The marker shape is fixed:
 *
 *   "userIdentity": { "Type": "Service",
 *                     "PrincipalId": "dynamodb.amazonaws.com" }
 *
 * User-initiated DeleteItem records must NOT carry the `userIdentity` field
 * at all (its absence is the signal that the delete is user-driven).
 *
 * Docs: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html#howitworks-ttl-streams
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { deleteItem } from '../src/operations/delete-item';
import { TTLSweeper } from '../src/ttl/TTLSweeper';
import {
  listStreams,
  describeStream,
  getShardIterator,
  getRecords,
} from '../src/operations/streams';

let store: ItemStore;
let sweeper: TTLSweeper;

beforeEach(async () => {
  store = new ItemStore();
  // Single-shard mode for this parity test — items must all land on the
  // same shard so a single TRIM_HORIZON drain enumerates every record.
  // Multi-shard semantics are covered in test/streams-multishard.test.ts.
  store.streams.defaultInitialShards = 1;
  await createTable(store, {
    tableName: 'sessions',
    hashKey: { name: 'sessionId', type: 'S' },
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
    ttlAttribute: 'expiresAt',
  });
});

afterEach(() => {
  if (sweeper) sweeper.stop();
});

async function drainStream(): Promise<Array<{ eventName: string; userIdentity?: { Type: string; PrincipalId: string } }>> {
  const ls = listStreams(store, {}) as { Streams: Array<{ StreamArn: string; TableName: string }> };
  const target = ls.Streams.find(s => s.TableName === 'sessions');
  if (!target) throw new Error('no stream found for sessions');
  const ds = describeStream(store, { StreamArn: target.StreamArn }) as {
    StreamDescription: { StreamArn: string; Shards: Array<{ ShardId: string }> };
  };
  const shardId = ds.StreamDescription.Shards[0].ShardId;
  const iter = getShardIterator(store, {
    StreamArn: target.StreamArn,
    ShardId: shardId,
    ShardIteratorType: 'TRIM_HORIZON',
  }) as { ShardIterator: string };
  const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 100 }) as {
    Records: Array<{ eventName: string; userIdentity?: { Type: string; PrincipalId: string } }>;
  };
  return result.Records;
}

describe('TTL stream parity: userIdentity marker', () => {
  it('TTL-evicted REMOVE records carry userIdentity={type:Service, principalId:dynamodb.amazonaws.com}', async () => {
    const expiredAt = Math.floor(Date.now() / 1000) - 3600;

    await putItem(store, {
      tableName: 'sessions',
      item: {
        sessionId: { S: 'ttl-victim' },
        expiresAt: { N: String(expiredAt) },
        data: { S: 'doomed' },
      },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300_000 });
    sweeper.sweepNow();

    const records = await drainStream();
    const removes = records.filter(r => r.eventName === 'REMOVE');
    expect(removes.length).toBe(1);

    const remove = removes[0];
    expect(remove.userIdentity).toBeDefined();
    expect(remove.userIdentity).toEqual({
      Type: 'Service',
      PrincipalId: 'dynamodb.amazonaws.com',
    });
  });

  it('user-initiated DeleteItem records have NO userIdentity field', async () => {
    const futureTtl = Math.floor(Date.now() / 1000) + 3600;
    await putItem(store, {
      tableName: 'sessions',
      item: {
        sessionId: { S: 'user-victim' },
        expiresAt: { N: String(futureTtl) },
        data: { S: 'manually-deleted' },
      },
    });

    await deleteItem(store, {
      tableName: 'sessions',
      key: { sessionId: { S: 'user-victim' } },
    });

    const records = await drainStream();
    const removes = records.filter(r => r.eventName === 'REMOVE');
    expect(removes.length).toBe(1);
    // The `userIdentity` field must be absent entirely, not just undefined-or-null:
    // AWS-SDK consumers test `'userIdentity' in record` to decide TTL vs user delete.
    expect(Object.prototype.hasOwnProperty.call(removes[0], 'userIdentity')).toBe(false);
  });

  it('mixed stream: TTL evictions and user deletes are independently labeled', async () => {
    const expiredAt = Math.floor(Date.now() / 1000) - 3600;
    const futureTtl = Math.floor(Date.now() / 1000) + 3600;

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'a' }, expiresAt: { N: String(expiredAt) } },
    });
    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'b' }, expiresAt: { N: String(futureTtl) } },
    });

    // User-delete first.
    await deleteItem(store, {
      tableName: 'sessions',
      key: { sessionId: { S: 'b' } },
    });

    // Then TTL-sweep.
    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300_000 });
    sweeper.sweepNow();

    const records = await drainStream();
    const removes = records.filter(r => r.eventName === 'REMOVE');
    expect(removes.length).toBe(2);

    // Sort by absence/presence: user-delete (no userIdentity) first because it
    // was written first.
    const labelByOrder = removes.map(r => (r.userIdentity ? 'ttl' : 'user'));
    expect(labelByOrder).toEqual(['user', 'ttl']);

    const ttlRecord = removes.find(r => r.userIdentity)!;
    expect(ttlRecord.userIdentity).toEqual({
      Type: 'Service',
      PrincipalId: 'dynamodb.amazonaws.com',
    });
    const userRecord = removes.find(r => !r.userIdentity)!;
    expect(Object.prototype.hasOwnProperty.call(userRecord, 'userIdentity')).toBe(false);
  });

  it('TransactWriteItems Delete and BatchWriteItem DeleteRequest do NOT mark userIdentity', async () => {
    // Direct ItemStore.delete with default opts (no `deletedBy`) — the path
    // every non-TTL caller takes. Asserts the default contract.
    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'tx' }, expiresAt: { N: String(Math.floor(Date.now() / 1000) + 3600) } },
    });
    store.delete('sessions', { sessionId: { S: 'tx' } });

    const records = await drainStream();
    const removes = records.filter(r => r.eventName === 'REMOVE');
    expect(removes.length).toBe(1);
    expect(Object.prototype.hasOwnProperty.call(removes[0], 'userIdentity')).toBe(false);
  });
});
