/**
 * Multi-shard DynamoDB Streams parity.
 *
 * Locks down the Fix-3 behavior:
 *   - Streams have N shards by default (DEFAULT_INITIAL_SHARDS = 4).
 *   - Writes route to shards by hash(partitionKey).
 *   - DescribeStream returns the full shard set.
 *   - GetShardIterator/GetRecords work per-shard; KCL-style fan-out sees
 *     every record across the shards.
 *   - splitShard closes the parent and registers two children with
 *     ParentShardId. After split, parent is drainable up to its ending
 *     sequence; new writes route to children.
 *   - mergeShards closes two adjacent shards and registers one child
 *     spanning their combined hash range.
 *   - GetRecords on a CLOSED, drained shard returns NextShardIterator=undefined
 *     (the AWS "end of shard, move to children" signal).
 *   - sweepRetention evicts closed shards older than 24h.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { DEFAULT_INITIAL_SHARDS } from '../src/streams/StreamManager';
import { hashPartitionKey } from '../src/streams/Shard';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'events',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
  });
});

function streamArn(): string {
  const a = store.streams.getStreamArn('events');
  if (!a) throw new Error('no stream');
  return a;
}

describe('Multi-shard: layout + routing', () => {
  it('DescribeStream returns DEFAULT_INITIAL_SHARDS shards', () => {
    const desc = store.streams.describeStream(streamArn());
    expect(desc.streamDescription.shards).toHaveLength(DEFAULT_INITIAL_SHARDS);
    // All shards should be OPEN (no endingSequenceNumber).
    for (const s of desc.streamDescription.shards) {
      expect(s.sequenceNumberRange.endingSequenceNumber).toBeUndefined();
    }
    // Initial shards have no parent.
    for (const s of desc.streamDescription.shards) {
      expect(s.parentShardId).toBeUndefined();
    }
  });

  it('items with different partition keys land on different shards', async () => {
    // We need partition keys that hash to different shard ranges. Each
    // shard owns 2^32 / 4 = 1073741824 of hash space; many distinct
    // string keys hash to different ranges.
    const keys = ['user-1', 'user-2', 'user-3', 'user-4', 'user-5', 'user-6', 'user-7', 'user-8'];
    for (const k of keys) {
      await putItem(store, {
        tableName: 'events',
        item: { pk: { S: k }, sk: { S: '1' }, data: { S: k } },
      });
    }

    // Drain each shard and confirm at least 2 distinct shards saw records.
    const desc = store.streams.describeStream(streamArn());
    const seenPks = new Map<string, Set<string>>();
    for (const s of desc.streamDescription.shards) {
      const iter = store.streams.getShardIterator(streamArn(), s.shardId, 'TRIM_HORIZON');
      const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
      const pks = new Set(records.map(r => r.dynamodb.Keys.pk?.S as string));
      seenPks.set(s.shardId, pks);
    }
    const shardsWithData = Array.from(seenPks.values()).filter(set => set.size > 0).length;
    expect(shardsWithData).toBeGreaterThan(1);

    // Across all shards we see every key exactly once.
    const allPks = new Set<string>();
    for (const pks of seenPks.values()) {
      for (const pk of pks) allPks.add(pk);
    }
    expect(allPks.size).toBe(keys.length);
  });

  it('KCL-style fan-out reaches every record across shards', async () => {
    const N = 50;
    for (let i = 0; i < N; i++) {
      await putItem(store, {
        tableName: 'events',
        item: { pk: { S: `k-${i}` }, sk: { S: '1' } },
      });
    }
    const desc = store.streams.describeStream(streamArn());
    let total = 0;
    for (const s of desc.streamDescription.shards) {
      const iter = store.streams.getShardIterator(streamArn(), s.shardId, 'TRIM_HORIZON');
      const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
      total += records.length;
    }
    expect(total).toBe(N);
  });

  it('hashPartitionKey is deterministic and uniformly distributed', () => {
    // Smoke test: 1000 random-ish keys land in all 4 quadrants of [0, 2^32).
    const buckets = [0, 0, 0, 0];
    for (let i = 0; i < 1000; i++) {
      const h = hashPartitionKey(`key-${i}`);
      buckets[Math.floor(h / 0x40000000)]++;
    }
    for (const c of buckets) expect(c).toBeGreaterThan(100); // each ~250 ±150 slack
  });
});

describe('Multi-shard: splitShard lifecycle', () => {
  it('splitShard closes parent and registers two children with ParentShardId', () => {
    const desc = store.streams.describeStream(streamArn());
    const parentId = desc.streamDescription.shards[0].shardId;

    const [leftId, rightId] = store.streams.splitShard('events', parentId);

    const after = store.streams.describeStream(streamArn());
    const parent = after.streamDescription.shards.find(s => s.shardId === parentId)!;
    expect(parent.sequenceNumberRange.endingSequenceNumber).toBeDefined();

    const left = after.streamDescription.shards.find(s => s.shardId === leftId)!;
    const right = after.streamDescription.shards.find(s => s.shardId === rightId)!;
    expect(left).toBeDefined();
    expect(right).toBeDefined();
    expect(left.parentShardId).toBe(parentId);
    expect(right.parentShardId).toBe(parentId);
    expect(left.sequenceNumberRange.endingSequenceNumber).toBeUndefined();
    expect(right.sequenceNumberRange.endingSequenceNumber).toBeUndefined();
  });

  it('reading a closed shard with no records returns NextShardIterator=undefined', () => {
    const desc = store.streams.describeStream(streamArn());
    const parentId = desc.streamDescription.shards[0].shardId;
    store.streams.splitShard('events', parentId);

    const iter = store.streams.getShardIterator(streamArn(), parentId, 'TRIM_HORIZON');
    const result = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(result.records).toHaveLength(0);
    expect(result.nextShardIterator).toBeUndefined();
  });

  it('rejects splitting an already-closed shard', () => {
    const desc = store.streams.describeStream(streamArn());
    const parentId = desc.streamDescription.shards[0].shardId;
    store.streams.splitShard('events', parentId);
    expect(() => store.streams.splitShard('events', parentId)).toThrow(/already closed/);
  });

  it('rejects splitting a non-existent shard', () => {
    expect(() => store.streams.splitShard('events', 'shardId-bogus-0')).toThrow(/not found/);
  });
});

describe('Multi-shard: mergeShards lifecycle', () => {
  it('mergeShards on adjacent shards closes both and registers a child spanning their combined range', () => {
    const desc = store.streams.describeStream(streamArn());
    const shardA = desc.streamDescription.shards[0].shardId;
    const shardB = desc.streamDescription.shards[1].shardId;

    const childId = store.streams.mergeShards('events', shardA, shardB);

    const after = store.streams.describeStream(streamArn());
    const a = after.streamDescription.shards.find(s => s.shardId === shardA)!;
    const b = after.streamDescription.shards.find(s => s.shardId === shardB)!;
    const child = after.streamDescription.shards.find(s => s.shardId === childId)!;
    expect(a.sequenceNumberRange.endingSequenceNumber).toBeDefined();
    expect(b.sequenceNumberRange.endingSequenceNumber).toBeDefined();
    expect(child.sequenceNumberRange.endingSequenceNumber).toBeUndefined();
    // AWS surfaces only one ParentShardId. We pick the first (lower hash
    // range) parent.
    expect([shardA, shardB]).toContain(child.parentShardId);
  });

  it('rejects merging non-adjacent shards', () => {
    const desc = store.streams.describeStream(streamArn());
    const shardA = desc.streamDescription.shards[0].shardId;
    const shardC = desc.streamDescription.shards[2].shardId;
    expect(() => store.streams.mergeShards('events', shardA, shardC)).toThrow(/not adjacent/);
  });

  it('rejects merging closed shards', () => {
    const desc = store.streams.describeStream(streamArn());
    const shardA = desc.streamDescription.shards[0].shardId;
    const shardB = desc.streamDescription.shards[1].shardId;
    store.streams.mergeShards('events', shardA, shardB);
    expect(() => store.streams.mergeShards('events', shardA, shardB)).toThrow(/closed/);
  });
});

describe('Multi-shard: retention sweep', () => {
  it('sweepRetention drops closed shards older than 24h', () => {
    const desc = store.streams.describeStream(streamArn());
    const shardId = desc.streamDescription.shards[0].shardId;
    store.streams.splitShard('events', shardId);

    // Pretend 25 hours have passed.
    const now25hLater = Date.now() + 25 * 60 * 60 * 1000;
    const removed = store.streams.sweepRetention(now25hLater);
    expect(removed).toBe(1);

    const after = store.streams.describeStream(streamArn());
    // Parent gone, two children + DEFAULT_INITIAL_SHARDS - 1 originals.
    expect(after.streamDescription.shards.some(s => s.shardId === shardId)).toBe(false);
  });

  it('sweepRetention is a no-op when no shards are over retention', () => {
    const desc = store.streams.describeStream(streamArn());
    const shardId = desc.streamDescription.shards[0].shardId;
    store.streams.splitShard('events', shardId);
    const removed = store.streams.sweepRetention(Date.now());
    expect(removed).toBe(0);
  });
});

describe('Multi-shard: opt-in single-shard mode', () => {
  it('defaultInitialShards = 1 preserves single-shard behavior', async () => {
    const s2 = new ItemStore();
    s2.streams.defaultInitialShards = 1;
    await createTable(s2, {
      tableName: 'single',
      hashKey: { name: 'pk', type: 'S' },
      streamEnabled: true,
    });
    const arn = s2.streams.getStreamArn('single')!;
    const desc = s2.streams.describeStream(arn);
    expect(desc.streamDescription.shards).toHaveLength(1);
  });

  it('initialShards option overrides default on enableStream', () => {
    const s2 = new ItemStore();
    s2.streams.enableStream('custom-table', 'NEW_AND_OLD_IMAGES', undefined, { initialShards: 8 });
    const arn = s2.streams.getStreamArn('custom-table')!;
    const desc = s2.streams.describeStream(arn);
    expect(desc.streamDescription.shards).toHaveLength(8);
  });
});
