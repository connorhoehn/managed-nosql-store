import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { StreamViewType } from '../src/streams/StreamManager';
import { getRecords as getRecordsOp, getShardIterator as getShardIteratorOp } from '../src/operations/streams';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  // These tests pre-date multi-shard streams (Fix 3) and assume single-
  // shard semantics: one shard ID per stream, all items land on it. Opt
  // back into single-shard for these tests so the existing assertions
  // remain meaningful without bulk-rewriting them to fan out across
  // shards. New multi-shard tests live in test/streams-multishard.test.ts.
  store.streams.defaultInitialShards = 1;
  await createTable(store, {
    tableName: 'posts',
    hashKey: { name: 'roomId', type: 'S' },
    sortKey: { name: 'postId', type: 'S' },
    streamEnabled: true,
  });

  // A non-streamed table to verify no cross-contamination
  await createTable(store, {
    tableName: 'other',
    hashKey: { name: 'id', type: 'S' },
    streamEnabled: false,
  });
});

function getStreamArn(): string {
  const arn = store.streams.getStreamArn('posts');
  if (!arn) throw new Error('Stream not enabled');
  return arn;
}

/** Resolve the actual shard id from a fresh single-shard stream. */
function getFirstShardId(): string {
  return store.streams.describeStream(getStreamArn()).streamDescription.shards[0].shardId;
}

// ─── enableStream ──────────────────────────────────────────────────────────────

describe('Stream enable', () => {
  it('stream ARN created when streamEnabled=true', () => {
    const arn = store.streams.getStreamArn('posts');
    expect(arn).toMatch(/arn:aws:dynamodb:local:.*:table\/posts\/stream\//);
  });

  it('no stream ARN for non-streamed table', () => {
    expect(store.streams.getStreamArn('other')).toBeUndefined();
  });

  it('listStreams returns one entry for posts', () => {
    const list = store.streams.listStreams();
    const found = list.find(s => s.tableName === 'posts');
    expect(found).toBeDefined();
    expect(found!.streamArn).toBe(getStreamArn());
  });
});

// ─── Change record emission ───────────────────────────────────────────────────

describe('Change record emission', () => {
  it('PUT emits INSERT event (no prior item)', async () => {
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hello' } } });
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(1);
    expect(records[0].eventName).toBe('INSERT');
    expect(records[0].dynamodb.NewImage?.['body']).toEqual({ S: 'hello' });
    expect(records[0].dynamodb.OldImage).toBeUndefined();
  });

  it('second PUT emits MODIFY event with old and new images', async () => {
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hello' } } });
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'world' } } });
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(2);
    const modify = records[1];
    expect(modify.eventName).toBe('MODIFY');
    expect(modify.dynamodb.NewImage?.['body']).toEqual({ S: 'world' });
    expect(modify.dynamodb.OldImage?.['body']).toEqual({ S: 'hello' });
  });

  it('DELETE emits REMOVE event with old image', async () => {
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hi' } } });
    await deleteItem(store, { tableName: 'posts', key: { roomId: { S: 'r1' }, postId: { S: 'p1' } } });
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(2);
    const remove = records[1];
    expect(remove.eventName).toBe('REMOVE');
    expect(remove.dynamodb.OldImage?.['body']).toEqual({ S: 'hi' });
    expect(remove.dynamodb.NewImage).toBeUndefined();
  });

  it('writes to non-streamed table produce no records', async () => {
    await putItem(store, { tableName: 'other', item: { id: { S: 'x' }, val: { S: 'y' } } });
    // other has no stream, so no entries
    const streams = store.streams.listStreams();
    const other = streams.find(s => s.tableName === 'other');
    expect(other).toBeUndefined();
  });

  it('sequence numbers are monotonically increasing', async () => {
    for (let i = 0; i < 5; i++) {
      await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: `p${i}` }, seq: { N: String(i) } } });
    }
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    const seqNums = records.map(r => r.dynamodb.SequenceNumber);
    for (let i = 1; i < seqNums.length; i++) {
      expect(BigInt(seqNums[i])).toBeGreaterThan(BigInt(seqNums[i - 1]));
    }
  });
});

// ─── View type projections (task 1708) ────────────────────────────────────────

describe('View type projections', () => {
  beforeEach(async () => {
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hello' } } });
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'world' } } });
  });

  it('KEYS_ONLY: no newImage or oldImage', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'KEYS_ONLY' as StreamViewType);
    for (const r of records) {
      expect(r.dynamodb.NewImage).toBeUndefined();
      expect(r.dynamodb.OldImage).toBeUndefined();
      expect(r.dynamodb.Keys['roomId']).toBeDefined();
      expect(r.dynamodb.Keys['postId']).toBeDefined();
    }
  });

  it('NEW_IMAGE: newImage present, oldImage absent', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_IMAGE' as StreamViewType);
    const modify = records.find(r => r.eventName === 'MODIFY');
    expect(modify?.dynamodb.NewImage).toBeDefined();
    expect(modify?.dynamodb.OldImage).toBeUndefined();
  });

  it('OLD_IMAGE: oldImage present, newImage absent', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'OLD_IMAGE' as StreamViewType);
    const modify = records.find(r => r.eventName === 'MODIFY');
    expect(modify?.dynamodb.OldImage).toBeDefined();
    expect(modify?.dynamodb.NewImage).toBeUndefined();
  });

  it('NEW_AND_OLD_IMAGES: both present on MODIFY', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES' as StreamViewType);
    const modify = records.find(r => r.eventName === 'MODIFY');
    expect(modify?.dynamodb.NewImage).toBeDefined();
    expect(modify?.dynamodb.OldImage).toBeDefined();
  });
});

// ─── Shard iterator types (task 1709) ─────────────────────────────────────────

describe('Shard iterator types', () => {
  beforeEach(async () => {
    for (let i = 1; i <= 5; i++) {
      await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: `p${i}` } } });
    }
  });

  it('TRIM_HORIZON starts at first record', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(5);
  });

  it('LATEST returns no records (no new writes)', () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'LATEST');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(0);
  });

  it('LATEST captures writes after iterator creation', async () => {
    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'LATEST');
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p6' } } });
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(1);
    expect(records[0].dynamodb.Keys['postId']).toEqual({ S: 'p6' });
  });

  it('AT_SEQUENCE_NUMBER includes record at that number', () => {
    const allIter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records: all } = store.streams.getRecords(allIter, 'NEW_AND_OLD_IMAGES');
    const thirdSeq = all[2].dynamodb.SequenceNumber;

    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'AT_SEQUENCE_NUMBER', thirdSeq);
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(3); // 3rd, 4th, 5th
    expect(records[0].dynamodb.SequenceNumber).toBe(thirdSeq);
  });

  it('AFTER_SEQUENCE_NUMBER excludes the referenced record', () => {
    const allIter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const { records: all } = store.streams.getRecords(allIter, 'NEW_AND_OLD_IMAGES');
    const thirdSeq = all[2].dynamodb.SequenceNumber;

    const iter = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'AFTER_SEQUENCE_NUMBER', thirdSeq);
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
    expect(records).toHaveLength(2); // 4th and 5th only
  });
});

// ─── GetRecords pagination (task 1710) ───────────────────────────────────────

describe('DescribeStream + GetRecords', () => {
  it('describeStream returns correct stream info', () => {
    const arn = getStreamArn();
    const info = store.streams.describeStream(arn);
    expect(info).toBeDefined();
    expect(info.streamDescription.streamArn).toBe(arn);
    expect(info.streamDescription.tableName).toBe('posts');
    expect(info.streamDescription.shards[0].shardId).toMatch(/shardId-posts/);
  });

  it('describeStream throws for unknown ARN', () => {
    expect(() => store.streams.describeStream('arn:fake')).toThrow();
  });

  it('getRecords with Limit paginates correctly', async () => {
    for (let i = 1; i <= 6; i++) {
      await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: `p${i}` } } });
    }

    const iter1 = store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'TRIM_HORIZON');
    const page1 = store.streams.getRecords(iter1, 'NEW_AND_OLD_IMAGES', 3);
    expect(page1.records).toHaveLength(3);
    expect(page1.nextShardIterator).toBeDefined();

    const page2 = store.streams.getRecords(page1.nextShardIterator!, 'NEW_AND_OLD_IMAGES', 3);
    expect(page2.records).toHaveLength(3);

    const page3 = store.streams.getRecords(page2.nextShardIterator!, 'NEW_AND_OLD_IMAGES', 3);
    expect(page3.records).toHaveLength(0); // no more records

    const allSeqs = [...page1.records, ...page2.records].map(r => r.dynamodb.SequenceNumber);
    const uniqueSeqs = new Set(allSeqs);
    expect(uniqueSeqs.size).toBe(6);
  });

  it('expired shard iterator throws', () => {
    store.streams.getShardIterator(getStreamArn(), getFirstShardId(), 'LATEST');
    expect(() => store.streams.getRecords('bad-iterator-id', 'NEW_AND_OLD_IMAGES')).toThrow();
  });
});

// ─── GetRecords operation respects stream-configured StreamViewType ────────────
// Tests that src/operations/streams.ts:getRecords passes undefined (not a
// hardcoded 'NEW_AND_OLD_IMAGES') so StreamManager uses stream.streamViewType.

describe('GetRecords op respects configured StreamViewType (parity fix)', () => {
  /**
   * Helper: create a single-shard stream-enabled table, write an item,
   * then call the operation-level getRecords and return the first record.
   */
  async function setupStreamAndWriteItem(viewType: StreamViewType) {
    const localStore = new ItemStore();
    localStore.streams.defaultInitialShards = 1;
    await createTable(localStore, {
      tableName: 'svt',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      streamEnabled: true,
      streamViewType: viewType,
    });
    return localStore;
  }

  it('KEYS_ONLY stream: GetRecords returns Keys only — no NewImage/OldImage', async () => {
    const s = await setupStreamAndWriteItem('KEYS_ONLY');
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, extra: { S: 'hidden' } } });

    const arn = s.streams.getStreamArn('svt')!;
    const shardId = s.streams.describeStream(arn).streamDescription.shards[0].shardId;
    const { ShardIterator } = getShardIteratorOp(s, { StreamArn: arn, ShardId: shardId, ShardIteratorType: 'TRIM_HORIZON' }) as any;
    const result = getRecordsOp(s, { ShardIterator }) as any;

    expect(result.Records).toHaveLength(1);
    const rec = result.Records[0];
    expect(rec.dynamodb.NewImage).toBeUndefined();
    expect(rec.dynamodb.OldImage).toBeUndefined();
    expect(rec.dynamodb.Keys['pk']).toBeDefined();
    expect(rec.dynamodb.Keys['sk']).toBeDefined();
  });

  it('NEW_IMAGE stream: GetRecords returns NewImage, no OldImage', async () => {
    const s = await setupStreamAndWriteItem('NEW_IMAGE');
    // Write first version then update so there IS an old image in the event store
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, v: { S: 'a' } } });
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, v: { S: 'b' } } });

    const arn = s.streams.getStreamArn('svt')!;
    const shardId = s.streams.describeStream(arn).streamDescription.shards[0].shardId;
    const { ShardIterator } = getShardIteratorOp(s, { StreamArn: arn, ShardId: shardId, ShardIteratorType: 'TRIM_HORIZON' }) as any;
    const result = getRecordsOp(s, { ShardIterator }) as any;

    const modifyRec = result.Records.find((r: any) => r.eventName === 'MODIFY');
    expect(modifyRec).toBeDefined();
    expect(modifyRec.dynamodb.NewImage).toBeDefined();
    expect(modifyRec.dynamodb.OldImage).toBeUndefined();
  });

  it('OLD_IMAGE stream: UpdateItem → GetRecords returns OldImage, no NewImage', async () => {
    const s = await setupStreamAndWriteItem('OLD_IMAGE');
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, v: { S: 'orig' } } });
    await updateItem(s, {
      tableName: 'svt',
      key: { pk: { S: 'k1' }, sk: { S: 's1' } },
      updateExpression: 'SET v = :new',
      expressionAttributeValues: { ':new': { S: 'updated' } },
    });

    const arn = s.streams.getStreamArn('svt')!;
    const shardId = s.streams.describeStream(arn).streamDescription.shards[0].shardId;
    const { ShardIterator } = getShardIteratorOp(s, { StreamArn: arn, ShardId: shardId, ShardIteratorType: 'TRIM_HORIZON' }) as any;
    const result = getRecordsOp(s, { ShardIterator }) as any;

    const modifyRec = result.Records.find((r: any) => r.eventName === 'MODIFY');
    expect(modifyRec).toBeDefined();
    expect(modifyRec.dynamodb.OldImage).toBeDefined();
    expect(modifyRec.dynamodb.OldImage.v).toEqual({ S: 'orig' });
    expect(modifyRec.dynamodb.NewImage).toBeUndefined();
  });

  it('NEW_AND_OLD_IMAGES stream: existing behavior preserved', async () => {
    const s = await setupStreamAndWriteItem('NEW_AND_OLD_IMAGES');
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, v: { S: 'a' } } });
    await putItem(s, { tableName: 'svt', item: { pk: { S: 'k1' }, sk: { S: 's1' }, v: { S: 'b' } } });

    const arn = s.streams.getStreamArn('svt')!;
    const shardId = s.streams.describeStream(arn).streamDescription.shards[0].shardId;
    const { ShardIterator } = getShardIteratorOp(s, { StreamArn: arn, ShardId: shardId, ShardIteratorType: 'TRIM_HORIZON' }) as any;
    const result = getRecordsOp(s, { ShardIterator }) as any;

    const modifyRec = result.Records.find((r: any) => r.eventName === 'MODIFY');
    expect(modifyRec).toBeDefined();
    expect(modifyRec.dynamodb.NewImage).toBeDefined();
    expect(modifyRec.dynamodb.OldImage).toBeDefined();
  });
});
