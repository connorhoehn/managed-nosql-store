/**
 * Stream consistency stress tests: verify all mutations are captured in correct order,
 * OLD_IMAGE and NEW_IMAGE correctness, TTL deletions in stream, and GSI key changes.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { query } from '../src/operations/query';
import { TTLSweeper } from '../src/ttl/TTLSweeper';
import { Item } from '../src/types';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  // Single-shard mode: these stress tests pre-date the multi-shard
  // refactor (Fix 3) and assume all events land on a single shard for
  // ordering. Multi-shard semantics get their own test file.
  store.streams.defaultInitialShards = 1;
});

function getStreamArn(tableName: string): string {
  const arn = store.streams.getStreamArn(tableName);
  if (!arn) throw new Error(`Stream not enabled for ${tableName}`);
  return arn;
}

function firstShardId(tableName: string): string {
  return store.streams.describeStream(getStreamArn(tableName)).streamDescription.shards[0].shardId;
}

function getAllRecords(tableName: string) {
  const arn = getStreamArn(tableName);
  const iter = store.streams.getShardIterator(arn, firstShardId(tableName), 'TRIM_HORIZON');
  const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');
  return records;
}

describe('Write 1000+ items, verify stream captures all events in order', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'stream-stress',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      streamEnabled: true,
    });
  });

  it('1000 inserts produce 1000 INSERT events in order', async () => {
    for (let i = 0; i < 1000; i++) {
      await putItem(store, {
        tableName: 'stream-stress',
        item: { pk: { S: 'bulk' }, sk: { S: `item${i.toString().padStart(4, '0')}` }, idx: { N: String(i) } },
      });
    }

    const records = getAllRecords('stream-stress');
    expect(records).toHaveLength(1000);

    // All should be INSERT events
    for (const r of records) {
      expect(r.eventName).toBe('INSERT');
    }

    // Sequence numbers should be monotonically increasing
    for (let i = 1; i < records.length; i++) {
      expect(BigInt(records[i].dynamodb.SequenceNumber)).toBeGreaterThan(
        BigInt(records[i - 1].dynamodb.SequenceNumber)
      );
    }
  });

  it('500 updates produce INSERT + 500 MODIFY events', async () => {
    // Create item first
    await putItem(store, {
      tableName: 'stream-stress',
      item: { pk: { S: 'hot' }, sk: { S: 'target' }, counter: { N: '0' } },
    });

    // 500 updates to same item
    for (let i = 1; i <= 500; i++) {
      await updateItem(store, {
        tableName: 'stream-stress',
        key: { pk: { S: 'hot' }, sk: { S: 'target' } },
        updateExpression: 'SET counter = :v',
        expressionAttributeValues: { ':v': { N: String(i) } },
      });
    }

    const records = getAllRecords('stream-stress');
    expect(records).toHaveLength(501); // 1 INSERT + 500 MODIFY

    expect(records[0].eventName).toBe('INSERT');
    for (let i = 1; i <= 500; i++) {
      expect(records[i].eventName).toBe('MODIFY');
    }

    // Verify the counter values in the stream are sequential
    expect(records[0].dynamodb.NewImage?.['counter']).toEqual({ N: '0' });
    for (let i = 1; i <= 500; i++) {
      expect(records[i].dynamodb.NewImage?.['counter']).toEqual({ N: String(i) });
      expect(records[i].dynamodb.OldImage?.['counter']).toEqual({ N: String(i - 1) });
    }
  });

  it('mixed insert/update/delete operations — event types correct', async () => {
    // Phase 1: Insert 200 items
    for (let i = 0; i < 200; i++) {
      await putItem(store, {
        tableName: 'stream-stress',
        item: { pk: { S: 'mixed' }, sk: { S: `item${i.toString().padStart(3, '0')}` }, val: { N: String(i) } },
      });
    }

    // Phase 2: Update 100 of them
    for (let i = 0; i < 100; i++) {
      await updateItem(store, {
        tableName: 'stream-stress',
        key: { pk: { S: 'mixed' }, sk: { S: `item${i.toString().padStart(3, '0')}` } },
        updateExpression: 'SET val = :v',
        expressionAttributeValues: { ':v': { N: String(i * 10) } },
      });
    }

    // Phase 3: Delete 50 of them
    for (let i = 0; i < 50; i++) {
      await deleteItem(store, {
        tableName: 'stream-stress',
        key: { pk: { S: 'mixed' }, sk: { S: `item${i.toString().padStart(3, '0')}` } },
      });
    }

    const records = getAllRecords('stream-stress');
    expect(records).toHaveLength(350); // 200 INSERT + 100 MODIFY + 50 REMOVE

    const inserts = records.filter(r => r.eventName === 'INSERT');
    const modifies = records.filter(r => r.eventName === 'MODIFY');
    const removes = records.filter(r => r.eventName === 'REMOVE');

    expect(inserts).toHaveLength(200);
    expect(modifies).toHaveLength(100);
    expect(removes).toHaveLength(50);

    // Verify ordering: sequence numbers within each phase are increasing
    for (let i = 1; i < inserts.length; i++) {
      expect(BigInt(inserts[i].dynamodb.SequenceNumber)).toBeGreaterThan(
        BigInt(inserts[i - 1].dynamodb.SequenceNumber)
      );
    }

    // Modifies should come after inserts
    const lastInsertSeq = BigInt(inserts[inserts.length - 1].dynamodb.SequenceNumber);
    const firstModifySeq = BigInt(modifies[0].dynamodb.SequenceNumber);
    expect(firstModifySeq).toBeGreaterThan(lastInsertSeq);
  });

  it('overwrite (PUT existing item) produces MODIFY event', async () => {
    await putItem(store, {
      tableName: 'stream-stress',
      item: { pk: { S: 'overwrite' }, sk: { S: '1' }, val: { S: 'first' } },
    });
    await putItem(store, {
      tableName: 'stream-stress',
      item: { pk: { S: 'overwrite' }, sk: { S: '1' }, val: { S: 'second' } },
    });

    const records = getAllRecords('stream-stress');
    expect(records).toHaveLength(2);
    expect(records[0].eventName).toBe('INSERT');
    expect(records[1].eventName).toBe('MODIFY');
  });
});

describe('Verify OLD_IMAGE and NEW_IMAGE are correct for every mutation', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'images',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });
  });

  it('INSERT: NewImage is full item, OldImage is undefined', async () => {
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'i1' }, name: { S: 'Alice' }, age: { N: '30' } },
    });

    const records = getAllRecords('images');
    expect(records).toHaveLength(1);
    expect(records[0].eventName).toBe('INSERT');
    expect(records[0].dynamodb.NewImage?.['id']).toEqual({ S: 'i1' });
    expect(records[0].dynamodb.NewImage?.['name']).toEqual({ S: 'Alice' });
    expect(records[0].dynamodb.NewImage?.['age']).toEqual({ N: '30' });
    expect(records[0].dynamodb.OldImage).toBeUndefined();
  });

  it('MODIFY: OldImage is previous state, NewImage is new state', async () => {
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'i2' }, name: { S: 'Bob' }, score: { N: '10' } },
    });
    await updateItem(store, {
      tableName: 'images',
      key: { id: { S: 'i2' } },
      updateExpression: 'SET score = :v, email = :e',
      expressionAttributeValues: { ':v': { N: '20' }, ':e': { S: 'bob@test.com' } },
    });

    const records = getAllRecords('images');
    const modify = records.find(r => r.eventName === 'MODIFY');
    expect(modify).toBeDefined();

    // OldImage should be the original
    expect(modify!.dynamodb.OldImage?.['name']).toEqual({ S: 'Bob' });
    expect(modify!.dynamodb.OldImage?.['score']).toEqual({ N: '10' });
    expect(modify!.dynamodb.OldImage?.['email']).toBeUndefined();

    // NewImage should be the updated version
    expect(modify!.dynamodb.NewImage?.['name']).toEqual({ S: 'Bob' });
    expect(modify!.dynamodb.NewImage?.['score']).toEqual({ N: '20' });
    expect(modify!.dynamodb.NewImage?.['email']).toEqual({ S: 'bob@test.com' });
  });

  it('REMOVE: OldImage is previous state, NewImage is undefined', async () => {
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'i3' }, data: { S: 'to-delete' } },
    });
    await deleteItem(store, {
      tableName: 'images',
      key: { id: { S: 'i3' } },
    });

    const records = getAllRecords('images');
    const remove = records.find(r => r.eventName === 'REMOVE');
    expect(remove).toBeDefined();
    expect(remove!.dynamodb.OldImage?.['id']).toEqual({ S: 'i3' });
    expect(remove!.dynamodb.OldImage?.['data']).toEqual({ S: 'to-delete' });
    expect(remove!.dynamodb.NewImage).toBeUndefined();
  });

  it('multiple sequential updates — each MODIFY has correct old/new pair', async () => {
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'seq' }, version: { N: '0' } },
    });

    for (let v = 1; v <= 20; v++) {
      await updateItem(store, {
        tableName: 'images',
        key: { id: { S: 'seq' } },
        updateExpression: 'SET version = :v',
        expressionAttributeValues: { ':v': { N: String(v) } },
      });
    }

    const records = getAllRecords('images');
    expect(records).toHaveLength(21); // 1 INSERT + 20 MODIFY

    // Verify the chain: each modify's OldImage matches previous NewImage
    for (let i = 1; i < records.length; i++) {
      const prevNew = records[i - 1].dynamodb.NewImage;
      const currOld = records[i].dynamodb.OldImage;
      expect(currOld?.['version']).toEqual(prevNew?.['version']);
    }
  });

  it('overwrite via PUT — OldImage is old item, NewImage is new item', async () => {
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'ow' }, val: { S: 'v1' }, extra: { N: '42' } },
    });
    await putItem(store, {
      tableName: 'images',
      item: { id: { S: 'ow' }, val: { S: 'v2' } }, // No extra attribute
    });

    const records = getAllRecords('images');
    const modify = records[1];
    expect(modify.eventName).toBe('MODIFY');
    expect(modify.dynamodb.OldImage?.['val']).toEqual({ S: 'v1' });
    expect(modify.dynamodb.OldImage?.['extra']).toEqual({ N: '42' });
    expect(modify.dynamodb.NewImage?.['val']).toEqual({ S: 'v2' });
    expect(modify.dynamodb.NewImage?.['extra']).toBeUndefined();
  });
});

describe('TTL deletions appear in stream', () => {
  let sweeper: TTLSweeper;

  afterEach(() => {
    if (sweeper) sweeper.stop();
  });

  it('TTL-expired items generate REMOVE events in stream', async () => {
    await createTable(store, {
      tableName: 'ttl-stream',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
      streamEnabled: true,
    });

    const now = Math.floor(Date.now() / 1000);
    const past = now - 3600;

    // Insert 50 items that are already expired
    for (let i = 0; i < 50; i++) {
      await putItem(store, {
        tableName: 'ttl-stream',
        item: { id: { S: `expired${i}` }, expiresAt: { N: String(past) }, data: { S: `data${i}` } },
      });
    }

    // Insert 20 items that are NOT expired
    for (let i = 0; i < 20; i++) {
      await putItem(store, {
        tableName: 'ttl-stream',
        item: { id: { S: `active${i}` }, expiresAt: { N: String(now + 3600) }, data: { S: `alive${i}` } },
      });
    }

    // Sweep
    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    const records = getAllRecords('ttl-stream');

    // 70 INSERTs + 50 REMOVEs from TTL
    const inserts = records.filter(r => r.eventName === 'INSERT');
    const removes = records.filter(r => r.eventName === 'REMOVE');

    expect(inserts).toHaveLength(70);
    expect(removes).toHaveLength(50);

    // Each REMOVE should have the old image of the expired item
    for (const remove of removes) {
      expect(remove.dynamodb.OldImage?.['id']).toBeDefined();
      expect(remove.dynamodb.OldImage?.['data']).toBeDefined();
      expect(remove.dynamodb.NewImage).toBeUndefined();
    }
  });

  it('TTL deletion REMOVE event has correct OldImage', async () => {
    await createTable(store, {
      tableName: 'ttl-image',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiry',
      streamEnabled: true,
    });

    const now = Math.floor(Date.now() / 1000);
    await putItem(store, {
      tableName: 'ttl-image',
      item: { id: { S: 'ttl1' }, expiry: { N: String(now - 100) }, payload: { S: 'important' }, score: { N: '99' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    const records = getAllRecords('ttl-image');
    const remove = records.find(r => r.eventName === 'REMOVE');
    expect(remove).toBeDefined();
    expect(remove!.dynamodb.OldImage?.['id']).toEqual({ S: 'ttl1' });
    expect(remove!.dynamodb.OldImage?.['payload']).toEqual({ S: 'important' });
    expect(remove!.dynamodb.OldImage?.['score']).toEqual({ N: '99' });
  });
});

describe('Stream after GSI key changes', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'gsi-stream',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      gsis: [{
        indexName: 'status-index',
        hashKey: { name: 'status', type: 'S' },
        sortKey: { name: 'updatedAt', type: 'S' },
        projection: 'ALL',
      }],
      streamEnabled: true,
    });
  });

  it('changing GSI hash key produces MODIFY event with correct images', async () => {
    await putItem(store, {
      tableName: 'gsi-stream',
      item: { pk: { S: 'item1' }, sk: { S: 'v1' }, status: { S: 'pending' }, updatedAt: { S: '2026-01-01' } },
    });

    // Change the GSI key (status)
    await updateItem(store, {
      tableName: 'gsi-stream',
      key: { pk: { S: 'item1' }, sk: { S: 'v1' } },
      updateExpression: 'SET #s = :new, updatedAt = :d',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':new': { S: 'active' }, ':d': { S: '2026-01-02' } },
    });

    const records = getAllRecords('gsi-stream');
    expect(records).toHaveLength(2);

    const modify = records[1];
    expect(modify.eventName).toBe('MODIFY');
    expect(modify.dynamodb.OldImage?.['status']).toEqual({ S: 'pending' });
    expect(modify.dynamodb.NewImage?.['status']).toEqual({ S: 'active' });

    // GSI should reflect the change
    const pendingResults = await query(store, {
      tableName: 'gsi-stream',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'pending' } },
    });
    expect(pendingResults.items).toHaveLength(0);

    const activeResults = await query(store, {
      tableName: 'gsi-stream',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(activeResults.items).toHaveLength(1);
  });

  it('bulk GSI key changes — all reflected in stream and GSI', async () => {
    // Insert 100 items all with status=pending
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'gsi-stream',
        item: {
          pk: { S: `bulk${i}` },
          sk: { S: 'v1' },
          status: { S: 'pending' },
          updatedAt: { S: `2026-01-${(i % 28 + 1).toString().padStart(2, '0')}` },
        },
      });
    }

    // Move first 60 to status=active
    for (let i = 0; i < 60; i++) {
      await updateItem(store, {
        tableName: 'gsi-stream',
        key: { pk: { S: `bulk${i}` }, sk: { S: 'v1' } },
        updateExpression: 'SET #s = :new',
        expressionAttributeNames: { '#s': 'status' },
        expressionAttributeValues: { ':new': { S: 'active' } },
      });
    }

    const records = getAllRecords('gsi-stream');
    expect(records).toHaveLength(160); // 100 INSERT + 60 MODIFY

    // GSI should have 40 pending and 60 active
    const pending = await query(store, {
      tableName: 'gsi-stream',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'pending' } },
    });
    expect(pending.items).toHaveLength(40);

    const active = await query(store, {
      tableName: 'gsi-stream',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(active.items).toHaveLength(60);
  });

  it('deleting item with GSI key — stream shows REMOVE, GSI entry gone', async () => {
    await putItem(store, {
      tableName: 'gsi-stream',
      item: { pk: { S: 'del-gsi' }, sk: { S: 'v1' }, status: { S: 'active' }, updatedAt: { S: '2026-01-01' } },
    });

    await deleteItem(store, {
      tableName: 'gsi-stream',
      key: { pk: { S: 'del-gsi' }, sk: { S: 'v1' } },
    });

    const records = getAllRecords('gsi-stream');
    const remove = records.find(r => r.eventName === 'REMOVE');
    expect(remove).toBeDefined();
    expect(remove!.dynamodb.OldImage?.['status']).toEqual({ S: 'active' });

    // GSI should not have this item
    const results = await query(store, {
      tableName: 'gsi-stream',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(results.items).toHaveLength(0);
  });
});

describe('Stream view type projections under load', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'view-test',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });

    // Generate 100 items with updates
    for (let i = 0; i < 50; i++) {
      await putItem(store, {
        tableName: 'view-test',
        item: { id: { S: `v${i}` }, val: { S: 'original' } },
      });
    }
    for (let i = 0; i < 50; i++) {
      await updateItem(store, {
        tableName: 'view-test',
        key: { id: { S: `v${i}` } },
        updateExpression: 'SET val = :v',
        expressionAttributeValues: { ':v': { S: 'updated' } },
      });
    }
  });

  it('KEYS_ONLY view returns only keys', () => {
    const arn = getStreamArn('view-test');
    const iter = store.streams.getShardIterator(arn, firstShardId('view-test'), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'KEYS_ONLY');

    expect(records).toHaveLength(100);
    for (const r of records) {
      expect(r.dynamodb.Keys['id']).toBeDefined();
      expect(r.dynamodb.NewImage).toBeUndefined();
      expect(r.dynamodb.OldImage).toBeUndefined();
    }
  });

  it('NEW_IMAGE view returns new image only', () => {
    const arn = getStreamArn('view-test');
    const iter = store.streams.getShardIterator(arn, firstShardId('view-test'), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_IMAGE');

    for (const r of records) {
      if (r.eventName === 'INSERT' || r.eventName === 'MODIFY') {
        expect(r.dynamodb.NewImage).toBeDefined();
      }
      expect(r.dynamodb.OldImage).toBeUndefined();
    }
  });

  it('OLD_IMAGE view returns old image only', () => {
    const arn = getStreamArn('view-test');
    const iter = store.streams.getShardIterator(arn, firstShardId('view-test'), 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'OLD_IMAGE');

    for (const r of records) {
      if (r.eventName === 'MODIFY') {
        expect(r.dynamodb.OldImage).toBeDefined();
      }
      expect(r.dynamodb.NewImage).toBeUndefined();
    }
  });
});

describe('Stream pagination with getRecords limit', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'stream-page',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });

    for (let i = 0; i < 500; i++) {
      await putItem(store, {
        tableName: 'stream-page',
        item: { id: { S: `sp${i.toString().padStart(4, '0')}` }, idx: { N: String(i) } },
      });
    }
  });

  it('paginating through 500 records in batches of 50', () => {
    const arn = getStreamArn('stream-page');
    let iter: string | undefined = store.streams.getShardIterator(arn, firstShardId('stream-page'), 'TRIM_HORIZON');
    let totalRecords = 0;
    let pages = 0;

    while (iter) {
      const result = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES', 50);
      totalRecords += result.records.length;
      iter = result.records.length > 0 ? result.nextShardIterator : undefined;
      pages++;
      if (pages > 15) break;
    }

    expect(totalRecords).toBe(500);
  });

  it('sequence numbers across pages are monotonically increasing', () => {
    const arn = getStreamArn('stream-page');
    let iter: string | undefined = store.streams.getShardIterator(arn, firstShardId('stream-page'), 'TRIM_HORIZON');
    let lastSeq = BigInt(-1);
    let pages = 0;

    while (iter) {
      const result = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES', 100);
      for (const r of result.records) {
        const seq = BigInt(r.dynamodb.SequenceNumber);
        expect(seq).toBeGreaterThan(lastSeq);
        lastSeq = seq;
      }
      iter = result.records.length > 0 ? result.nextShardIterator : undefined;
      pages++;
      if (pages > 10) break;
    }
  });
});
