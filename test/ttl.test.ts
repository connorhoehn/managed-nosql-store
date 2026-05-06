import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  createTable(store, {
    tableName: 'sessions',
    hashKey: { name: 'sessionId', type: 'S' },
    ttlAttribute: 'expiresAt',
    streamEnabled: true,
  });
});

afterEach(() => {
  vi.useRealTimers();
});

const NOW_S = Math.floor(Date.now() / 1000);

describe('TTL sweeper', () => {
  it('items not yet expired survive a sweep', () => {
    putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'alive' }, expiresAt: { N: String(NOW_S + 3600) } },
    });
    store.sweepExpired();
    const result = getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'alive' } } });
    expect(result.item).toBeDefined();
  });

  it('expired items are deleted after sweep', () => {
    putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'dead' }, expiresAt: { N: String(NOW_S - 1) } },
    });
    store.sweepExpired();
    const result = getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'dead' } } });
    expect(result.item).toBeUndefined();
  });

  it('returns count of swept items', () => {
    for (let i = 0; i < 3; i++) {
      putItem(store, { tableName: 'sessions', item: { sessionId: { S: `dead${i}` }, expiresAt: { N: String(NOW_S - 1) } } });
    }
    putItem(store, { tableName: 'sessions', item: { sessionId: { S: 'alive' }, expiresAt: { N: String(NOW_S + 3600) } } });
    const count = store.sweepExpired();
    expect(count).toBe(3);
  });

  it('items without TTL attribute are never swept', () => {
    putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'no-ttl' } }, // no expiresAt
    });
    store.sweepExpired();
    const result = getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'no-ttl' } } });
    expect(result.item).toBeDefined();
  });

  it('TTL deletes emit REMOVE stream events', () => {
    putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'streamed' }, expiresAt: { N: String(NOW_S - 1) } },
    });
    store.sweepExpired();

    const arn = store.streams.getStreamArn('sessions')!;
    const iter = store.streams.getShardIterator(arn, 'shardId-sessions-0', 'TRIM_HORIZON');
    const { records } = store.streams.getRecords(iter, 'NEW_AND_OLD_IMAGES');

    // 2 records: INSERT (put) + REMOVE (ttl sweep)
    expect(records).toHaveLength(2);
    expect(records[1].eventName).toBe('REMOVE');
    expect(records[1].oldImage?.['sessionId']).toEqual({ S: 'streamed' });
  });

  it('UpdateTimeToLive sets TTL attribute on existing table', () => {
    createTable(store, {
      tableName: 'products',
      hashKey: { name: 'productId', type: 'S' },
    });
    store.setTtlAttribute('products', 'expiry');

    putItem(store, {
      tableName: 'products',
      item: { productId: { S: 'stale' }, expiry: { N: String(NOW_S - 10) } },
    });
    store.sweepExpired();
    const result = getItem(store, { tableName: 'products', key: { productId: { S: 'stale' } } });
    expect(result.item).toBeUndefined();
  });

  it('disabling TTL stops sweeping', () => {
    putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'shouldLive' }, expiresAt: { N: String(NOW_S - 1) } },
    });
    store.setTtlAttribute('sessions', undefined); // disable TTL
    store.sweepExpired();
    const result = getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'shouldLive' } } });
    expect(result.item).toBeDefined(); // survives because TTL disabled
  });
});
