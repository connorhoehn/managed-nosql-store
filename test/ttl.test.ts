import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { TTLSweeper } from '../src/ttl/TTLSweeper';
import { Item } from '../src/types';

let store: ItemStore;
let sweeper: TTLSweeper;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'sessions',
    hashKey: { name: 'sessionId', type: 'S' },
    ttlAttribute: 'expiresAt',
  });
});

afterEach(() => {
  if (sweeper) sweeper.stop();
});

describe('TTL Sweeper', () => {
  it('deletes expired items after sweep', async () => {
    const now = Math.floor(Date.now() / 1000);
    const expiredTtl = now - 3600; // 1 hour ago
    const futureTtl = now + 3600; // 1 hour from now

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess1' }, expiresAt: { N: String(expiredTtl) }, data: { S: 'expired' } },
    });

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess2' }, expiresAt: { N: String(futureTtl) }, data: { S: 'active' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Expired item should be deleted
    const res1 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess1' } } });
    expect(res1.item).toBeUndefined();

    // Future item should remain
    const res2 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess2' } } });
    expect(res2.item).toBeDefined();
    expect(res2.item?.data).toEqual({ S: 'active' });
  });

  it('does not delete items without TTL attribute', async () => {
    const now = Math.floor(Date.now() / 1000);

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess3' }, data: { S: 'no ttl' } },
    });

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess4' }, expiresAt: { N: String(now - 100) }, data: { S: 'expired' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item without TTL should remain
    const res1 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess3' } } });
    expect(res1.item).toBeDefined();

    // Expired item should be deleted
    const res2 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess4' } } });
    expect(res2.item).toBeUndefined();
  });

  it('handles invalid TTL values gracefully', async () => {
    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess5' }, expiresAt: { S: 'not-a-number' }, data: { S: 'bad ttl' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item with invalid TTL should remain
    const res = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess5' } } });
    expect(res.item).toBeDefined();
  });

  it('emits stream event on expiry', async () => {
    const now = Math.floor(Date.now() / 1000);
    const expiredTtl = now - 100;

    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess6' }, expiresAt: { N: String(expiredTtl) }, data: { S: 'to-expire' } },
    });

    const expiredItems: Array<{ table: string; item: Item }> = [];
    sweeper = new TTLSweeper(store, {
      sweepIntervalMs: 300000,
      onItemExpired: (tableName, item) => {
        expiredItems.push({ table: tableName, item });
      },
    });

    await sweeper.sweepNow();

    expect(expiredItems).toHaveLength(1);
    expect(expiredItems[0].table).toBe('sessions');
    expect(expiredItems[0].item.sessionId).toEqual({ S: 'sess6' });
    expect(expiredItems[0].item.data).toEqual({ S: 'to-expire' });
  });

  it('sweeps multiple expired items', async () => {
    const now = Math.floor(Date.now() / 1000);

    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'sessions',
        item: {
          sessionId: { S: `sess-${i}` },
          expiresAt: { N: String(now - (i % 2 === 0 ? 100 : -100)) }, // Even = expired, odd = future
          data: { S: `item-${i}` },
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // 5 expired (even), 5 remaining (odd)
    for (let i = 0; i < 10; i++) {
      const res = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: `sess-${i}` } } });
      if (i % 2 === 0) {
        expect(res.item).toBeUndefined(); // Expired
      } else {
        expect(res.item).toBeDefined(); // Future
      }
    }
  });

  it('respects sweep interval', async () => {
    const now = Math.floor(Date.now() / 1000);
    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess7' }, expiresAt: { N: String(now - 100) }, data: { S: 'expired' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 50 }); // 50ms interval
    sweeper.start();

    // Item should still exist immediately
    const res1 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess7' } } });
    expect(res1.item).toBeDefined();

    // Wait for sweep
    await new Promise((r) => setTimeout(r, 100));

    // Item should be deleted after sweep
    const res2 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess7' } } });
    expect(res2.item).toBeUndefined();
  }, 10000);

  it('stops sweeping when stopped', async () => {
    const now = Math.floor(Date.now() / 1000);
    await putItem(store, {
      tableName: 'sessions',
      item: { sessionId: { S: 'sess8' }, expiresAt: { N: String(now - 100) }, data: { S: 'expired' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 50 });
    sweeper.start();
    await new Promise((r) => setTimeout(r, 20));
    sweeper.stop();

    // Item may or may not be deleted depending on timing, but no more sweeps should occur
    const res1 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess8' } } });
    const itemExists = !!res1.item;

    await new Promise((r) => setTimeout(r, 100));

    // Item existence should not change after stop
    const res2 = await getItem(store, { tableName: 'sessions', key: { sessionId: { S: 'sess8' } } });
    expect(!!res2.item).toBe(itemExists);
  }, 10000);

  it('skips tables without TTL attribute', async () => {
    await createTable(store, {
      tableName: 'no-ttl-table',
      hashKey: { name: 'id', type: 'S' },
    });

    const now = Math.floor(Date.now() / 1000);
    await putItem(store, {
      tableName: 'no-ttl-table',
      item: { id: { S: 'id1' }, expiresAt: { N: String(now - 100) }, data: { S: 'should not be deleted' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should remain because table has no TTL attribute configured
    const res = await getItem(store, { tableName: 'no-ttl-table', key: { id: { S: 'id1' } } });
    expect(res.item).toBeDefined();
  });
});
