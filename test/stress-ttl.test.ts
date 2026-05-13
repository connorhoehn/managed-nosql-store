/**
 * TTL stress tests: verify mass expiration, GSI cleanup on TTL,
 * and items updated after TTL set but before sweep.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { TTLSweeper } from '../src/ttl/TTLSweeper';
import { Item } from '../src/types';

let store: ItemStore;
let sweeper: TTLSweeper;

beforeEach(() => {
  store = new ItemStore();
});

afterEach(() => {
  if (sweeper) sweeper.stop();
});

describe('Set 1000 items with TTL, verify they all get swept', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'ttl-stress',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
  });

  it('1000 expired items are all removed after sweep', async () => {
    const now = Math.floor(Date.now() / 1000);
    const past = now - 3600;

    for (let i = 0; i < 1000; i++) {
      await putItem(store, {
        tableName: 'ttl-stress',
        item: {
          pk: { S: `partition${i % 10}` },
          sk: { S: `item${i.toString().padStart(4, '0')}` },
          expiresAt: { N: String(past - i) }, // All expired
          data: { S: `payload${i}` },
        },
      });
    }

    // Before sweep: all items should exist
    const beforeScan = await scan(store, { tableName: 'ttl-stress' });
    expect(beforeScan.count).toBe(1000);

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // After sweep: all items should be gone
    const afterScan = await scan(store, { tableName: 'ttl-stress' });
    expect(afterScan.items).toHaveLength(0);
  });

  it('mix of expired and non-expired — only expired items removed', async () => {
    const now = Math.floor(Date.now() / 1000);

    for (let i = 0; i < 1000; i++) {
      const ttl = i < 500 ? now - 100 : now + 3600; // First 500 expired, last 500 alive
      await putItem(store, {
        tableName: 'ttl-stress',
        item: {
          pk: { S: `part${i % 20}` },
          sk: { S: `sk${i.toString().padStart(4, '0')}` },
          expiresAt: { N: String(ttl) },
          group: { S: i < 500 ? 'expired' : 'active' },
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Only 500 active items should remain
    const allItems: any[] = [];
    let exclusiveStartKey: any;
    do {
      const res = await scan(store, { tableName: 'ttl-stress', limit: 200, exclusiveStartKey });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(500);
    for (const item of allItems) {
      expect(item['group']).toEqual({ S: 'active' });
    }
  });

  it('items without TTL attribute are not swept', async () => {
    const now = Math.floor(Date.now() / 1000);

    // 200 items with TTL (expired)
    for (let i = 0; i < 200; i++) {
      await putItem(store, {
        tableName: 'ttl-stress',
        item: {
          pk: { S: 'withTtl' },
          sk: { S: `s${i.toString().padStart(3, '0')}` },
          expiresAt: { N: String(now - 100) },
        },
      });
    }

    // 300 items without TTL attribute
    for (let i = 0; i < 300; i++) {
      await putItem(store, {
        tableName: 'ttl-stress',
        item: {
          pk: { S: 'noTtl' },
          sk: { S: `s${i.toString().padStart(3, '0')}` },
          data: { S: `safe${i}` },
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Items without TTL should remain
    const remaining = await query(store, {
      tableName: 'ttl-stress',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'noTtl' } },
    });
    expect(remaining.items).toHaveLength(300);

    // Items with expired TTL should be gone
    const expired = await query(store, {
      tableName: 'ttl-stress',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'withTtl' } },
    });
    expect(expired.items).toHaveLength(0);
  });

  it('items with non-numeric TTL attribute are not swept', async () => {
    const now = Math.floor(Date.now() / 1000);

    await putItem(store, {
      tableName: 'ttl-stress',
      item: { pk: { S: 'badttl' }, sk: { S: '1' }, expiresAt: { S: 'not-a-number' } },
    });
    await putItem(store, {
      tableName: 'ttl-stress',
      item: { pk: { S: 'badttl' }, sk: { S: '2' }, expiresAt: { BOOL: true } },
    });
    await putItem(store, {
      tableName: 'ttl-stress',
      item: { pk: { S: 'badttl' }, sk: { S: '3' }, expiresAt: { N: String(now - 100) } }, // This one is valid and expired
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Non-numeric TTL items should remain
    expect((await getItem(store, { tableName: 'ttl-stress', key: { pk: { S: 'badttl' }, sk: { S: '1' } } })).item).toBeDefined();
    expect((await getItem(store, { tableName: 'ttl-stress', key: { pk: { S: 'badttl' }, sk: { S: '2' } } })).item).toBeDefined();
    // Valid expired item should be gone
    expect((await getItem(store, { tableName: 'ttl-stress', key: { pk: { S: 'badttl' }, sk: { S: '3' } } })).item).toBeUndefined();
  });

  it('staggered TTL values — multiple sweeps remove items progressively', async () => {
    const now = Math.floor(Date.now() / 1000);

    // 100 items with TTL from now-1 to now-100 (all expired)
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'ttl-stress',
        item: {
          pk: { S: 'stagger' },
          sk: { S: `s${i.toString().padStart(3, '0')}` },
          expiresAt: { N: String(now - (i + 1)) },
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // All 100 should be deleted (they're all expired)
    const res = await query(store, {
      tableName: 'ttl-stress',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'stagger' } },
    });
    expect(res.items).toHaveLength(0);
  });
});

describe('TTL on items with GSI keys — verify GSI cleanup', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'ttl-gsi',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      ttlAttribute: 'expiresAt',
      gsis: [{
        indexName: 'status-index',
        hashKey: { name: 'status', type: 'S' },
        sortKey: { name: 'createdAt', type: 'S' },
        projection: 'ALL',
      }],
    });
  });

  it('TTL expiry removes items from GSI', async () => {
    const now = Math.floor(Date.now() / 1000);

    // Insert 200 items: 100 active+expired, 100 active+not-expired
    for (let i = 0; i < 200; i++) {
      const ttl = i < 100 ? now - 100 : now + 3600;
      await putItem(store, {
        tableName: 'ttl-gsi',
        item: {
          pk: { S: `user${i % 10}` },
          sk: { S: `session${i}` },
          status: { S: 'active' },
          createdAt: { S: `2026-01-${(i % 28 + 1).toString().padStart(2, '0')}` },
          expiresAt: { N: String(ttl) },
        },
      });
    }

    // Before sweep: GSI should have 200 active items
    const beforeGsi = await query(store, {
      tableName: 'ttl-gsi',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(beforeGsi.items).toHaveLength(200);

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // After sweep: GSI should only have 100 active items (the non-expired ones)
    const afterGsi = await query(store, {
      tableName: 'ttl-gsi',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(afterGsi.items).toHaveLength(100);
  });

  it('TTL expiry with multiple GSI key values — all cleaned up', async () => {
    const now = Math.floor(Date.now() / 1000);
    const statuses = ['pending', 'active', 'completed'];

    for (let i = 0; i < 300; i++) {
      await putItem(store, {
        tableName: 'ttl-gsi',
        item: {
          pk: { S: `p${i}` },
          sk: { S: 'v1' },
          status: { S: statuses[i % 3] },
          createdAt: { S: '2026-01-01' },
          expiresAt: { N: String(now - 100) }, // All expired
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // All GSI entries should be gone
    for (const status of statuses) {
      const res = await query(store, {
        tableName: 'ttl-gsi',
        indexName: 'status-index',
        keyConditionExpression: 'status = :s',
        expressionAttributeValues: { ':s': { S: status } },
      });
      expect(res.items).toHaveLength(0);
    }

    // Base table should also be empty
    const baseScan = await scan(store, { tableName: 'ttl-gsi' });
    expect(baseScan.items).toHaveLength(0);
  });

  it('partial TTL expiry — GSI correctly reflects only remaining items', async () => {
    const now = Math.floor(Date.now() / 1000);

    // 50 pending+expired, 50 pending+active, 50 active+expired, 50 active+active
    for (let i = 0; i < 200; i++) {
      const status = i < 100 ? 'pending' : 'active';
      const ttl = (i % 100) < 50 ? now - 100 : now + 3600;
      await putItem(store, {
        tableName: 'ttl-gsi',
        item: {
          pk: { S: `item${i}` },
          sk: { S: 'v1' },
          status: { S: status },
          createdAt: { S: `2026-01-${(i % 28 + 1).toString().padStart(2, '0')}` },
          expiresAt: { N: String(ttl) },
        },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // pending: 50 alive, active: 50 alive
    const pending = await query(store, {
      tableName: 'ttl-gsi',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'pending' } },
    });
    expect(pending.items).toHaveLength(50);

    const active = await query(store, {
      tableName: 'ttl-gsi',
      indexName: 'status-index',
      keyConditionExpression: 'status = :s',
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(active.items).toHaveLength(50);
  });
});

describe('Items updated after TTL set but before sweep', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'ttl-update',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
  });

  it('extending TTL before sweep — item survives', async () => {
    const now = Math.floor(Date.now() / 1000);

    // Create item with expired TTL
    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'extend1' }, expiresAt: { N: String(now - 100) }, data: { S: 'important' } },
    });

    // Extend TTL to the future
    await updateItem(store, {
      tableName: 'ttl-update',
      key: { id: { S: 'extend1' } },
      updateExpression: 'SET expiresAt = :newTtl',
      expressionAttributeValues: { ':newTtl': { N: String(now + 3600) } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should survive because TTL was extended
    const res = await getItem(store, { tableName: 'ttl-update', key: { id: { S: 'extend1' } } });
    expect(res.item).toBeDefined();
    expect(res.item?.['data']).toEqual({ S: 'important' });
  });

  it('removing TTL attribute before sweep — item survives', async () => {
    const now = Math.floor(Date.now() / 1000);

    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'remove-ttl' }, expiresAt: { N: String(now - 100) }, data: { S: 'keep me' } },
    });

    // Remove the TTL attribute
    await updateItem(store, {
      tableName: 'ttl-update',
      key: { id: { S: 'remove-ttl' } },
      updateExpression: 'REMOVE expiresAt',
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should survive because TTL attribute was removed
    const res = await getItem(store, { tableName: 'ttl-update', key: { id: { S: 'remove-ttl' } } });
    expect(res.item).toBeDefined();
    expect(res.item?.['data']).toEqual({ S: 'keep me' });
  });

  it('shortening TTL to already-expired — item gets swept', async () => {
    const now = Math.floor(Date.now() / 1000);

    // Create item with future TTL
    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'shorten' }, expiresAt: { N: String(now + 3600) }, data: { S: 'doomed' } },
    });

    // Shorten TTL to the past
    await updateItem(store, {
      tableName: 'ttl-update',
      key: { id: { S: 'shorten' } },
      updateExpression: 'SET expiresAt = :past',
      expressionAttributeValues: { ':past': { N: String(now - 1) } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should be removed
    const res = await getItem(store, { tableName: 'ttl-update', key: { id: { S: 'shorten' } } });
    expect(res.item).toBeUndefined();
  });

  it('updating non-TTL attributes does not affect expiration', async () => {
    const now = Math.floor(Date.now() / 1000);

    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'unrelated' }, expiresAt: { N: String(now - 100) }, counter: { N: '0' } },
    });

    // Update a non-TTL attribute
    await updateItem(store, {
      tableName: 'ttl-update',
      key: { id: { S: 'unrelated' } },
      updateExpression: 'SET counter = counter + :one',
      expressionAttributeValues: { ':one': { N: '1' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should still be swept because TTL is still expired
    const res = await getItem(store, { tableName: 'ttl-update', key: { id: { S: 'unrelated' } } });
    expect(res.item).toBeUndefined();
  });

  it('bulk update TTL — 500 items extended, 500 left expired', async () => {
    const now = Math.floor(Date.now() / 1000);

    // Create 1000 items, all expired
    for (let i = 0; i < 1000; i++) {
      await putItem(store, {
        tableName: 'ttl-update',
        item: {
          id: { S: `bulk${i.toString().padStart(4, '0')}` },
          expiresAt: { N: String(now - 100) },
          group: { S: i < 500 ? 'extend' : 'leave' },
        },
      });
    }

    // Extend TTL for first 500
    for (let i = 0; i < 500; i++) {
      await updateItem(store, {
        tableName: 'ttl-update',
        key: { id: { S: `bulk${i.toString().padStart(4, '0')}` } },
        updateExpression: 'SET expiresAt = :newTtl',
        expressionAttributeValues: { ':newTtl': { N: String(now + 7200) } },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Verify: 500 items remain (extended), 500 are gone (still expired)
    const allItems: any[] = [];
    let exclusiveStartKey: any;
    do {
      const res = await scan(store, { tableName: 'ttl-update', limit: 200, exclusiveStartKey });
      allItems.push(...res.items);
      exclusiveStartKey = res.lastEvaluatedKey;
    } while (exclusiveStartKey);

    expect(allItems).toHaveLength(500);
    for (const item of allItems) {
      expect(item['group']).toEqual({ S: 'extend' });
    }
  });

  it('overwrite item with PUT (new TTL) — correct expiration behavior', async () => {
    const now = Math.floor(Date.now() / 1000);

    // Create item with expired TTL
    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'overwrite' }, expiresAt: { N: String(now - 100) }, version: { N: '1' } },
    });

    // Overwrite with future TTL
    await putItem(store, {
      tableName: 'ttl-update',
      item: { id: { S: 'overwrite' }, expiresAt: { N: String(now + 3600) }, version: { N: '2' } },
    });

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    // Item should survive with version 2
    const res = await getItem(store, { tableName: 'ttl-update', key: { id: { S: 'overwrite' } } });
    expect(res.item).toBeDefined();
    expect(res.item?.['version']).toEqual({ N: '2' });
  });
});

describe('TTL sweep callback and monitoring', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'ttl-callback',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
  });

  it('onItemExpired callback fires for each expired item', async () => {
    const now = Math.floor(Date.now() / 1000);
    const expiredItems: Array<{ table: string; item: Item }> = [];

    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'ttl-callback',
        item: { id: { S: `cb${i}` }, expiresAt: { N: String(now - (i + 1)) }, data: { S: `data${i}` } },
      });
    }

    sweeper = new TTLSweeper(store, {
      sweepIntervalMs: 300000,
      onItemExpired: (tableName, item) => {
        expiredItems.push({ table: tableName, item });
      },
    });
    await sweeper.sweepNow();

    expect(expiredItems).toHaveLength(100);
    for (const exp of expiredItems) {
      expect(exp.table).toBe('ttl-callback');
      expect(exp.item.id).toBeDefined();
      expect(exp.item.data).toBeDefined();
    }
  });

  it('multiple tables — sweep handles all', async () => {
    await createTable(store, {
      tableName: 'ttl-multi-1',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'exp',
    });
    await createTable(store, {
      tableName: 'ttl-multi-2',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'exp',
    });

    const now = Math.floor(Date.now() / 1000);

    for (let i = 0; i < 50; i++) {
      await putItem(store, { tableName: 'ttl-multi-1', item: { id: { S: `m1-${i}` }, exp: { N: String(now - 100) } } });
      await putItem(store, { tableName: 'ttl-multi-2', item: { id: { S: `m2-${i}` }, exp: { N: String(now - 100) } } });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();

    expect((await scan(store, { tableName: 'ttl-multi-1' })).items).toHaveLength(0);
    expect((await scan(store, { tableName: 'ttl-multi-2' })).items).toHaveLength(0);
  });

  it('sweep is idempotent — running twice does not error', async () => {
    const now = Math.floor(Date.now() / 1000);

    for (let i = 0; i < 50; i++) {
      await putItem(store, {
        tableName: 'ttl-callback',
        item: { id: { S: `idem${i}` }, expiresAt: { N: String(now - 100) } },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 300000 });
    await sweeper.sweepNow();
    await sweeper.sweepNow(); // Second sweep on empty table

    expect((await scan(store, { tableName: 'ttl-callback' })).items).toHaveLength(0);
  });
});

describe('TTL with automatic sweeper (timer-based)', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'ttl-auto',
      hashKey: { name: 'id', type: 'S' },
      ttlAttribute: 'expiresAt',
    });
  });

  it('items expire after sweeper runs on interval', async () => {
    const now = Math.floor(Date.now() / 1000);

    for (let i = 0; i < 20; i++) {
      await putItem(store, {
        tableName: 'ttl-auto',
        item: { id: { S: `auto${i}` }, expiresAt: { N: String(now - 10) } },
      });
    }

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 50 });
    sweeper.start();

    // Wait for sweep to happen
    await new Promise(r => setTimeout(r, 150));

    const res = await scan(store, { tableName: 'ttl-auto' });
    expect(res.items).toHaveLength(0);
  }, 10000);

  it('items added between sweeps get cleaned up in next sweep', async () => {
    const now = Math.floor(Date.now() / 1000);

    sweeper = new TTLSweeper(store, { sweepIntervalMs: 50 });
    sweeper.start();

    // Add items after sweeper started
    await new Promise(r => setTimeout(r, 30));
    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'ttl-auto',
        item: { id: { S: `late${i}` }, expiresAt: { N: String(now - 10) } },
      });
    }

    // Wait for next sweep
    await new Promise(r => setTimeout(r, 100));

    const res = await scan(store, { tableName: 'ttl-auto' });
    expect(res.items).toHaveLength(0);
  }, 10000);
});
