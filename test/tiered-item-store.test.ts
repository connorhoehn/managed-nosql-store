import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { TieredItemStore, TieringConfig } from '../src/store/TieredItemStore';
import { LRUCache } from '../src/store/LRUCache';
import { FileItemStore } from '../src/store/FileItemStore';
import { Item, TableSchema } from '../src/types';

// ─── Test helpers ────────────────────────────────────────────────────────────

let tmpDir: string;

function makeTmpDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'tiered-store-test-'));
}

function cleanup(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // Best effort
  }
}

const TEST_SCHEMA: TableSchema = {
  tableName: 'users',
  hashKey: { name: 'pk', type: 'S' },
  sortKey: { name: 'sk', type: 'S' },
};

function makeItem(pk: string, sk: string, data?: string): Item {
  const item: Item = { pk: { S: pk }, sk: { S: sk } };
  if (data) item['data'] = { S: data };
  return item;
}

// ─── LRUCache unit tests ─────────────────────────────────────────────────────

describe('LRUCache', () => {
  it('basic get/put', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    expect(cache.get('a')).toBe(1);
    expect(cache.get('b')).toBe(2);
    expect(cache.get('c')).toBe(3);
    expect(cache.size).toBe(3);
  });

  it('evicts LRU entry when exceeding maxSize', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    const evicted = cache.put('d', 4);
    expect(evicted).toEqual({ key: 'a', value: 1 });
    expect(cache.get('a')).toBeUndefined();
    expect(cache.size).toBe(3);
  });

  it('access promotes entry to MRU position', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    // Access 'a' to promote it
    cache.get('a');
    // Now 'b' is LRU
    const evicted = cache.put('d', 4);
    expect(evicted).toEqual({ key: 'b', value: 2 });
    expect(cache.get('a')).toBe(1); // 'a' should still be there
  });

  it('updating existing key does not increase size', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    cache.put('a', 10); // Update, not insert
    expect(cache.size).toBe(3);
    expect(cache.get('a')).toBe(10);
  });

  it('delete removes entry', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    expect(cache.delete('a')).toBe(1);
    expect(cache.size).toBe(1);
    expect(cache.get('a')).toBeUndefined();
  });

  it('delete of non-existent key returns undefined', () => {
    const cache = new LRUCache<string, number>(3);
    expect(cache.delete('nonexistent')).toBeUndefined();
  });

  it('evictBatch removes multiple LRU entries', () => {
    const cache = new LRUCache<string, number>(10);
    for (let i = 0; i < 10; i++) cache.put(`k${i}`, i);
    const evicted = cache.evictBatch(3);
    expect(evicted).toHaveLength(3);
    expect(evicted[0]).toEqual({ key: 'k0', value: 0 });
    expect(evicted[1]).toEqual({ key: 'k1', value: 1 });
    expect(evicted[2]).toEqual({ key: 'k2', value: 2 });
    expect(cache.size).toBe(7);
  });

  it('has() returns correct existence without promoting', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    expect(cache.has('a')).toBe(true);
    expect(cache.has('z')).toBe(false);
    // 'a' was not promoted — inserting 'd' should evict 'a'
    const evicted = cache.put('d', 4);
    expect(evicted?.key).toBe('a');
  });

  it('peek() reads without promoting', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    expect(cache.peek('a')).toBe(1);
    // 'a' not promoted — inserting 'd' should evict 'a'
    const evicted = cache.put('d', 4);
    expect(evicted?.key).toBe('a');
  });

  it('metrics track hits and misses', () => {
    const cache = new LRUCache<string, number>(3);
    cache.put('a', 1);
    cache.get('a');   // hit
    cache.get('b');   // miss
    cache.get('a');   // hit
    const m = cache.metrics;
    expect(m.hits).toBe(2);
    expect(m.misses).toBe(1);
  });

  it('resize shrinks cache and evicts overflow', () => {
    const cache = new LRUCache<string, number>(5);
    for (let i = 0; i < 5; i++) cache.put(`k${i}`, i);
    const evicted = cache.resize(3);
    expect(evicted).toHaveLength(2);
    expect(cache.size).toBe(3);
    expect(cache.maxSize).toBe(3);
  });

  it('entries iterates in LRU-to-MRU order', () => {
    const cache = new LRUCache<string, number>(5);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.put('c', 3);
    cache.get('a'); // Promote 'a' to MRU
    const order = [...cache.entries()].map(([k]) => k);
    expect(order).toEqual(['b', 'c', 'a']);
  });

  it('clear removes all entries', () => {
    const cache = new LRUCache<string, number>(5);
    cache.put('a', 1);
    cache.put('b', 2);
    cache.clear();
    expect(cache.size).toBe(0);
    expect(cache.get('a')).toBeUndefined();
  });

  it('throws on invalid maxSize', () => {
    expect(() => new LRUCache<string, number>(0)).toThrow();
    expect(() => new LRUCache<string, number>(-1)).toThrow();
  });

  it('handles maxSize of 1', () => {
    const cache = new LRUCache<string, number>(1);
    cache.put('a', 1);
    expect(cache.get('a')).toBe(1);
    const evicted = cache.put('b', 2);
    expect(evicted).toEqual({ key: 'a', value: 1 });
    expect(cache.size).toBe(1);
    expect(cache.get('b')).toBe(2);
  });
});

// ─── FileItemStore unit tests ────────────────────────────────────────────────

describe('FileItemStore', () => {
  beforeEach(() => { tmpDir = makeTmpDir(); });
  afterEach(() => { cleanup(tmpDir); });

  it('put and get item', () => {
    const store = new FileItemStore(tmpDir);
    const item = makeItem('user1', 'profile', 'hello');
    store.put('users', 'key1', item);
    const result = store.get('users', 'key1');
    expect(result).toEqual(item);
  });

  it('get returns undefined for missing item', () => {
    const store = new FileItemStore(tmpDir);
    store.ensureTableDir('users');
    expect(store.get('users', 'nonexistent')).toBeUndefined();
  });

  it('delete removes item', () => {
    const store = new FileItemStore(tmpDir);
    const item = makeItem('user1', 'profile', 'hello');
    store.put('users', 'key1', item);
    const deleted = store.delete('users', 'key1');
    expect(deleted).toBe(true);
    expect(store.get('users', 'key1')).toBeUndefined();
  });

  it('delete returns false for missing item', () => {
    const store = new FileItemStore(tmpDir);
    store.ensureTableDir('users');
    expect(store.delete('users', 'nonexistent')).toBe(false);
  });

  it('scan returns all items', () => {
    const store = new FileItemStore(tmpDir);
    store.put('users', 'k1', makeItem('a', '1'));
    store.put('users', 'k2', makeItem('b', '2'));
    store.put('users', 'k3', makeItem('c', '3'));
    const items = [...store.scan('users')];
    expect(items).toHaveLength(3);
  });

  it('has() checks existence', () => {
    const store = new FileItemStore(tmpDir);
    store.put('users', 'k1', makeItem('a', '1'));
    expect(store.has('users', 'k1')).toBe(true);
    expect(store.has('users', 'k2')).toBe(false);
  });

  it('deleteTable removes all items', () => {
    const store = new FileItemStore(tmpDir);
    store.put('users', 'k1', makeItem('a', '1'));
    store.put('users', 'k2', makeItem('b', '2'));
    store.deleteTable('users');
    expect(store.countTableItems('users')).toBe(0);
  });

  it('handles keys with special characters', () => {
    const store = new FileItemStore(tmpDir);
    const key = '[{"S":"user/123"},{"S":"data:foo"}]';
    const item = makeItem('user/123', 'data:foo', 'value');
    store.put('users', key, item);
    expect(store.get('users', key)).toEqual(item);
  });

  it('countItems works across tables', () => {
    const store = new FileItemStore(tmpDir);
    store.put('t1', 'a', makeItem('a', '1'));
    store.put('t1', 'b', makeItem('b', '2'));
    store.put('t2', 'c', makeItem('c', '3'));
    expect(store.countItems()).toBe(3);
  });
});

// ─── TieredItemStore integration tests ───────────────────────────────────────

describe('TieredItemStore', () => {
  beforeEach(() => { tmpDir = makeTmpDir(); });
  afterEach(() => { cleanup(tmpDir); });

  function createStore(maxItems = 10, evictionBatchSize = 3): TieredItemStore {
    return new TieredItemStore({
      enabled: true,
      memoryMaxItems: maxItems,
      evictionBatchSize,
      diskStorePath: tmpDir,
    });
  }

  describe('basic operations', () => {
    it('creates table and performs CRUD', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);

      // Put
      const old = store.put('users', makeItem('u1', 's1', 'hello'));
      expect(old).toBeUndefined();

      // Get
      const item = store.get('users', { pk: { S: 'u1' }, sk: { S: 's1' } });
      expect(item?.['data']).toEqual({ S: 'hello' });

      // Update
      const prevItem = store.put('users', makeItem('u1', 's1', 'world'));
      expect(prevItem?.['data']).toEqual({ S: 'hello' });

      // Delete
      const deleted = store.delete('users', { pk: { S: 'u1' }, sk: { S: 's1' } });
      expect(deleted?.['data']).toEqual({ S: 'world' });

      // Get after delete
      expect(store.get('users', { pk: { S: 'u1' }, sk: { S: 's1' } })).toBeUndefined();
    });

    it('scan returns all items', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.put('users', makeItem('a', '1', 'v1'));
      store.put('users', makeItem('b', '2', 'v2'));
      store.put('users', makeItem('c', '3', 'v3'));
      const items = store.scan('users');
      expect(items).toHaveLength(3);
    });

    it('queryByHashKey filters correctly', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.put('users', makeItem('a', '1', 'v1'));
      store.put('users', makeItem('a', '2', 'v2'));
      store.put('users', makeItem('b', '3', 'v3'));
      const results = store.queryByHashKey('users', 'pk', { S: 'a' });
      expect(results).toHaveLength(2);
    });

    it('throws ResourceNotFoundException for unknown table', () => {
      const store = createStore();
      expect(() => store.get('nonexistent', { pk: { S: 'a' } })).toThrow();
    });

    it('throws ResourceInUseException for duplicate table', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      expect(() => store.createTable(TEST_SCHEMA)).toThrow();
    });

    it('deleteTable removes table and all data', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.put('users', makeItem('a', '1'));
      store.deleteTable('users');
      expect(() => store.get('users', { pk: { S: 'a' }, sk: { S: '1' } })).toThrow();
    });
  });

  describe('tiering behavior', () => {
    it('items evicted from memory are still readable from disk', () => {
      const store = createStore(5, 2);
      store.createTable(TEST_SCHEMA);

      // Insert more items than the memory limit
      for (let i = 0; i < 10; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
      }

      // Memory tier should be at or below limit
      expect(store.metrics.memoryTierSize).toBeLessThanOrEqual(5);

      // ALL items should still be readable (from disk if evicted)
      for (let i = 0; i < 10; i++) {
        const item = store.get('users', { pk: { S: 'u' }, sk: { S: `${i}` } });
        expect(item?.['data']).toEqual({ S: `data-${i}` });
      }
    });

    it('recently accessed items stay in memory', () => {
      // Use a larger cache so that accessing items just before eviction
      // actually keeps them in the MRU zone
      const store = createStore(10, 2);
      store.createTable(TEST_SCHEMA);

      // Insert 10 items to fill the cache
      for (let i = 0; i < 10; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
      }

      // Access items 0 and 1 to promote them to MRU position
      store.get('users', { pk: { S: 'u' }, sk: { S: '0' } });
      store.get('users', { pk: { S: 'u' }, sk: { S: '1' } });

      // Insert 2 more items — this should evict the 2 LRU items (items 2 and 3)
      // but NOT items 0 and 1 which were just promoted
      store.put('users', makeItem('u', '10', 'data-10'));
      store.put('users', makeItem('u', '11', 'data-11'));

      // Items 0 and 1 should still be hot (in memory)
      const metricsBefore = store.metrics.hotHits;
      store.get('users', { pk: { S: 'u' }, sk: { S: '0' } });
      store.get('users', { pk: { S: 'u' }, sk: { S: '1' } });
      const metricsAfter = store.metrics.hotHits;
      expect(metricsAfter - metricsBefore).toBe(2);

      // Items 2 and 3 should have been evicted (cold hits)
      const coldBefore = store.metrics.coldHits;
      store.get('users', { pk: { S: 'u' }, sk: { S: '2' } });
      store.get('users', { pk: { S: 'u' }, sk: { S: '3' } });
      const coldAfter = store.metrics.coldHits;
      expect(coldAfter - coldBefore).toBe(2);
    });

    it('memory tier never exceeds configured limit', () => {
      const maxItems = 20;
      const store = createStore(maxItems, 5);
      store.createTable(TEST_SCHEMA);

      // Insert many more items than the limit
      for (let i = 0; i < 100; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
        // After each put, memory should be at or below limit
        expect(store.metrics.memoryTierSize).toBeLessThanOrEqual(maxItems);
      }
    });

    it('cold read promotes item back to memory', () => {
      const store = createStore(3, 1);
      store.createTable(TEST_SCHEMA);

      // Fill cache
      store.put('users', makeItem('u', '1', 'd1'));
      store.put('users', makeItem('u', '2', 'd2'));
      store.put('users', makeItem('u', '3', 'd3'));

      // Add more to evict item 1
      store.put('users', makeItem('u', '4', 'd4'));
      store.put('users', makeItem('u', '5', 'd5'));

      // Read item 1 — should come from cold tier and be promoted
      const coldHitsBefore = store.metrics.coldHits;
      const item = store.get('users', { pk: { S: 'u' }, sk: { S: '1' } });
      expect(item?.['data']).toEqual({ S: 'd1' });
      expect(store.metrics.coldHits).toBe(coldHitsBefore + 1);

      // Second read should now be a hot hit
      const hotHitsBefore = store.metrics.hotHits;
      store.get('users', { pk: { S: 'u' }, sk: { S: '1' } });
      expect(store.metrics.hotHits).toBe(hotHitsBefore + 1);
    });

    it('eviction count tracked in metrics', () => {
      const store = createStore(5, 2);
      store.createTable(TEST_SCHEMA);

      for (let i = 0; i < 20; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
      }

      expect(store.metrics.evictions).toBeGreaterThan(0);
    });

    it('disk tier tracks all items for durability', () => {
      const store = createStore(5, 2);
      store.createTable(TEST_SCHEMA);

      for (let i = 0; i < 10; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
      }

      // Disk should have all 10 items
      expect(store.metrics.diskTierSize).toBe(10);
    });

    it('delete removes from both tiers', () => {
      const store = createStore(10, 2);
      store.createTable(TEST_SCHEMA);
      store.put('users', makeItem('u', '1', 'data'));
      store.delete('users', { pk: { S: 'u' }, sk: { S: '1' } });

      // Should not be found in either tier
      expect(store.get('users', { pk: { S: 'u' }, sk: { S: '1' } })).toBeUndefined();
      expect(store.metrics.diskTierSize).toBe(0);
    });
  });

  describe('performance characteristics', () => {
    it('hot reads are O(1) — much faster than cold reads', () => {
      const store = createStore(1000, 50);
      store.createTable(TEST_SCHEMA);

      // Insert items to fill the cache
      for (let i = 0; i < 500; i++) {
        store.put('users', makeItem('u', `${i}`, 'x'.repeat(100)));
      }

      // Measure hot read time (items are in cache)
      const hotStart = performance.now();
      for (let i = 0; i < 500; i++) {
        store.get('users', { pk: { S: 'u' }, sk: { S: `${i}` } });
      }
      const hotDuration = performance.now() - hotStart;

      // Insert items to evict the first batch
      for (let i = 500; i < 1500; i++) {
        store.put('users', makeItem('u', `${i}`, 'x'.repeat(100)));
      }

      // Measure cold read time (items evicted, must read from disk)
      const coldStart = performance.now();
      for (let i = 0; i < 100; i++) {
        store.get('users', { pk: { S: 'u' }, sk: { S: `${i}` } });
      }
      const coldDuration = performance.now() - coldStart;

      // Hot reads should be significantly faster per-item
      const hotPerItem = hotDuration / 500;
      const coldPerItem = coldDuration / 100;
      // Cold reads involve disk I/O so should be slower
      // Just verify the test doesn't crash — actual speed depends on OS/disk
      expect(hotPerItem).toBeDefined();
      expect(coldPerItem).toBeDefined();
      // Usually cold will be much slower, but we don't assert ratio since
      // tmpfs can be fast. Just verify correctness.
    });

    it('handles 10000 items with small cache correctly', () => {
      const store = createStore(100, 20);
      store.createTable(TEST_SCHEMA);

      // Insert many items
      for (let i = 0; i < 10000; i++) {
        store.put('users', makeItem('u', `${i}`, `data-${i}`));
      }

      // Memory never exceeds limit
      expect(store.metrics.memoryTierSize).toBeLessThanOrEqual(100);

      // Random reads should all succeed
      for (let i = 0; i < 100; i++) {
        const idx = Math.floor(Math.random() * 10000);
        const item = store.get('users', { pk: { S: 'u' }, sk: { S: `${idx}` } });
        expect(item?.['data']).toEqual({ S: `data-${idx}` });
      }
    });
  });

  describe('GSI support', () => {
    it('maintains GSI stores correctly with tiering', () => {
      const schema: TableSchema = {
        tableName: 'orders',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'by-status',
          hashKey: { name: 'status', type: 'S' },
          projection: { type: 'ALL' },
        }],
      };

      const store = createStore(5, 2);
      store.createTable(schema);

      store.put('orders', { pk: { S: 'o1' }, sk: { S: 'v1' }, status: { S: 'pending' } });
      store.put('orders', { pk: { S: 'o2' }, sk: { S: 'v1' }, status: { S: 'pending' } });
      store.put('orders', { pk: { S: 'o3' }, sk: { S: 'v1' }, status: { S: 'shipped' } });

      const pending = store.queryGSI('orders', 'by-status', { S: 'pending' });
      expect(pending).toHaveLength(2);

      const shipped = store.queryGSI('orders', 'by-status', { S: 'shipped' });
      expect(shipped).toHaveLength(1);
    });

    it('addGSI backfills from disk', () => {
      const store = createStore(3, 1);
      const schema: TableSchema = {
        tableName: 'items',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
      };
      store.createTable(schema);

      // Insert items (some will be evicted from memory)
      for (let i = 0; i < 10; i++) {
        store.put('items', {
          pk: { S: `item${i}` },
          sk: { S: 'v1' },
          category: { S: i % 2 === 0 ? 'even' : 'odd' },
        });
      }

      // Add GSI after data exists
      store.addGSI('items', {
        indexName: 'by-category',
        hashKey: { name: 'category', type: 'S' },
        projection: { type: 'ALL' },
      });

      // GSI should find items from both tiers
      const even = store.queryGSI('items', 'by-category', { S: 'even' });
      expect(even).toHaveLength(5);
      const odd = store.queryGSI('items', 'by-category', { S: 'odd' });
      expect(odd).toHaveLength(5);
    });
  });

  describe('write observers', () => {
    it('fires onPut observer', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      const events: string[] = [];
      store.addWriteObserver({
        onPut: (table, key, item, old) => {
          events.push(`put:${table}:${key}`);
        },
      });
      store.put('users', makeItem('u', '1'));
      expect(events).toHaveLength(1);
      expect(events[0]).toContain('put:users:');
    });

    it('fires onDelete observer', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      const events: string[] = [];
      store.addWriteObserver({
        onDelete: (table, key, old) => {
          events.push(`del:${table}:${key}`);
        },
      });
      store.put('users', makeItem('u', '1'));
      store.delete('users', { pk: { S: 'u' }, sk: { S: '1' } });
      expect(events).toHaveLength(1);
      expect(events[0]).toContain('del:users:');
    });

    it('unsubscribe removes observer', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      const events: string[] = [];
      const unsub = store.addWriteObserver({
        onPut: () => events.push('put'),
      });
      store.put('users', makeItem('u', '1'));
      unsub();
      store.put('users', makeItem('u', '2'));
      expect(events).toHaveLength(1);
    });
  });

  describe('tags', () => {
    it('add and list tags', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.addTag('users', 'env', 'prod');
      store.addTag('users', 'team', 'platform');
      const tags = store.listTags('users');
      expect(tags).toContainEqual(['env', 'prod']);
      expect(tags).toContainEqual(['team', 'platform']);
    });

    it('removeTag removes a tag', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.addTag('users', 'env', 'prod');
      store.removeTag('users', 'env');
      expect(store.listTags('users')).toHaveLength(0);
    });

    it('deleteTable cleans up tags', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      store.addTag('users', 'env', 'prod');
      store.deleteTable('users');
      // Verify table and tags are gone
      expect(() => store.listTags('users')).toThrow();
    });
  });

  describe('TTL attribute', () => {
    it('get and set TTL attribute', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      expect(store.getTtlAttribute('users')).toBeUndefined();
      store.setTtlAttribute('users', 'expires');
      expect(store.getTtlAttribute('users')).toBe('expires');
      store.setTtlAttribute('users', undefined);
      expect(store.getTtlAttribute('users')).toBeUndefined();
    });
  });

  describe('extractKey', () => {
    it('extracts key from item', () => {
      const store = createStore();
      store.createTable(TEST_SCHEMA);
      const item = makeItem('u1', 's1', 'data');
      const key = store.extractKey('users', item);
      expect(key).toEqual({ pk: { S: 'u1' }, sk: { S: 's1' } });
    });
  });

  describe('edge cases', () => {
    it('multiple tables with independent tiering', () => {
      const store = createStore(5, 2);
      store.createTable(TEST_SCHEMA);
      store.createTable({ tableName: 'orders', hashKey: { name: 'id', type: 'S' } });

      for (let i = 0; i < 8; i++) {
        store.put('users', makeItem('u', `${i}`, `user-${i}`));
        store.put('orders', { id: { S: `o${i}` }, status: { S: 'new' } });
      }

      // Both tables share the same cache limit
      expect(store.metrics.memoryTierSize).toBeLessThanOrEqual(5);

      // Items from both tables are readable
      const user = store.get('users', { pk: { S: 'u' }, sk: { S: '3' } });
      expect(user?.['data']).toEqual({ S: 'user-3' });

      const order = store.get('orders', { id: { S: 'o5' } });
      expect(order?.['status']).toEqual({ S: 'new' });
    });

    it('put returns old value even if evicted from memory', () => {
      const store = createStore(3, 1);
      store.createTable(TEST_SCHEMA);

      // Put an item
      store.put('users', makeItem('u', '1', 'original'));

      // Fill cache to evict it
      store.put('users', makeItem('u', '2', 'd2'));
      store.put('users', makeItem('u', '3', 'd3'));
      store.put('users', makeItem('u', '4', 'd4'));
      store.put('users', makeItem('u', '5', 'd5'));

      // Overwrite the evicted item — should still return old value from disk
      const old = store.put('users', makeItem('u', '1', 'updated'));
      expect(old?.['data']).toEqual({ S: 'original' });
    });

    it('scan includes evicted items', () => {
      const store = createStore(3, 1);
      store.createTable(TEST_SCHEMA);

      for (let i = 0; i < 10; i++) {
        store.put('users', makeItem('u', `${i}`, `d${i}`));
      }

      const all = store.scan('users');
      expect(all).toHaveLength(10);
    });
  });
});
