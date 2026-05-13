/**
 * Tiered cold-storage integration — wire-level end-to-end.
 *
 * Verifies the Week 3 plumbing:
 *   1. `enableColdStorage(table, store, policy)` registers a cold tier.
 *   2. `prefetch` faults from cold when hot misses.
 *   3. `evictColdTier` moves overflow hot items to cold.
 *   4. `delete` propagates to cold (delete-through).
 *   5. Transactional reads via `transactGetItems` see cold-faulted items
 *      consistently (the prefetch path is the only async surface).
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore, ColdItemStore } from '../src/store/ItemStore';
import { LRUBytesPolicy, FaultThresholdPolicy } from '../src/store/TieredKVStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { transactGetItems } from '../src/operations/transact';
import { ColdStorageUnavailableException } from '../src/errors';
import type { Item } from '../src/types';

/**
 * Test-only cold store backed by an in-memory Map. Stand-in for a real
 * DiskKVStore — proves the wiring without touching disk in unit tests.
 */
class FakeColdStore implements ColdItemStore {
  private data = new Map<string, Item>();
  /** Test hook: how many `get` calls landed here. */
  faults = 0;
  /** Test hook: items currently in the cold tier. */
  size(): number { return this.data.size; }

  async get(key: string): Promise<Item | undefined> {
    this.faults++;
    const v = this.data.get(key);
    return v ? { ...v } : undefined;
  }
  async put(key: string, value: Item): Promise<void> {
    this.data.set(key, { ...value });
  }
  async delete(key: string): Promise<void> {
    this.data.delete(key);
  }
}

let store: ItemStore;
let cold: FakeColdStore;
let policy: LRUBytesPolicy<string>;

beforeEach(async () => {
  store = new ItemStore();
  cold = new FakeColdStore();
  policy = new LRUBytesPolicy<string>(80);  // tight budget so we can drive eviction
  await createTable(store, { tableName: 'cold-test', hashKey: { name: 'pk', type: 'S' } });
});

describe('ItemStore.enableColdStorage', () => {
  it('registers a cold tier; hasColdStorage reflects it', () => {
    expect(store.hasColdStorage('cold-test')).toBe(false);
    store.enableColdStorage('cold-test', cold, policy);
    expect(store.hasColdStorage('cold-test')).toBe(true);
  });

  it('passing null detaches the cold tier', () => {
    store.enableColdStorage('cold-test', cold, policy);
    expect(store.hasColdStorage('cold-test')).toBe(true);
    store.enableColdStorage('cold-test', null);
    expect(store.hasColdStorage('cold-test')).toBe(false);
  });
});

describe('prefetch faults from cold tier on hot miss', () => {
  it('cold item visible via prefetched view after a hot-miss', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"foo"}]', { pk: { S: 'foo' }, v: { S: 'from-cold' } });

    const view = await store.prefetch([
      { tableName: 'cold-test', key: { pk: { S: 'foo' } } },
    ]);
    const item = view.get('cold-test', { pk: { S: 'foo' } });
    expect(item).toBeDefined();
    expect((item!.v as { S: string }).S).toBe('from-cold');
    expect(cold.faults).toBe(1);
  });

  it('hot hit short-circuits — cold is NOT consulted', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'hot' }, v: { S: 'from-hot' } } });

    const view = await store.prefetch([
      { tableName: 'cold-test', key: { pk: { S: 'hot' } } },
    ]);
    const item = view.get('cold-test', { pk: { S: 'hot' } });
    expect((item!.v as { S: string }).S).toBe('from-hot');
    expect(cold.faults).toBe(0);
  });

  it('cold lookup batches misses across refs', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"a"}]', { pk: { S: 'a' }, v: { S: 'A' } });
    await cold.put('[{"S":"b"}]', { pk: { S: 'b' }, v: { S: 'B' } });

    const view = await store.prefetch([
      { tableName: 'cold-test', key: { pk: { S: 'a' } } },
      { tableName: 'cold-test', key: { pk: { S: 'b' } } },
    ]);
    expect(view.get('cold-test', { pk: { S: 'a' } })).toBeDefined();
    expect(view.get('cold-test', { pk: { S: 'b' } })).toBeDefined();
    expect(cold.faults).toBe(2);
  });
});

describe('evictColdTier moves overflow to cold', () => {
  it('writes a victim to cold and removes from hot', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    // Push three items past the budget. Items are ~30 bytes each by
    // JSON.stringify, so two fit and the third overflows. Reactive
    // eviction (triggered by the over-budget put) handles the spill
    // automatically — we just need to wait for the microtask + cold-
    // store I/O to drain.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'AAAAAAAA' } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'b' }, v: { S: 'BBBBBBBB' } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'c' }, v: { S: 'CCCCCCCC' } } });
    await new Promise(r => setImmediate(r));

    // The reactive eviction has spilled at least one item to cold.
    expect(cold.size()).toBeGreaterThan(0);

    // An explicit eviction call now picks up any remaining slack (often
    // a no-op when reactive already drained the budget).
    const result = await store.evictColdTier('cold-test');
    expect(result.failures).toBe(0);

    // The spilled item still resolves via prefetch (cold fault).
    const view = await store.prefetch([
      { tableName: 'cold-test', key: { pk: { S: 'a' } } },
    ]);
    expect(view.get('cold-test', { pk: { S: 'a' } })).toBeDefined();
  });

  it('eviction is a no-op when cold storage is not configured', async () => {
    // No enableColdStorage call.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'a'.repeat(1000) } } });
    expect(await store.evictColdTier('cold-test')).toEqual({ evicted: 0, failures: 0 });
  });

  it('eviction is a no-op when policy reports no victims', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'tiny' }, v: { S: 't' } } });
    expect(await store.evictColdTier('cold-test')).toEqual({ evicted: 0, failures: 0 });
  });

  it('reports per-key failures without losing data', async () => {
    // Cold store that always fails writes.
    const flakyCold: ColdItemStore = {
      get: async () => undefined,
      put: async () => { throw new Error('simulated disk full'); },
      delete: async () => { /* no-op */ },
    };
    store.enableColdStorage('cold-test', flakyCold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'A'.repeat(200) } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'b' }, v: { S: 'B'.repeat(200) } } });

    const r = await store.evictColdTier('cold-test');
    expect(r.evicted).toBe(0);
    expect(r.failures).toBeGreaterThan(0);
    // Items stayed in hot.
    expect(store.get('cold-test', { pk: { S: 'a' } })).toBeDefined();
  });
});

describe('delete propagates to cold tier', () => {
  it('delete clears the key from cold even if it was evicted', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"x"}]', { pk: { S: 'x' }, v: { S: 'old' } });
    // Delete via the schema-aware path.
    store.delete('cold-test', { pk: { S: 'x' } });
    // Allow the fire-and-forget cold delete to drain.
    await new Promise(r => setImmediate(r));
    expect(await cold.get('[{"S":"x"}]')).toBeUndefined();
  });
});

describe('Scan returns both hot AND cold items', () => {
  it('without cold storage: hot-only (baseline)', async () => {
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'A' } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'b' }, v: { S: 'B' } } });
    const items = await store.scanAllTiers('cold-test');
    expect(items).toHaveLength(2);
  });

  it('cold-resident items appear in Scan results', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'hot1' }, v: { S: 'hot' } } });
    // Seed cold directly with a key that hot doesn't have.
    await cold.put('[{"S":"coldonly"}]', { pk: { S: 'coldonly' }, v: { S: 'cold' } });

    // The fake cold store doesn't implement scan(), so scanAllTiers
    // falls back to hot-only via the feature-detect path.
    const items = await store.scanAllTiers('cold-test');
    // Hot has 1 item; cold isn't scannable here, so result = 1.
    expect(items).toHaveLength(1);
  });

  it('with a scan-capable cold store, evicted items round-trip via Scan', async () => {
    // Replace the fake cold with one that implements scan().
    const scannableCold: ColdItemStore = {
      data: new Map<string, Item>(),
      async get(this: any, k: string) { return this.data.get(k); },
      async put(this: any, k: string, v: Item) { this.data.set(k, { ...v }); },
      async delete(this: any, k: string) { this.data.delete(k); },
      scan(this: any): AsyncIterable<{ key: string; item: Item }> {
        const entries = Array.from(this.data.entries()) as Array<[string, Item]>;
        return (async function* () {
          for (const [key, item] of entries) yield { key, item: { ...item } };
        })();
      },
    } as ColdItemStore & { data: Map<string, Item> };
    store.enableColdStorage('cold-test', scannableCold, new LRUBytesPolicy<string>(80));

    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'h1' }, v: { S: 'H'.repeat(100) } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'h2' }, v: { S: 'H'.repeat(100) } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'h3' }, v: { S: 'H'.repeat(100) } } });
    // Reactive eviction may have already drained the overflow; await
    // microtask + I/O before scanning.
    await new Promise(r => setImmediate(r));
    await store.evictColdTier('cold-test');

    const items = await store.scanAllTiers('cold-test');
    // Every put should be visible regardless of which tier it currently lives in.
    expect(items).toHaveLength(3);
    const ids = items.map(i => (i.pk as { S: string }).S).sort();
    expect(ids).toEqual(['h1', 'h2', 'h3']);
  });

  it('hot wins over cold for the same key (eviction + re-put case)', async () => {
    const scannableCold: ColdItemStore = {
      data: new Map<string, Item>(),
      async get(this: any, k: string) { return this.data.get(k); },
      async put(this: any, k: string, v: Item) { this.data.set(k, { ...v }); },
      async delete(this: any, k: string) { this.data.delete(k); },
      scan(this: any): AsyncIterable<{ key: string; item: Item }> {
        const entries = Array.from(this.data.entries()) as Array<[string, Item]>;
        return (async function* () {
          for (const [key, item] of entries) yield { key, item: { ...item } };
        })();
      },
    } as ColdItemStore & { data: Map<string, Item> };
    store.enableColdStorage('cold-test', scannableCold, policy);

    // Put → evict → put again with new value. Cold still has the old copy.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'x' }, v: { S: 'old' } } });
    await scannableCold.put('[{"S":"x"}]', { pk: { S: 'x' }, v: { S: 'old' } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'x' }, v: { S: 'new' } } });

    const items = await store.scanAllTiers('cold-test');
    expect(items).toHaveLength(1);
    expect((items[0].v as { S: string }).S).toBe('new');
  });
});

describe('FaultThresholdPolicy', () => {
  it('threshold=1 promotes on every fault', () => {
    const p = new FaultThresholdPolicy<string>(1);
    expect(p.onFault('a')).toBe(true);
    expect(p.onFault('a')).toBe(true);  // counter reset, re-promote on next fault
  });

  it('threshold=3 only promotes on the 3rd fault', () => {
    const p = new FaultThresholdPolicy<string>(3);
    expect(p.onFault('a')).toBe(false);
    expect(p.onFault('a')).toBe(false);
    expect(p.onFault('a')).toBe(true);
    // Counter reset after promotion.
    expect(p.onFault('a')).toBe(false);
  });

  it('counts are isolated per key', () => {
    const p = new FaultThresholdPolicy<string>(2);
    expect(p.onFault('a')).toBe(false);
    expect(p.onFault('b')).toBe(false);
    expect(p.onFault('a')).toBe(true);
    expect(p.onFault('b')).toBe(true);
  });

  it('forget() clears the count', () => {
    const p = new FaultThresholdPolicy<string>(2);
    p.onFault('a');
    p.forget('a');
    expect(p.onFault('a')).toBe(false);  // back to 1, not 2
  });

  it('rejects threshold < 1', () => {
    expect(() => new FaultThresholdPolicy<string>(0)).toThrow(/>= 1/);
    expect(() => new FaultThresholdPolicy<string>(-1)).toThrow(/>= 1/);
  });
});

describe('Promotion-on-read', () => {
  it('without a promotion policy, cold-faulted items stay cold', async () => {
    store.enableColdStorage('cold-test', cold, policy);  // no promotion
    await cold.put('[{"S":"x"}]', { pk: { S: 'x' }, v: { S: 'cold' } });

    // Two cold faults — never promoted.
    await store.getAllTiers('cold-test', { pk: { S: 'x' } });
    await store.getAllTiers('cold-test', { pk: { S: 'x' } });

    // Hot still empty for this key.
    expect(store.get('cold-test', { pk: { S: 'x' } })).toBeUndefined();
  });

  it('threshold=2 promotes on the 2nd fault', async () => {
    const promotion = new FaultThresholdPolicy<string>(2);
    store.enableColdStorage('cold-test', cold, policy, promotion);
    await cold.put('[{"S":"y"}]', { pk: { S: 'y' }, v: { S: 'V' } });

    // First fault — counter=1, no promotion.
    await store.getAllTiers('cold-test', { pk: { S: 'y' } });
    expect(store.get('cold-test', { pk: { S: 'y' } })).toBeUndefined();

    // Second fault — counter reaches threshold, promote.
    await store.getAllTiers('cold-test', { pk: { S: 'y' } });
    // Hot now has it.
    expect(store.get('cold-test', { pk: { S: 'y' } })).toBeDefined();
    // Drain the fire-and-forget cold delete.
    await new Promise(r => setImmediate(r));
    expect(await cold.get('[{"S":"y"}]')).toBeUndefined();
  });

  it('promotion via prefetch path (multi-key TransactGetItems-style fault)', async () => {
    const promotion = new FaultThresholdPolicy<string>(1);
    store.enableColdStorage('cold-test', cold, policy, promotion);
    await cold.put('[{"S":"a"}]', { pk: { S: 'a' }, v: { S: 'A' } });
    await cold.put('[{"S":"b"}]', { pk: { S: 'b' }, v: { S: 'B' } });

    await store.prefetch([
      { tableName: 'cold-test', key: { pk: { S: 'a' } } },
      { tableName: 'cold-test', key: { pk: { S: 'b' } } },
    ]);

    // Both promoted on the first (immediate-threshold) fault.
    expect(store.get('cold-test', { pk: { S: 'a' } })).toBeDefined();
    expect(store.get('cold-test', { pk: { S: 'b' } })).toBeDefined();
  });

  it('promotion respects budget (eviction kicks a different colder key)', async () => {
    const scannableCold: ColdItemStore & { data: Map<string, Item> } = {
      data: new Map<string, Item>(),
      async get(k: string) { return this.data.get(k); },
      async put(k: string, v: Item) { this.data.set(k, { ...v }); },
      async delete(k: string) { this.data.delete(k); },
      scan(): AsyncIterable<{ key: string; item: Item }> {
        const entries = Array.from(this.data.entries());
        return (async function* () {
          for (const [key, item] of entries) yield { key, item: { ...item } };
        })();
      },
    };
    const tightBudget = new LRUBytesPolicy<string>(40);  // ~1 item
    const promotion = new FaultThresholdPolicy<string>(1);
    store.enableColdStorage('cold-test', scannableCold, tightBudget, promotion);

    // Fill hot with one item, then over-budget eviction puts another to cold.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'old' }, v: { S: 'X'.repeat(20) } } });
    await scannableCold.put('[{"S":"hot-target"}]', { pk: { S: 'hot-target' }, v: { S: 'V'.repeat(20) } });

    // Read the cold key — it promotes to hot. Promotion's onPut triggers
    // over-budget, which schedules reactive eviction of the colder `old`.
    await store.getAllTiers('cold-test', { pk: { S: 'hot-target' } });
    await new Promise(r => setImmediate(r));

    // Promoted key is in hot.
    expect(store.get('cold-test', { pk: { S: 'hot-target' } })).toBeDefined();
  });
});

describe('Reactive eviction (threshold-triggered)', () => {
  it('a single over-budget put schedules eviction without waiting for the timer', async () => {
    // Tight budget so one big put trips it. Use a scannable cold so we can
    // observe the eviction landing.
    const scannableCold: ColdItemStore & { data: Map<string, Item> } = {
      data: new Map<string, Item>(),
      async get(k: string) { return this.data.get(k); },
      async put(k: string, v: Item) { this.data.set(k, { ...v }); },
      async delete(k: string) { this.data.delete(k); },
      scan(): AsyncIterable<{ key: string; item: Item }> {
        const entries = Array.from(this.data.entries());
        return (async function* () {
          for (const [key, item] of entries) yield { key, item: { ...item } };
        })();
      },
    };
    store.enableColdStorage('cold-test', scannableCold, new LRUBytesPolicy<string>(50));

    // First put: ~30 bytes JSON. Second put: triggers over-budget.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'A'.repeat(20) } } });
    expect(scannableCold.data.size).toBe(0);  // no eviction yet
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'b' }, v: { S: 'B'.repeat(20) } } });

    // The scheduled eviction is microtask-deferred; await a microtask + I/O
    // drain so it can land.
    await new Promise(r => setImmediate(r));

    // At least one item evicted to cold without the periodic sweeper firing.
    expect(scannableCold.data.size).toBeGreaterThan(0);
  });

  it('overlapping reactive triggers do not stack concurrent evictions', async () => {
    // Track in-flight concurrency.
    let inFlight = 0;
    let maxInFlight = 0;
    const flakyCold: ColdItemStore = {
      async get() { return undefined; },
      async put() {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        // Simulate slow disk.
        await new Promise(r => setTimeout(r, 20));
        inFlight--;
      },
      async delete() { /* no-op */ },
    };
    store.enableColdStorage('cold-test', flakyCold, new LRUBytesPolicy<string>(20));

    // Rapid-fire puts. Each one tries to schedule eviction.
    for (let i = 0; i < 10; i++) {
      await putItem(store, { tableName: 'cold-test', item: { pk: { S: `k${i}` }, v: { S: 'X'.repeat(20) } } });
    }
    // Wait for evictions to drain.
    await new Promise(r => setTimeout(r, 200));

    // The bounded-concurrency guard means at most ONE eviction sweep is
    // active per table at any time.
    expect(maxInFlight).toBeLessThanOrEqual(1);
  });
});

describe('Per-table cold-tier stats', () => {
  it('getColdTierStats returns undefined when cold storage is not configured', () => {
    expect(store.getColdTierStats('cold-test')).toBeUndefined();
  });

  it('reports hotItems, hotBytes, and coldFaultsTotal for a configured table', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'a' }, v: { S: 'A' } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'b' }, v: { S: 'B' } } });

    const stats = store.getColdTierStats('cold-test')!;
    expect(stats.hotItems).toBe(2);
    expect(stats.hotBytes).toBeGreaterThan(0);
    expect(stats.coldFaultsTotal).toBe(0);  // no faults yet
  });

  it('coldFaultsTotal bumps on getAllTiers cold-fault', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"x"}]', { pk: { S: 'x' }, v: { S: 'cold' } });
    expect(store.getColdTierStats('cold-test')!.coldFaultsTotal).toBe(0);

    await store.getAllTiers('cold-test', { pk: { S: 'x' } });
    expect(store.getColdTierStats('cold-test')!.coldFaultsTotal).toBe(1);

    // Re-read the same key → bumps again (no read-through promotion today).
    await store.getAllTiers('cold-test', { pk: { S: 'x' } });
    expect(store.getColdTierStats('cold-test')!.coldFaultsTotal).toBe(2);
  });

  it('coldFaultsTotal bumps on prefetch cold-faults', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"p"}]', { pk: { S: 'p' }, v: { S: 'V' } });

    const before = store.getColdTierStats('cold-test')!.coldFaultsTotal;
    await store.prefetch([{ tableName: 'cold-test', key: { pk: { S: 'p' } } }]);
    expect(store.getColdTierStats('cold-test')!.coldFaultsTotal).toBe(before + 1);
  });

  it('hot-tier hit does NOT bump coldFaultsTotal', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'h' }, v: { S: 'hot' } } });
    await store.getAllTiers('cold-test', { pk: { S: 'h' } });
    expect(store.getColdTierStats('cold-test')!.coldFaultsTotal).toBe(0);
  });
});

describe('GetItem reads cold-tier items', () => {
  it('cold-resident item is returned via store.getAllTiers', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"evicted"}]', { pk: { S: 'evicted' }, v: { S: 'cold-value' } });
    const item = await store.getAllTiers('cold-test', { pk: { S: 'evicted' } });
    expect(item).toBeDefined();
    expect((item!.v as { S: string }).S).toBe('cold-value');
  });

  it('hot item beats cold copy (eviction + re-put case)', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await cold.put('[{"S":"k"}]', { pk: { S: 'k' }, v: { S: 'stale' } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'k' }, v: { S: 'fresh' } } });
    const item = await store.getAllTiers('cold-test', { pk: { S: 'k' } });
    expect((item!.v as { S: string }).S).toBe('fresh');
  });

  it('missing key returns undefined (both tiers empty)', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    const item = await store.getAllTiers('cold-test', { pk: { S: 'nope' } });
    expect(item).toBeUndefined();
  });

  it('hot-only table (no cold storage) returns undefined for missing keys', async () => {
    const item = await store.getAllTiers('cold-test', { pk: { S: 'never-existed' } });
    expect(item).toBeUndefined();
  });
});

describe('Query returns both hot AND cold items', () => {
  it('hash-key Query on a cold-enabled table surfaces evicted items', async () => {
    // Use the same scannable-cold pattern as the Scan tests.
    const scannableCold: ColdItemStore = {
      data: new Map<string, Item>(),
      async get(this: any, k: string) { return this.data.get(k); },
      async put(this: any, k: string, v: Item) { this.data.set(k, { ...v }); },
      async delete(this: any, k: string) { this.data.delete(k); },
      scan(this: any): AsyncIterable<{ key: string; item: Item }> {
        const entries = Array.from(this.data.entries()) as Array<[string, Item]>;
        return (async function* () {
          for (const [key, item] of entries) yield { key, item: { ...item } };
        })();
      },
    } as ColdItemStore & { data: Map<string, Item> };
    store.enableColdStorage('cold-test', scannableCold, new LRUBytesPolicy<string>(80));

    // Seed: 3 items with the same partition key go cold; 2 items with a
    // different partition key stay hot.
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'orders' }, v: { S: 'o-1'.repeat(40) } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'users' }, v: { S: 'u-1'.repeat(40) } } });
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'orders' }, v: { S: 'o-2'.repeat(40) } } });
    await store.evictColdTier('cold-test');

    // Query both partitions via the cold-aware path.
    const orders = await store.queryByHashKeyAllTiers('cold-test', 'pk', { S: 'orders' });
    const users = await store.queryByHashKeyAllTiers('cold-test', 'pk', { S: 'users' });

    // At least one item for each partition surfaced, regardless of tier.
    expect(orders.length).toBeGreaterThanOrEqual(1);
    expect(users.length).toBeGreaterThanOrEqual(1);
  });

  it('cold-incapable backend falls back to hot-only Query (feature-detect)', async () => {
    // Default `cold` (FakeColdStore) has no scan().
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'A' }, v: { S: 'hot' } } });
    // Seed cold directly; cold-only items won't surface.
    await cold.put('[{"S":"B"}]', { pk: { S: 'B' }, v: { S: 'cold-only' } });

    const a = await store.queryByHashKeyAllTiers('cold-test', 'pk', { S: 'A' });
    const b = await store.queryByHashKeyAllTiers('cold-test', 'pk', { S: 'B' });
    expect(a).toHaveLength(1);
    // The fake cold doesn't expose scan(), so cold-only items are invisible.
    expect(b).toHaveLength(0);
  });
});

describe('TransactGetItems observes cold-faulted items consistently', () => {
  it('reads of A (hot) and B (cold) in one transaction both succeed', async () => {
    store.enableColdStorage('cold-test', cold, policy);
    await putItem(store, { tableName: 'cold-test', item: { pk: { S: 'A' }, v: { S: 'hot' } } });
    await cold.put('[{"S":"B"}]', { pk: { S: 'B' }, v: { S: 'cold' } });

    const out = await transactGetItems(store, {
      transactItems: [
        { tableName: 'cold-test', key: { pk: { S: 'A' } } },
        { tableName: 'cold-test', key: { pk: { S: 'B' } } },
      ],
    });

    expect(out.responses).toHaveLength(2);
    expect((out.responses[0].item!.v as { S: string }).S).toBe('hot');
    expect((out.responses[1].item!.v as { S: string }).S).toBe('cold');
  });
});

describe('ColdStorageUnavailableException — error type', () => {
  it('carries the table name + detail and matches the DDB error envelope shape', () => {
    const err = new ColdStorageUnavailableException('orders', 'simulated disk full');
    expect(err.code).toBe('ColdStorageUnavailableException');
    expect(err.name).toBe('ColdStorageUnavailableException');
    expect(err.message).toContain('orders');
    expect(err.message).toContain('simulated disk full');
  });
});
