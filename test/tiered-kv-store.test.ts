/**
 * TieredKVStore composer — unit tests.
 *
 * Verifies the hot+cold read-through, write-to-hot, explicit-promote, and
 * eviction-policy behaviors that the wrapping ItemStore relies on. Uses
 * `MemoryKVStore` from distributed-core for both tiers so the tests don't
 * touch disk.
 */
import { describe, it, expect } from 'vitest';
import { MemoryKVStore } from 'distributed-core/persistence';
import {
  TieredKVStore,
  LRUBytesPolicy,
  NeverEvictPolicy,
} from '../src/store/TieredKVStore';

const strCompare = (a: string, b: string): number => a < b ? -1 : a > b ? 1 : 0;
function makeHot(): MemoryKVStore<string, string> { return new MemoryKVStore<string, string>({ compare: strCompare }); }
function makeCold(): MemoryKVStore<string, string> { return new MemoryKVStore<string, string>({ compare: strCompare }); }

describe('TieredKVStore — read-through', () => {
  it('returns hot value when present', async () => {
    const hot = makeHot(); const cold = makeCold();
    await hot.put('a', 'hot-a');
    await cold.put('a', 'cold-a');
    const t = new TieredKVStore<string, string>({ hot, cold });
    expect(await t.get('a')).toBe('hot-a');
  });

  it('faults from cold on hot miss', async () => {
    const hot = makeHot(); const cold = makeCold();
    await cold.put('a', 'cold-a');
    const t = new TieredKVStore<string, string>({ hot, cold });
    expect(await t.get('a')).toBe('cold-a');
  });

  it('returns undefined when both tiers miss', async () => {
    const t = new TieredKVStore<string, string>({ hot: makeHot(), cold: makeCold() });
    expect(await t.get('nope')).toBeUndefined();
  });

  it('cold-tier read does NOT auto-promote (avoids hot-loop write storm)', async () => {
    const hot = makeHot(); const cold = makeCold();
    await cold.put('a', 'cold-a');
    const t = new TieredKVStore<string, string>({ hot, cold });
    await t.get('a');  // faults from cold
    expect(await hot.get('a')).toBeUndefined();  // not promoted
  });

  it('works with no cold tier (degrades to hot-only proxy)', async () => {
    const hot = makeHot();
    await hot.put('a', 'hot-a');
    const t = new TieredKVStore<string, string>({ hot });
    expect(await t.get('a')).toBe('hot-a');
    expect(await t.get('nope')).toBeUndefined();
    expect(t.hasColdTier()).toBe(false);
  });
});

describe('TieredKVStore — write/delete', () => {
  it('put writes hot tier only', async () => {
    const hot = makeHot(); const cold = makeCold();
    const t = new TieredKVStore<string, string>({ hot, cold });
    await t.put('a', 'hot-a');
    expect(await hot.get('a')).toBe('hot-a');
    expect(await cold.get('a')).toBeUndefined();
  });

  it('delete removes from both tiers', async () => {
    const hot = makeHot(); const cold = makeCold();
    await hot.put('a', 'hot-a');
    await cold.put('a', 'cold-a');
    const t = new TieredKVStore<string, string>({ hot, cold });
    await t.delete('a');
    expect(await hot.get('a')).toBeUndefined();
    expect(await cold.get('a')).toBeUndefined();
  });
});

describe('TieredKVStore — explicit promote', () => {
  it('moves a cold value into hot', async () => {
    const hot = makeHot(); const cold = makeCold();
    await cold.put('a', 'cold-a');
    const t = new TieredKVStore<string, string>({ hot, cold });
    expect(await t.promote('a')).toBe(true);
    expect(await hot.get('a')).toBe('cold-a');
  });

  it('returns false when key is absent from cold', async () => {
    const t = new TieredKVStore<string, string>({ hot: makeHot(), cold: makeCold() });
    expect(await t.promote('nope')).toBe(false);
  });

  it('returns false when there is no cold tier', async () => {
    const t = new TieredKVStore<string, string>({ hot: makeHot() });
    expect(await t.promote('anything')).toBe(false);
  });
});

describe('LRUBytesPolicy', () => {
  it('returns no victims when under budget', () => {
    const p = new LRUBytesPolicy<string>(1000);
    p.onPut('a', 100);
    p.onPut('b', 200);
    expect(p.select(10)).toEqual([]);
    expect(p.totalBytes()).toBe(300);
  });

  it('returns oldest keys first when over budget', () => {
    const p = new LRUBytesPolicy<string>(150);
    p.onPut('a', 100);
    p.onPut('b', 100);  // total 200, over budget
    expect(p.select(10)).toEqual(['a']);
  });

  it('onGet bumps a key to most-recent (LRU semantics)', () => {
    const p = new LRUBytesPolicy<string>(150);
    p.onPut('a', 100);
    p.onPut('b', 100);
    p.onGet('a');  // a → tail; b → head
    expect(p.select(10)).toEqual(['b']);
  });

  it('onPut overwrites existing entry bytes correctly', () => {
    const p = new LRUBytesPolicy<string>(100);
    p.onPut('a', 80);
    p.onPut('a', 90);  // overwrites, not adds
    expect(p.totalBytes()).toBe(90);
    expect(p.select(10)).toEqual([]);
  });

  it('onDelete drops the entry and recovers bytes', () => {
    const p = new LRUBytesPolicy<string>(100);
    p.onPut('a', 80);
    p.onPut('b', 80);  // total 160, over budget
    p.onDelete('a');
    expect(p.totalBytes()).toBe(80);
    expect(p.select(10)).toEqual([]);
  });

  it('select caps at maxKeys', () => {
    const p = new LRUBytesPolicy<string>(0);  // budget = 0 → everything over
    p.onPut('a', 1); p.onPut('b', 1); p.onPut('c', 1); p.onPut('d', 1); p.onPut('e', 1);
    expect(p.select(3)).toHaveLength(3);
  });
});

describe('TieredKVStore — eviction', () => {
  it('evictIfNeeded moves overflow keys to cold', async () => {
    const hot = makeHot(); const cold = makeCold();
    const t = new TieredKVStore<string, string>({
      hot, cold,
      eviction: new LRUBytesPolicy<string>(10),  // tiny budget
    });
    await t.put('a', 'AAAAA');  // 5 bytes
    await t.put('b', 'BBBBB');  // 5 bytes — at budget
    await t.put('c', 'CCCCC');  // 5 bytes — over budget by 5

    const n = await t.evictIfNeeded();
    expect(n).toBeGreaterThan(0);
    // Oldest (a) should be in cold now.
    expect(await cold.get('a')).toBe('AAAAA');
    expect(await hot.get('a')).toBeUndefined();
    // Reads still find the evicted key via the read-through path.
    expect(await t.get('a')).toBe('AAAAA');
  });

  it('NeverEvictPolicy never evicts', async () => {
    const hot = makeHot(); const cold = makeCold();
    const t = new TieredKVStore<string, string>({
      hot, cold,
      eviction: new NeverEvictPolicy<string>(),
    });
    for (let i = 0; i < 100; i++) await t.put(`k${i}`, 'v'.repeat(1000));
    expect(await t.evictIfNeeded()).toBe(0);
    expect(await cold.get('k0')).toBeUndefined();
  });

  it('no-cold-tier eviction is a no-op', async () => {
    const t = new TieredKVStore<string, string>({
      hot: makeHot(),
      eviction: new LRUBytesPolicy<string>(0),  // would evict if there were a cold
    });
    await t.put('a', 'AAAA');
    expect(await t.evictIfNeeded()).toBe(0);
  });
});
