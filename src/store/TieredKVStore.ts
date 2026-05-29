/**
 * TieredKVStore — generic hot + cold `KVStore` composer.
 *
 * Implements distributed-core's `KVStore<K, V>` interface so this composer
 * is **upstream-compatible**: it can wrap any pair of KVStore backends, and
 * if a future `distributed-core` release ships its own `TieredKVStore` (or
 * an `LRUCache` we can plug in via `EvictionPolicy`) this module becomes
 * the drop-in alternative — not a fork.
 *
 * Design choices made for future sync with distributed-core:
 *
 *   - **No deep imports.** Only `KVStore`, `KVEntry`, `KVSnapshot`,
 *     `ScanOptions` from the package root. If upstream reorganizes
 *     `dist/persistence/kv/*` we don't break.
 *   - **Eviction policy is a strategy.** `EvictionPolicy<K>` is a tiny
 *     interface (`onPut`, `onGet`, `select`). When upstream ships an
 *     `LRUCache` primitive, we wire it behind this interface.
 *   - **Both tiers MUST implement the same `KVStore<K, V>` shape.** We
 *     don't add custom methods to the underlying stores — all
 *     tiered-store behavior lives in this wrapper.
 *   - **Cold-tier writes are explicit.** `put` only writes the hot tier;
 *     eviction is triggered out-of-band via `evictIfNeeded()` (or the
 *     `EvictionPolicy.onPut` hook).  That means upstream optimisations to
 *     the underlying `KVStore` (compaction, batched flushes) compose
 *     cleanly without us double-writing.
 */

import type { KVStore, KVEntry, KVSnapshot, ScanOptions } from 'distributed-core/persistence';

/**
 * Strategy interface for eviction decisions. The store calls into the
 * policy on every `put` / `get`; the policy decides which (if any) keys
 * should be moved from hot to cold to keep the hot tier under a budget.
 *
 * Implementations MUST be safe to call from synchronous hot-path code
 * (no async I/O inside `onPut` / `onGet`); the eviction itself happens
 * async, but the bookkeeping is on the hot path.
 */
export interface EvictionPolicy<K> {
  /** Record that a key was written to the hot tier with `valueBytes` size. */
  onPut(key: K, valueBytes: number): void;
  /** Record that a key was read from the hot tier (for LRU bumping). */
  onGet(key: K): void;
  /** Record that a key was deleted from the hot tier. */
  onDelete(key: K): void;
  /**
   * Pick up to `maxKeys` keys to evict. Implementations should return the
   * coldest entries first. May return an empty array if the hot tier is
   * within budget.
   */
  select(maxKeys: number): K[];
  /**
   * Optional: total bytes currently tracked in the hot tier.
   * Used by `evictIfNeeded` to decide how aggressively to evict.
   */
  totalBytes?(): number;
  /**
   * Optional: true iff the hot tier is currently over its configured
   * budget. Used by `ItemStore.put` to schedule a reactive eviction
   * without waiting for the periodic sweeper. Policies that don't
   * track a budget (e.g., `NeverEvictPolicy`) return false / omit.
   */
  isOverBudget?(): boolean;
}

/**
 * Strategy interface for promotion-on-read decisions. Called on every
 * cold-tier fault; returns true if the key should be moved back into the
 * hot tier. The default behavior (no policy registered) is to never
 * promote — appropriate for read-once-scan-all workloads where promoting
 * just churns the hot budget.
 *
 * Threshold-based promotion (`FaultThresholdPolicy`) is the common
 * choice for repeat-read workloads: once a key has faulted N times, the
 * cost of promoting (one hot write) is amortized across the future hot
 * hits we save.
 */
export interface PromotionPolicy<K> {
  /** Called on every cold-tier fault. Return true to promote the key. */
  onFault(key: K): boolean;
  /**
   * Optional: clear bookkeeping for a key. Called when the key is
   * evicted from hot (eviction policy `onDelete`) so we don't leak
   * fault counters for keys that have since left the system.
   */
  forget?(key: K): void;
}

/**
 * Promote after `threshold` faults. Stateless re-reads at threshold=1
 * effectively always-promote (one fault is enough); threshold=3 promotes
 * the third re-read. Tune based on observed `coldFaultsTotal` and the
 * hot-tier write cost.
 *
 * Fault counters reset on promotion (the key is now hot; new faults
 * would imply a future eviction and re-fault, which restarts the cycle).
 */
export class FaultThresholdPolicy<K> implements PromotionPolicy<K> {
  private counts = new Map<K, number>();
  constructor(private readonly threshold: number) {
    if (threshold < 1) throw new RangeError(`Promotion threshold must be >= 1, got ${threshold}`);
  }
  onFault(key: K): boolean {
    const next = (this.counts.get(key) ?? 0) + 1;
    if (next >= this.threshold) {
      this.counts.delete(key);
      return true;
    }
    this.counts.set(key, next);
    return false;
  }
  forget(key: K): void {
    this.counts.delete(key);
  }
}

/**
 * A no-op eviction policy that never evicts anything. Useful for tests and
 * for the default behavior when cold storage is disabled — the tiered
 * store still works (cold tier just stays empty).
 */
export class NeverEvictPolicy<K> implements EvictionPolicy<K> {
  onPut(_key: K, _bytes: number): void { /* no-op */ }
  onGet(_key: K): void { /* no-op */ }
  onDelete(_key: K): void { /* no-op */ }
  select(_maxKeys: number): K[] { return []; }
  totalBytes(): number { return 0; }
}

/**
 * Simple bytes-bounded LRU policy. Tracks insertion order via a `Map`
 * (insert deletes the prior entry then re-sets it, so the most recently
 * touched key sits at the tail). When `totalBytes()` exceeds the budget,
 * `select()` returns the oldest keys until the projected post-eviction
 * size fits.
 *
 * Future replacement: when distributed-core ships an `LRUCache` primitive,
 * implement this same interface over it.
 */
export class LRUBytesPolicy<K> implements EvictionPolicy<K> {
  private entries = new Map<K, number>(); // key -> valueBytes; insertion order = LRU order
  private bytes = 0;
  constructor(private readonly budgetBytes: number) {}

  onPut(key: K, valueBytes: number): void {
    const prev = this.entries.get(key);
    if (prev !== undefined) {
      this.bytes -= prev;
      this.entries.delete(key);
    }
    this.entries.set(key, valueBytes);
    this.bytes += valueBytes;
  }
  onGet(key: K): void {
    const v = this.entries.get(key);
    if (v === undefined) return;
    // Move to tail (most recent).
    this.entries.delete(key);
    this.entries.set(key, v);
  }
  onDelete(key: K): void {
    const prev = this.entries.get(key);
    if (prev === undefined) return;
    this.bytes -= prev;
    this.entries.delete(key);
  }
  select(maxKeys: number): K[] {
    if (this.bytes <= this.budgetBytes) return [];
    const out: K[] = [];
    let projected = this.bytes;
    for (const [key, vBytes] of this.entries) {
      if (out.length >= maxKeys) break;
      if (projected <= this.budgetBytes) break;
      out.push(key);
      projected -= vBytes;
    }
    return out;
  }
  totalBytes(): number { return this.bytes; }
  isOverBudget(): boolean { return this.bytes > this.budgetBytes; }
}

export interface TieredKVStoreOptions<K> {
  /** Hot-tier store. Read-through cache; all writes land here first. */
  hot: KVStore<K, unknown>;
  /**
   * Cold-tier store. Faulted in on `get` miss; written to on eviction.
   * Pass `undefined` to disable the cold tier entirely (the wrapper then
   * degrades to a thin proxy over `hot`).
   */
  cold?: KVStore<K, unknown>;
  /** Eviction policy. Defaults to {@link NeverEvictPolicy}. */
  eviction?: EvictionPolicy<K>;
  /**
   * Serializer for moving values between the typed hot tier (`V`) and the
   * byte-oriented cold tier (typically `Buffer`). Pass `identity` (the
   * default) when both tiers share the same `V`.
   */
  serializer?: ValueSerializer<unknown, unknown>;
}

/**
 * Hot↔cold value codec. The hot tier holds typed values; the cold tier
 * holds whatever shape its backing store uses (often `Buffer`). The
 * tiered store calls `encode` before writing to cold and `decode` after
 * reading from cold.
 */
export interface ValueSerializer<V, ColdV> {
  encode(v: V): ColdV;
  decode(v: ColdV): V;
}

/** Identity serializer — hot and cold share the same value type. */
export const identitySerializer: ValueSerializer<unknown, unknown> = {
  encode: (v: unknown) => v,
  decode: (v: unknown) => v,
};

/**
 * Tiered hot+cold KVStore.
 *
 * Reads check hot first; on miss, fault from cold and (by default) do NOT
 * promote — promotion-on-read can cycle a single hot read into a write
 * loop. Promote explicitly via {@link promote} when you know the access
 * pattern justifies it.
 *
 * Writes go to hot only. Call {@link evictIfNeeded} (or run the
 * EvictionPolicy.onPut hook from outside) when you want to spill hot
 * entries into the cold tier.
 */
export class TieredKVStore<K, V> implements KVStore<K, V> {
  private readonly hot: KVStore<K, V>;
  private readonly cold: KVStore<K, unknown> | undefined;
  private readonly eviction: EvictionPolicy<K>;
  private readonly serializer: ValueSerializer<V, unknown>;

  constructor(opts: TieredKVStoreOptions<K>) {
    this.hot = opts.hot as KVStore<K, V>;
    this.cold = opts.cold;
    this.eviction = opts.eviction ?? new NeverEvictPolicy<K>();
    this.serializer = (opts.serializer ?? identitySerializer) as ValueSerializer<V, unknown>;
  }

  async get(key: K): Promise<V | undefined> {
    const hot = await this.hot.get(key);
    if (hot !== undefined) {
      this.eviction.onGet(key);
      return hot;
    }
    if (!this.cold) return undefined;
    const cold = await this.cold.get(key);
    if (cold === undefined) return undefined;
    return this.serializer.decode(cold);
  }

  async put(key: K, value: V): Promise<void> {
    await this.hot.put(key, value);
    this.eviction.onPut(key, sizeHint(value));
  }

  async delete(key: K): Promise<void> {
    await this.hot.delete(key);
    if (this.cold) await this.cold.delete(key);
    this.eviction.onDelete(key);
  }

  async *scan(opts: ScanOptions<K>): AsyncIterable<KVEntry<K, V>> {
    // For Week 2 we only scan the hot tier. A proper merged iterator
    // (de-duping keys across tiers) is a Week 4 follow-up; today no caller
    // scans across the cold boundary.
    yield* this.hot.scan(opts);
  }

  async *scanReverse(opts: ScanOptions<K>): AsyncIterable<KVEntry<K, V>> {
    yield* this.hot.scanReverse(opts);
  }

  async size(): Promise<number> {
    // Hot + cold counts may double-count keys that exist in both during a
    // brief window after eviction. Document as a best-effort estimate.
    const h = await this.hot.size();
    const c = this.cold ? await this.cold.size() : 0;
    return h + c;
  }

  async snapshot(): Promise<KVSnapshot<K, V>> {
    // Snapshots cover the hot tier only. Cold-tier durability is handled by
    // the underlying DiskKVStore's WAL + SSTables — not in scope for the
    // logical-snapshot path that drives Raft replication.
    return this.hot.snapshot();
  }

  async restore(snap: KVSnapshot<K, V>): Promise<void> {
    await this.hot.restore(snap);
  }

  async start(): Promise<void> {
    await this.hot.start?.();
    await this.cold?.start?.();
  }

  async stop(): Promise<void> {
    await this.hot.stop?.();
    await this.cold?.stop?.();
  }

  /**
   * Explicitly promote a key from cold to hot. Useful when a caller knows
   * the access pattern justifies the write (e.g., the cold key is about
   * to be in a hot loop).
   *
   * Returns `true` if the key was promoted, `false` if it was not in cold
   * (or there is no cold tier).
   */
  async promote(key: K): Promise<boolean> {
    if (!this.cold) return false;
    const v = await this.cold.get(key);
    if (v === undefined) return false;
    const decoded = this.serializer.decode(v) as V;
    await this.hot.put(key, decoded);
    this.eviction.onPut(key, sizeHint(decoded));
    return true;
  }

  /**
   * Evict up to `maxKeys` hot entries to cold, per the eviction policy.
   * Returns the number of keys actually evicted.
   *
   * Safe to call from a background timer; callers don't have to await it
   * on the hot path. Eviction failures (disk full, EACCES) leave the
   * affected key in the hot tier and the warning is the caller's
   * responsibility to surface — see the Week 4 ROADMAP entry.
   */
  async evictIfNeeded(maxKeys = 64): Promise<number> {
    if (!this.cold) return 0;
    const victims = this.eviction.select(maxKeys);
    if (victims.length === 0) return 0;
    let evicted = 0;
    for (const key of victims) {
      const value = await this.hot.get(key);
      if (value === undefined) {
        this.eviction.onDelete(key);
        continue;
      }
      try {
        await this.cold.put(key, this.serializer.encode(value));
        await this.hot.delete(key);
        this.eviction.onDelete(key);
        evicted++;
      } catch {
        // Disk write failed — leave the key in hot. Logging is handled by
        // the wrapping ItemStore so we don't pollute this generic
        // composer with structured-log conventions.
      }
    }
    return evicted;
  }

  /** Returns true iff a cold tier is configured. */
  hasColdTier(): boolean { return !!this.cold; }
}

/**
 * Best-effort size hint for eviction bookkeeping. We don't need exact
 * bytes — the eviction policy is a budget heuristic, not an accounting
 * surface. JSON.stringify().length is an O(n) walk but only fires on
 * write, which is the same place we'd compute bytes for capacity anyway.
 */
function sizeHint(v: unknown): number {
  if (typeof v === 'string') return v.length;
  if (v instanceof Uint8Array) return v.byteLength;
  try { return JSON.stringify(v).length; } catch { return 0; }
}
