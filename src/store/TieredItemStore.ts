/**
 * TieredItemStore — hot/cold storage tiering with LRU eviction.
 *
 * Implements the same interface as `ItemStore` but with two storage tiers:
 * - Hot tier: fast in-memory LRU cache (limited size, configurable)
 * - Cold tier: file-backed disk storage (unlimited, durable)
 *
 * Read path:
 *   1. Check memory (hot) tier
 *   2. If miss → read from disk (cold) tier → promote to memory (may evict)
 *
 * Write path:
 *   - Write to BOTH memory (for fast subsequent reads) and disk (for durability)
 *   - If memory tier exceeds limit, evict LRU entries (already on disk)
 *
 * This is transparent to callers — same API as the base ItemStore.
 */

import { AttributeValue, Item, Key, TableSchema, GSISchema } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';
import { StreamManager } from '../streams/StreamManager';
import { LRUCache } from 'distributed-core';
import { FileItemStore } from './FileItemStore';
import { WriteObserver } from './ItemStore';

// ─── Configuration ───────────────────────────────────────────────────────────

export interface TieringConfig {
  /** Enable tiering. When false, behaves like pure in-memory ItemStore. */
  enabled: boolean;
  /** Maximum number of items to keep in the memory (hot) tier. */
  memoryMaxItems: number;
  /** Number of items to evict at once when the memory tier is full.
   *  Batch eviction amortizes the overhead. */
  evictionBatchSize: number;
  /** Directory path for the cold tier file storage. */
  diskStorePath: string;
}

export const DEFAULT_TIERING_CONFIG: TieringConfig = {
  enabled: true,
  memoryMaxItems: 100_000,
  evictionBatchSize: 100,
  diskStorePath: './data/cold-tier',
};

// ─── Metrics ─────────────────────────────────────────────────────────────────

export interface TieringMetrics {
  /** Number of reads served from memory tier. */
  hotHits: number;
  /** Number of reads requiring disk fetch (promoted to memory). */
  coldHits: number;
  /** Number of reads that found nothing in either tier. */
  misses: number;
  /** Total items evicted from memory to disk (already persisted). */
  evictions: number;
  /** Current number of items in memory tier. */
  memoryTierSize: number;
  /** Current number of items in disk tier. */
  diskTierSize: number;
  /** Cache hit rate as a fraction (0-1). */
  hitRate: number;
}

// ─── Internal types ──────────────────────────────────────────────────────────

/** Composite cache key: "tableName\x00keyString" */
type CacheKey = string;

function makeCacheKey(tableName: string, keyStr: string): CacheKey {
  return `${tableName}\x00${keyStr}`;
}

function parseCacheKey(cacheKey: CacheKey): { tableName: string; keyStr: string } {
  const sep = cacheKey.indexOf('\x00');
  return { tableName: cacheKey.slice(0, sep), keyStr: cacheKey.slice(sep + 1) };
}

// ─── GSI support helpers (same as ItemStore.ts) ──────────────────────────────

function keyString(schema: TableSchema, key: Key): string {
  const hv = key[schema.hashKey.name];
  if (!hv) throw new ValidationException(`Missing hash key: ${schema.hashKey.name}`);
  const parts: AttributeValue[] = [hv];
  if (schema.sortKey) {
    const sv = key[schema.sortKey.name];
    if (!sv) throw new ValidationException(`Missing sort key: ${schema.sortKey.name}`);
    parts.push(sv);
  }
  return JSON.stringify(parts);
}

function extractKey(schema: TableSchema, item: Item): Key {
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
  return key;
}

function attrEquals(a: AttributeValue | undefined, b: AttributeValue): boolean {
  if (!a) return false;
  return JSON.stringify(a) === JSON.stringify(b);
}

function buildGSIKey(gsi: GSISchema, item: Item, basePK: string): string | null {
  const gsiHashKeyValue = item[gsi.hashKey.name];
  if (!gsiHashKeyValue) return null;
  const parts: AttributeValue[] = [gsiHashKeyValue];
  if (gsi.sortKey) {
    const gsiSortKeyValue = item[gsi.sortKey.name];
    if (gsiSortKeyValue) {
      parts.push(gsiSortKeyValue);
    } else {
      parts.push({ S: '' });
    }
  }
  parts.push({ S: basePK });
  return JSON.stringify(parts);
}

function projectForGSI(schema: TableSchema, gsi: GSISchema, item: Item): Item {
  if (gsi.projection.type === 'ALL') return { ...item };
  const projected: Item = {};
  if (item[schema.hashKey.name]) projected[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey && item[schema.sortKey.name]) {
    projected[schema.sortKey.name] = item[schema.sortKey.name];
  }
  if (item[gsi.hashKey.name]) projected[gsi.hashKey.name] = item[gsi.hashKey.name];
  if (gsi.sortKey && item[gsi.sortKey.name]) {
    projected[gsi.sortKey.name] = item[gsi.sortKey.name];
  }
  if (gsi.projection.type === 'INCLUDE' && gsi.projection.nonKeyAttributes) {
    for (const attr of gsi.projection.nonKeyAttributes) {
      if (item[attr]) projected[attr] = item[attr];
    }
  }
  return projected;
}

// ─── SortedMap (self-contained, no distributed-core dependency) ──────────────
//
// A simple sorted map using a plain Map + sorted keys array.
// Provides O(1) get/put/delete and O(log n + k) range scans.
// This avoids depending on MemoryKVStore's peek* methods which may not
// exist at runtime in all distributed-core versions.

class SortedMap<V> {
  private map = new Map<string, V>();
  private keys: string[] = [];

  get(key: string): V | undefined { return this.map.get(key); }
  has(key: string): boolean { return this.map.has(key); }

  put(key: string, value: V): void {
    if (!this.map.has(key)) {
      // Binary search for insertion point
      const idx = this.lowerBound(key);
      this.keys.splice(idx, 0, key);
    }
    this.map.set(key, value);
  }

  delete(key: string): void {
    if (this.map.has(key)) {
      this.map.delete(key);
      const idx = this.lowerBound(key);
      if (idx < this.keys.length && this.keys[idx] === key) {
        this.keys.splice(idx, 1);
      }
    }
  }

  size(): number { return this.map.size; }

  *values(): IterableIterator<V> {
    for (const k of this.keys) {
      yield this.map.get(k)!;
    }
  }

  *entries(): IterableIterator<[string, V]> {
    for (const k of this.keys) {
      yield [k, this.map.get(k)!];
    }
  }

  /**
   * Range scan: returns all entries with lo <= key < hi (lexicographic).
   */
  range(lo: string, hi: string): Array<{ key: string; value: V }> {
    const results: Array<{ key: string; value: V }> = [];
    const startIdx = this.lowerBound(lo);
    for (let i = startIdx; i < this.keys.length; i++) {
      const k = this.keys[i];
      if (k >= hi) break;
      results.push({ key: k, value: this.map.get(k)! });
    }
    return results;
  }

  private lowerBound(target: string): number {
    let lo = 0;
    let hi = this.keys.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.keys[mid] < target) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}

// ─── Table data ──────────────────────────────────────────────────────────────

interface TableData {
  schema: TableSchema;
  gsiStores: Map<string, SortedMap<Item>>;
}

// ─── TieredItemStore ─────────────────────────────────────────────────────────

export class TieredItemStore {
  private tables = new Map<string, TableData>();
  private writeObservers: WriteObserver[] = [];
  private tags = new Map<string, Map<string, string>>();
  readonly streams: StreamManager;

  // Tiering internals
  private config: TieringConfig;
  private hotCache: LRUCache<CacheKey, Item>;
  private coldStore: FileItemStore;

  // Metrics
  private _hotHits = 0;
  private _coldHits = 0;
  private _misses = 0;

  constructor(config?: Partial<TieringConfig>, streams?: StreamManager) {
    this.config = { ...DEFAULT_TIERING_CONFIG, ...config };
    this.streams = streams ?? new StreamManager();
    this.hotCache = new LRUCache<CacheKey, Item>(this.config.memoryMaxItems);
    this.coldStore = new FileItemStore(this.config.diskStorePath);
  }

  // ─── Metrics ─────────────────────────────────────────────────────────

  get metrics(): TieringMetrics {
    const total = this._hotHits + this._coldHits + this._misses;
    return {
      hotHits: this._hotHits,
      coldHits: this._coldHits,
      misses: this._misses,
      evictions: this.hotCache.metrics.evictions,
      memoryTierSize: this.hotCache.size,
      diskTierSize: this.coldStore.countItems(),
      hitRate: total > 0 ? (this._hotHits + this._coldHits) / total : 0,
    };
  }

  // ─── Write Observer (same API as ItemStore) ───────────────────────────

  addWriteObserver(observer: WriteObserver): () => void {
    this.writeObservers.push(observer);
    return () => {
      const i = this.writeObservers.indexOf(observer);
      if (i >= 0) this.writeObservers.splice(i, 1);
    };
  }

  // ─── Table management ─────────────────────────────────────────────────

  createTable(schema: TableSchema): void {
    if (this.tables.has(schema.tableName)) {
      throw new ResourceInUseException(schema.tableName);
    }
    const gsiStores = new Map<string, SortedMap<Item>>();
    for (const gsi of schema.gsis ?? []) {
      gsiStores.set(gsi.indexName, new SortedMap<Item>());
    }
    this.tables.set(schema.tableName, { schema, gsiStores });
    this.coldStore.ensureTableDir(schema.tableName);
    if (schema.streamEnabled) {
      this.streams.enableStream(schema.tableName, schema);
    }
    for (const obs of this.writeObservers) obs.onTableCreated?.(schema);
  }

  describeTable(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  listTables(): string[] {
    return Array.from(this.tables.keys());
  }

  deleteTable(tableName: string): void {
    this.requireTable(tableName);
    // Remove all hot-cache entries for this table
    this.evictTableFromHot(tableName);
    // Remove disk storage
    this.coldStore.deleteTable(tableName);
    this.tables.delete(tableName);
    this.streams.removeStream(tableName);
    this.tags.delete(tableName);
    for (const obs of this.writeObservers) obs.onTableDeleted?.(tableName);
  }

  // ─── Tag operations (same API as ItemStore) ───────────────────────────

  addTag(tableName: string, key: string, value: string): void {
    this.requireTable(tableName);
    let bucket = this.tags.get(tableName);
    if (!bucket) {
      bucket = new Map<string, string>();
      this.tags.set(tableName, bucket);
    }
    bucket.set(key, value);
  }

  removeTag(tableName: string, key: string): void {
    this.requireTable(tableName);
    this.tags.get(tableName)?.delete(key);
  }

  listTags(tableName: string): Array<[string, string]> {
    this.requireTable(tableName);
    const bucket = this.tags.get(tableName);
    if (!bucket) return [];
    return Array.from(bucket.entries());
  }

  dropTags(tableName: string): void {
    this.tags.delete(tableName);
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  // ─── Item operations ──────────────────────────────────────────────────

  put(tableName: string, item: Item): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, item as Key);
    const cacheKey = makeCacheKey(tableName, k);

    // Read old value (check hot first, then cold)
    const old = this.hotCache.peek(cacheKey) ?? this.coldStore.get(tableName, k);

    const copy = { ...item };

    // Write to disk (durability)
    this.coldStore.put(tableName, k, copy);

    // Write to hot cache (fast reads)
    const evicted = this.hotCache.put(cacheKey, copy);
    // If putting caused an eviction, the evicted item is already on disk
    // (we write to disk first), so nothing additional needed.
    // Handle batch eviction if over limit
    this.maybeEvictBatch();

    // Maintain GSI stores
    for (const gsi of td.schema.gsis ?? []) {
      const gsiStore = td.gsiStores.get(gsi.indexName)!;
      if (old) {
        const oldGsiKey = buildGSIKey(gsi, old, k);
        if (oldGsiKey !== null) {
          const newGsiKey = buildGSIKey(gsi, item, k);
          if (oldGsiKey !== newGsiKey) {
            gsiStore.delete(oldGsiKey);
          }
        }
      }
      const newGsiKey = buildGSIKey(gsi, item, k);
      if (newGsiKey !== null) {
        gsiStore.put(newGsiKey, projectForGSI(td.schema, gsi, item));
      }
    }

    if (td.schema.streamEnabled) {
      this.streams.addRecord(tableName, td.schema, old ? 'MODIFY' : 'INSERT', copy, old ? { ...old } : undefined);
    }
    for (const obs of this.writeObservers) obs.onPut?.(tableName, k, item, old);
    return old;
  }

  get(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, key);
    const cacheKey = makeCacheKey(tableName, k);

    // Check hot tier first
    const hotItem = this.hotCache.get(cacheKey);
    if (hotItem !== undefined) {
      this._hotHits++;
      return hotItem;
    }

    // Check cold tier (disk)
    const coldItem = this.coldStore.get(tableName, k);
    if (coldItem !== undefined) {
      this._coldHits++;
      // Promote to hot tier
      this.hotCache.put(cacheKey, coldItem);
      this.maybeEvictBatch();
      return coldItem;
    }

    this._misses++;
    return undefined;
  }

  delete(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, key);
    const cacheKey = makeCacheKey(tableName, k);

    // Get old value for return
    const old = this.hotCache.peek(cacheKey) ?? this.coldStore.get(tableName, k);

    // Remove from both tiers
    this.hotCache.delete(cacheKey);
    this.coldStore.delete(tableName, k);

    // Remove from GSI stores
    if (old) {
      for (const gsi of td.schema.gsis ?? []) {
        const gsiKey = buildGSIKey(gsi, old, k);
        if (gsiKey !== null) {
          const gsiStore = td.gsiStores.get(gsi.indexName)!;
          gsiStore.delete(gsiKey);
        }
      }
    }

    if (td.schema.streamEnabled && old) {
      this.streams.addRecord(tableName, td.schema, 'REMOVE', undefined, { ...old });
    }
    for (const obs of this.writeObservers) obs.onDelete?.(tableName, k, old);
    return old;
  }

  scan(tableName: string): Item[] {
    const td = this.getTable(tableName);
    const out: Item[] = [];
    // Scan disk (complete set of data) — disk is the source of truth
    for (const { item } of this.coldStore.scan(tableName)) {
      out.push({ ...item });
    }
    return out;
  }

  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const results: Item[] = [];
    // Scan disk for completeness (cold tier has all items)
    for (const { item } of this.coldStore.scan(tableName)) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) {
        results.push({ ...item });
      }
    }
    return results;
  }

  queryGSI(tableName: string, indexName: string, gsiHashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const gsi = td.schema.gsis?.find(g => g.indexName === indexName);
    if (!gsi) throw new ValidationException(`GSI not found: ${indexName}`);
    const gsiStore = td.gsiStores.get(indexName);
    if (!gsiStore) throw new ValidationException(`GSI store not found: ${indexName}`);

    const prefix = JSON.stringify([gsiHashKeyValue]);
    const prefixWithoutClose = prefix.slice(0, -1);
    const lo = prefixWithoutClose + ',';
    const hi = prefixWithoutClose + '}';

    const entries = gsiStore.range(lo, hi);
    return entries.map(e => ({ ...e.value }));
  }

  extractKey(tableName: string, item: Item): Key {
    return extractKey(this.getTable(tableName).schema, item);
  }

  setTtlAttribute(tableName: string, attributeName: string | undefined): void {
    const td = this.getTable(tableName);
    td.schema = { ...td.schema, ttlAttribute: attributeName };
  }

  getTtlAttribute(tableName: string): string | undefined {
    return this.getTable(tableName).schema.ttlAttribute;
  }

  addGSI(tableName: string, gsi: GSISchema): void {
    const td = this.getTable(tableName);
    const existing = td.schema.gsis ?? [];
    if (existing.some(g => g.indexName === gsi.indexName)) {
      throw new ResourceInUseException(`GSI ${gsi.indexName} already exists`);
    }
    const gsiStore = new SortedMap<Item>();
    // Backfill from disk (source of truth for all items)
    for (const { key: k, item } of this.coldStore.scan(tableName)) {
      const gsiKey = buildGSIKey(gsi, item, k);
      if (gsiKey !== null) {
        gsiStore.put(gsiKey, projectForGSI(td.schema, gsi, item));
      }
    }
    td.gsiStores.set(gsi.indexName, gsiStore);
    td.schema = { ...td.schema, gsis: [...existing, gsi] };
  }

  removeGSI(tableName: string, indexName: string): void {
    const td = this.getTable(tableName);
    const existing = td.schema.gsis ?? [];
    if (!existing.some(g => g.indexName === indexName)) {
      throw new ResourceNotFoundException(`GSI ${indexName}`);
    }
    td.gsiStores.delete(indexName);
    td.schema = { ...td.schema, gsis: existing.filter(g => g.indexName !== indexName) };
  }

  // ─── Tiering internals ────────────────────────────────────────────────

  /**
   * If the hot cache is over the limit, evict a batch of LRU entries.
   * Evicted entries don't need disk writes because we always write to disk on put.
   */
  private maybeEvictBatch(): void {
    if (this.hotCache.size > this.config.memoryMaxItems) {
      // Evict batch - items are already on disk so we just remove from cache
      const excess = this.hotCache.size - this.config.memoryMaxItems;
      const toEvict = Math.max(excess, this.config.evictionBatchSize);
      this.hotCache.evictBatch(toEvict);
    }
  }

  /**
   * Remove all hot-cache entries belonging to a given table (used on deleteTable).
   */
  private evictTableFromHot(tableName: string): void {
    const prefix = `${tableName}\x00`;
    const keysToDelete: CacheKey[] = [];
    for (const key of this.hotCache.keys()) {
      if (key.startsWith(prefix)) {
        keysToDelete.push(key);
      }
    }
    for (const key of keysToDelete) {
      this.hotCache.delete(key);
    }
  }

  private getTable(name: string): TableData {
    const td = this.tables.get(name);
    if (!td) throw new ResourceNotFoundException(name);
    return td;
  }

  private requireTable(name: string): void {
    if (!this.tables.has(name)) throw new ResourceNotFoundException(name);
  }
}
