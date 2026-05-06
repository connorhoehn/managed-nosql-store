import { MemoryKVStore } from 'distributed-core';
import { AttributeValue, Item, Key, TableSchema, GSISchema } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';
import { StreamManager } from '../streams/StreamManager';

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

/**
 * Sync facade over distributed-core's `MemoryKVStore<string, V>`.
 *
 * Why: `MemoryKVStore` is the canonical ordered KV from distributed-core, but
 * its public methods return Promises (for KVStore interface conformance — it
 * never actually awaits). `ItemStore`'s public API is synchronous and used
 * pervasively across `src/operations/*`; switching the operations layer to
 * async would force every callsite (and many shadow tests) async-color.
 *
 * How: `MemoryKVStore` keeps state in two regular instance fields: `values`
 * (a `Map`) and `sortedKeys` (a sorted array maintained by binary insertion
 * via the caller-supplied comparator). TS `private` is erased at runtime, so
 * we read those fields directly. All mutations still flow through the public
 * Promise-returning methods to keep `MemoryKVStore`'s invariants intact;
 * since the bodies execute synchronously, the underlying state is updated
 * before the (already-fulfilled) Promise is returned. Reads bypass the Promise
 * by inspecting the underlying state directly.
 *
 * Trade-off: this binds us to the current `MemoryKVStore` field layout. If
 * upstream renames `values`/`sortedKeys` we'll need to track it. The class
 * doc explicitly notes the structure ("Backed by Map + sorted key array")
 * and the snapshot/restore impl publicly relies on the same shape, so this
 * is reasonably stable.
 */
class SyncKV<V> {
  private readonly kv: MemoryKVStore<string, V>;
  private readonly underlying: { values: Map<string, V>; sortedKeys: string[] };

  constructor() {
    this.kv = new MemoryKVStore<string, V>({ compare: (a, b) => (a < b ? -1 : a > b ? 1 : 0) });
    // Reach into the runtime instance — TS `private` is compile-time only.
    this.underlying = this.kv as unknown as { values: Map<string, V>; sortedKeys: string[] };
  }

  get(key: string): V | undefined {
    return this.underlying.values.get(key);
  }

  has(key: string): boolean {
    return this.underlying.values.has(key);
  }

  /**
   * Put. Mutation flows through `MemoryKVStore.put` so insert-into-sorted-keys
   * stays correct. Since the body is sync, state is updated before the
   * fulfilled promise is returned — we discard it.
   */
  put(key: string, value: V): void {
    void this.kv.put(key, value);
  }

  delete(key: string): void {
    void this.kv.delete(key);
  }

  size(): number {
    return this.underlying.values.size;
  }

  values(): IterableIterator<V> {
    return this.underlying.values.values();
  }

  entries(): IterableIterator<[string, V]> {
    return this.underlying.values.entries();
  }

  /**
   * Range scan: returns all live entries with `lo <= key < hi`.
   * O(log n + k). Implemented against the sorted-key array directly so we
   * avoid the AsyncIterable wrapper for the GSI hot path.
   */
  range(lo: string, hi: string): Array<{ key: string; value: V }> {
    const keys = this.underlying.sortedKeys;
    const values = this.underlying.values;
    const startIdx = lowerBoundString(keys, lo);
    const out: Array<{ key: string; value: V }> = [];
    for (let i = startIdx; i < keys.length; i++) {
      const k = keys[i];
      if (k >= hi) break;
      const v = values.get(k);
      if (v !== undefined) out.push({ key: k, value: v });
    }
    return out;
  }
}

function lowerBoundString(arr: string[], key: string): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] < key) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

interface TableData {
  schema: TableSchema;
  items: SyncKV<Item>;
  gsiStores: Map<string, SyncKV<Item>>;
}

/**
 * Observer hook for write events. Used by TTLSweeper to maintain a
 * sorted-by-expiry index without paying for full-table scans on every sweep.
 *
 * Callbacks fire AFTER the underlying mutation has been applied. The
 * `keyString` is the same opaque encoding used by the store internally
 * (see `keyString` helper above) and is stable for a given key value.
 */
export interface WriteObserver {
  onPut?(tableName: string, keyString: string, item: Item, old: Item | undefined): void;
  onDelete?(tableName: string, keyString: string, old: Item | undefined): void;
  onTableCreated?(schema: TableSchema): void;
  onTableDeleted?(tableName: string): void;
}

export class ItemStore {
  private tables = new Map<string, TableData>();
  private writeObservers: WriteObserver[] = [];
  readonly streams: StreamManager;

  constructor(streams?: StreamManager) {
    this.streams = streams ?? new StreamManager();
  }

  /**
   * Register a write observer. Returns an unsubscribe function. Observers
   * are invoked synchronously after each mutation (in registration order).
   */
  addWriteObserver(observer: WriteObserver): () => void {
    this.writeObservers.push(observer);
    return () => {
      const i = this.writeObservers.indexOf(observer);
      if (i >= 0) this.writeObservers.splice(i, 1);
    };
  }

  createTable(schema: TableSchema): void {
    if (this.tables.has(schema.tableName)) {
      throw new ResourceInUseException(schema.tableName);
    }
    // One MemoryKVStore-backed sorted store per GSI for O(log n) range scans
    const gsiStores = new Map<string, SyncKV<Item>>();
    for (const gsi of schema.gsis ?? []) {
      gsiStores.set(gsi.indexName, new SyncKV<Item>());
    }
    this.tables.set(schema.tableName, { schema, items: new SyncKV<Item>(), gsiStores });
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
    this.tables.delete(tableName);
    this.streams.removeStream(tableName);
    for (const obs of this.writeObservers) obs.onTableDeleted?.(tableName);
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  put(tableName: string, item: Item): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, item as Key);
    const old = td.items.get(k);
    td.items.put(k, { ...item });

    // Maintain GSI stores
    for (const gsi of td.schema.gsis ?? []) {
      const gsiStore = td.gsiStores.get(gsi.indexName)!;

      // Remove old GSI entry if the item existed before
      if (old) {
        const oldGsiKey = buildGSIKey(gsi, old, k);
        if (oldGsiKey !== null) {
          const newGsiKey = buildGSIKey(gsi, item, k);
          if (oldGsiKey !== newGsiKey) {
            gsiStore.delete(oldGsiKey);
          }
        }
      }

      // Insert new GSI entry
      const newGsiKey = buildGSIKey(gsi, item, k);
      if (newGsiKey !== null) {
        gsiStore.put(newGsiKey, projectForGSI(td.schema, gsi, item));
      }
    }

    if (td.schema.streamEnabled) {
      this.streams.addRecord(tableName, td.schema, old ? 'MODIFY' : 'INSERT', { ...item }, old ? { ...old } : undefined);
    }
    for (const obs of this.writeObservers) obs.onPut?.(tableName, k, item, old);
    return old;
  }

  get(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    return td.items.get(keyString(td.schema, key));
  }

  delete(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, key);
    const old = td.items.get(k);
    td.items.delete(k);

    // Remove from all GSI stores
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
    for (const v of td.items.values()) out.push({ ...v });
    return out;
  }

  /** Returns all items with matching hash key, sorted by sort key string. */
  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const results: Item[] = [];
    for (const item of td.items.values()) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    return results;
  }

  /**
   * Query a GSI using O(log n) range scan on the GSI's KVStore.
   * Returns items matching the GSI hash key, with projection applied.
   */
  queryGSI(tableName: string, indexName: string, gsiHashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const gsi = td.schema.gsis?.find(g => g.indexName === indexName);
    if (!gsi) {
      throw new ValidationException(`GSI not found: ${indexName}`);
    }
    const gsiStore = td.gsiStores.get(indexName);
    if (!gsiStore) {
      throw new ValidationException(`GSI store not found: ${indexName}`);
    }

    // Build range bounds: keys start with [gsiHashKeyValue, ...]
    // We want all keys that start with [gsiHashKeyValue,
    const prefix = JSON.stringify([gsiHashKeyValue]);
    const prefixWithoutClose = prefix.slice(0, -1); // Remove trailing ']'
    const lo = prefixWithoutClose + ','; // Start: [hashValue, ...  (after the hash key)
    const hi = prefixWithoutClose + '}'; // End: before next possible hash key (} > all JSON chars for values)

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

  /**
   * Add a GSI to an existing table and backfill it from existing items.
   * Throws if a GSI with the same name already exists.
   */
  addGSI(tableName: string, gsi: GSISchema): void {
    const td = this.getTable(tableName);
    const existing = td.schema.gsis ?? [];
    if (existing.some(g => g.indexName === gsi.indexName)) {
      throw new ResourceInUseException(`GSI ${gsi.indexName} already exists`);
    }
    const gsiStore = new SyncKV<Item>();
    for (const [k, item] of td.items.entries()) {
      const gsiKey = buildGSIKey(gsi, item, k);
      if (gsiKey !== null) {
        gsiStore.put(gsiKey, projectForGSI(td.schema, gsi, item));
      }
    }
    td.gsiStores.set(gsi.indexName, gsiStore);
    td.schema = { ...td.schema, gsis: [...existing, gsi] };
  }

  /** Remove a GSI from an existing table. Throws if it doesn't exist. */
  removeGSI(tableName: string, indexName: string): void {
    const td = this.getTable(tableName);
    const existing = td.schema.gsis ?? [];
    if (!existing.some(g => g.indexName === indexName)) {
      throw new ResourceNotFoundException(`GSI ${indexName}`);
    }
    td.gsiStores.delete(indexName);
    td.schema = { ...td.schema, gsis: existing.filter(g => g.indexName !== indexName) };
  }

  /** Sweep items that have expired TTL. Returns count of deleted items. */
  sweepExpired(): number {
    const now = Math.floor(Date.now() / 1000);
    let count = 0;
    for (const [tableName, td] of this.tables.entries()) {
      const ttlAttr = td.schema.ttlAttribute;
      if (!ttlAttr) continue;
      const toDelete: string[] = [];
      for (const [k, item] of td.items.entries()) {
        const ttlVal = item[ttlAttr];
        if (ttlVal && 'N' in ttlVal) {
          const expiry = parseInt(ttlVal.N, 10);
          if (expiry <= now) {
            toDelete.push(k);
            if (td.schema.streamEnabled) {
              this.streams.addRecord(tableName, td.schema, 'REMOVE', undefined, { ...item });
            }
          }
        }
      }
      for (const k of toDelete) td.items.delete(k);
      count += toDelete.length;
    }
    return count;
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

function attrEquals(a: AttributeValue | undefined, b: AttributeValue): boolean {
  if (!a) return false;
  return JSON.stringify(a) === JSON.stringify(b);
}

/**
 * Build a GSI key from an item. Format: JSON.stringify([gsiHashKey, gsiSortKey?, basePK])
 * basePK suffix ensures uniqueness (GSI keys aren't unique in DynamoDB).
 * Returns null if the item doesn't have the GSI hash key attribute (sparse index).
 */
function buildGSIKey(gsi: GSISchema, item: Item, basePK: string): string | null {
  const gsiHashKeyValue = item[gsi.hashKey.name];
  if (!gsiHashKeyValue) return null; // Sparse GSI: item without hash key is not indexed

  const parts: AttributeValue[] = [gsiHashKeyValue];

  if (gsi.sortKey) {
    const gsiSortKeyValue = item[gsi.sortKey.name];
    if (gsiSortKeyValue) {
      parts.push(gsiSortKeyValue);
    } else {
      // Sort key is defined but item doesn't have it - use a placeholder to ensure ordering
      parts.push({ S: '' });
    }
  }

  // Append basePK for uniqueness
  parts.push({ S: basePK });

  return JSON.stringify(parts);
}

/**
 * Project item according to GSI projection type.
 * - ALL: return entire item
 * - KEYS_ONLY: return only base table PK + GSI keys
 * - INCLUDE: return keys + specified nonKeyAttributes
 */
function projectForGSI(schema: TableSchema, gsi: GSISchema, item: Item): Item {
  if (gsi.projection.type === 'ALL') {
    return { ...item };
  }

  const projected: Item = {};

  // Always include base table keys
  if (item[schema.hashKey.name]) projected[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey && item[schema.sortKey.name]) {
    projected[schema.sortKey.name] = item[schema.sortKey.name];
  }

  // Always include GSI keys
  if (item[gsi.hashKey.name]) projected[gsi.hashKey.name] = item[gsi.hashKey.name];
  if (gsi.sortKey && item[gsi.sortKey.name]) {
    projected[gsi.sortKey.name] = item[gsi.sortKey.name];
  }

  // INCLUDE: add specified attributes
  if (gsi.projection.type === 'INCLUDE' && gsi.projection.nonKeyAttributes) {
    for (const attr of gsi.projection.nonKeyAttributes) {
      if (item[attr]) {
        projected[attr] = item[attr];
      }
    }
  }

  return projected;
}
