import { randomUUID } from 'crypto';
import { AttributeValue, Item, Key, TableSchema, GSISchema, LSISchema, BillingMode, ProvisionedThroughput } from '../types';
import { attributesEqual, canonicalAttribute, usingLegacyNumbers, withLegacyNumbers } from '../expressions/decimal';
import { RowIndex, type RangeOptions } from './RowIndex';
import { SortedList } from './SortedList';
import { ResourceNotFoundException, ResourceInUseException, ValidationException, TableAlreadyExistsException } from '../errors';
import { StreamManager } from '../streams/StreamManager';
import { TTL_USER_IDENTITY } from '../streams/projections';
import type { SchemaPersistence, PersistedSchemaState } from './SchemaPersistence';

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

function hasNumberKey(schema: TableSchema, key: Key): boolean {
  const isNumber = (name: string): boolean => (key[name] as { N?: string }).N !== undefined;
  return isNumber(schema.hashKey.name) || (schema.sortKey !== undefined && isNumber(schema.sortKey.name));
}

/** `keyString` with the numbers of the key in canonical spelling. */
function canonicalKeyString(schema: TableSchema, key: Key): string {
  const canonical: Key = {};
  for (const name of [schema.hashKey.name, schema.sortKey?.name]) {
    if (name !== undefined && key[name]) canonical[name] = canonicalAttribute(key[name]);
  }
  return keyString(schema, canonical);
}

/**
 * Key string of the row that `key` names. 1, 1.0 and 1e0 are one key, but rows
 * written by 0.13.4 and earlier are stored under the spelling that was sent,
 * so a number key also has to find a row stored under another spelling.
 * If nothing matches, returns the key as given.
 */
function resolveKeyString(td: TableData, key: Key): string {
  const k = keyString(td.schema, key);
  if (!hasNumberKey(td.schema, key) || usingLegacyNumbers() || td.items.has(k)) return k;
  const canonical = canonicalKeyString(td.schema, key);
  if (canonical !== k && td.items.has(canonical)) return canonical;
  const respelled = td.respelledKeys.get(canonical);
  if (!respelled || respelled.has(k)) return k;
  return [...respelled].sort()[0];
}

function extractKey(schema: TableSchema, item: Item): Key {
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
  return key;
}

/** Ordered key-value map. Iteration follows the keys. */
class SyncKV<V> {
  private readonly map = new Map<string, V>();
  /** The keys of `map`. */
  private readonly keys = new SortedList<string>();

  get(key: string): V | undefined {
    return this.map.get(key);
  }

  has(key: string): boolean {
    return this.map.has(key);
  }

  put(key: string, value: V): void {
    if (!this.map.has(key)) {
      const last = this.keys.last();
      // Keys often arrive in order; skip the search then.
      const at = last === undefined || last < key ? this.keys.end : this.keys.find(k => k >= key);
      this.keys.insert(at, key);
    }
    this.map.set(key, value);
  }

  delete(key: string): void {
    if (this.map.delete(key)) this.keys.remove(this.keys.find(k => k >= key));
  }

  size(): number {
    return this.map.size;
  }

  *values(): IterableIterator<V> {
    for (const [, v] of this.entries()) yield v;
  }

  /** Entries in key order; with `after`, those whose key is greater. */
  *entries(after?: string): IterableIterator<[string, V]> {
    const start = after === undefined ? 0 : this.keys.find(k => k > after);
    for (const key of this.keys.forward(start)) yield [key, this.map.get(key)!];
  }
}

interface TableData {
  schema: TableSchema;
  items: SyncKV<Item>;
  /**
   * Rows whose number key is not in canonical spelling (written before
   * numbers were normalised): canonical key string -> stored key strings.
   */
  respelledKeys: Map<string, Set<string>>;
  /** `items` by hash value, in sort-key order. */
  rows: RowIndex;
  gsis: Map<string, RowIndex>;
  /**
   * One index per Local Secondary Index. LSIs share the partition key with
   * the base table and hold only items that have the LSI sort attribute.
   *
   * The LSI index stores the projected image only — items evicted to the
   * cold tier still have their LSI entry retained here (the index is a
   * hot-only structure indexing every item that has the LSI sort-key
   * attribute, regardless of whether the full item is currently in the
   * hot tier of `items`). This means LSI Query on a cold-tiered table
   * does NOT need to fault the entire base partition — a regression
   * over the previous partition-scan approach that surfaced in audit.
   */
  lsis: Map<string, RowIndex>;
  /**
   * Optional async cold tier for evicted items. When set, `prefetch` faults
   * from here on hot-tier miss. Sync hot-path operations (`get`, `put`,
   * `delete`, `scan`) never consult this store — eviction is driven
   * out-of-band by `ItemStore.evictColdTier(tableName, …)`.
   */
  coldStore?: ColdItemStore;
  /**
   * Optional eviction bookkeeping for the hot tier. Tracks per-key byte
   * size + LRU order so a periodic sweep can pick victims to move from
   * `items` to `coldStore`. Lifetime tied to `coldStore`.
   */
  coldEviction?: EvictionPolicy<string>;
  /**
   * Optional promotion policy. When a cold fault happens, the policy
   * decides whether to write the item back to hot. Default (undefined)
   * never promotes — appropriate for write-once-read-once workloads.
   * `FaultThresholdPolicy(N)` promotes after N faults — appropriate
   * for repeat-read workloads where the hot budget is too small.
   */
  coldPromotion?: PromotionPolicy<string>;
  /**
   * Cumulative cold-tier read count — bumped every time `prefetch`,
   * `getAllTiers`, `scanAllTiers`, or `queryByHashKeyAllTiers` actually
   * faults an item in from the cold store. Surfaced on the dashboard as
   * `coldStorage.perTable[name].coldFaultsTotal`. High values indicate
   * the hot-tier budget is too small for the working set.
   */
  coldFaultsTotal: number;
}

/**
 * Async-only KVStore shape used as the cold tier for evicted items.
 * Matches distributed-core's `KVStore<string, Item>` so any compatible
 * backend (e.g., `src/store/lsm/DiskKVStore.ts` wrapped with an item
 * serializer) plugs in cleanly.
 *
 * Pulled in as a structural type rather than imported directly so this
 * file does not depend on the upstream package at the type level — keeps
 * the future-sync path clean if the upstream interface evolves.
 */
export interface ColdItemStore {
  get(key: string): Promise<Item | undefined>;
  put(key: string, value: Item): Promise<void>;
  delete(key: string): Promise<void>;
  /**
   * Optional async iteration over every cold-tier entry. Backends that
   * support scanning (e.g., the LSM-backed `DiskKVStore` via the
   * `JsonColdStore` adapter) implement this; simpler backends without
   * iteration support can omit it — `ItemStore.scanAllTiers` then
   * returns hot-only data and the dashboard's `coldStorage` snapshot
   * surfaces the missing-coverage warning.
   */
  scan?(): AsyncIterable<{ key: string; item: Item }>;
  /** Optional lifecycle for persistent impls. */
  start?(): Promise<void>;
  stop?(): Promise<void>;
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
  /**
   * Fires after a successful put. `originRegion` is set when the put came
   * from cross-region replication (the inbound side); for local writes it's
   * undefined. The replication observer uses this to skip re-shipping
   * mutations that originated elsewhere (loop prevention).
   */
  onPut?(tableName: string, keyString: string, item: Item, old: Item | undefined, originRegion?: string): void;
  onDelete?(tableName: string, keyString: string, old: Item | undefined, originRegion?: string): void;
  onTableCreated?(schema: TableSchema): void;
  onTableDeleted?(tableName: string): void;
  onTableUpdated?(schema: TableSchema): void;
}

import type { EvictionPolicy, PromotionPolicy } from './TieredKVStore';

/**
 * Result of an `evictColdTier` call. `evicted` is the count of items
 * successfully moved from hot to cold; `failures` is the count of items
 * that we tried to evict but the cold store rejected (disk full,
 * permission denied, etc.) — those items stay in hot RAM.
 */
export interface EvictionResult {
  evicted: number;
  failures: number;
}

/**
 * Reference to a single item — used by `ItemStore.prefetch` to populate
 * a snapshot view.
 */
export interface PrefetchRef {
  tableName: string;
  key: Key;
}

/**
 * Frozen snapshot of items captured by a single `prefetch` call. Reads are
 * synchronous lookups against the captured map; the snapshot is unaffected
 * by writes that land after `prefetch` resolves.
 *
 * Returned by `ItemStore.prefetch` and consumed by `transactGetItems` (and,
 * in the future, any operation that needs to read a consistent set of items
 * across an async boundary like a disk tier).
 */
export interface PrefetchedView {
  /** Returns the item if present in the snapshot, or `undefined` if absent. */
  get(tableName: string, key: Key): Item | undefined;
}

/**
 * @invariant `get`, `put`, `delete`, and `getSchema` MUST stay synchronous
 * (no `await`, no async I/O). `transactGetItems` and `transactWriteItems`
 * rely on this for snapshot isolation — without synchronous reads, no other
 * handler can interleave inside the transaction body.
 *
 * If a future backing store needs async I/O (disk tier, remote KV), reads
 * MUST go through `prefetch(refs)` → `PrefetchedView` instead of direct
 * `store.get`. The prefetch is `async` and captures item versions before
 * the synchronous read loop begins, preserving the snapshot-isolation
 * contract across the async boundary. See `src/operations/transact.ts` for
 * how `transactGetItems` uses this, and
 * `test/transact-snapshot-isolation.test.ts` for the regression canary.
 */
export class ItemStore {
  private tables = new Map<string, TableData>();
  private writeObservers: WriteObserver[] = [];
  /**
   * Tables with an in-flight eviction sweep. Used to dedupe overlapping
   * eviction triggers — both the periodic sweeper and the reactive
   * (over-budget-on-put) trigger consult this set so we never start a
   * second eviction on the same table while one is still draining to
   * disk. Without this, a burst of large writes could stack evictions
   * and spike write tail latency.
   */
  private readonly evictionInProgress = new Set<string>();
  /**
   * Cumulative eviction count across every source (timer-driven sweeper +
   * reactive on-put trigger). Surfaced on the dashboard via
   * `getColdEvictionTotals`.
   */
  private coldEvictionsTotal = 0;
  /** Cumulative cold-tier write failures (disk full, EACCES, etc.). */
  private coldFailuresTotal = 0;
  /**
   * Per-table user tag storage (DDB TagResource / UntagResource / ListTagsOfResource).
   * Outer key is the table name; inner map is tag-key -> tag-value. Lazily
   * populated — a table with no tags has no entry. Cleared on `deleteTable`.
   */
  private tags = new Map<string, Map<string, string>>();
  readonly streams: StreamManager;
  /** Optional schema persistence backend (standalone mode only). */
  private readonly schemaPersistence: SchemaPersistence | undefined;

  constructor(streams?: StreamManager, schemaPersistence?: SchemaPersistence) {
    this.streams = streams ?? new StreamManager();
    this.schemaPersistence = schemaPersistence;
  }

  /**
   * Snapshot the current schema state into the shape expected by
   * `SchemaPersistence.save`. Returns every table's schema plus all tags.
   */
  snapshotSchemaState(): PersistedSchemaState {
    const tables: TableSchema[] = [];
    for (const td of this.tables.values()) {
      tables.push({ ...td.schema });
    }
    const tags: Array<{ tableName: string; tags: Record<string, string> }> = [];
    for (const [tableName, bucket] of this.tags.entries()) {
      const t: Record<string, string> = {};
      for (const [k, v] of bucket.entries()) t[k] = v;
      tags.push({ tableName, tags: t });
    }
    return { version: 1, tables, tags };
  }

  /**
   * Seed the in-memory maps from a previously persisted state. Safe to call
   * on a fresh ItemStore — tables and tags that already exist are skipped so
   * this is idempotent.
   */
  loadSchemaState(state: PersistedSchemaState): void {
    for (const schema of state.tables) {
      if (this.tables.has(schema.tableName)) continue;
      this.tables.set(schema.tableName, newTable(schema));
      if (schema.streamEnabled) {
        this.streams.enableStream(schema.tableName, schema);
      }
    }
    for (const { tableName, tags } of state.tags) {
      if (!this.tables.has(tableName)) continue;
      let bucket = this.tags.get(tableName);
      if (!bucket) {
        bucket = new Map<string, string>();
        this.tags.set(tableName, bucket);
      }
      for (const [k, v] of Object.entries(tags)) {
        bucket.set(k, v);
      }
    }
  }

  /**
   * Best-effort fire-and-forget schema save. A save failure is logged to
   * stderr but never propagates to callers — schema mutations always succeed
   * regardless of persistence health.
   */
  private persistSchema(): void {
    if (!this.schemaPersistence) return;
    const state = this.snapshotSchemaState();
    void this.schemaPersistence.save(state).catch((err: unknown) => {
      process.stderr.write(
        `[SchemaPersistence] save failed: ${err instanceof Error ? err.message : String(err)}\n`,
      );
    });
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
      // Bug #9: AWS throws TableAlreadyExistsException for ACTIVE tables,
      // ResourceInUseException is reserved for CREATING/DELETING state.
      throw new TableAlreadyExistsException(schema.tableName);
    }
    // Set createdAt timestamp and generate tableId
    const schemaWithTimestamp: TableSchema = {
      ...schema,
      tableId: schema.tableId ?? randomUUID(),
      createdAt: schema.createdAt ?? Date.now() / 1000,
    };
    this.tables.set(schemaWithTimestamp.tableName, newTable(schemaWithTimestamp));
    if (schemaWithTimestamp.streamEnabled) {
      this.streams.enableStream(schemaWithTimestamp.tableName, schemaWithTimestamp);
    }
    for (const obs of this.writeObservers) obs.onTableCreated?.(schemaWithTimestamp);
    this.persistSchema();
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
    this.tags.delete(tableName);
    for (const obs of this.writeObservers) obs.onTableDeleted?.(tableName);
    this.persistSchema();
  }

  /**
   * Set/overwrite a single tag on a table. Caller is expected to have already
   * validated the table exists and the key/value satisfy DDB's tagging rules
   * (see `src/operations/tags.ts`). This method is purely storage — no
   * validation of key/value content.
   *
   * Throws `ResourceNotFoundException` if the table does not exist.
   */
  addTag(tableName: string, key: string, value: string): void {
    this.requireTable(tableName);
    let bucket = this.tags.get(tableName);
    if (!bucket) {
      bucket = new Map<string, string>();
      this.tags.set(tableName, bucket);
    }
    bucket.set(key, value);
    this.persistSchema();
  }

  /**
   * Remove a single tag (no-op if the key isn't present). Throws
   * `ResourceNotFoundException` if the table does not exist.
   */
  removeTag(tableName: string, key: string): void {
    this.requireTable(tableName);
    this.tags.get(tableName)?.delete(key);
    this.persistSchema();
  }

  /**
   * Returns all tags for the given table as `[key, value]` pairs in
   * insertion order (deterministic — needed for stable pagination in
   * `ListTagsOfResource`). Empty array if the table has no tags. Throws
   * `ResourceNotFoundException` if the table does not exist.
   */
  listTags(tableName: string): Array<[string, string]> {
    this.requireTable(tableName);
    const bucket = this.tags.get(tableName);
    if (!bucket) return [];
    return Array.from(bucket.entries());
  }

  /**
   * Drop all tags for a table without removing the table itself. Used by
   * `DeleteTable`'s wire handler to keep tag storage consistent with
   * table lifecycle. No-op if the table or its tags don't exist (we're
   * tolerant here so callers don't have to guard).
   */
  dropTags(tableName: string): void {
    this.tags.delete(tableName);
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  /** Returns the number of items in the table. */
  getItemCount(tableName: string): number {
    return this.getTable(tableName).items.size();
  }

  /** Returns the approximate byte size of all items in the table. */
  getTableSizeBytes(tableName: string): number {
    const td = this.getTable(tableName);
    let size = 0;
    for (const item of td.items.values()) {
      size += JSON.stringify(item).length;
    }
    return size;
  }

  /** Returns the number of items in a GSI. */
  getGSIItemCount(tableName: string, indexName: string): number {
    const td = this.getTable(tableName);
    return td.gsis.get(indexName)?.size ?? 0;
  }

  /** Returns the approximate byte size of all items in a GSI. */
  getGSIIndexSizeBytes(tableName: string, indexName: string): number {
    const td = this.getTable(tableName);
    return approximateBytes(td.gsis.get(indexName));
  }

  /** Returns all items with a given hash key value (for item collection size checks). */
  getItemsByHashKey(tableName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const hashKeyName = td.schema.hashKey.name;
    // The filter only matters while an old log entry is applied: 1 and 1.0 were two keys then.
    return [...td.rows.range(hashKeyValue)].filter(item => attrEquals(item[hashKeyName], hashKeyValue));
  }

  /**
   * Put an item. The optional `opts.originRegion` is propagated to write
   * observers so cross-region replication can distinguish locally-initiated
   * writes (which need to be shipped to peer regions) from inbound writes
   * already applied by a peer (which must NOT be re-shipped — loop
   * prevention). Local writes leave `originRegion` undefined; the
   * GlobalTablesRegistry's inbound apply path passes the source region id.
   */
  put(tableName: string, item: Item, opts?: { originRegion?: string }): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, item as Key);
    // The same key may be stored under an older spelling: move that row.
    const existing = resolveKeyString(td, item as Key);
    const old = td.items.get(existing);
    if (existing !== k) {
      this.removeRow(td, existing, old);
      for (const obs of this.writeObservers) obs.onDelete?.(tableName, existing, old, opts?.originRegion);
    }
    this.putHot(td, k, { ...item });
    const canonical = hasNumberKey(td.schema, item) ? canonicalKeyString(td.schema, item) : k;
    if (canonical !== k) {
      const spellings = td.respelledKeys.get(canonical) ?? new Set<string>();
      td.respelledKeys.set(canonical, spellings.add(k));
    }

    // A row that moved to another spelling has left the indexes in removeRow.
    const replaced = existing === k ? old : undefined;
    for (const index of [...td.gsis.values(), ...td.lsis.values()]) index.update(k, replaced, item);

    if (td.schema.streamEnabled) {
      this.streams.addRecord(tableName, td.schema, old ? 'MODIFY' : 'INSERT', { ...item }, old ? { ...old } : undefined);
    }
    // Bump LRU bookkeeping for the cold-tier eviction policy. Computed only
    // when cold storage is enabled — keeps the cold-disabled hot path free
    // of JSON.stringify overhead.
    if (td.coldEviction) {
      td.coldEviction.onPut(k, JSON.stringify(item).length);
      // Reactive eviction: if a single put pushes us over the hot budget,
      // schedule eviction immediately rather than waiting up to
      // COLD_STORAGE_SWEEP_INTERVAL_MS for the timer to fire. Dedup via
      // `evictionInProgress` so a tight write loop doesn't queue N
      // overlapping evictions. Microtask-deferred so the sync put path
      // stays fast.
      if (
        td.coldStore &&
        td.coldEviction.isOverBudget?.() &&
        !this.evictionInProgress.has(tableName)
      ) {
        void this.scheduleEviction(tableName);
      }
    }
    for (const obs of this.writeObservers) obs.onPut?.(tableName, k, item, old, opts?.originRegion);
    return old;
  }

  /**
   * Microtask-deferred wrapper around `evictColdTier` used by the reactive
   * (over-budget-on-put) eviction trigger. Just yields once and calls
   * `evictColdTier` — the in-progress bookkeeping lives inside that
   * method so both reactive and timer-driven sweeps converge cleanly.
   */
  private async scheduleEviction(tableName: string): Promise<void> {
    // Yield once so the synchronous `put` caller returns before disk work
    // begins. `evictColdTier` will set the in-progress flag itself.
    await Promise.resolve();
    if (this.evictionInProgress.has(tableName)) return;
    await this.evictColdTier(tableName);
  }

  /**
   * Returns true iff a cold-tier eviction is currently running for the
   * given table. Used by `HttpServer`'s periodic sweeper to skip tables
   * that the reactive trigger is already handling.
   */
  isEvictionInProgress(tableName: string): boolean {
    return this.evictionInProgress.has(tableName);
  }

  get(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    return td.items.get(resolveKeyString(td, key));
  }

  /**
   * Async tier-aware sibling to `get`. Returns the hot value if present,
   * otherwise faults from the cold tier. Falls through to plain sync `get`
   * when the table has no cold tier — no allocation cost for hot-only paths.
   *
   * Used by `GetItem` so single-key reads on cold-tiered tables don't
   * silently return `undefined` when the key has been evicted.
   */
  async getAllTiers(tableName: string, key: Key): Promise<Item | undefined> {
    const td = this.tables.get(tableName);
    if (!td) return undefined;
    const ks = resolveKeyString(td, key);
    const hot = td.items.get(ks);
    if (hot !== undefined) {
      td.coldEviction?.onGet(ks);
      return hot;
    }
    if (!td.coldStore) return undefined;
    try {
      const v = await td.coldStore.get(ks);
      if (v !== undefined) {
        td.coldFaultsTotal++;
        this.maybePromote(td, ks, v);
      }
      return v;
    } catch {
      return undefined;
    }
  }

  /**
   * If the table has a promotion policy that says "yes" for this key,
   * write the item back to the hot tier. Used by single-key cold faults
   * (`getAllTiers`, `prefetch`) — NOT used by bulk scans (`scanAllTiers`,
   * `queryByHashKeyAllTiers`) where wholesale promotion would defeat
   * eviction.
   */
  private maybePromote(td: TableData, keyStr: string, item: Item): void {
    if (!td.coldPromotion?.onFault(keyStr)) return;
    // Write through to hot. Track in the eviction policy so the next
    // sweep can pick a different victim if budget is tight.
    this.putHot(td, keyStr, { ...item });
    td.coldEviction?.onPut(keyStr, JSON.stringify(item).length);
    // Best-effort: drop the cold copy. Failures don't break correctness
    // (the hot copy now authoritatively shadows it) — just leaves a
    // tombstone that the next eviction or delete will overwrite.
    void td.coldStore!.delete(keyStr).catch(() => { /* harmless */ });
  }

  /**
   * Capture a consistent snapshot of the items referenced by `refs` for use
   * across an async boundary. Returns a `PrefetchedView` with synchronous
   * `get` access against the captured state.
   *
   * **Why this exists:** `transactGetItems` (and any future op that crosses
   * an async boundary while needing snapshot-isolated reads) must collect
   * all the items it will read *before* yielding to the event loop, so that
   * a concurrent writer landing between yields cannot tear the read.
   *
   * Today every item lives in synchronous in-memory storage so prefetch is
   * effectively `get-each-synchronously`. The signature is async-returning
   * so that a future disk tier can fault items in via `await` without
   * changing any caller. The view returned is frozen at the moment of
   * `prefetch` resolution; subsequent writes do not mutate it.
   */
  async prefetch(refs: ReadonlyArray<PrefetchRef>): Promise<PrefetchedView> {
    const captured = new Map<string, Item>();
    // Group cold-tier misses by table so we batch the async fault work and
    // only consult `coldStore` for tables that actually have one.
    const coldMisses: Array<{ td: TableData; ks: string; viewKey: string }> = [];

    for (const ref of refs) {
      const td = this.tables.get(ref.tableName);
      if (!td) continue;
      const ks = resolveKeyString(td, ref.key);
      const viewKey = `${ref.tableName}::${keyString(td.schema, ref.key)}`;
      const item = td.items.get(ks);
      if (item) {
        captured.set(viewKey, item);
        td.coldEviction?.onGet(ks);
      } else if (td.coldStore) {
        coldMisses.push({ td, ks, viewKey });
      }
    }

    // Fault from cold tier(s). Concurrent (Promise.all) — order doesn't
    // matter because the view is built from a map of resolved values.
    if (coldMisses.length > 0) {
      const faults = await Promise.all(
        coldMisses.map(async m => {
          try {
            const v = await m.td.coldStore!.get(m.ks);
            return { miss: m, value: v };
          } catch {
            // Cold-store read failure → treat as missing. Operator-facing
            // surface (Week 4) will publish a metric for this.
            return { miss: m, value: undefined };
          }
        }),
      );
      for (const f of faults) {
        if (f.value) {
          captured.set(f.miss.viewKey, f.value);
          f.miss.td.coldFaultsTotal++;
          this.maybePromote(f.miss.td, f.miss.ks, f.value);
        }
      }
    }

    return Object.freeze({
      get: (tableName: string, key: Key): Item | undefined => {
        const td = this.tables.get(tableName);
        if (!td) return undefined;
        return captured.get(`${tableName}::${keyString(td.schema, key)}`);
      },
    });
  }

  /**
   * Enable cold-tier storage for a single table. Wires an async backing
   * store that `prefetch` will fault from when the hot tier misses, and
   * an eviction policy that `evictColdTier` consults to pick victims.
   *
   * The cold store and eviction policy are caller-owned — this method
   * just registers them. Pass `null` to disable cold storage and detach
   * the existing store (the hot tier keeps every prior item; the cold
   * store is NOT drained on disable — the caller can call `coldStore.stop()`
   * separately).
   *
   * Designed so a future distributed-core sync (e.g., upstream LRUCache,
   * tiered KV primitive, or partition-aware spillover) plugs in via these
   * two interfaces with no further changes to ItemStore.
   */
  enableColdStorage(
    tableName: string,
    coldStore: ColdItemStore | null,
    eviction?: EvictionPolicy<string>,
    promotion?: PromotionPolicy<string>,
  ): void {
    const td = this.getTable(tableName);
    if (coldStore === null) {
      td.coldStore = undefined;
      td.coldEviction = undefined;
      td.coldPromotion = undefined;
      return;
    }
    td.coldStore = coldStore;
    td.coldEviction = eviction;
    td.coldPromotion = promotion;
  }

  /** True iff the table has a cold tier wired. */
  hasColdStorage(tableName: string): boolean {
    return !!this.tables.get(tableName)?.coldStore;
  }

  /**
   * Per-table cold-tier stats snapshot. Returns `undefined` when the table
   * doesn't exist or has no cold tier configured. Used by `HttpServer` to
   * build the `coldStorage.perTable` dashboard block.
   */
  getColdTierStats(tableName: string): {
    hotItems: number;
    hotBytes: number;
    coldFaultsTotal: number;
  } | undefined {
    const td = this.tables.get(tableName);
    if (!td || !td.coldStore) return undefined;
    return {
      hotItems: td.items.size(),
      hotBytes: td.coldEviction?.totalBytes?.() ?? 0,
      coldFaultsTotal: td.coldFaultsTotal,
    };
  }

  /**
   * Move the coldest hot-tier entries for `tableName` to the cold store,
   * per the table's registered eviction policy. Returns the number of
   * items evicted.
   *
   * Safe to call from a background timer; not called from the hot path.
   * Failures (cold-store write error) leave the affected item in hot RAM
   * — the data is not lost, just not yet spilled.
   */
  async evictColdTier(tableName: string, maxKeys = 64): Promise<EvictionResult> {
    const td = this.tables.get(tableName);
    if (!td || !td.coldStore || !td.coldEviction) return { evicted: 0, failures: 0 };
    // Bounded concurrency: skip if another eviction is already running on
    // this table. Both the periodic sweeper (HttpServer) and the reactive
    // on-put trigger consult this guard, so a tight write loop or a slow
    // disk can't stack overlapping evictions.
    if (this.evictionInProgress.has(tableName)) {
      return { evicted: 0, failures: 0 };
    }
    this.evictionInProgress.add(tableName);
    try {
      const victims = td.coldEviction.select(maxKeys);
      if (victims.length === 0) return { evicted: 0, failures: 0 };
      let evicted = 0;
      let failures = 0;
      for (const ks of victims) {
        const item = td.items.get(ks);
        if (!item) {
          td.coldEviction.onDelete(ks);
          continue;
        }
        try {
          await td.coldStore.put(ks, item);
          this.deleteHot(td, ks);
          td.coldEviction.onDelete(ks);
          evicted++;
        } catch {
          // Eviction failure: keep the item in hot, leave the policy state
          // alone so a later sweep tries again. The operator-facing surface
          // (`HttpServer` periodic sweeper) accumulates `failures` into a
          // dashboard counter so disk-full / EACCES are visible without
          // killing the whole batch.
          failures++;
        }
      }
      this.coldEvictionsTotal += evicted;
      this.coldFailuresTotal += failures;
      return { evicted, failures };
    } finally {
      this.evictionInProgress.delete(tableName);
    }
  }

  /** Cumulative cold-tier eviction + failure totals across every source. */
  getColdEvictionTotals(): { evictionsTotal: number; failuresTotal: number } {
    return {
      evictionsTotal: this.coldEvictionsTotal,
      failuresTotal: this.coldFailuresTotal,
    };
  }

  /**
   * Cumulative cold-tier fault count across every table. Used by the
   * Prometheus exporter (aggregate `cold_storage.faults.total` counter).
   * Per-table breakdown stays in `getColdTierStats(tableName)`.
   */
  getColdFaultTotal(): number {
    let total = 0;
    for (const td of this.tables.values()) total += td.coldFaultsTotal;
    return total;
  }

  /**
   * Delete an item. The optional `opts.deletedBy` flag attaches a
   * `userIdentity` marker to the emitted REMOVE stream record when set to
   * `'ttl'` (AWS convention: TTL-evicted records carry
   * `{type:'Service', principalId:'dynamodb.amazonaws.com'}` so consumers
   * can distinguish them from user-initiated DeleteItem calls). Default
   * `'user'` emits the record with no `userIdentity`, matching real
   * DynamoDB's DeleteItem stream semantics.
   */
  delete(tableName: string, key: Key, opts?: { deletedBy?: 'user' | 'ttl'; originRegion?: string }): Item | undefined {
    const td = this.getTable(tableName);
    const k = resolveKeyString(td, key);
    const old = td.items.get(k);
    this.removeRow(td, k, old);

    if (td.schema.streamEnabled && old) {
      const userIdentity =
        opts?.deletedBy === 'ttl' ? TTL_USER_IDENTITY : undefined;
      this.streams.addRecord(tableName, td.schema, 'REMOVE', undefined, { ...old }, { userIdentity });
    }
    for (const obs of this.writeObservers) obs.onDelete?.(tableName, k, old, opts?.originRegion);
    return old;
  }

  private putHot(td: TableData, k: string, item: Item): void {
    td.rows.update(k, td.items.get(k), item);
    td.items.put(k, item);
  }

  private deleteHot(td: TableData, k: string): void {
    td.rows.update(k, td.items.get(k), undefined);
    td.items.delete(k);
  }

  /** Drop the row stored under `k` (its content is `old`) from every tier and index. */
  private removeRow(td: TableData, k: string, old: Item | undefined): void {
    this.deleteHot(td, k);
    if (td.respelledKeys.size > 0) {
      const canonical = canonicalKeyString(td.schema, keyFromString(td.schema, k));
      const spellings = td.respelledKeys.get(canonical);
      spellings?.delete(k);
      if (spellings?.size === 0) td.respelledKeys.delete(canonical);
    }

    if (old) {
      for (const index of [...td.gsis.values(), ...td.lsis.values()]) index.update(k, old, undefined);
    }

    // Cold-tier delete-through: fire-and-forget. We don't await because
    // `delete` is sync; the cold key may linger briefly, but prefetch
    // always re-checks the hot tier first, so a re-put before the cold
    // delete completes still observes the new value. If the cold delete
    // fails, the orphan is harmless until eviction overwrites it.
    if (td.coldStore) {
      td.coldStore.delete(k).catch(() => { /* surfaced in Week 4 metrics */ });
    }
    td.coldEviction?.onDelete(k);
  }

  /** Put an item read back from a snapshot, under exactly the key it had. */
  restore(tableName: string, item: Item): void {
    withLegacyNumbers(true, () => this.put(tableName, item));
  }

  scan(tableName: string): Item[] {
    const td = this.getTable(tableName);
    const out: Item[] = [];
    for (const v of td.items.values()) out.push({ ...v });
    return out;
  }

  /**
   * Hot items in key order, one at a time, each with its key string. Starts
   * after the key string `after` if given. Do not write while iterating.
   */
  *scanRows(tableName: string, after?: string): IterableIterator<{ item: Item; row: string }> {
    for (const [row, item] of this.getTable(tableName).items.entries(after)) yield { item: { ...item }, row };
  }

  /**
   * Items with one hash value, in sort-key order, one at a time: reading the
   * first n costs about n. Reads the hot items of the table, or the LSI or GSI
   * named. Do not write while iterating.
   */
  *queryRows(
    tableName: string,
    indexName: string | undefined,
    hashValue: AttributeValue,
    options?: RangeOptions,
  ): IterableIterator<Item> {
    const td = this.getTable(tableName);
    const index = indexName === undefined ? td.rows : td.lsis.get(indexName) ?? td.gsis.get(indexName);
    if (!index) throw new ValidationException(`Index not found: ${indexName}`);
    for (const item of index.range(hashValue, options)) yield { ...item };
  }

  /**
   * Async scan that includes cold-tier items. Returns the full materialized
   * set with hot items winning over any cold-tier copy of the same key
   * (eviction → re-promote → re-evict can briefly leave a stale cold copy;
   * the hot version is the authoritative state).
   *
   * Falls back to the sync `scan` when the table has no cold tier, or when
   * the configured cold store does not implement the optional `scan()`
   * iteration. Callers should prefer `scan(tableName)` for hot-only paths
   * to avoid the async-iterator overhead.
   */
  async scanAllTiers(tableName: string): Promise<Item[]> {
    const td = this.getTable(tableName);
    if (!td.coldStore || !td.coldStore.scan) {
      return this.scan(tableName);
    }
    // Hot first — track keys we've yielded so cold entries don't duplicate.
    const seen = new Set<string>();
    const out: Item[] = [];
    for (const [keyStr, v] of td.items.entries()) {
      seen.add(keyStr);
      out.push({ ...v });
    }
    for await (const { key, item } of td.coldStore.scan()) {
      if (seen.has(key)) continue;
      out.push(item);
      td.coldFaultsTotal++;
    }
    return out;
  }

  /** Returns all items with matching hash key, sorted by key string. */
  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const results: Item[] = [];
    if (hashKeyName !== td.schema.hashKey.name) {
      for (const item of td.items.values()) {
        if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
      }
      return results;
    }
    for (const item of td.rows.range(hashKeyValue)) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    const keyed = results.map(item => ({ item, k: keyString(td.schema, item) }));
    return keyed.sort((a, b) => (a.k < b.k ? -1 : 1)).map(({ item }) => item);
  }

  /**
   * Async equivalent of `queryByHashKey` that includes cold-tier items.
   * Walks the cold tier (when one exists and is scan-capable) and emits
   * any items whose hash key matches. Hot wins on key conflict.
   *
   * Linear over the cold tier — for big cold sets this is slow. A future
   * v2 should index the cold tier by hash key (cold-aware GSI) so the
   * lookup is O(log n + k) rather than O(n).
   *
   * Falls back to the hot-only sync path when:
   *   - the table has no cold tier, OR
   *   - the cold tier doesn't expose `scan()` (feature-detect).
   */
  async queryByHashKeyAllTiers(
    tableName: string,
    hashKeyName: string,
    hashKeyValue: AttributeValue,
  ): Promise<Item[]> {
    const td = this.getTable(tableName);
    if (!td.coldStore || !td.coldStore.scan) {
      return this.queryByHashKey(tableName, hashKeyName, hashKeyValue);
    }
    const seen = new Set<string>();
    const results: Item[] = [];
    for (const [keyStr, item] of td.items.entries()) {
      seen.add(keyStr);
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    for await (const { key, item } of td.coldStore.scan()) {
      if (seen.has(key)) continue;
      if (attrEquals(item[hashKeyName], hashKeyValue)) {
        results.push(item);
        td.coldFaultsTotal++;
      }
    }
    return results;
  }

  /** Items of a GSI with this hash value, projected, in sort-key order. */
  queryGSI(tableName: string, indexName: string, gsiHashKeyValue: AttributeValue): Item[] {
    if (!this.getTable(tableName).gsis.has(indexName)) {
      throw new ValidationException(`GSI not found: ${indexName}`);
    }
    return [...this.queryRows(tableName, indexName, gsiHashKeyValue)];
  }

  /**
   * Items of an LSI with this partition key, projected, in sort-key order.
   * Items without the LSI sort attribute are not in the index.
   *
   * Does not consult the cold tier: the index keeps the projected image of
   * every indexed item in memory regardless of base-table eviction.
   */
  queryLSI(tableName: string, indexName: string, basePartitionKeyValue: AttributeValue): Item[] {
    if (!this.getTable(tableName).lsis.has(indexName)) {
      throw new ValidationException(`LSI not found: ${indexName}`);
    }
    return [...this.queryRows(tableName, indexName, basePartitionKeyValue)];
  }

  /** Number of items in an LSI. */
  getLSIItemCount(tableName: string, indexName: string): number {
    const td = this.getTable(tableName);
    return td.lsis.get(indexName)?.size ?? 0;
  }

  /** Approximate byte size of the LSI's projected images. */
  getLSIIndexSizeBytes(tableName: string, indexName: string): number {
    const td = this.getTable(tableName);
    return approximateBytes(td.lsis.get(indexName));
  }

  /** Key string a stored item has; rows are ordered by it. */
  rowPosition(tableName: string, item: Item): string {
    return keyString(this.getTable(tableName).schema, item);
  }

  /**
   * Position that a client-supplied key stands for in the row order. The row
   * itself does not have to exist.
   */
  keyPosition(tableName: string, key: Key): string {
    return resolveKeyString(this.getTable(tableName), key);
  }

  extractKey(tableName: string, item: Item): Key {
    return extractKey(this.getTable(tableName).schema, item);
  }

  setTtlAttribute(tableName: string, attributeName: string | undefined): void {
    const td = this.getTable(tableName);
    td.schema = { ...td.schema, ttlAttribute: attributeName };
    this.persistSchema();
  }

  /**
   * Toggle the deletion-protection guard. When true, DeleteTable is
   * rejected at the wire layer with ResourceInUseException (the AWS-
   * canonical signal). Operators flip it off, then call DeleteTable.
   */
  setDeletionProtection(tableName: string, enabled: boolean): void {
    const td = this.getTable(tableName);
    td.schema = { ...td.schema, deletionProtectionEnabled: enabled };
    this.persistSchema();
  }

  /** Update the storage-tier hint (Standard vs Standard-IA). Echo-only locally. */
  setTableClass(tableName: string, tableClass: import('../types').TableClass): void {
    const td = this.getTable(tableName);
    td.schema = { ...td.schema, tableClass, tableClassLastUpdatedAt: Date.now() / 1000 };
    this.persistSchema();
  }

  /**
   * Set or update the SSE description on a table schema. Accepts the raw
   * SSESpecification and projects it to SSEDescription (ENABLED/DISABLED
   * + KMS fields). Echo-only — no actual encryption is applied.
   */
  setSSEDescription(tableName: string, spec: import('../types').SSESpecification): void {
    const td = this.getTable(tableName);
    if (spec.enabled === false) {
      td.schema = { ...td.schema, sseDescription: { status: 'DISABLED' } };
    } else {
      td.schema = {
        ...td.schema,
        sseDescription: {
          status: 'ENABLED',
          sseType: spec.sseType ?? 'AES256',
          kmsMasterKeyArn: spec.kmsMasterKeyId,
        },
      };
    }
    this.persistSchema();
  }

  /**
   * Enable streams on an existing table after CreateTable. Idempotent —
   * a no-op if streams are already enabled with the same view type.
   * Accepts any AWS-shape StreamViewType string and normalizes.
   */
  enableStream(tableName: string, viewType: string | undefined): void {
    const td = this.getTable(tableName);
    const normalized = (viewType ?? 'NEW_AND_OLD_IMAGES') as TableSchema['streamViewType'];
    if (td.schema.streamEnabled && td.schema.streamViewType === normalized) return;
    td.schema = { ...td.schema, streamEnabled: true, streamViewType: normalized };
    this.streams.enableStream(tableName, td.schema);
    this.persistSchema();
  }

  /** Disable streams on an existing table. Idempotent. */
  disableStream(tableName: string): void {
    const td = this.getTable(tableName);
    if (!td.schema.streamEnabled) return;
    td.schema = { ...td.schema, streamEnabled: false };
    this.streams.removeStream(tableName);
    this.persistSchema();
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
    const index = newGSI(td.schema, gsi);
    for (const [k, item] of td.items.entries()) index.update(k, undefined, item);
    td.gsis.set(gsi.indexName, index);
    td.schema = { ...td.schema, gsis: [...existing, gsi] };
    this.persistSchema();
  }

  /** Remove a GSI from an existing table. Throws if it doesn't exist. */
  removeGSI(tableName: string, indexName: string): void {
    const td = this.getTable(tableName);
    const existing = td.schema.gsis ?? [];
    if (!existing.some(g => g.indexName === indexName)) {
      throw new ResourceNotFoundException(`GSI ${indexName}`);
    }
    td.gsis.delete(indexName);
    td.schema = { ...td.schema, gsis: existing.filter(g => g.indexName !== indexName) };
    this.persistSchema();
  }

  /**
   * Update billing mode and/or provisioned throughput for a table.
   * Throws `ResourceNotFoundException` if table doesn't exist.
   */
  updateBillingMode(
    tableName: string,
    billingMode?: BillingMode,
    provisionedThroughput?: ProvisionedThroughput,
  ): void {
    const td = this.getTable(tableName);
    td.schema = {
      ...td.schema,
      ...(billingMode !== undefined ? { billingMode } : {}),
      ...(provisionedThroughput !== undefined ? { provisionedThroughput } : {}),
    };
    // Fire onTableUpdated so observers (per-table backpressure) can react
    // to throughput changes from UpdateTable / ProvisionedThroughput.
    for (const obs of this.writeObservers) obs.onTableUpdated?.(td.schema);
    this.persistSchema();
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

/** Inverse of `keyString`. */
function keyFromString(schema: TableSchema, k: string): Key {
  const [hash, sort] = JSON.parse(k) as AttributeValue[];
  return schema.sortKey
    ? { [schema.hashKey.name]: hash, [schema.sortKey.name]: sort }
    : { [schema.hashKey.name]: hash };
}

function attrEquals(a: AttributeValue | undefined, b: AttributeValue): boolean {
  return a !== undefined && attributesEqual(a, b);
}

function newTable(schema: TableSchema): TableData {
  return {
    schema,
    items: new SyncKV<Item>(),
    respelledKeys: new Map(),
    rows: new RowIndex(schema.hashKey.name, schema.sortKey?.name, item => item),
    gsis: new Map((schema.gsis ?? []).map(gsi => [gsi.indexName, newGSI(schema, gsi)])),
    lsis: new Map((schema.lsis ?? []).map(lsi => [lsi.indexName, newLSI(schema, lsi)])),
    coldFaultsTotal: 0,
  };
}

/** Holds items that have the index's hash attribute; those without its sort attribute come first. */
function newGSI(schema: TableSchema, gsi: GSISchema): RowIndex {
  return new RowIndex(gsi.hashKey.name, gsi.sortKey?.name, item => projectForGSI(schema, gsi, item));
}

/** Holds items that have the index's sort attribute. */
function newLSI(schema: TableSchema, lsi: LSISchema): RowIndex {
  return new RowIndex(schema.hashKey.name, lsi.sortKey.name, item =>
    item[lsi.sortKey.name] ? projectForLSI(schema, lsi, item) : undefined);
}

function approximateBytes(index: RowIndex | undefined): number {
  let total = 0;
  for (const item of index?.items() ?? []) total += JSON.stringify(item).length;
  return total;
}

/**
 * Project item according to GSI projection type.
 * - ALL: return entire item
 * - KEYS_ONLY: return only base table PK + GSI keys
 * - INCLUDE: return keys + specified nonKeyAttributes
 */
export function projectForGSI(schema: TableSchema, gsi: GSISchema, item: Item): Item {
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

/**
 * Project an item for storage in an LSI per the LSI's projection spec.
 * Follows the GSI projection rules: ALL = full item; KEYS_ONLY = base
 * keys + LSI sort key; INCLUDE = keys + listed non-key attrs.
 */
export function projectForLSI(schema: TableSchema, lsi: LSISchema, item: Item): Item {
  if (lsi.projection.type === 'ALL') return { ...item };

  const projected: Item = {};
  if (item[schema.hashKey.name]) projected[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey && item[schema.sortKey.name]) {
    projected[schema.sortKey.name] = item[schema.sortKey.name];
  }
  if (item[lsi.sortKey.name]) projected[lsi.sortKey.name] = item[lsi.sortKey.name];

  if (lsi.projection.type === 'INCLUDE' && lsi.projection.nonKeyAttributes) {
    for (const attr of lsi.projection.nonKeyAttributes) {
      if (item[attr]) projected[attr] = item[attr];
    }
  }
  return projected;
}
