import { InMemoryTTLStore } from 'distributed-core';
import { ItemStore, WriteObserver } from '../store/ItemStore';
import { Item, Key, TableSchema } from '../types';
import type { StoreMetrics } from '../metrics/StoreMetrics';


export interface TTLSweeperConfig {
  sweepIntervalMs: number; // Default 5 minutes = 300000ms
  onItemExpired?: (tableName: string, item: Item) => void; // Hook for stream events
  /**
   * Sweep gate. Returns true when the sweeper is allowed to delete this
   * tick. Used in clustered mode to gate the sweeper to the Raft leader —
   * followers maintain the index via the WriteObserver but skip the
   * delete phase so we don't get N concurrent deletion attempts.
   *
   * When omitted the sweeper always runs (standalone mode default).
   */
  shouldSweep?: () => boolean;
  /**
   * Custom deletion routine. When set, the sweeper invokes this instead
   * of `store.delete()` for each expired item. The clustered TTL path
   * passes a callback that proposes the delete through Raft (with
   * `deletedBy: 'ttl'`) so every replica's REMOVE stream event is
   * identical. The callback may be async; the sweeper awaits it.
   *
   * When omitted the sweeper calls `store.delete(table, key, {deletedBy:'ttl'})`
   * directly (standalone behavior).
   */
  deleteFn?: (tableName: string, key: Key) => void | Promise<void>;
  /**
   * Optional metrics sink. When provided, each sweep tick records cycle
   * count and eviction count via `metrics.recordTtlSweepCycle()`.
   */
  metrics?: StoreMetrics;
}

/**
 * TTLSweeper — DynamoDB-style time-to-live evictor.
 *
 * Composes distributed-core's `InMemoryTTLStore` (sorted-by-expiry index,
 * O(log N + k) `expiredKeys`) with a sweep loop tailored to managed-nosql-store:
 *
 *   - The library's `TTLSweeper.sweep()` is async; this wrapper exposes a
 *     synchronous `sweepNow()` because callers (and tests) require synchronous
 *     post-conditions. We reuse the library's TTL index (the expensive part)
 *     and run the loop ourselves.
 *
 *   - Cached items + GSI entries are removed via `ItemStore.delete`, which
 *     already handles GSI cleanup AND emits the REMOVE stream event with
 *     the OldImage. The optional `onItemExpired` callback fires per item
 *     after deletion (used by tests and stream-bridge consumers).
 *
 *   - Index is maintained incrementally via a `WriteObserver` registered on
 *     the `ItemStore` (so put/delete/overwrite all keep the TTL store in
 *     sync without paying for a scan). Tables that exist BEFORE the sweeper
 *     is constructed are seeded once in `attach()`.
 *
 * Composite key encoding: `tableName::keyString` where `keyString` is the
 * store's internal opaque key encoding. This gives us a single global TTL
 * index across all tables; `tableName::` prefix lets us route on expiry.
 */
export class TTLSweeper {
  private intervalHandle: NodeJS.Timeout | null = null;
  private running = false;
  private attached = false;
  private detach: (() => void) | null = null;
  private readonly index: InMemoryTTLStore<string>;

  constructor(
    private store: ItemStore,
    private config: TTLSweeperConfig
  ) {
    this.index = new InMemoryTTLStore<string>();
    this.attach();
  }

  /**
   * Seed the TTL index from existing items and subscribe to write events.
   * Idempotent — safe to call multiple times. Called from the constructor.
   */
  private attach(): void {
    if (this.attached) return;
    this.attached = true;

    // Seed: walk every table that already has a TTL attribute and index
    // any items with a numeric TTL. This is the only O(n) cost; subsequent
    // writes maintain the index incrementally.
    for (const tableName of this.store.listTables()) {
      const schema = this.store.describeTable(tableName);
      if (!schema.ttlAttribute) continue;
      for (const item of this.store.scan(tableName)) {
        const expiresAtMs = readTtlMs(item, schema.ttlAttribute);
        if (expiresAtMs === null) continue;
        const k = this.store.extractKey(tableName, item);
        const indexKey = makeIndexKey(tableName, encodeKey(schema, k));
        this.index.setTTL(indexKey, { kind: 'absolute', expiresAtMs });
      }
    }

    const observer: WriteObserver = {
      onPut: (tableName, keyString, item) => {
        const schema = this.store.describeTable(tableName);
        if (!schema.ttlAttribute) return;
        const indexKey = makeIndexKey(tableName, keyString);
        const expiresAtMs = readTtlMs(item, schema.ttlAttribute);
        if (expiresAtMs === null) {
          // TTL attribute removed/cleared via overwrite — drop any index entry.
          this.index.clearTTL(indexKey);
        } else {
          this.index.setTTL(indexKey, { kind: 'absolute', expiresAtMs });
        }
      },
      onDelete: (tableName, keyString) => {
        this.index.clearTTL(makeIndexKey(tableName, keyString));
      },
      onTableDeleted: (tableName) => {
        // Best-effort: drop any index entries for the dropped table. The
        // InMemoryTTLStore has no prefix-iterate, so we walk the expired-or-
        // not iterator with `now=Infinity` to enumerate all keys.
        const prefix = tableName + '::';
        const all = Array.from(this.index.expiredKeys(Number.POSITIVE_INFINITY));
        for (const k of all) {
          if (k.startsWith(prefix)) this.index.clearTTL(k);
        }
      },
    };
    this.detach = this.store.addWriteObserver(observer);
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.intervalHandle = setInterval(() => { void this.sweep(); }, this.config.sweepIntervalMs);
  }

  stop(): void {
    if (this.running) {
      this.running = false;
      if (this.intervalHandle) {
        clearInterval(this.intervalHandle);
        this.intervalHandle = null;
      }
    }
    if (this.detach) {
      this.detach();
      this.detach = null;
      this.attached = false;
    }
    // Drop every TTL index entry so the underlying maps/arrays release their
    // strings + records to GC. Without this, a stopped (but still-referenced)
    // sweeper retains O(N) memory proportional to the not-yet-expired items
    // it had indexed — surfaced by `bench:memory` as a ~13MB residual after
    // deleteTable when the sweeper outlives the table (e.g. held in a local
    // until the enclosing scope returns). See parallel/investigate-bench-leak.
    this.clearIndex();
  }

  /**
   * Drop every entry from the TTL index. `InMemoryTTLStore` has no `clear()`
   * primitive, so we enumerate all keys via `expiredKeys(Infinity)` (which
   * yields every indexed key, since everything is "expired" relative to
   * positive infinity) and call `clearTTL` on each.
   */
  private clearIndex(): void {
    const all = Array.from(this.index.expiredKeys(Number.POSITIVE_INFINITY));
    for (const k of all) this.index.clearTTL(k);
  }

  /**
   * Sweep expired items from all TTL-enabled tables.
   *
   * Complexity: O(log N + k) where N is the number of TTL-tracked items and
   * k is the number expired at `now`. The library's `expiredKeys` resolves
   * the cutoff with a binary search and yields only the expired prefix.
   */
  private async sweep(): Promise<void> {
    // Leader-only gate. Followers fall through to nothing — but the
    // index is still being kept warm via the WriteObserver, so when
    // leadership flips the new leader starts sweeping immediately.
    if (this.config.shouldSweep && !this.config.shouldSweep()) return;

    const nowMs = Date.now();
    // Materialize before mutating the store — clearing TTLs while iterating
    // the underlying iterator is undefined behaviour.
    const expired = Array.from(this.index.expiredKeys(nowMs));

    let evictedThisTick = 0;

    for (const indexKey of expired) {
      const parsed = parseIndexKey(indexKey);
      if (!parsed) continue;
      const { tableName, keyString } = parsed;

      // The store may have dropped this table since the entry was indexed.
      let schema: TableSchema;
      try {
        schema = this.store.describeTable(tableName);
      } catch {
        this.index.clearTTL(indexKey);
        continue;
      }

      // Resolve the actual item so we can validate the TTL is still expired
      // (defends against stale index entries — e.g., the user extended the
      // TTL between the index lookup and the sweep) and so we can pass the
      // full pre-image to `onItemExpired`.
      const key = decodeKey(schema, keyString);
      const item = this.store.get(tableName, key);
      if (!item) {
        // Item already gone; tidy the index and move on.
        this.index.clearTTL(indexKey);
        continue;
      }

      // Re-check expiry against the LIVE item (TTL may have been extended).
      if (schema.ttlAttribute) {
        const liveExpiresAtMs = readTtlMs(item, schema.ttlAttribute);
        if (liveExpiresAtMs === null || liveExpiresAtMs > nowMs) {
          // Stale index entry — refresh from live state and skip.
          if (liveExpiresAtMs === null) {
            this.index.clearTTL(indexKey);
          } else {
            this.index.setTTL(indexKey, { kind: 'absolute', expiresAtMs: liveExpiresAtMs });
          }
          continue;
        }
      }

      // Delete path: clustered TTL passes a deleteFn that proposes through
      // Raft so every replica's REMOVE stream event is identical. Standalone
      // calls `store.delete` directly. Either way the resulting WriteObserver
      // clears the TTL index entry on every node.
      if (this.config.deleteFn) {
        try {
          await this.config.deleteFn(tableName, key);
        } catch {
          // Best-effort: leadership flip mid-sweep can race; the new
          // leader's sweeper will pick this entry up on the next tick.
          continue;
        }
      } else {
        this.store.delete(tableName, key, { deletedBy: 'ttl' });
      }

      evictedThisTick++;

      if (this.config.onItemExpired) {
        this.config.onItemExpired(tableName, item);
      }
    }

    // Record sweep cycle + evictions for Prometheus alerting.
    this.config.metrics?.recordTtlSweepCycle(evictedThisTick);
  }

  // Manual sweep for testing. Returns a promise so async deleteFn waits.
  async sweepNow(): Promise<void> {
    await this.sweep();
  }
}

/**
 * Read the TTL attribute (Unix epoch seconds, per DynamoDB convention) and
 * convert to absolute milliseconds. Returns null if the attribute is missing
 * or not a parseable numeric value.
 */
function readTtlMs(item: Item, ttlAttr: string): number | null {
  const v = item[ttlAttr];
  if (!v || !('N' in v)) return null;
  const ttlSec = parseInt(v.N, 10);
  if (isNaN(ttlSec)) return null;
  return ttlSec * 1000;
}

function makeIndexKey(tableName: string, keyString: string): string {
  return tableName + '::' + keyString;
}

function parseIndexKey(indexKey: string): { tableName: string; keyString: string } | null {
  const i = indexKey.indexOf('::');
  if (i < 0) return null;
  return { tableName: indexKey.slice(0, i), keyString: indexKey.slice(i + 2) };
}

/**
 * Encode an Item's primary key the same way ItemStore does internally so the
 * resulting string can round-trip through the TTL index back to a Key.
 */
function encodeKey(schema: TableSchema, key: Key): string {
  const parts: unknown[] = [key[schema.hashKey.name]];
  if (schema.sortKey) parts.push(key[schema.sortKey.name]);
  return JSON.stringify(parts);
}

function decodeKey(schema: TableSchema, encoded: string): Key {
  const parts = JSON.parse(encoded) as Array<Item[string]>;
  const key: Key = { [schema.hashKey.name]: parts[0] };
  if (schema.sortKey) key[schema.sortKey.name] = parts[1];
  return key;
}
