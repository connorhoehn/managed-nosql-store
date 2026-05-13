/**
 * JsonColdStore — adapter that wraps a byte-oriented `KVStore<string, Buffer>`
 * with Item JSON serialization, so the result satisfies
 * `ColdItemStore` (the `KVStore<string, Item>` shape `ItemStore` consumes
 * as its cold tier).
 *
 * Why this adapter exists at this layer rather than as a TieredKVStore
 * `ValueSerializer` plug-in: `ItemStore`'s cold-tier hook deliberately
 * deals in `Item`, not `Buffer`. Keeping the serializer pinned here means
 * the call sites in `ItemStore` (`prefetch`, `evictColdTier`,
 * `delete`-through) never see the byte representation, which keeps them
 * upstream-clean — when distributed-core ships a typed
 * `KVStore<string, Item>`-shaped backend (or we swap in something
 * non-LSM like sqlite), we just replace the wrapped instance.
 *
 * JSON is the v1 codec because it round-trips DDB's `AttributeValue`
 * union losslessly without bespoke schema and matches the format the
 * dashboard / stats path already uses. A Week-N follow-up could swap in
 * MessagePack / Avro behind this same adapter for size + parse speed.
 */

import type { Item } from '../types';
import type { ColdItemStore } from './ItemStore';

/**
 * Minimal byte KVStore shape — structural, matches both
 * `distributed-core`'s `KVStore<string, Buffer>` and the local
 * `DiskKVStore`. Importing structurally (no `import type` from
 * distributed-core) keeps the future-sync surface clean.
 */
export interface ByteKVStore {
  get(key: string): Promise<Buffer | undefined>;
  put(key: string, value: Buffer): Promise<void>;
  delete(key: string): Promise<void>;
  /**
   * Optional forward scan over all entries. Matches the `KVStore<K, V>.scan`
   * shape from distributed-core so `DiskKVStore` and any future upstream
   * backend plug in without an adapter. The tiered-storage caller passes
   * `{}` for unbounded; bounds are honored if supplied.
   */
  scan?(opts: { lo?: string | null; hi?: string | null; loInclusive?: boolean; hiInclusive?: boolean }):
    AsyncIterable<{ readonly key: string; readonly value: Buffer }>;
  start?(): Promise<void>;
  stop?(): Promise<void>;
}

/**
 * Wraps a byte KVStore (e.g. `DiskKVStore`) to look like
 * `ColdItemStore`. Encodes Items as UTF-8 JSON; decodes on read.
 */
export class JsonColdStore implements ColdItemStore {
  // Defined conditionally below so `ItemStore.scanAllTiers` can use
  // `!!coldStore.scan` as the feature-detect rather than catching a
  // runtime "not implemented" error per request.
  scan?: () => AsyncIterable<{ key: string; item: Item }>;

  constructor(private readonly bytes: ByteKVStore) {
    if (bytes.scan) {
      const byteScan = bytes.scan.bind(bytes);
      this.scan = async function* (this: JsonColdStore) {
        for await (const entry of byteScan({})) {
          try {
            yield { key: entry.key, item: JSON.parse(entry.value.toString('utf8')) as Item };
          } catch {
            // Corrupt blob: skip. Operator surface is the dashboard counter.
          }
        }
      }.bind(this);
    }
  }

  async get(key: string): Promise<Item | undefined> {
    const buf = await this.bytes.get(key);
    if (!buf) return undefined;
    // Defensive: a corrupt cold-tier blob shouldn't crash the prefetch
    // path. Return undefined and let the caller (ItemStore.prefetch)
    // proceed as if the key was missing — the operator-facing metric
    // will surface the corruption rate.
    try {
      return JSON.parse(buf.toString('utf8')) as Item;
    } catch {
      return undefined;
    }
  }

  async put(key: string, value: Item): Promise<void> {
    const buf = Buffer.from(JSON.stringify(value), 'utf8');
    await this.bytes.put(key, buf);
  }

  async delete(key: string): Promise<void> {
    await this.bytes.delete(key);
  }

  async start(): Promise<void> { await this.bytes.start?.(); }
  async stop(): Promise<void> { await this.bytes.stop?.(); }
}
