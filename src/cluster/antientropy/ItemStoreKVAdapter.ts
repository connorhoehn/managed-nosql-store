/**
 * Adapter that exposes a single table inside an `ItemStore` as a
 * `KVStore<string, Item>` so it can be hashed by the distributed-core
 * `MerkleTree` / synced by `MerkleSyncer`.
 *
 * Keys are the same canonical JSON serialization
 * (`JSON.stringify([hashKey, sortKey?])`) used by `ItemStore` internally.
 *
 * The adapter is intentionally read-mostly. `put` / `delete` MUTATE the
 * underlying ItemStore — this is how the syncer applies repairs. We bypass
 * the streams pipeline for repair writes so we don't double-emit MODIFY
 * records on convergence (the original write already produced one).
 */
import type {
  KVEntry,
  KVSnapshot,
  KVStore,
  ScanOptions,
} from 'distributed-core/persistence';
import type { ItemStore } from '../../store/ItemStore';
import type { AttributeValue, Item, Key, TableSchema } from '../../types';
import { ValidationException } from '../../errors';

/**
 * Re-derive the canonical key string used by `ItemStore.keyString`.
 * Kept here (rather than imported) to avoid coupling to a private helper.
 */
export function itemKeyString(schema: TableSchema, key: Key): string {
  const hv = key[schema.hashKey.name];
  if (!hv) {
    throw new ValidationException(`Missing hash key: ${schema.hashKey.name}`);
  }
  const parts: AttributeValue[] = [hv];
  if (schema.sortKey) {
    const sv = key[schema.sortKey.name];
    if (!sv) {
      throw new ValidationException(`Missing sort key: ${schema.sortKey.name}`);
    }
    parts.push(sv);
  }
  return JSON.stringify(parts);
}

function extractKeyFromItem(schema: TableSchema, item: Item): Key {
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
  return key;
}

export class ItemStoreKVAdapter implements KVStore<string, Item> {
  constructor(
    private readonly store: ItemStore,
    private readonly tableName: string,
  ) {}

  private getSchema(): TableSchema {
    return this.store.describeTable(this.tableName);
  }

  async get(key: string): Promise<Item | undefined> {
    const decoded = await this.decodeKey(key);
    return await this.store.get(this.tableName, decoded);
  }

  async put(key: string, value: Item): Promise<void> {
    // Sanity: caller-provided key MUST agree with the value's key
    // attributes; otherwise the underlying store would silently re-derive.
    // We trust the value's key and ignore the encoded key — the syncer
    // always passes keys it just produced from the same encoding.
    void key;
    await this.store.put(this.tableName, value);
  }

  async delete(key: string): Promise<void> {
    const decoded = await this.decodeKey(key);
    await this.store.delete(this.tableName, decoded);
  }

  async size(): Promise<number> {
    return (await this.store.scan(this.tableName)).length;
  }

  scan(opts: ScanOptions<string>): AsyncIterable<KVEntry<string, Item>> {
    return this.scanInternal(opts, false);
  }

  scanReverse(opts: ScanOptions<string>): AsyncIterable<KVEntry<string, Item>> {
    return this.scanInternal(opts, true);
  }

  async snapshot(): Promise<KVSnapshot<string, Item>> {
    const entries = await this.materializeSorted();
    // Cheap, deterministic checksum: SHA-256 over JSON. The MerkleSyncer
    // doesn't actually call this — it builds its own tree — but the
    // KVStore contract requires it.
    const json = JSON.stringify(entries);
    const checksum = await sha256Hex(json);
    return { entries, checksum };
  }

  async restore(snap: KVSnapshot<string, Item>): Promise<void> {
    // Wipe + reload. Used only by tests / out-of-band recovery; the
    // anti-entropy syncer never calls this.
    const existing = await this.store.scan(this.tableName);
    const schema = await this.getSchema();
    for (const item of existing) {
      await this.store.delete(this.tableName, extractKeyFromItem(schema, item));
    }
    for (const entry of snap.entries) {
      await this.store.put(this.tableName, entry.value);
    }
  }

  // ---- internals ------------------------------------------------------

  private async decodeKey(key: string): Promise<Key> {
    const parts = JSON.parse(key) as AttributeValue[];
    const schema = await this.getSchema();
    const out: Key = { [schema.hashKey.name]: parts[0] };
    if (schema.sortKey && parts.length > 1) {
      out[schema.sortKey.name] = parts[1];
    }
    return out;
  }

  private async materializeSorted(): Promise<KVEntry<string, Item>[]> {
    const schema = await this.getSchema();
    const items = await this.store.scan(this.tableName);
    const entries: KVEntry<string, Item>[] = items.map((item) => ({
      key: itemKeyString(schema, extractKeyFromItem(schema, item)),
      value: item,
    }));
    entries.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return entries;
  }

  private async *scanInternal(
    opts: ScanOptions<string>,
    reverse: boolean,
  ): AsyncIterable<KVEntry<string, Item>> {
    const entries = await this.materializeSorted();
    const ordered = reverse ? entries.slice().reverse() : entries;
    const lo = opts.lo ?? null;
    const hi = opts.hi ?? null;
    const loInclusive = opts.loInclusive ?? true;
    const hiInclusive = opts.hiInclusive ?? false;
    let yielded = 0;
    const limit = opts.limit;

    for (const entry of ordered) {
      if (lo !== null) {
        if (loInclusive ? entry.key < lo : entry.key <= lo) continue;
      }
      if (hi !== null) {
        if (hiInclusive ? entry.key > hi : entry.key >= hi) continue;
      }
      yield entry;
      yielded++;
      if (limit !== undefined && yielded >= limit) return;
    }
  }
}

async function sha256Hex(input: string): Promise<string> {
  // Node has crypto built-in; avoid Web Crypto for sync simplicity.
  const { createHash } = await import('crypto');
  return createHash('sha256').update(input).digest('hex');
}
