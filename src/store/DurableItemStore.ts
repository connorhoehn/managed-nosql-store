import { AttributeValue, Item, Key, TableSchema, KeyDefinition, ProjectionType } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';
import { MemoryKVStore } from 'distributed-core/persistence';
import { WALWriterImpl } from 'distributed-core';
import { InMemoryChangeFeed } from 'distributed-core/cluster';
import type { KVStore } from 'distributed-core/persistence';
import type { EntityUpdate } from 'distributed-core';
import type { ChangeFeed, Mutation } from 'distributed-core/cluster';

/**
 * Durable ItemStore backed by distributed-core KVStore + WAL.
 *
 * Architecture:
 * - Each table gets its own KVStore instance (per-table partitioning)
 * - Composite key format: `${tableName}:${hashKey}[#${sortKey}]` (string-serialized)
 * - WAL logs all mutations for crash recovery; by default each mutation is
 *   fsynced before it resolves (`syncOnCommit`, see DurableItemStoreOptions)
 * - Maintains exact ItemStore interface for drop-in replacement
 */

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

interface TableData {
  schema: TableSchema;
  store: KVStore<string, Item>;
  changeFeed: ChangeFeed<string, Item>;
  gsiStores: Map<string, KVStore<string, Item>>; // indexName -> GSI KVStore
}

type WALOperation = 'PUT' | 'DELETE' | 'CREATE_TABLE' | 'DELETE_TABLE';

interface WALEntry {
  op: WALOperation;
  tableName: string;
  key?: string;
  item?: Item;
  schema?: TableSchema;
  timestamp: number;
}

export interface DurableItemStoreOptions {
  /**
   * fsync the WAL before a mutation resolves. Default: true.
   *
   * On: a write that has resolved is on stable storage, so neither a process
   * crash nor an OS crash or power loss can lose it. Each mutation pays one
   * fsync.
   *
   * Off: the WAL is fsynced every `syncIntervalMs` instead. A process crash
   * still loses nothing (the bytes are already in the kernel's page cache),
   * but an OS crash or power loss can lose every write acknowledged since
   * the last completed fsync: up to `syncIntervalMs` (default 1000 ms) of
   * acknowledged writes, plus any written while that fsync was running.
   * Only turn it off when another layer (for example a Raft log replicated
   * to a quorum) already makes the write durable.
   */
  syncOnCommit?: boolean;
  /** Background fsync interval when `syncOnCommit` is false. Default: 1000 ms. */
  syncIntervalMs?: number;
}

export class DurableItemStore {
  private tables = new Map<string, TableData>();
  /** Last write in progress per row, see inOrder(). */
  private pendingWrites = new Map<string, Promise<void>>();
  private walWriter: WALWriterImpl;
  private dataDir: string;
  private started = false;
  /** See DurableItemStoreOptions.syncOnCommit. */
  readonly syncOnCommit: boolean;

  constructor(dataDir: string = './data/managed-nosql-store', options: DurableItemStoreOptions = {}) {
    this.dataDir = dataDir;
    this.syncOnCommit = options.syncOnCommit ?? true;
    this.walWriter = new WALWriterImpl({
      filePath: `${dataDir}/mutations.wal`,
      maxFileSize: 100 * 1024 * 1024, // 100MB
      // With sync-on-commit every mutation fsyncs itself, so the timer is
      // off (0 disables it). Otherwise the timer bounds the loss window.
      syncInterval: this.syncOnCommit ? 0 : (options.syncIntervalMs ?? 1000),
      checksumEnabled: true,
    });
  }

  async start(): Promise<void> {
    if (this.started) return;

    await this.walWriter.initialize();
    if (this.syncOnCommit) await this.syncDataDir();
    await this.replayWAL();

    this.started = true;
  }

  async stop(): Promise<void> {
    if (!this.started) return;

    await this.walWriter.sync();
    await this.walWriter.close();

    // Stop all table stores
    for (const td of this.tables.values()) {
      if (td.store.stop) await td.store.stop();
    }

    this.started = false;
  }

  private async replayWAL(): Promise<void> {
    // Import WALReader dynamically to avoid circular deps
    const { WALReaderImpl } = await import('distributed-core');
    const reader = new WALReaderImpl(`${this.dataDir}/mutations.wal`);

    const entries = await reader.readAll();

    for (const walEntry of entries) {
      const payload = walEntry.data.metadata as WALEntry;
      if (!payload) continue;

      switch (payload.op) {
        case 'CREATE_TABLE':
          if (payload.schema && !this.tables.has(payload.tableName)) {
            this.createTableInternal(payload.schema);
          }
          break;
        case 'DELETE_TABLE':
          this.tables.delete(payload.tableName);
          break;
        case 'PUT':
          if (payload.key && payload.item) {
            const td = this.tables.get(payload.tableName);
            if (td) await td.store.put(payload.key, payload.item);
          }
          break;
        case 'DELETE':
          if (payload.key) {
            const td = this.tables.get(payload.tableName);
            if (td) await td.store.delete(payload.key);
          }
          break;
      }
    }
  }

  /**
   * Run writes to one row (or one table's creation) one after the other. A
   * write is logged before it is applied, so without this two writes could be
   * applied in another order than they were logged, or miss each other's
   * index entries.
   */
  private async inOrder<T>(id: string, write: () => Promise<T>): Promise<T> {
    const previous = this.pendingWrites.get(id);
    const current = (previous ?? Promise.resolve()).then(write);
    const settled = current.then(() => undefined, () => undefined);
    this.pendingWrites.set(id, settled);
    try {
      return await current;
    } finally {
      if (this.pendingWrites.get(id) === settled) this.pendingWrites.delete(id);
    }
  }

  private async logWAL(entry: WALEntry): Promise<void> {
    const update: EntityUpdate = {
      entityId: `${entry.tableName}:${entry.key ?? 'meta'}`,
      version: 1,
      timestamp: entry.timestamp,
      operation: 'UPDATE',
      metadata: entry, // Store our WAL entry in metadata
    };
    await this.walWriter.append(update);
    // The append has reached the kernel; fsync it before the caller is
    // acknowledged. One fsync covers this entry and any appended before it.
    if (this.syncOnCommit) await this.walWriter.sync();
  }

  /**
   * fsync the data directory so a freshly created WAL file's directory entry
   * survives an OS crash. Best-effort: some filesystems refuse to fsync a
   * directory.
   */
  private async syncDataDir(): Promise<void> {
    const { open } = await import('fs/promises');
    const dir = await open(this.dataDir, 'r').catch(() => null);
    if (!dir) return;
    try {
      await dir.sync();
    } catch {
      // advisory only
    } finally {
      await dir.close().catch(() => undefined);
    }
  }

  private createTableInternal(schema: TableSchema): void {
    // String comparator for composite keys (lexicographic)
    const store = new MemoryKVStore<string, Item>({
      compare: (a, b) => a.localeCompare(b),
    });

    // Create ChangeFeed for this table (streams)
    const changeFeed = new InMemoryChangeFeed<string, Item>(schema.tableName, {
      capacity: 10000, // Configurable buffer size
    });

    // Create KVStore for each GSI
    const gsiStores = new Map<string, KVStore<string, Item>>();
    for (const gsi of schema.gsis ?? []) {
      const gsiStore = new MemoryKVStore<string, Item>({
        compare: (a, b) => a.localeCompare(b),
      });
      gsiStores.set(gsi.indexName, gsiStore);
    }

    this.tables.set(schema.tableName, { schema, store, changeFeed, gsiStores });
  }

  async createTable(schema: TableSchema): Promise<void> {
    await this.inOrder(schema.tableName, async () => {
      if (this.tables.has(schema.tableName)) {
        throw new ResourceInUseException(schema.tableName);
      }

      await this.logWAL({
        op: 'CREATE_TABLE',
        tableName: schema.tableName,
        schema,
        timestamp: Date.now(),
      });

      this.createTableInternal(schema);
    });
  }

  describeTable(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  listTables(): string[] {
    return Array.from(this.tables.keys());
  }

  /**
   * Update table schema - supports adding/removing GSIs (B3 requirement).
   * When adding a GSI, backfills by scanning base table.
   */
  async updateTable(
    tableName: string,
    updates: {
      addGSIs?: Array<{ indexName: string; hashKey: KeyDefinition; sortKey?: KeyDefinition; projection: { type: ProjectionType; nonKeyAttributes?: string[] } }>;
      removeGSIs?: string[]; // index names
    }
  ): Promise<void> {
    const td = this.getTable(tableName);

    const gsis = (td.schema.gsis ?? []).filter(g => !updates.removeGSIs?.includes(g.indexName));
    await this.logWAL({
      op: 'CREATE_TABLE', // Reuse CREATE_TABLE op for schema updates
      tableName,
      schema: { ...td.schema, gsis: [...gsis, ...(updates.addGSIs ?? [])] },
      timestamp: Date.now(),
    });

    // Remove GSIs
    if (updates.removeGSIs) {
      for (const indexName of updates.removeGSIs) {
        td.gsiStores.delete(indexName);
        td.schema.gsis = td.schema.gsis?.filter(g => g.indexName !== indexName);
      }
    }

    // Add GSIs with backfill
    if (updates.addGSIs) {
      for (const gsi of updates.addGSIs) {
        // Create GSI KVStore
        const gsiStore = new MemoryKVStore<string, Item>({
          compare: (a, b) => a.localeCompare(b),
        });
        td.gsiStores.set(gsi.indexName, gsiStore);

        // Add to schema
        if (!td.schema.gsis) td.schema.gsis = [];
        td.schema.gsis.push(gsi);

        // Backfill: scan base table and populate GSI
        for await (const entry of td.store.scan({})) {
          const item = entry.value;
          const basePK = entry.key;

          try {
            const gsiKey = buildGSIKey(td.schema, gsi, item, basePK);
            const projected = projectForGSI(td.schema, gsi, item);
            await gsiStore.put(gsiKey, projected);
          } catch {
            // Item doesn't have GSI key attributes - skip
          }
        }
      }
    }
  }

  async deleteTable(tableName: string): Promise<void> {
    this.requireTable(tableName);

    await this.logWAL({
      op: 'DELETE_TABLE',
      tableName,
      timestamp: Date.now(),
    });

    this.tables.delete(tableName);
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  async put(tableName: string, item: Item): Promise<Item | undefined> {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, item as Key);
    return this.inOrder(`${tableName}:${k}`, async () => {
      const old = await td.store.get(k);
      const timestamp = Date.now();

      // Reject an item without a GSI key before anything is written.
      for (const gsi of td.schema.gsis ?? []) buildGSIKey(td.schema, gsi, item, k);

      // Log first: a write that cannot be made durable must not be readable.
      await this.logWAL({
        op: 'PUT',
        tableName,
        key: k,
        item: { ...item },
        timestamp,
      });

      await td.store.put(k, { ...item });

      // Update all GSIs (B1 requirement)
      for (const gsi of td.schema.gsis ?? []) {
        const gsiStore = td.gsiStores.get(gsi.indexName)!;
        const newGsiKey = buildGSIKey(td.schema, gsi, item, k);

        // If updating existing item, check for GSI key changes
        if (old) {
          try {
            const oldGsiKey = buildGSIKey(td.schema, gsi, old, k);
            if (oldGsiKey !== newGsiKey) {
              // GSI key changed - delete old position
              await gsiStore.delete(oldGsiKey);
            }
          } catch {
            // Old item didn't have GSI key attributes - this is a new GSI entry
          }
        }

        // Put to new position with projection (B2 requirement)
        await gsiStore.put(newGsiKey, projectForGSI(td.schema, gsi, item));
      }

      // Publish to ChangeFeed for DynamoDB Streams
      td.changeFeed.publish({
        type: 'put',
        key: k,
        value: { ...item },
        previousValue: old,
        timestamp,
      });

      return old;
    });
  }

  async get(tableName: string, key: Key): Promise<Item | undefined> {
    const td = this.getTable(tableName);
    return await td.store.get(keyString(td.schema, key));
  }

  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, key);
    return this.inOrder(`${tableName}:${k}`, async () => {
      const old = await td.store.get(k);
      const timestamp = Date.now();

      await this.logWAL({
        op: 'DELETE',
        tableName,
        key: k,
        timestamp,
      });

      await td.store.delete(k);

      // Delete from all GSIs (B1 requirement)
      if (old) {
        for (const gsi of td.schema.gsis ?? []) {
          try {
            const gsiKey = buildGSIKey(td.schema, gsi, old, k);
            const gsiStore = td.gsiStores.get(gsi.indexName)!;
            await gsiStore.delete(gsiKey);
          } catch {
            // Item didn't have GSI key attributes - skip
          }
        }
      }

      // Publish to ChangeFeed for DynamoDB Streams
      td.changeFeed.publish({
        type: 'delete',
        key: k,
        value: undefined,
        previousValue: old,
        timestamp,
      });

      return old;
    });
  }

  async scan(tableName: string): Promise<Item[]> {
    const td = this.getTable(tableName);
    const results: Item[] = [];

    for await (const entry of td.store.scan({})) {
      results.push({ ...entry.value });
    }

    return results;
  }

  /**
   * Returns all items with matching hash key, sorted by sort key string.
   * Uses KVStore range scan with hash key prefix for O(log n) lookup.
   */
  async queryByHashKey(
    tableName: string,
    hashKeyName: string,
    hashKeyValue: AttributeValue
  ): Promise<Item[]> {
    const td = this.getTable(tableName);
    const results: Item[] = [];

    // Build the hash key prefix for range scanning
    const hashKeyStr = JSON.stringify([hashKeyValue]);
    const prefix = hashKeyStr.slice(0, -1); // Remove trailing ']'

    // Range scan: all keys that start with this hash key
    // Keys are formatted as JSON.stringify([hashKey, sortKey?])
    // So for hash key "user-123", we scan ["user-123" to ["user-123"~
    const lo = prefix + (td.schema.sortKey ? ',' : ']'); // Start of range
    const hi = prefix + (td.schema.sortKey ? ']}' : ']~'); // End of range (} comes after all reasonable chars)

    for await (const entry of td.store.scan({ lo, hi, loInclusive: true, hiInclusive: false })) {
      results.push({ ...entry.value });
    }

    return results;
  }

  /**
   * Paginated query by hash key using PaginatedKVStore cursors.
   * Returns items + opaque cursor for O(1) resume.
   */
  async queryByHashKeyPaged(
    tableName: string,
    hashKeyName: string,
    hashKeyValue: AttributeValue,
    options: {
      limit?: number;
      cursor?: string; // Opaque cursor from previous page
      reverse?: boolean;
    } = {}
  ): Promise<{ items: Item[]; nextCursor?: string }> {
    const td = this.getTable(tableName);
    const { limit = 1000, cursor, reverse = false } = options;

    // Build the hash key prefix for range scanning
    const hashKeyStr = JSON.stringify([hashKeyValue]);
    const prefix = hashKeyStr.slice(0, -1); // Remove trailing ']'

    const lo = prefix + (td.schema.sortKey ? ',' : ']');
    const hi = prefix + (td.schema.sortKey ? ']}' : ']~');

    // Cast to PaginatedKVStore (MemoryKVStore implements it)
    const paginatedStore = td.store as any; // Type assertion - MemoryKVStore implements PaginatedKVStore

    const scanMethod = reverse ? 'scanPagedReverse' : 'scanPaged';
    const result = await paginatedStore[scanMethod]({
      lo,
      hi,
      loInclusive: true,
      hiInclusive: false,
      limit,
      cursor: cursor ? { opaque: cursor } : undefined,
    });

    return {
      items: result.entries.map((e: any) => ({ ...e.value })),
      nextCursor: result.nextCursor?.opaque,
    };
  }

  /**
   * Query GSI by hash key with O(log n) complexity (B1 requirement).
   * Returns items with GSI projection applied (B2 requirement).
   */
  async queryGSI(
    tableName: string,
    indexName: string,
    gsiHashKeyValue: AttributeValue,
    options: {
      sortKeyRange?: { lo?: AttributeValue; hi?: AttributeValue };
      limit?: number;
      cursor?: string;
      reverse?: boolean;
    } = {}
  ): Promise<{ items: Item[]; nextCursor?: string }> {
    const td = this.getTable(tableName);
    const gsi = td.schema.gsis?.find(g => g.indexName === indexName);
    if (!gsi) {
      throw new ValidationException(`GSI not found: ${indexName}`);
    }

    const gsiStore = td.gsiStores.get(indexName)!;

    // Build GSI key prefix for range scan
    const prefix = JSON.stringify([gsiHashKeyValue]);
    const prefixWithoutClosing = prefix.slice(0, -1); // Remove trailing ']'

    // Range bounds
    const lo = prefixWithoutClosing + (gsi.sortKey ? ',' : ','); // Start after hash key
    const hi = prefixWithoutClosing + (gsi.sortKey ? ']}' : ']}'); // End before next hash key

    // Use paginated scan
    const paginatedStore = gsiStore as any; // MemoryKVStore implements PaginatedKVStore
    const { limit = 1000, cursor, reverse = false } = options;

    const scanMethod = reverse ? 'scanPagedReverse' : 'scanPaged';
    const result = await paginatedStore[scanMethod]({
      lo,
      hi,
      loInclusive: true,
      hiInclusive: false,
      limit,
      cursor: cursor ? { opaque: cursor } : undefined,
    });

    return {
      items: result.entries.map((e: any) => ({ ...e.value })),
      nextCursor: result.nextCursor?.opaque,
    };
  }

  /**
   * Get the ChangeFeed for a table (for DynamoDB Streams integration).
   */
  getChangeFeed(tableName: string): ChangeFeed<string, Item> {
    return this.getTable(tableName).changeFeed;
  }

  extractKey(tableName: string, item: Item): Key {
    return extractKey(this.getTable(tableName).schema, item);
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
 * Build GSI key from item. Format: JSON.stringify([gsiHashKey, gsiSortKey?, basePK])
 * basePK suffix ensures uniqueness (GSI keys aren't unique in DynamoDB)
 */
function buildGSIKey(schema: TableSchema, gsi: { indexName: string; hashKey: KeyDefinition; sortKey?: KeyDefinition }, item: Item, basePK: string): string {
  const gsiHashKeyValue = item[gsi.hashKey.name];
  if (!gsiHashKeyValue) {
    throw new ValidationException(`GSI ${gsi.indexName}: Missing hash key ${gsi.hashKey.name}`);
  }

  const parts: AttributeValue[] = [gsiHashKeyValue];

  if (gsi.sortKey) {
    const gsiSortKeyValue = item[gsi.sortKey.name];
    if (gsiSortKeyValue) {
      parts.push(gsiSortKeyValue);
    }
  }

  // Append basePK for uniqueness
  parts.push({ S: basePK });

  return JSON.stringify(parts);
}

/**
 * Project item according to GSI projection type (B2 requirement)
 * - ALL: return entire item
 * - KEYS_ONLY: return only base table PK + GSI keys
 * - INCLUDE: return keys + specified nonKeyAttributes
 */
function projectForGSI(schema: TableSchema, gsi: { indexName: string; hashKey: KeyDefinition; sortKey?: KeyDefinition; projection: { type: string; nonKeyAttributes?: string[] } }, item: Item): Item {
  if (gsi.projection.type === 'ALL') {
    return { ...item };
  }

  const projected: Item = {};

  // Always include base table keys
  projected[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey) {
    projected[schema.sortKey.name] = item[schema.sortKey.name];
  }

  // Always include GSI keys
  projected[gsi.hashKey.name] = item[gsi.hashKey.name];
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
