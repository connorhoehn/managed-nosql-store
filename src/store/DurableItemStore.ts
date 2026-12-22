import { AttributeValue, GSISchema, Item, Key, TableSchema, KeyDefinition, ProjectionType } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';
import { MemoryKVStore } from 'distributed-core/persistence';
import { WALWriterImpl } from 'distributed-core';
import { InMemoryChangeFeed } from 'distributed-core/cluster';
import type { KVStore } from 'distributed-core/persistence';
import type { EntityUpdate } from 'distributed-core';
import type { ChangeFeed } from 'distributed-core/cluster';
import { mkdir } from 'fs/promises';
import {
  logAfter,
  readSnapshot,
  removeLeftovers,
  replayLog,
  syncDir,
  writeSnapshot,
} from './durableFiles';

/**
 * Durable ItemStore backed by distributed-core KVStore + WAL.
 *
 * Architecture:
 * - Each table gets its own KVStore instance (per-table partitioning)
 * - Composite key format: `${tableName}:${hashKey}[#${sortKey}]` (string-serialized)
 * - WAL logs all mutations for crash recovery; by default each mutation is
 *   fsynced before it resolves (`syncOnCommit`, see DurableItemStoreOptions)
 * - Once the log has grown enough it is replaced by a snapshot of the current
 *   state and an empty log (`compact`), so disk use and start-up time follow
 *   the data held, not the number of writes ever made. See durableFiles.ts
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
  /**
   * Compact once the log holds this many records or bytes, and at least as
   * many as the last snapshot (so a large store is not rewritten for a few
   * writes). Writes wait while the snapshot is written; reads do not.
   * Defaults: 50,000 records, 64 MiB.
   */
  compactAtRecords?: number;
  compactAtBytes?: number;
}

/** A line of the snapshot: a table, followed by its items. */
type SnapshotRecord = { table: TableSchema } | { key: string; item: Item };

/** WALWriterImpl cannot open a much longer log: it spreads it into one function call. */
const MAX_RECORDS_TO_REOPEN = 100_000;
/** Rough size of a log record beyond the mutation itself. */
const RECORD_OVERHEAD = 300;

export class DurableItemStore {
  private tables = new Map<string, TableData>();
  /** Last write in progress per row, see writeRow(). */
  private pendingWrites = new Map<string, Promise<void>>();
  /** Set while exclusively() holds back every write. */
  private exclusiveRun: Promise<void> | undefined;
  private walWriter: WALWriterImpl | undefined;
  private log = '';
  private logSize = { records: 0, bytes: 0 };
  private snapshotSize = { records: 0, bytes: 0 };
  /** After a failed compaction, the log length at which to try again. */
  private retryAtRecords = 0;
  /**
   * An append failed, so the log may end in half a record or hold a write that
   * was reported as failed. It is replaced before the next write.
   */
  private logDamaged = false;
  private dataDir: string;
  private readonly syncIntervalMs: number;
  private readonly compactAt: { records: number; bytes: number };
  private started = false;
  /** See DurableItemStoreOptions.syncOnCommit. */
  readonly syncOnCommit: boolean;

  constructor(dataDir: string = './data/managed-nosql-store', options: DurableItemStoreOptions = {}) {
    this.dataDir = dataDir;
    this.syncOnCommit = options.syncOnCommit ?? true;
    this.syncIntervalMs = options.syncIntervalMs ?? 1000;
    this.compactAt = {
      records: options.compactAtRecords ?? 50_000,
      bytes: options.compactAtBytes ?? 64 * 1024 * 1024,
    };
  }

  async start(): Promise<void> {
    if (this.started) return;

    await mkdir(this.dataDir, { recursive: true });
    this.tables.clear();
    let table = '';
    const { log, ...snapshotSize } = await readSnapshot<SnapshotRecord>(this.dataDir, async record => {
      if ('table' in record) {
        table = record.table.tableName;
        await this.applySchema(record.table);
      } else {
        await this.applyPut(this.getTable(table), record.key, record.item);
      }
    });
    this.log = log;
    this.snapshotSize = snapshotSize;
    this.logSize = await replayLog<WALEntry>(this.dataDir, log, entry => this.replay(entry));
    this.logDamaged = false;
    await syncDir(this.dataDir); // the snapshot just read must outlive the log it replaced
    await removeLeftovers(this.dataDir, log);

    if (this.compactionDue() || this.logSize.records > MAX_RECORDS_TO_REOPEN) {
      await this.switchLog().catch(err => this.compactionFailed(err));
    }
    if (!this.walWriter) {
      this.walWriter = await this.openLog(log);
      if (this.syncOnCommit) await syncDir(this.dataDir);
    }

    this.started = true;
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    await this.exclusively(async () => {
      if (!this.started) return;
      this.started = false;
      const writer = this.walWriter;
      this.walWriter = undefined;
      await writer?.close(); // syncs first
    }, false);
  }

  private async openLog(log: string): Promise<WALWriterImpl> {
    const writer = new WALWriterImpl({
      filePath: `${this.dataDir}/${log}`,
      maxFileSize: 100 * 1024 * 1024, // 100MB
      // With sync-on-commit every mutation fsyncs itself, so the timer is
      // off (0 disables it). Otherwise the timer bounds the loss window.
      syncInterval: this.syncOnCommit ? 0 : this.syncIntervalMs,
      checksumEnabled: true,
    });
    await writer.initialize();
    return writer;
  }

  private async replay(entry: WALEntry): Promise<void> {
    const td = this.tables.get(entry.tableName);
    switch (entry.op) {
      case 'CREATE_TABLE':
        if (entry.schema) await this.applySchema(entry.schema);
        break;
      case 'DELETE_TABLE':
        this.tables.delete(entry.tableName);
        break;
      case 'PUT':
        if (td && entry.key && entry.item) await this.applyPut(td, entry.key, entry.item);
        break;
      case 'DELETE':
        if (td && entry.key) await this.applyDelete(td, entry.key);
        break;
    }
  }

  /**
   * Replace the log by a snapshot of the current state. Runs by itself when
   * the log has grown enough (see DurableItemStoreOptions.compactAtRecords).
   */
  async compact(): Promise<void> {
    await this.exclusively(() => this.switchLog());
  }

  private compactionDue(): boolean {
    const { records, bytes } = this.logSize;
    return records >= this.retryAtRecords && (
      records >= Math.max(this.compactAt.records, this.snapshotSize.records) ||
      bytes >= Math.max(this.compactAt.bytes, this.snapshotSize.bytes)
    );
  }

  private compactionFailed(err: unknown): void {
    this.retryAtRecords = this.logSize.records + Math.ceil(this.compactAt.records / 10);
    console.warn('[DurableItemStore] compaction failed, keeping the current log:', err);
  }

  /** Only while no write is in progress. On failure the current log stays in use. */
  private async switchLog(): Promise<void> {
    const nextLog = logAfter(this.log);
    // Open the new log first: once the snapshot has its name there is no way back.
    const next = await this.openLog(nextLog);
    try {
      this.snapshotSize = await writeSnapshot(this.dataDir, nextLog, this.snapshotRecords());
    } catch (err) {
      await next.close().catch(() => undefined);
      throw err;
    }
    const previous = this.walWriter;
    this.walWriter = next;
    this.log = nextLog;
    this.logSize = { records: 0, bytes: 0 };
    this.retryAtRecords = 0;
    this.logDamaged = false;

    const switched = await syncDir(this.dataDir);
    await previous?.close().catch(() => undefined);
    // Best effort: start() removes what is left.
    if (switched) await removeLeftovers(this.dataDir, nextLog).catch(() => undefined);
  }

  private async *snapshotRecords(): AsyncGenerator<SnapshotRecord> {
    for (const td of this.tables.values()) {
      yield { table: td.schema };
      for await (const { key, value } of td.store.scan({})) yield { key, item: value };
    }
  }

  /**
   * Run writes to one row one after the other. A write is logged before it is
   * applied, so without this two writes could be applied in another order than
   * they were logged, or miss each other's index entries.
   */
  private async writeRow<T>(
    tableName: string,
    key: Key,
    write: (td: TableData, rowKey: string) => Promise<T>,
  ): Promise<T> {
    while (this.exclusiveRun || this.logDamaged) {
      if (this.exclusiveRun) await this.exclusiveRun;
      else await this.exclusively(async () => undefined); // repairs the log
    }
    if (!this.started) throw new Error('DurableItemStore is not started');
    // No await from here until the write is registered in pendingWrites.
    const td = this.getTable(tableName);
    const rowKey = keyString(td.schema, key);
    const id = `${tableName}:${rowKey}`;
    const current = (this.pendingWrites.get(id) ?? Promise.resolve()).then(() => write(td, rowKey));
    const settled = current.then(() => undefined, () => undefined);
    this.pendingWrites.set(id, settled);
    try {
      return await current;
    } finally {
      if (this.pendingWrites.get(id) === settled) this.pendingWrites.delete(id);
      if (this.compactionDue() && !this.exclusiveRun) this.compact().catch(err => this.compactionFailed(err));
    }
  }

  /** Run `work` with no other write in progress; writes that arrive meanwhile wait. */
  private async exclusively<T>(work: () => Promise<T>, needsLog = true): Promise<T> {
    while (this.exclusiveRun) await this.exclusiveRun;
    const run = Promise.all(this.pendingWrites.values()).then(async () => {
      if (needsLog && !this.started) throw new Error('DurableItemStore is not started');
      if (needsLog && this.logDamaged) await this.switchLog();
      return work();
    });
    const done = (): void => { this.exclusiveRun = undefined; };
    this.exclusiveRun = run.then(done, done);
    return run;
  }

  private async logWAL(entry: WALEntry): Promise<void> {
    const update: EntityUpdate = {
      entityId: `${entry.tableName}:${entry.key ?? 'meta'}`,
      version: 1,
      timestamp: entry.timestamp,
      operation: 'UPDATE',
      metadata: entry, // Store our WAL entry in metadata
    };
    try {
      await this.walWriter!.append(update);
      // The append has reached the kernel; fsync it before the caller is
      // acknowledged. One fsync covers this entry and any appended before it.
      if (this.syncOnCommit) await this.walWriter!.sync();
    } catch (err) {
      this.logDamaged = true;
      throw err;
    }
    // Another append failed meanwhile: this record may sit on the same line as half of that one.
    if (this.logDamaged) throw new Error('DurableItemStore log is damaged by a failed write; retry');
    this.logSize.records++;
    this.logSize.bytes += JSON.stringify(entry).length + RECORD_OVERHEAD;
  }

  /**
   * Create the table, or bring an existing one to `schema`: indexes that are
   * gone are dropped, new ones are filled from the items. Used for live
   * changes and for replaying them from the log.
   */
  private async applySchema(schema: TableSchema): Promise<void> {
    const existing = this.tables.get(schema.tableName);
    const td: TableData = {
      schema,
      store: existing?.store ?? newOrderedStore(),
      changeFeed: existing?.changeFeed ?? new InMemoryChangeFeed<string, Item>(schema.tableName, {
        capacity: 10000, // Configurable buffer size
      }),
      gsiStores: new Map(),
    };
    for (const gsi of schema.gsis ?? []) {
      const before = existing?.schema.gsis?.find(g => g.indexName === gsi.indexName);
      const unchanged = before && JSON.stringify(before) === JSON.stringify(gsi);
      let index = unchanged ? existing!.gsiStores.get(gsi.indexName) : undefined;
      if (!index) {
        index = newOrderedStore();
        for await (const { key, value } of td.store.scan({})) {
          const indexKey = gsiKeyOrNone(schema, gsi, value, key);
          if (indexKey !== undefined) await index.put(indexKey, projectForGSI(schema, gsi, value));
        }
      }
      td.gsiStores.set(gsi.indexName, index);
    }
    this.tables.set(schema.tableName, td);
  }

  /** Store an item and update every index. Returns the item it replaces. */
  private async applyPut(td: TableData, rowKey: string, item: Item): Promise<Item | undefined> {
    const old = await td.store.get(rowKey);
    await td.store.put(rowKey, { ...item });
    for (const gsi of td.schema.gsis ?? []) {
      const index = td.gsiStores.get(gsi.indexName)!;
      const oldKey = old && gsiKeyOrNone(td.schema, gsi, old, rowKey);
      const newKey = gsiKeyOrNone(td.schema, gsi, item, rowKey);
      if (oldKey !== undefined && oldKey !== newKey) await index.delete(oldKey);
      if (newKey !== undefined) await index.put(newKey, projectForGSI(td.schema, gsi, item));
    }
    return old;
  }

  /** Remove an item from the table and every index. Returns the item. */
  private async applyDelete(td: TableData, rowKey: string): Promise<Item | undefined> {
    const old = await td.store.get(rowKey);
    await td.store.delete(rowKey);
    for (const gsi of (old && td.schema.gsis) ?? []) {
      const indexKey = gsiKeyOrNone(td.schema, gsi, old!, rowKey);
      if (indexKey !== undefined) await td.gsiStores.get(gsi.indexName)!.delete(indexKey);
    }
    return old;
  }

  async createTable(schema: TableSchema): Promise<void> {
    await this.exclusively(async () => {
      if (this.tables.has(schema.tableName)) {
        throw new ResourceInUseException(schema.tableName);
      }

      await this.logWAL({
        op: 'CREATE_TABLE',
        tableName: schema.tableName,
        schema,
        timestamp: Date.now(),
      });

      await this.applySchema(schema);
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
    await this.exclusively(async () => {
      const current = this.getTable(tableName).schema;
      const kept = (current.gsis ?? []).filter(g => !updates.removeGSIs?.includes(g.indexName));
      const schema: TableSchema = { ...current, gsis: [...kept, ...(updates.addGSIs ?? [])] };
      await this.logWAL({
        op: 'CREATE_TABLE', // Reuse CREATE_TABLE op for schema updates
        tableName,
        schema,
        timestamp: Date.now(),
      });
      await this.applySchema(schema);
    });
  }

  async deleteTable(tableName: string): Promise<void> {
    await this.exclusively(async () => {
      this.requireTable(tableName);
      await this.logWAL({ op: 'DELETE_TABLE', tableName, timestamp: Date.now() });
      this.tables.delete(tableName);
    });
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  async put(tableName: string, item: Item): Promise<Item | undefined> {
    return this.writeRow(tableName, item as Key, async (td, k) => {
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

      const old = await this.applyPut(td, k, item);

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
    return this.writeRow(tableName, key, async (td, k) => {
      const timestamp = Date.now();

      await this.logWAL({
        op: 'DELETE',
        tableName,
        key: k,
        timestamp,
      });

      const old = await this.applyDelete(td, k);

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

/** Ordered by key string. */
function newOrderedStore(): KVStore<string, Item> {
  return new MemoryKVStore<string, Item>({ compare: (a, b) => a.localeCompare(b) });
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

/** Key of an item in an index, or undefined if the item has no value for the index's hash key. */
function gsiKeyOrNone(schema: TableSchema, gsi: GSISchema, item: Item, basePK: string): string | undefined {
  return item[gsi.hashKey.name] ? buildGSIKey(schema, gsi, item, basePK) : undefined;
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
