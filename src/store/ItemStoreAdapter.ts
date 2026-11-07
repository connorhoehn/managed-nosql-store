import { AttributeValue, Item, Key, TableSchema } from '../types';
import { DurableItemStore } from './DurableItemStore';
import type { DurableItemStoreOptions } from './DurableItemStore';

/**
 * Synchronous adapter for DurableItemStore.
 *
 * This adapter wraps the async DurableItemStore and provides a synchronous
 * interface for backwards compatibility. Operations are queued and executed
 * async, but the sync methods return immediately with cached results where
 * possible.
 *
 * WARNING: This is a transitional layer. The proper solution is to make
 * all operation handlers async. This adapter exists to minimize disruption
 * during Phase A1 rollout.
 */
export class ItemStoreAdapter {
  private durableStore: DurableItemStore;
  private operationQueue: Promise<unknown> = Promise.resolve();

  constructor(dataDir?: string, options?: DurableItemStoreOptions) {
    this.durableStore = new DurableItemStore(dataDir, options);
  }

  async start(): Promise<void> {
    await this.durableStore.start();
  }

  async stop(): Promise<void> {
    // Wait for all queued operations to complete
    await this.operationQueue;
    await this.durableStore.stop();
  }

  private enqueue<T>(fn: () => Promise<T>): T {
    // This is a hack: we enqueue the async operation but return a placeholder.
    // The operation will complete async, but callers won't see the result.
    // This is only safe because most operations are fire-and-forget in the
    // current sync model.
    const task = this.operationQueue.then(fn).catch(err => {
      // Log but don't throw - preserve sync semantics
      console.error('Async operation failed:', err);
      throw err;
    });
    this.operationQueue = task.then(() => {}).catch(() => {});

    // Return a placeholder - this is the broken part of the adapter
    return undefined as T;
  }

  createTable(schema: TableSchema): void {
    this.enqueue(() => this.durableStore.createTable(schema));
  }

  describeTable(tableName: string): TableSchema {
    return this.durableStore.describeTable(tableName);
  }

  listTables(): string[] {
    return this.durableStore.listTables();
  }

  deleteTable(tableName: string): void {
    this.enqueue(() => this.durableStore.deleteTable(tableName));
  }

  getSchema(tableName: string): TableSchema {
    return this.durableStore.getSchema(tableName);
  }

  put(tableName: string, item: Item): Item | undefined {
    // This is fundamentally broken - we can't return the old value synchronously
    // For now, return undefined and queue the operation
    this.enqueue(() => this.durableStore.put(tableName, item));
    return undefined;
  }

  get(tableName: string, key: Key): Item | undefined {
    // This is also broken - reads can't be sync with async storage
    // For now, return undefined
    // TODO: Implement a sync cache layer
    return undefined;
  }

  delete(tableName: string, key: Key): Item | undefined {
    this.enqueue(() => this.durableStore.delete(tableName, key));
    return undefined;
  }

  scan(tableName: string): Item[] {
    // Broken - can't return sync
    return [];
  }

  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    // Broken - can't return sync
    return [];
  }

  extractKey(tableName: string, item: Item): Key {
    return this.durableStore.extractKey(tableName, item);
  }
}
