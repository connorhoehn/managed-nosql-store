/**
 * DynamoDB Raft State Machine — applies DynamoDB commands from the Raft log
 * to a local DurableItemStore.
 *
 * This is the bridge between distributed-core's Raft consensus engine and
 * managed-nosql-store's storage layer. Each committed log entry contains a
 * DynamoDB operation that is deterministically applied to the local store.
 */

import { RaftStateMachineBase } from 'distributed-core';
import type { RaftLogEntry, RaftClusterConfig } from 'distributed-core';
import type { Item, Key, TableSchema } from '../../types';
import { ItemStore } from '../../store/ItemStore';
import { putItem } from '../../operations/put-item';
import { deleteItem } from '../../operations/delete-item';
import { createTable, CreateTableInput } from '../../operations/create-table';

/**
 * Commands that can be proposed through the Raft log.
 */
export type DynamoCommand =
  | { type: 'put'; tableName: string; item: Item }
  | { type: 'delete'; tableName: string; key: Key }
  | { type: 'create-table'; input: CreateTableInput }
  | { type: 'delete-table'; tableName: string };

/**
 * Result of applying a command.
 */
export type DynamoCommandResult =
  | { type: 'put'; previousItem?: Item }
  | { type: 'delete'; previousItem?: Item }
  | { type: 'create-table' }
  | { type: 'delete-table' };

/**
 * Snapshot state for the DynamoDB state machine.
 */
export interface DynamoSnapshotState {
  tables: Array<{
    schema: TableSchema;
    items: Array<{ key: string; item: Item }>;
  }>;
}

/**
 * The Raft state machine for DynamoDB operations. Extends distributed-core's
 * RaftStateMachineBase to handle built-in Raft commands (noop, config-change)
 * automatically while routing DynamoDB commands through the local ItemStore.
 */
export class DynamoStateMachine extends RaftStateMachineBase<DynamoCommand, DynamoCommandResult> {
  private readonly store: ItemStore;

  constructor(clusterConfig: RaftClusterConfig) {
    super(clusterConfig);
    this.store = new ItemStore();
  }

  // ─── Entity-level stubs ─────────────────────────────────────────────────
  // The RaftEntityRegistry calls these methods on the state machine when nodes
  // join/leave the cluster. Our custom state machine doesn't use entities,
  // so we provide no-op stubs to prevent runtime errors.

  getEntity(_id: string): null { return null; }
  getEntityHost(_id: string): null { return null; }
  getAllKnownEntities(): any[] { return []; }
  getLocalEntities(): any[] { return []; }
  getEntitiesByNode(_nodeId: string): any[] { return []; }
  getEntitiesByPrefix(_prefix: string): any[] { return []; }

  /**
   * Get the underlying ItemStore for direct reads.
   */
  getStore(): ItemStore {
    return this.store;
  }

  /**
   * Apply a DynamoDB command to the local store. Called by the Raft engine
   * when a log entry is committed. Must be deterministic.
   */
  protected applyCommand(command: DynamoCommand, _entry: RaftLogEntry<DynamoCommand>): DynamoCommandResult {
    switch (command.type) {
      case 'put': {
        const result = putItem(this.store, {
          tableName: command.tableName,
          item: command.item,
          returnValues: 'ALL_OLD',
        });
        return { type: 'put', previousItem: result?.attributes };
      }

      case 'delete': {
        const result = deleteItem(this.store, {
          tableName: command.tableName,
          key: command.key,
          returnValues: 'ALL_OLD',
        });
        return { type: 'delete', previousItem: result?.attributes };
      }

      case 'create-table': {
        try {
          createTable(this.store, command.input);
        } catch (err: any) {
          // Table already exists — idempotent (replay safety)
          if (err?.name !== 'ResourceInUseException') throw err;
        }
        return { type: 'create-table' };
      }

      case 'delete-table': {
        try {
          this.store.deleteTable(command.tableName);
        } catch (err: any) {
          // Table not found — idempotent (replay safety)
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'delete-table' };
      }

      default:
        throw new Error(`Unknown DynamoCommand type: ${(command as any).type}`);
    }
  }

  /**
   * Export the full store state as a snapshot.
   */
  protected exportUserState(): DynamoSnapshotState {
    const tables: DynamoSnapshotState['tables'] = [];

    for (const tableName of this.store.listTables()) {
      const schema = this.store.getSchema(tableName);
      const items = this.store.scan(tableName).map(item => {
        const key = JSON.stringify(item);
        return { key, item };
      });
      tables.push({ schema, items });
    }

    return { tables };
  }

  /**
   * Import state from a snapshot, replacing all local data.
   */
  protected importUserState(state: unknown): void {
    const snap = state as DynamoSnapshotState;
    if (!snap || !snap.tables) return;

    // Clear existing tables
    for (const tableName of this.store.listTables()) {
      this.store.deleteTable(tableName);
    }

    // Recreate tables and items from snapshot
    for (const tableData of snap.tables) {
      // Convert TableSchema GSI format to CreateTableInput format
      const gsis = (tableData.schema.gsis ?? []).map(g => ({
        indexName: g.indexName,
        hashKey: g.hashKey,
        sortKey: g.sortKey,
        projection: g.projection.type === 'INCLUDE'
          ? { INCLUDE: g.projection.nonKeyAttributes ?? [] } as const
          : g.projection.type as 'ALL' | 'KEYS_ONLY',
      }));
      const lsis = (tableData.schema.lsis ?? []).map(l => ({
        indexName: l.indexName,
        sortKey: l.sortKey,
        projection: l.projection.type === 'INCLUDE'
          ? { INCLUDE: l.projection.nonKeyAttributes ?? [] } as const
          : l.projection.type as 'ALL' | 'KEYS_ONLY',
      }));

      createTable(this.store, {
        tableName: tableData.schema.tableName,
        hashKey: tableData.schema.hashKey,
        sortKey: tableData.schema.sortKey,
        gsis,
        lsis,
      });

      for (const { item } of tableData.items) {
        putItem(this.store, { tableName: tableData.schema.tableName, item });
      }
    }
  }
}
