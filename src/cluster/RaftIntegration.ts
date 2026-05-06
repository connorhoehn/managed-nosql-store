/**
 * Raft integration for strong consistency (D2 requirement).
 *
 * Each partition group runs a Raft consensus group for linearizable writes
 * and consistent reads.
 */

import { RaftStateMachineBase, MultiRaftCoordinator, RaftGroup } from 'distributed-core';
import type { DurableItemStore } from '../store/DurableItemStore';
import type { Item, Key } from '../types';

/**
 * State machine commands for Raft consensus.
 */
export type RaftCommand =
  | { type: 'PUT'; tableName: string; item: Item }
  | { type: 'DELETE'; tableName: string; key: Key }
  | { type: 'CREATE_TABLE'; schema: any }
  | { type: 'DELETE_TABLE'; tableName: string };

/**
 * DynamoDB state machine for Raft.
 * Applies committed commands to the local DurableItemStore.
 */
export class DynamoDBStateMachine extends RaftStateMachineBase<RaftCommand, Item | undefined> {
  private store: DurableItemStore;

  constructor(store: DurableItemStore) {
    super();
    this.store = store;
  }

  async apply(command: RaftCommand): Promise<Item | undefined> {
    switch (command.type) {
      case 'PUT':
        return await this.store.put(command.tableName, command.item);

      case 'DELETE':
        return await this.store.delete(command.tableName, command.key);

      case 'CREATE_TABLE':
        await this.store.createTable(command.schema);
        return undefined;

      case 'DELETE_TABLE':
        await this.store.deleteTable(command.tableName);
        return undefined;

      default:
        throw new Error(`Unknown command type: ${(command as any).type}`);
    }
  }

  async snapshot(): Promise<Uint8Array> {
    // Snapshot current state (simplified - just metadata)
    const tables = this.store.listTables();
    const schemas = tables.map(t => this.store.describeTable(t));
    return new TextEncoder().encode(JSON.stringify({ schemas }));
  }

  async restore(snapshot: Uint8Array): Promise<void> {
    // Restore from snapshot (simplified)
    const data = JSON.parse(new TextDecoder().decode(snapshot));
    // In production, restore full table data from snapshot
    // For now, just verify schemas
    console.log('[Raft] Restored snapshot with', data.schemas?.length, 'tables');
  }
}

/**
 * Raft-backed operations layer.
 * Wraps DurableItemStore with Raft consensus for linearizable writes.
 */
export class RaftBackedStore {
  private store: DurableItemStore;
  private raftCoordinator: MultiRaftCoordinator;
  private partitionGroup: RaftGroup;

  constructor(store: DurableItemStore, nodeId: string, peers: string[]) {
    this.store = store;

    // Create state machine
    const stateMachine = new DynamoDBStateMachine(store);

    // Initialize MultiRaftCoordinator for managing partition groups
    this.raftCoordinator = new MultiRaftCoordinator({
      nodeId,
      dataDir: `./data/raft/${nodeId}`,
    });

    // Create single partition group (partition-0)
    // In production, create multiple groups for different partition ranges
    this.partitionGroup = this.raftCoordinator.createGroup({
      groupId: 'partition-0',
      members: [nodeId, ...peers],
      stateMachine,
    });
  }

  async start(): Promise<void> {
    await this.raftCoordinator.start();
    console.log('[Raft] Started with group:', this.partitionGroup.getGroupId());
  }

  async stop(): Promise<void> {
    await this.raftCoordinator.stop();
  }

  /**
   * Linearizable write via Raft propose.
   */
  async put(tableName: string, item: Item): Promise<Item | undefined> {
    const command: RaftCommand = { type: 'PUT', tableName, item };
    return await this.partitionGroup.propose(command);
  }

  /**
   * Linearizable delete via Raft propose.
   */
  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    const command: RaftCommand = { type: 'DELETE', tableName, key };
    return await this.partitionGroup.propose(command);
  }

  /**
   * Linearizable read via Raft readIndex.
   * Ensures read sees all committed writes.
   */
  async get(tableName: string, key: Key, consistentRead: boolean = true): Promise<Item | undefined> {
    if (consistentRead) {
      // Wait for readIndex to ensure we're reading committed state
      await this.partitionGroup.readIndex();
    }

    // Read from local store (now guaranteed to be up-to-date)
    return await this.store.get(tableName, key);
  }

  /**
   * Eventually consistent read (no Raft overhead).
   * Serves from local replica without waiting for leader.
   */
  async getEventuallyConsistent(tableName: string, key: Key): Promise<Item | undefined> {
    return await this.store.get(tableName, key);
  }

  /**
   * Check if this node is the leader.
   */
  isLeader(): boolean {
    return this.partitionGroup.isLeader();
  }

  /**
   * Get current leader ID.
   */
  getLeaderId(): string | null {
    return this.partitionGroup.getLeaderId();
  }
}
