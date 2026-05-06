/**
 * Raft integration for strong consistency (D2 requirement).
 *
 * Each partition group runs a Raft consensus group for linearizable writes
 * and consistent reads.
 *
 * NOTE: This module is scaffolding for roadmap item 11 (ClusterManager → real
 * RaftNode). The current `distributed-core` `MultiRaftCoordinator` /
 * `RaftStateMachineBase` API requires additional wiring (Transport,
 * ClusterManager, RaftRpcRouter, applyCommand/exportUserState/importUserState,
 * RaftLogEntry-shaped apply args) that has not yet been integrated here.
 *
 * The class shells preserve the public surface so that follow-up work in
 * roadmap item 11 can implement the bodies without changing call-site
 * signatures. Methods that depend on the (currently un-wired) coordinator
 * throw `Error('not implemented')`. See `docs/handoff/*` for the planned
 * wiring.
 */

import {
  RaftStateMachineBase,
  MultiRaftCoordinator,
  RaftGroup,
} from 'distributed-core';
import type {
  RaftLogEntry,
  RaftClusterConfig,
} from 'distributed-core';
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
 *
 * Subclasses {@link RaftStateMachineBase} which handles built-in commands
 * (`config-change`, `noop`) and snapshot envelopes. We override the abstract
 * hooks `applyCommand`, `exportUserState`, `importUserState`.
 *
 * Note: `applyCommand` is synchronous in the base class (returns `TResult`,
 * not `Promise<TResult>`). Async work against the store is therefore performed
 * fire-and-forget here; a real integration (roadmap item 11) needs a
 * coordinator that awaits per-entry application before advancing
 * `lastAppliedIndex`. We surface that gap by throwing on apply paths that
 * would be observable.
 */
export class DynamoDBStateMachine extends RaftStateMachineBase<
  RaftCommand,
  Item | undefined
> {
  private store: DurableItemStore;

  constructor(store: DurableItemStore, initialConfig: RaftClusterConfig) {
    super(initialConfig);
    this.store = store;
  }

  protected applyCommand(
    _command: RaftCommand,
    _entry: RaftLogEntry<RaftCommand>
  ): Item | undefined {
    // The base class is synchronous (`apply` returns `TResult`). We cannot
    // safely await `this.store.put(...)` here without a coordinator change.
    // Roadmap item 11 will wire an async-friendly state machine.
    throw new Error(
      'DynamoDBStateMachine.applyCommand: not implemented — pending roadmap item 11 (ClusterManager → real RaftNode wiring)'
    );
  }

  protected exportUserState(): unknown {
    // Snapshot current schemas (data snapshot is part of roadmap item 11).
    const tables = this.store.listTables();
    const schemas = tables.map((t) => this.store.describeTable(t));
    return { schemas };
  }

  protected importUserState(state: unknown): void {
    const data = state as { schemas?: unknown[] };
    // In production, restore full table data from snapshot. For now, just
    // log; real restore is part of roadmap item 11.
    console.log(
      '[Raft] Restored snapshot with',
      data?.schemas?.length ?? 0,
      'tables'
    );
  }
}

/**
 * Raft-backed operations layer.
 * Wraps DurableItemStore with Raft consensus for linearizable writes.
 *
 * NOTE: Constructor preserves the original (store, nodeId, peers) signature
 * but coordinator wiring is deferred to roadmap item 11. Calling `start()`
 * throws an explicit "not implemented" error rather than crashing with a
 * confusing TypeError.
 */
export class RaftBackedStore {
  private store: DurableItemStore;
  private nodeId: string;
  private peers: string[];
  private raftCoordinator: MultiRaftCoordinator | null = null;
  private partitionGroup: RaftGroup<RaftCommand, Item | undefined> | null = null;

  constructor(store: DurableItemStore, nodeId: string, peers: string[]) {
    this.store = store;
    this.nodeId = nodeId;
    this.peers = peers;
  }

  async start(): Promise<void> {
    // MultiRaftCoordinator now requires (localNodeId, transport, cluster,
    // rpcRouter, options) — wiring belongs to roadmap item 11.
    throw new Error(
      `RaftBackedStore.start: not implemented for node ${this.nodeId} with ${this.peers.length} peers — pending roadmap item 11 (ClusterManager → real RaftNode wiring)`
    );
  }

  async stop(): Promise<void> {
    if (this.raftCoordinator) {
      await this.raftCoordinator.stop();
    }
  }

  /**
   * Linearizable write via Raft propose.
   */
  async put(_tableName: string, _item: Item): Promise<Item | undefined> {
    if (!this.partitionGroup) {
      throw new Error('RaftBackedStore.put: not started');
    }
    const command: RaftCommand = { type: 'PUT', tableName: _tableName, item: _item };
    const { result } = await this.partitionGroup.propose(command);
    return result;
  }

  /**
   * Linearizable delete via Raft propose.
   */
  async delete(_tableName: string, _key: Key): Promise<Item | undefined> {
    if (!this.partitionGroup) {
      throw new Error('RaftBackedStore.delete: not started');
    }
    const command: RaftCommand = { type: 'DELETE', tableName: _tableName, key: _key };
    const { result } = await this.partitionGroup.propose(command);
    return result;
  }

  /**
   * Linearizable read via Raft readIndex.
   * Ensures read sees all committed writes.
   */
  async get(
    tableName: string,
    key: Key,
    consistentRead: boolean = true
  ): Promise<Item | undefined> {
    if (consistentRead) {
      if (!this.partitionGroup) {
        throw new Error('RaftBackedStore.get: not started');
      }
      // Wait for readIndex to ensure we're reading committed state.
      await this.partitionGroup.readIndex();
    }

    // Read from local store (now guaranteed to be up-to-date).
    return await this.store.get(tableName, key);
  }

  /**
   * Eventually consistent read (no Raft overhead).
   * Serves from local replica without waiting for leader.
   */
  async getEventuallyConsistent(
    tableName: string,
    key: Key
  ): Promise<Item | undefined> {
    return await this.store.get(tableName, key);
  }

  /**
   * Check if this node is the leader.
   */
  isLeader(): boolean {
    return this.partitionGroup?.isLeader() ?? false;
  }

  /**
   * Get current leader ID.
   */
  getLeaderId(): string | null {
    return this.partitionGroup?.getLeaderId() ?? null;
  }
}
