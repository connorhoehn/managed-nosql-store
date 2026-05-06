/**
 * Quorum + Hinted Handoff integration for write availability (D3 requirement).
 *
 * When replicas are unreachable, writes still succeed via quorum protocol.
 * Failed writes are queued as hints and replayed on recovery.
 *
 * NOTE: This module is scaffolding. The current `distributed-core`
 * `QuorumProtocol`, `FailureDetector`, and `HintedHandoffQueue` APIs require
 * additional wiring (Transport, MembershipTable, partition resolver,
 * ResponseAggregator, ReplicaOp callback, queue store factory) that has not
 * yet been integrated here.
 *
 * The class shells preserve the public surface so that follow-up work can
 * implement the bodies without changing call-site signatures. Methods that
 * depend on the (currently un-wired) protocol throw `Error('not implemented')`
 * rather than crashing with a confusing TypeError at construction time.
 */

import type { DurableItemStore } from '../store/DurableItemStore';
import type { Item, Key } from '../types';

export interface QuorumConfig {
  nodeId: string;
  replicas: string[]; // Replica node IDs
  replicationFactor: number; // RF (default: 3)
  writeQuorum: number; // W (default: 2)
  readQuorum: number; // R (default: 1 for eventual consistency)
}

/**
 * Quorum-based replication layer.
 * Wraps DurableItemStore with quorum writes and hinted handoff.
 */
export class QuorumBackedStore {
  private store: DurableItemStore;
  private config: QuorumConfig;
  private started = false;

  constructor(store: DurableItemStore, config: QuorumConfig) {
    this.store = store;
    this.config = config;
  }

  async start(): Promise<void> {
    // distributed-core's QuorumProtocol / FailureDetector / HintedHandoffQueue
    // require Transport, MembershipTable, ReplicaOp, ResponseAggregator,
    // QueueStoreFactory etc — wiring belongs to a follow-up task.
    throw new Error(
      `QuorumBackedStore.start: not implemented for node ${this.config.nodeId} (RF=${this.config.replicationFactor}) — pending real distributed-core wiring`
    );
  }

  async stop(): Promise<void> {
    this.started = false;
  }

  /**
   * Quorum write - succeed if W replicas acknowledge.
   * Failed replicas get hints enqueued.
   */
  async put(tableName: string, item: Item): Promise<Item | undefined> {
    if (!this.started) {
      // Apply locally only; quorum path is not wired.
      return await this.store.put(tableName, item);
    }
    throw new Error('QuorumBackedStore.put: quorum path not implemented');
  }

  /**
   * Quorum delete.
   */
  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    if (!this.started) {
      return await this.store.delete(tableName, key);
    }
    throw new Error('QuorumBackedStore.delete: quorum path not implemented');
  }

  /**
   * Eventually consistent read (R=1, read from any replica).
   */
  async get(tableName: string, key: Key): Promise<Item | undefined> {
    // Read from local replica (eventual consistency)
    return await this.store.get(tableName, key);
  }

  /**
   * Strongly consistent read (R=majority, read from quorum).
   */
  async getConsistent(_tableName: string, _key: Key): Promise<Item | undefined> {
    throw new Error(
      'QuorumBackedStore.getConsistent: quorum read path not implemented'
    );
  }
}
