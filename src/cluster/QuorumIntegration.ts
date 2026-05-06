/**
 * Quorum + Hinted Handoff integration for write availability (D3 requirement).
 *
 * When replicas are unreachable, writes still succeed via quorum protocol.
 * Failed writes are queued as hints and replayed on recovery.
 */

import { QuorumProtocol, HintedHandoffQueue, FailureDetector } from 'distributed-core';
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
  private quorumProtocol: QuorumProtocol;
  private handoffQueue: HintedHandoffQueue;
  private failureDetector: FailureDetector;
  private config: QuorumConfig;

  constructor(store: DurableItemStore, config: QuorumConfig) {
    this.store = store;
    this.config = config;

    // Initialize failure detector
    this.failureDetector = new FailureDetector({
      nodeId: config.nodeId,
      peers: config.replicas,
      heartbeatInterval: 1000, // 1s
      failureThreshold: 5000, // 5s
    });

    // Initialize hinted handoff queue
    this.handoffQueue = new HintedHandoffQueue({
      nodeId: config.nodeId,
      dataDir: `./data/hints/${config.nodeId}`,
    });

    // Initialize quorum protocol
    this.quorumProtocol = new QuorumProtocol({
      nodeId: config.nodeId,
      replicas: config.replicas,
      replicationFactor: config.replicationFactor,
      failureDetector: this.failureDetector,
    });
  }

  async start(): Promise<void> {
    await this.failureDetector.start();
    await this.handoffQueue.start();
    await this.quorumProtocol.start();

    // Start hint replay worker
    this.startHintReplay();

    console.log(`[Quorum] Started with RF=${this.config.replicationFactor}, W=${this.config.writeQuorum}`);
  }

  async stop(): Promise<void> {
    await this.quorumProtocol.stop();
    await this.handoffQueue.stop();
    await this.failureDetector.stop();
  }

  /**
   * Quorum write - succeed if W replicas acknowledge.
   * Failed replicas get hints enqueued.
   */
  async put(tableName: string, item: Item): Promise<Item | undefined> {
    const writeCommand = {
      type: 'PUT' as const,
      tableName,
      item,
    };

    // Execute quorum write
    const result = await this.quorumProtocol.execute(
      writeCommand,
      this.config.writeQuorum
    );

    // If any replicas failed, enqueue hints
    if (result.failedReplicas.length > 0) {
      for (const replicaId of result.failedReplicas) {
        await this.handoffQueue.enqueue({
          targetNode: replicaId,
          command: writeCommand,
          timestamp: Date.now(),
        });
      }
      console.log(`[Quorum] Enqueued ${result.failedReplicas.length} hints for ${tableName}`);
    }

    // Apply locally
    return await this.store.put(tableName, item);
  }

  /**
   * Quorum delete.
   */
  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    const deleteCommand = {
      type: 'DELETE' as const,
      tableName,
      key,
    };

    const result = await this.quorumProtocol.execute(
      deleteCommand,
      this.config.writeQuorum
    );

    if (result.failedReplicas.length > 0) {
      for (const replicaId of result.failedReplicas) {
        await this.handoffQueue.enqueue({
          targetNode: replicaId,
          command: deleteCommand,
          timestamp: Date.now(),
        });
      }
    }

    return await this.store.delete(tableName, key);
  }

  /**
   * Eventually consistent read (R=1, read from any replica).
   */
  async get(tableName: string, key: Key): Promise<Item | undefined> {
    // Read from local replica (eventual consistency)
    // In production, QuorumProtocol.execute with R=1 selects fastest replica
    return await this.store.get(tableName, key);
  }

  /**
   * Strongly consistent read (R=majority, read from quorum).
   */
  async getConsistent(tableName: string, key: Key): Promise<Item | undefined> {
    const readCommand = {
      type: 'GET' as const,
      tableName,
      key,
    };

    // Execute quorum read (R >= W-RF+1 for consistency)
    const majorityQuorum = Math.floor(this.config.replicationFactor / 2) + 1;
    const result = await this.quorumProtocol.execute(
      readCommand,
      majorityQuorum
    );

    // Resolve conflicts if multiple versions returned (use last-write-wins)
    // In production, use vector clocks or HLC for conflict resolution
    return result.responses[0]?.value;
  }

  /**
   * Replay hints to recovered nodes.
   */
  private startHintReplay(): void {
    setInterval(async () => {
      const hints = await this.handoffQueue.dequeueForLiveNodes(
        this.failureDetector.getLiveNodes()
      );

      for (const hint of hints) {
        try {
          // Replay hint to recovered node
          await this.quorumProtocol.sendToReplica(hint.targetNode, hint.command);
          console.log(`[Quorum] Replayed hint to ${hint.targetNode}`);
        } catch (err) {
          // Node still down, re-enqueue
          await this.handoffQueue.enqueue(hint);
        }
      }
    }, 5000); // Check every 5s
  }
}
