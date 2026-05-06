/**
 * ClusterManager - Multi-instance replication via Raft consensus
 *
 * Phase 8.1: Skeleton implementation
 * TODO: Integrate distributed-core RaftNode when ready for Phase 8 implementation
 */

import { ItemStore } from '../store/ItemStore';
import { Item, Key } from '../types';

// Placeholder input types for Phase 8 cluster replication
interface PutItemInput { tableName: string; item: Item }
interface GetItemInput { tableName: string; key: Key; consistentRead?: boolean }

export interface ClusterConfig {
  nodeId: string;
  peers: string[]; // ['node1:8000', 'node2:8000', 'node3:8000']
  port: number;
}

export interface ReplicatedLogEntry {
  index: number;
  term: number;
  operation: 'PUT' | 'UPDATE' | 'DELETE' | 'CREATE_TABLE' | 'DELETE_TABLE';
  tableName: string;
  data: any; // Operation-specific payload
}

/**
 * Manages a cluster of managed-nosql-store nodes with Raft consensus.
 *
 * Architecture:
 * - Leader: Accepts writes, replicates to followers
 * - Followers: Apply committed log entries, serve eventual reads
 * - ConsistentRead: Routes to leader for strong consistency
 *
 * Phase 8 Implementation Checklist:
 * [ ] Integrate distributed-core RaftNode
 * [ ] Implement log replication
 * [ ] Implement leader election handlers
 * [ ] Implement ConsistentRead routing
 * [ ] Add kill-leader acceptance test
 * [ ] Performance tuning (batching, pipelining)
 */
export class ClusterManager {
  private nodeId: string;
  private peers: string[];
  private localStore: ItemStore;
  private isLeader: boolean = false;
  private currentTerm: number = 0;
  private leaderId: string | null = null;

  constructor(config: ClusterConfig) {
    this.nodeId = config.nodeId;
    this.peers = config.peers;
    this.localStore = new ItemStore();
  }

  /**
   * Start the cluster node.
   * Phase 8: Initialize Raft consensus module here.
   */
  async start(): Promise<void> {
    console.log(`[Cluster] Starting node ${this.nodeId} with peers: ${this.peers.join(', ')}`);

    // TODO Phase 8: Initialize distributed-core RaftNode
    // this.raftNode = new RaftNode({
    //   nodeId: this.nodeId,
    //   peers: this.peers,
    //   onBecomeLeader: () => this.handleBecomeLeader(),
    //   onBecomeFollower: () => this.handleBecomeFollower(),
    //   onLogCommit: (entry) => this.applyLogEntry(entry),
    // });
    // await this.raftNode.start();

    // For now, single-node mode (always leader)
    this.isLeader = true;
    this.leaderId = this.nodeId;
    console.log(`[Cluster] Node ${this.nodeId} started in single-node mode (always leader)`);
  }

  /**
   * Stop the cluster node.
   */
  async stop(): Promise<void> {
    console.log(`[Cluster] Stopping node ${this.nodeId}`);
    // TODO Phase 8: Stop RaftNode
    // await this.raftNode.stop();
  }

  /**
   * Check if this node is the current leader.
   */
  isLeaderNode(): boolean {
    return this.isLeader;
  }

  /**
   * Get the current leader's node ID.
   */
  getLeaderId(): string | null {
    return this.leaderId;
  }

  /**
   * Get the local ItemStore (for direct access).
   */
  getStore(): ItemStore {
    return this.localStore;
  }

  /**
   * Handle PutItem with replication.
   * Phase 8: Append to Raft log, wait for commit.
   */
  async replicatedPutItem(input: PutItemInput): Promise<void> {
    if (!this.isLeader) {
      throw new Error('Not the leader — forward this request to the leader');
    }

    // TODO Phase 8: Append to Raft log
    // const logEntry: ReplicatedLogEntry = {
    //   index: this.raftNode.nextIndex(),
    //   term: this.currentTerm,
    //   operation: 'PUT',
    //   tableName: input.tableName,
    //   data: input,
    // };
    // await this.raftNode.appendEntry(logEntry);
    // await this.raftNode.waitForCommit(logEntry.index);

    // For now, apply directly (single-node mode)
    const { putItem } = await import('../operations/put-item');
    putItem(this.localStore, input);
  }

  /**
   * Handle GetItem with optional ConsistentRead.
   * Phase 8: Route ConsistentRead to leader.
   */
  async replicatedGetItem(input: GetItemInput): Promise<any> {
    if (input.consistentRead && !this.isLeader) {
      // TODO Phase 8: Forward to leader
      throw new Error('ConsistentRead requires leader — forward to leader');
    }

    // Eventually consistent read from local replica
    const { getItem } = await import('../operations/get-item');
    return getItem(this.localStore, input);
  }

  /**
   * Apply a committed log entry to the local ItemStore.
   * Phase 8: Called by Raft when entry is committed.
   */
  private applyLogEntry(entry: ReplicatedLogEntry): void {
    console.log(`[Cluster] Applying log entry: ${entry.operation} on ${entry.tableName} (index=${entry.index})`);

    // Note: This is synchronous for now (single-node mode)
    // Phase 8: Make async when Raft integration is added
    switch (entry.operation) {
      case 'PUT': {
        // Dynamic import not supported in sync context
        // Will be refactored in Phase 8 with async Raft callbacks
        break;
      }
      case 'UPDATE':
      case 'DELETE':
      case 'CREATE_TABLE':
      case 'DELETE_TABLE':
        // TODO Phase 8: Implement log replay
        break;
    }
  }

  /**
   * Handler for becoming leader.
   * Phase 8: Called by Raft when this node wins election.
   */
  private handleBecomeLeader(): void {
    this.isLeader = true;
    this.leaderId = this.nodeId;
    console.log(`[Cluster] Node ${this.nodeId} is now LEADER (term ${this.currentTerm})`);
  }

  /**
   * Handler for becoming follower.
   * Phase 8: Called by Raft when this node loses leadership.
   */
  private handleBecomeFollower(): void {
    this.isLeader = false;
    console.log(`[Cluster] Node ${this.nodeId} is now FOLLOWER (term ${this.currentTerm})`);
  }
}
