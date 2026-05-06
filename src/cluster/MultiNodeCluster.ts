/**
 * MultiNodeCluster — in-process multi-replica cluster for managed-nosql-store.
 *
 * Design (local dev tool):
 *   - N replicas, each with a private ItemStore.
 *   - Writes go to the leader, which synchronously replicates to all followers.
 *   - ConsistentRead routes to leader; eventual reads serve any live replica.
 *   - "Killing" a replica marks it dead; the lowest-indexed live node becomes leader.
 *   - Leader election is instant (in-process); election timestamp allows callers
 *     to verify sub-5s election in acceptance tests.
 *
 * Production note: Replace with distributed-core Cluster + RaftNode when
 * actual network replication is needed. The interfaces below are designed to
 * make that swap straightforward.
 */

import { ItemStore } from '../store/ItemStore';
import { Item, Key } from '../types';
import { putItem } from '../operations/put-item';
import { getItem } from '../operations/get-item';
import { createTable } from '../operations/create-table';
import { CreateTableInput } from '../operations/create-table';

export interface ReplicaNode {
  id: string;
  store: ItemStore;
  alive: boolean;
  becameLeaderAt?: number;
}

export interface MultiNodeClusterOptions {
  nodes: string[]; // e.g. ['node-0', 'node-1', 'node-2']
}

export interface ClusterWriteResult {
  writtenTo: string[];
  skipped: string[];
}

export class MultiNodeCluster {
  private replicas: ReplicaNode[];
  private leaderIndex: number = 0;
  private electionTimestamps: number[] = [];

  constructor(opts: MultiNodeClusterOptions) {
    this.replicas = opts.nodes.map(id => ({
      id,
      store: new ItemStore(),
      alive: true,
    }));
    this.electLeader();
  }

  get leaderNode(): ReplicaNode {
    return this.replicas[this.leaderIndex];
  }

  get leaderId(): string {
    return this.leaderNode.id;
  }

  getNode(id: string): ReplicaNode | undefined {
    return this.replicas.find(r => r.id === id);
  }

  getLiveNodes(): ReplicaNode[] {
    return this.replicas.filter(r => r.alive);
  }

  // ─── Table DDL (replicated to all live nodes) ───────────────────────────

  createTable(input: CreateTableInput): ClusterWriteResult {
    this.requireLeaderAlive();
    const written: string[] = [];
    const skipped: string[] = [];
    for (const r of this.replicas) {
      if (!r.alive) { skipped.push(r.id); continue; }
      createTable(r.store, input);
      written.push(r.id);
    }
    return { writtenTo: written, skipped };
  }

  // ─── Writes (replicated to all live nodes) ──────────────────────────────

  put(tableName: string, item: Item, conditionExpression?: string): ClusterWriteResult {
    this.requireLeaderAlive();
    // Evaluate condition on leader first (atomic check)
    if (conditionExpression) {
      putItem(this.leaderNode.store, { tableName, item, conditionExpression });
    } else {
      putItem(this.leaderNode.store, { tableName, item });
    }
    const written = [this.leaderNode.id];

    // Synchronous replication to followers
    for (const r of this.replicas) {
      if (!r.alive || r === this.leaderNode) continue;
      putItem(r.store, { tableName, item });
      written.push(r.id);
    }
    return { writtenTo: written, skipped: [] };
  }

  // ─── Reads ──────────────────────────────────────────────────────────────

  get(tableName: string, key: Key, consistentRead = false): Item | undefined {
    if (consistentRead) {
      this.requireLeaderAlive();
      return getItem(this.leaderNode.store, { tableName, key }).item;
    }
    // Eventual read: pick any live node (round-robin)
    const live = this.getLiveNodes();
    if (live.length === 0) throw new Error('No live replicas');
    const idx = Math.floor(Math.random() * live.length);
    return getItem(live[idx].store, { tableName, key }).item;
  }

  // ─── Leader failover ────────────────────────────────────────────────────

  killNode(nodeId: string): void {
    const node = this.replicas.find(r => r.id === nodeId);
    if (!node) throw new Error(`Unknown node: ${nodeId}`);
    node.alive = false;

    if (node === this.leaderNode) {
      this.electLeader();
    }
  }

  reviveNode(nodeId: string): void {
    const node = this.replicas.find(r => r.id === nodeId);
    if (!node) throw new Error(`Unknown node: ${nodeId}`);
    // Catch up: copy leader's store state (full sync simulation)
    const leader = this.leaderNode;
    for (const tName of leader.store.listTables()) {
      const schema = leader.store.getSchema(tName);
      try { createTable(node.store, { tableName: schema.tableName, hashKey: schema.hashKey, sortKey: schema.sortKey, gsis: [], lsis: [] }); } catch { /* already exists */ }
      for (const item of leader.store.scan(tName)) {
        putItem(node.store, { tableName: tName, item });
      }
    }
    node.alive = true;
  }

  lastElectionMs(): number {
    if (this.electionTimestamps.length === 0) return 0;
    return this.electionTimestamps[this.electionTimestamps.length - 1];
  }

  electionCount(): number {
    return this.electionTimestamps.length;
  }

  // ─── Internal ───────────────────────────────────────────────────────────

  private electLeader(): void {
    const liveIdx = this.replicas.findIndex(r => r.alive);
    if (liveIdx === -1) throw new Error('All nodes dead — no leader can be elected');
    this.leaderIndex = liveIdx;
    const now = Date.now();
    this.replicas[liveIdx].becameLeaderAt = now;
    this.electionTimestamps.push(now);
  }

  private requireLeaderAlive(): void {
    if (!this.leaderNode.alive) {
      throw new Error(`Leader ${this.leaderId} is dead`);
    }
  }
}
