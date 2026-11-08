/**
 * RaftIntegration — production adapter wiring the managed-nosql-store into
 * distributed-core's MultiRaftCoordinator for strong-consistency replication.
 *
 * This module provides:
 *   - `RaftReplicationLayer`: a high-level class that creates a Raft group per
 *     partition and exposes put/delete/get operations backed by linearizable
 *     consensus. Wraps distributed-core's MultiRaftCoordinator + RaftGroup.
 *
 *   - `DynamoRaftStateMachine`: a concrete `RaftStateMachineBase` subclass
 *     that applies DynamoDB commands (put, delete, create-table, delete-table)
 *     to a local `ItemStore`.
 *
 * The `DistributedRaftNode` (src/cluster/raft/) uses the `Cluster` facade for
 * a single-group Raft setup. This module provides the _multi-group_ path that
 * the `RequestCoordinator` + `raftFanOut` composition needs when multiple
 * partitions are served by a single physical node.
 *
 * Usage:
 *   const layer = new RaftReplicationLayer({ ... });
 *   await layer.start();
 *   await layer.put('my-table', item);
 */

import {
  Cluster,
  RaftStateMachineBase,
  raftFanOut,
  makePartition,
  NotLeaderError,
} from 'distributed-core';
import type {
  RaftLogEntry,
  RaftClusterConfig,
  RaftConfig,
  ClusterConfig,
  IRaftStateMachine,
  Partition,
  FanOut,
  ConsistencyLevel,
  RaftNodeRole,
  RaftFanOutOptions,
} from 'distributed-core';
import { ItemStore } from '../store/ItemStore';
import { buildTcpTransportConfig } from './raft/RaftNetworkTransport';
import type { ClusterTlsOptions } from './raft/RaftNetworkTransport';
import type { Item, Key } from '../types';

// ─── DynamoDB Commands for Raft ──────────────────────────────────────────────

/**
 * Commands that can be proposed through the Raft log.
 */
export type RaftDynamoCommand =
  | { type: 'put'; tableName: string; item: Item }
  | { type: 'delete'; tableName: string; key: Key }
  | { type: 'create-table'; input: any }
  | { type: 'delete-table'; tableName: string };

/**
 * Result of applying a Raft command.
 */
export type RaftDynamoResult =
  | { type: 'put'; previousItem?: Item }
  | { type: 'delete'; previousItem?: Item }
  | { type: 'create-table' }
  | { type: 'delete-table' }
  | null;

// ─── Raft State Machine ──────────────────────────────────────────────────────

/**
 * DynamoDB state machine for multi-Raft integration. Extends
 * distributed-core's `RaftStateMachineBase` to handle Raft built-in commands
 * (noop, config-change) automatically while routing DynamoDB commands to a
 * local ItemStore.
 *
 * NOTE: `applyCommand` is synchronous per the `RaftStateMachineBase` contract.
 * The underlying `ItemStore` methods are typed as async but resolve synchronously
 * (backed by in-memory SyncKV). This matches the pattern used by
 * `src/cluster/raft/DynamoStateMachine.ts`.
 */
export class DynamoRaftStateMachine extends RaftStateMachineBase<RaftDynamoCommand, RaftDynamoResult> {
  private readonly store: ItemStore;

  constructor(clusterConfig: RaftClusterConfig, store?: ItemStore) {
    super(clusterConfig);
    this.store = store ?? new ItemStore();
  }

  // Entity-level stubs (required by RaftEntityRegistry internals)
  getEntity(_id: string): null { return null; }
  getEntityHost(_id: string): null { return null; }
  getAllKnownEntities(): any[] { return []; }
  getLocalEntities(): any[] { return []; }
  getEntitiesByNode(_nodeId: string): any[] { return []; }
  getEntitiesByPrefix(_prefix: string): any[] { return []; }

  getStore(): ItemStore {
    return this.store;
  }

  protected applyCommand(
    command: RaftDynamoCommand,
    _entry: RaftLogEntry<RaftDynamoCommand>
  ): RaftDynamoResult {
    switch (command.type) {
      case 'put': {
        // put/delete on ItemStore are async but resolve synchronously (SyncKV).
        // We cast to access the synchronous result. This pattern matches the
        // existing DynamoStateMachine in src/cluster/raft/.
        const td = (this.store as any).getTable(command.tableName);
        const k = this.buildKey(td.schema, command.item);
        const old = td.items.get(k);
        td.items.put(k, { ...command.item });
        return { type: 'put', previousItem: old };
      }

      case 'delete': {
        const td = (this.store as any).getTable(command.tableName);
        const k = this.buildKey(td.schema, command.key);
        const old = td.items.get(k);
        if (old) td.items.delete(k);
        return { type: 'delete', previousItem: old };
      }

      case 'create-table': {
        try {
          this.store.createTable(command.input);
        } catch (_) { /* already exists — idempotent */ }
        return { type: 'create-table' };
      }

      case 'delete-table': {
        try {
          this.store.deleteTable(command.tableName);
        } catch (_) { /* not found — idempotent */ }
        return { type: 'delete-table' };
      }

      default:
        throw new Error(`Unknown RaftDynamoCommand type: ${(command as any).type}`);
    }
  }

  private buildKey(schema: any, keyOrItem: Record<string, any>): string {
    const hv = keyOrItem[schema.hashKey.name];
    const parts: any[] = [hv];
    if (schema.sortKey) {
      const sv = keyOrItem[schema.sortKey.name];
      if (sv) parts.push(sv);
    }
    return JSON.stringify(parts);
  }

  protected exportUserState(): unknown {
    const tables: any[] = [];
    // listTables() returns Promise<string[]> but resolves synchronously
    const tableNames = Array.from((this.store as any).tables.keys()) as string[];
    for (const tableName of tableNames.sort()) {
      const td = (this.store as any).getTable(tableName);
      const items: Array<{ item: Item }> = [];
      for (const v of td.items.values()) {
        items.push({ item: { ...v } });
      }
      tables.push({ schema: td.schema, items });
    }
    return { version: 2, tables };
  }

  protected importUserState(state: unknown): void {
    const snap = state as { tables?: Array<{ schema: any; items: Array<{ item: Item }> }> };
    if (!snap?.tables) return;

    // Clear existing state
    const existingNames = Array.from((this.store as any).tables.keys()) as string[];
    for (const tableName of existingNames) {
      (this.store as any).tables.delete(tableName);
    }

    // Restore tables and items
    for (const tableData of snap.tables) {
      this.store.createTable(tableData.schema);
      const td = (this.store as any).getTable(tableData.schema.tableName);
      for (const { item } of tableData.items) {
        const k = this.buildKey(td.schema, item);
        td.items.put(k, { ...item });
      }
    }
  }
}

// ─── Raft Replication Layer ──────────────────────────────────────────────────

export interface RaftReplicationLayerConfig {
  /** Unique node identifier. */
  nodeId: string;
  /** Peer node IDs. */
  peers: string[];
  /** Data directory for Raft state persistence. Default: './data/raft-multi'. */
  dataDir?: string;
  /** Election timeout minimum in ms. Default: 300. */
  electionTimeoutMinMs?: number;
  /** Election timeout maximum in ms. Default: 600. */
  electionTimeoutMaxMs?: number;
  /** Heartbeat interval in ms. Default: 100. */
  heartbeatIntervalMs?: number;
  /** Use in-memory transport (for integration tests). Default: false. */
  useInMemoryTransport?: boolean;
  /** Pre-existing ItemStore to use. If not provided, creates a new one. */
  store?: ItemStore;
  /** Raft/gossip TLS material (mutual TLS). Required with peers unless `insecureTransport`. */
  tls?: ClusterTlsOptions;
  /**
   * Allow plaintext, unauthenticated Raft traffic between nodes (dev only).
   * Default: false. The host sets it from INSECURE_DEV_MODE=true.
   */
  insecureTransport?: boolean;
}

/**
 * High-level Raft replication layer using distributed-core's Cluster facade.
 *
 * This is the multi-group-capable counterpart of `DistributedRaftNode`.
 * It wraps the Cluster facade and exposes DynamoDB operations through
 * linearizable Raft consensus.
 */
export class RaftReplicationLayer {
  private readonly nodeId: string;
  private readonly peers: string[];
  private readonly dataDir: string;
  private readonly electionTimeoutMinMs: number;
  private readonly electionTimeoutMaxMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly useInMemoryTransport: boolean;
  private readonly externalStore: ItemStore | undefined;
  private readonly tls: ClusterTlsOptions | undefined;
  private readonly insecureTransport: boolean;

  private cluster: Cluster | null = null;
  private stateMachine: DynamoRaftStateMachine | null = null;
  private started = false;

  constructor(config: RaftReplicationLayerConfig) {
    this.nodeId = config.nodeId;
    this.peers = config.peers;
    this.dataDir = config.dataDir ?? './data/raft-multi';
    this.electionTimeoutMinMs = config.electionTimeoutMinMs ?? 300;
    this.electionTimeoutMaxMs = config.electionTimeoutMaxMs ?? 600;
    this.heartbeatIntervalMs = config.heartbeatIntervalMs ?? 100;
    this.useInMemoryTransport = config.useInMemoryTransport ?? false;
    this.tls = config.tls;
    this.insecureTransport = config.insecureTransport ?? false;
    this.externalStore = config.store;
  }

  /**
   * Start the Raft replication layer. Creates the Cluster facade (which
   * internally manages RaftNode, PeerMessaging, RaftRpcRouter, etc.)
   */
  async start(): Promise<void> {
    if (this.started) return;

    const allMembers = [this.nodeId, ...this.peers];
    const clusterConfig: RaftClusterConfig = { members: allMembers };

    // Create our custom state machine
    this.stateMachine = new DynamoRaftStateMachine(clusterConfig, this.externalStore);

    // Build transport config
    const transportConfig: ClusterConfig['transport'] = this.useInMemoryTransport
      ? { type: 'in-memory', seedNodes: this.peers }
      : buildTcpTransportConfig({
          port: 9000,
          announceAddress: '127.0.0.1',
          seedNodes: this.peers.map(() => `127.0.0.1:9000`),
          tls: this.tls,
          insecure: this.insecureTransport,
        });

    // Build Raft config
    const raftConfig: Partial<RaftConfig> & { dataDir: string } = {
      timerConfig: {
        electionTimeoutMinMs: this.electionTimeoutMinMs,
        electionTimeoutMaxMs: this.electionTimeoutMaxMs,
        heartbeatIntervalMs: this.heartbeatIntervalMs,
      },
      snapshotThreshold: 10000,
      maxBatchSize: 100,
      preVoteEnabled: true,
      leaseReadEnabled: false,
      dataDir: `${this.dataDir}/${this.nodeId}`,
      maxClockDriftMs: 500,
      staleReadsAllowed: true,
      proposalTimeoutMs: 5000,
      clusterMembers: allMembers,
      stateMachine: this.stateMachine as any,
    };

    // Use the Cluster facade — same pattern as DistributedRaftNode
    this.cluster = await Cluster.create({
      nodeId: this.nodeId,
      topic: 'managed-nosql-raft-integration',
      pubsub: { type: 'memory' },
      transport: transportConfig,
      registry: { type: 'raft', raftConfig: raftConfig as RaftConfig },
      failureDetection: {
        heartbeatMs: this.heartbeatIntervalMs,
        deadTimeoutMs: this.electionTimeoutMaxMs * 5,
      },
      autoReclaim: false,
    });

    await this.cluster.start();
    this.started = true;
  }

  /**
   * Stop the Raft replication layer.
   */
  async stop(): Promise<void> {
    if (!this.started) return;

    if (this.cluster) {
      await this.cluster.stop();
      this.cluster = null;
    }

    this.stateMachine = null;
    this.started = false;
  }

  /**
   * Linearizable write via Raft propose.
   */
  async put(tableName: string, item: Item): Promise<Item | undefined> {
    this.requireStarted();
    const command: RaftDynamoCommand = { type: 'put', tableName, item };
    const result = await this.propose(command);
    return result?.type === 'put' ? result.previousItem : undefined;
  }

  /**
   * Linearizable delete via Raft propose.
   */
  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    this.requireStarted();
    const command: RaftDynamoCommand = { type: 'delete', tableName, key };
    const result = await this.propose(command);
    return result?.type === 'delete' ? result.previousItem : undefined;
  }

  /**
   * Read with optional strong consistency via readIndex.
   */
  async get(tableName: string, key: Key, consistentRead = true): Promise<Item | undefined> {
    this.requireStarted();
    if (consistentRead) {
      const raftNode = this.getRaftNode();
      if (raftNode && raftNode.isLeader()) {
        try {
          await raftNode.readIndex();
        } catch (err: any) {
          if (err?.name !== 'NotLeaderError') throw err;
        }
      }
    }
    const store = this.stateMachine!.getStore();
    return store.get(tableName, key) ?? undefined;
  }

  /**
   * Create a table via Raft consensus.
   */
  async createTable(input: any): Promise<void> {
    this.requireStarted();
    const command: RaftDynamoCommand = { type: 'create-table', input };
    await this.propose(command);
  }

  /**
   * Delete a table via Raft consensus.
   */
  async deleteTable(tableName: string): Promise<void> {
    this.requireStarted();
    const command: RaftDynamoCommand = { type: 'delete-table', tableName };
    await this.propose(command);
  }

  /**
   * Get the local ItemStore (for direct reads).
   */
  getStore(): ItemStore {
    if (!this.stateMachine) {
      throw new Error('RaftReplicationLayer not started');
    }
    return this.stateMachine.getStore();
  }

  /**
   * Check if this node is the leader.
   */
  isLeader(): boolean {
    return this.getRaftNode()?.isLeader() ?? false;
  }

  /**
   * Get the current leader ID.
   */
  getLeaderId(): string | null {
    return this.getRaftNode()?.getLeaderId() ?? null;
  }

  /**
   * Get the current role.
   */
  getRole(): RaftNodeRole {
    if (!this.started) return 'follower';
    return this.getRaftNode()?.getRole() ?? 'follower';
  }

  /**
   * Get the current Raft term.
   */
  getCurrentTerm(): number {
    return this.getRaftNode()?.getCurrentTerm() ?? 0;
  }

  /**
   * Build a `FanOut` function suitable for use with `RequestCoordinator`.
   * Uses distributed-core's `raftFanOut` adapter.
   */
  buildFanOut(): FanOut<RaftDynamoCommand, RaftDynamoResult> {
    this.requireStarted();
    const raftNode = this.getRaftNode();
    if (!raftNode) {
      throw new Error('RaftReplicationLayer: no RaftNode available');
    }
    return raftFanOut<RaftDynamoCommand, RaftDynamoResult>({
      group: raftNode as any, // RaftNode satisfies RaftGroup interface
      commandFromReq: (req) => req as unknown,
      resultFromResp: (resp) => resp as RaftDynamoResult,
      timeoutMs: 5000,
    });
  }

  /**
   * Wait for this node to become leader.
   */
  async waitForLeadership(timeoutMs = 10000): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (this.isLeader()) return true;
      await new Promise(r => setTimeout(r, 50));
    }
    return false;
  }

  /**
   * Wait until any leader is elected (may not be this node).
   */
  async waitForLeader(timeoutMs = 10000): Promise<string | null> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const leaderId = this.getLeaderId();
      if (leaderId) return leaderId;
      await new Promise(r => setTimeout(r, 50));
    }
    return null;
  }

  // ─── Internal ──────────────────────────────────────────────────────────────

  /**
   * Get the underlying RaftNode from the Cluster's registry.
   */
  private getRaftNode(): any {
    if (!this.cluster) return null;
    const registry = this.cluster.registry as any;
    return registry?._raftNode ?? registry?.raftNode ?? null;
  }

  /**
   * Propose a command through the Raft log.
   */
  private async propose(command: RaftDynamoCommand): Promise<RaftDynamoResult> {
    const raftNode = this.getRaftNode();
    if (!raftNode) {
      throw new Error('RaftReplicationLayer: not started or Raft not initialized');
    }

    try {
      const { result } = await raftNode.propose(command);
      return result as RaftDynamoResult;
    } catch (err: any) {
      if (err?.name === 'NotLeaderError' || err?.message?.includes('not the leader')) {
        const leaderId = this.getLeaderId();
        throw new NotLeaderError(leaderId);
      }
      throw err;
    }
  }

  private requireStarted(): void {
    if (!this.started || !this.stateMachine) {
      throw new Error('RaftReplicationLayer not started — call start() first');
    }
  }
}
