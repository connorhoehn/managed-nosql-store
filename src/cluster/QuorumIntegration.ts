/**
 * QuorumIntegration — production adapter wiring managed-nosql-store into
 * distributed-core's QuorumProtocol + HintedHandoffQueue for eventual
 * consistency replication (Dynamo-style).
 *
 * This module provides:
 *   - `QuorumReplicationLayer`: high-level class that fans out writes to N
 *     replicas, waits for W acks, and queues failed writes to hinted handoff.
 *   - `InProcessReplicaTransport`: test transport for simulating multi-node
 *     quorum clusters in a single process (with partition injection).
 *
 * Design:
 *   - Each node holds a local ItemStore that applies writes locally.
 *   - Writes are fanned out via QuorumProtocol.execute() to replica nodes.
 *   - Failed replicas get hints enqueued in HintedHandoffQueue.
 *   - On partition heal, hints are drained and replayed to recovered replicas.
 *   - Reads at R=1 are served from local store (eventual consistency).
 *   - Reads at R=QUORUM are fanned out to R replicas and aggregated.
 *
 * Usage:
 *   const layer = new QuorumReplicationLayer({ ... });
 *   await layer.start();
 *   await layer.put('my-table', item);  // fans out to W replicas
 */

import {
  QuorumProtocol,
  HintedHandoffQueue,
  MembershipTable,
  makePartition,
} from 'distributed-core';
import type {
  QuorumProtocolOptions,
  ReplicaOp,
  ResponseAggregator,
  Partition,
  NodeId,
  ConsistencyLevel,
  ReplicationPolicy,
  HintedHandoffOptions,
  Hint,
} from 'distributed-core';
import { ItemStore } from '../store/ItemStore';
import type { Item, Key } from '../types';
import type { QuorumReplicationOptions } from './ReplicationConfig';
import { ReadRepairManager, CapturingAggregator } from './ReadRepairManager';

// ─── Quorum Operation Types ──────────────────────────────────────────────────

/**
 * Operations that can be replicated via quorum.
 */
export type QuorumOp =
  | { kind: 'put'; tableName: string; item: Item; timestamp: number }
  | { kind: 'delete'; tableName: string; key: Key; timestamp: number }
  | { kind: 'create-table'; input: any; timestamp: number }
  | { kind: 'delete-table'; tableName: string; timestamp: number }
  | { kind: 'get'; tableName: string; key: Key; timestamp: number };

/**
 * Response from a quorum operation.
 */
export interface QuorumOpResponse {
  nodeId: string;
  success: boolean;
  item?: Item;
  timestamp: number;
  error?: string;
}

// ─── Response Aggregator ─────────────────────────────────────────────────────

/**
 * Last-Writer-Wins aggregator: among all successful responses, pick the one
 * with the highest timestamp. For writes, all responses are equivalent (they
 * applied the same op); for reads, we pick the freshest data.
 */
export class LWWResponseAggregator implements ResponseAggregator<QuorumOpResponse> {
  aggregate(responses: readonly QuorumOpResponse[]): QuorumOpResponse {
    if (responses.length === 0) {
      throw new Error('LWWResponseAggregator: no responses to aggregate');
    }
    // Pick the response with the highest timestamp (freshest write wins)
    let best = responses[0];
    for (let i = 1; i < responses.length; i++) {
      if (responses[i].timestamp > best.timestamp) {
        best = responses[i];
      }
    }
    return best;
  }
}

// ─── Replica Transport ───────────────────────────────────────────────────────

/**
 * Transport interface for sending operations to remote replicas.
 * Production implementations use HTTP/gRPC; tests can use in-process routing.
 */
export interface ReplicaTransport {
  /**
   * Send an operation to a remote replica and await its response.
   * The signal is aborted if the protocol decides to cancel.
   */
  send(replica: NodeId, op: QuorumOp, signal: AbortSignal): Promise<QuorumOpResponse>;
}

/**
 * In-process replica transport for testing. Routes operations to a map of
 * local ItemStores (simulating a multi-node cluster in a single process).
 */
export class InProcessReplicaTransport implements ReplicaTransport {
  private readonly stores = new Map<string, ItemStore>();
  private readonly partitioned = new Set<string>();

  registerStore(nodeId: string, store: ItemStore): void {
    this.stores.set(nodeId, store);
  }

  /** Simulate a network partition — all sends to this node will fail. */
  partitionNode(nodeId: string): void {
    this.partitioned.add(nodeId);
  }

  /** Heal a simulated partition. */
  healNode(nodeId: string): void {
    this.partitioned.delete(nodeId);
  }

  /** Check if a node is partitioned. */
  isPartitioned(nodeId: string): boolean {
    return this.partitioned.has(nodeId);
  }

  async send(replica: NodeId, op: QuorumOp, signal: AbortSignal): Promise<QuorumOpResponse> {
    if (signal.aborted) {
      return { nodeId: replica, success: false, timestamp: op.timestamp, error: 'aborted' };
    }

    // Simulate partition
    if (this.partitioned.has(replica)) {
      throw new Error(`Network partition: cannot reach ${replica}`);
    }

    const store = this.stores.get(replica);
    if (!store) {
      throw new Error(`Unknown replica: ${replica}`);
    }

    return this.applyLocally(store, replica, op);
  }

  private async applyLocally(store: ItemStore, nodeId: string, op: QuorumOp): Promise<QuorumOpResponse> {
    switch (op.kind) {
      case 'put': {
        await store.put(op.tableName, op.item);
        return { nodeId, success: true, timestamp: op.timestamp };
      }
      case 'delete': {
        const old = await store.delete(op.tableName, op.key);
        return { nodeId, success: true, item: old, timestamp: op.timestamp };
      }
      case 'create-table': {
        try {
          store.createTable(op.input);
        } catch (err: any) {
          if (err?.name !== 'ResourceInUseException') throw err;
        }
        return { nodeId, success: true, timestamp: op.timestamp };
      }
      case 'delete-table': {
        try {
          await store.deleteTable(op.tableName);
        } catch (err: any) {
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { nodeId, success: true, timestamp: op.timestamp };
      }
      case 'get': {
        const item = await store.get(op.tableName, op.key);
        return { nodeId, success: true, item: item ?? undefined, timestamp: op.timestamp };
      }
      default:
        throw new Error(`Unknown quorum op kind: ${(op as any).kind}`);
    }
  }
}

// ─── Quorum Replication Layer ────────────────────────────────────────────────

export interface QuorumReplicationLayerConfig {
  /** Unique node identifier. */
  nodeId: string;
  /** All replica node IDs (including self). */
  replicas: string[];
  /** Quorum tuning parameters. */
  quorumOptions: QuorumReplicationOptions;
  /** Pre-existing ItemStore to use. If not provided, creates a new one. */
  store?: ItemStore;
  /**
   * Replica operation handler — how to send an operation to a remote replica.
   * If not provided, uses a local-only implementation (for single-node/test).
   * In production, this should send RPCs to peer nodes.
   */
  replicaTransport?: ReplicaTransport;
  /**
   * Enable inline read repair. When true, quorum reads will asynchronously
   * write the freshest value back to stale replicas. Default: true.
   */
  readRepairEnabled?: boolean;
}

/**
 * Quorum-based replication layer. Wraps distributed-core's QuorumProtocol
 * with HintedHandoffQueue for DynamoDB operations.
 *
 * Architecture:
 *   - All replicas (including self) hold a complete copy of all data.
 *   - Writes are fanned out to ALL replicas, but only W acks are required.
 *   - Failed replicas get hints enqueued for later replay.
 *   - Reads at R=1 are served from the local store.
 *   - Reads at R>1 are fanned out and the freshest response wins (LWW).
 */
export class QuorumReplicationLayer {
  private readonly nodeId: string;
  private readonly replicas: string[];
  private readonly options: QuorumReplicationOptions;
  private readonly store: ItemStore;
  private readonly transport: ReplicaTransport;
  private protocol: QuorumProtocol<QuorumOp, QuorumOpResponse> | null = null;
  private handoffQueue: HintedHandoffQueue | null = null;
  private started = false;
  private drainInterval: ReturnType<typeof setInterval> | null = null;
  private readRepairManager: ReadRepairManager | null = null;
  private capturingAggregator: CapturingAggregator | null = null;

  constructor(config: QuorumReplicationLayerConfig) {
    this.nodeId = config.nodeId;
    this.replicas = config.replicas;
    this.options = config.quorumOptions;
    this.store = config.store ?? new ItemStore();
    this.transport = config.replicaTransport ?? new InProcessReplicaTransport();

    // Initialize read repair if enabled (default: true)
    const readRepairEnabled = config.readRepairEnabled ?? true;
    if (readRepairEnabled) {
      this.readRepairManager = new ReadRepairManager(this.transport, this.nodeId, {
        enabled: true,
      });
    }
  }

  /**
   * Start the quorum replication layer. Initializes the QuorumProtocol
   * and HintedHandoffQueue.
   */
  async start(): Promise<void> {
    if (this.started) return;

    // Create the hinted handoff queue with in-memory store factory.
    // InMemoryQueueStore is not re-exported from the top-level distributed-core
    // index, so we build an inline factory that satisfies the QueueStore interface.
    const handoffOpts: HintedHandoffOptions = {
      retentionMs: this.options.hintRetentionMs,
      maxQueueDepth: this.options.maxHintsPerTarget,
    };
    this.handoffQueue = new HintedHandoffQueue(handoffOpts);
    await this.handoffQueue.start();

    // Build the replica operation function that the QuorumProtocol invokes
    // per-replica.
    const replicaOp: ReplicaOp<QuorumOp, QuorumOpResponse> = async (
      replica: NodeId,
      req: QuorumOp,
      signal: AbortSignal
    ): Promise<QuorumOpResponse> => {
      // If this is the local node, apply directly
      if (replica === this.nodeId) {
        return this.applyLocally(req);
      }
      // Otherwise, send via transport
      return this.transport.send(replica, req, signal);
    };

    // Build the response aggregator (Last-Writer-Wins), wrapped in a
    // CapturingAggregator so we can inspect individual responses for read repair.
    const baseAggregator = new LWWResponseAggregator();
    this.capturingAggregator = new CapturingAggregator(baseAggregator);

    // Build the QuorumProtocol
    const protocolOpts: QuorumProtocolOptions<QuorumOp, QuorumOpResponse> = {
      replicaOp,
      aggregator: this.capturingAggregator,
      handoff: this.handoffQueue,
      localNodeId: this.nodeId,
      serializeHint: (req: QuorumOp) => JSON.stringify(req),
    };

    this.protocol = new QuorumProtocol(protocolOpts);

    // Start periodic drain of hinted handoff (replay hints to recovered nodes)
    this.drainInterval = setInterval(() => this.drainHints(), 5000);

    this.started = true;
  }

  /**
   * Stop the quorum replication layer.
   */
  async stop(): Promise<void> {
    if (!this.started) return;

    if (this.drainInterval) {
      clearInterval(this.drainInterval);
      this.drainInterval = null;
    }

    if (this.handoffQueue) {
      await this.handoffQueue.stop();
      this.handoffQueue = null;
    }

    this.protocol = null;
    this.started = false;
  }

  /**
   * Quorum write — fans out to all replicas, waits for W acks.
   * Failed replicas get hints enqueued for later replay.
   */
  async put(tableName: string, item: Item): Promise<Item | undefined> {
    this.requireStarted();
    const op: QuorumOp = {
      kind: 'put',
      tableName,
      item,
      timestamp: Date.now(),
    };
    const response = await this.executeWrite(op);
    return response.item;
  }

  /**
   * Quorum delete — fans out to all replicas, waits for W acks.
   */
  async delete(tableName: string, key: Key): Promise<Item | undefined> {
    this.requireStarted();
    const op: QuorumOp = {
      kind: 'delete',
      tableName,
      key,
      timestamp: Date.now(),
    };
    const response = await this.executeWrite(op);
    return response.item;
  }

  /**
   * Read with tunable consistency.
   *   - R=1: read from local store (eventual consistency, lowest latency)
   *   - R=QUORUM: read from majority of replicas, return freshest (LWW).
   *     If read repair is enabled, stale replicas are asynchronously updated.
   */
  async get(tableName: string, key: Key, consistency: 'ONE' | 'QUORUM' = 'ONE'): Promise<Item | undefined> {
    this.requireStarted();

    if (consistency === 'ONE') {
      // Fast path: read from local store
      const result = await this.store.get(tableName, key);
      return result ?? undefined;
    }

    // Quorum read: fan out to R replicas
    const op: QuorumOp = {
      kind: 'get',
      tableName,
      key,
      timestamp: Date.now(),
    };
    const response = await this.executeRead(op);

    // Trigger read repair for stale replicas (fire-and-forget)
    if (this.readRepairManager && this.capturingAggregator) {
      const allResponses = this.capturingAggregator.lastResponses;
      this.readRepairManager.maybeRepair(response, allResponses, tableName, key);
      this.capturingAggregator.clear();
    }

    return response.item;
  }

  /**
   * Create a table on all replicas via quorum.
   */
  async createTable(input: any): Promise<void> {
    this.requireStarted();
    const op: QuorumOp = {
      kind: 'create-table',
      input,
      timestamp: Date.now(),
    };
    await this.executeWrite(op);
  }

  /**
   * Delete a table on all replicas via quorum.
   */
  async deleteTable(tableName: string): Promise<void> {
    this.requireStarted();
    const op: QuorumOp = {
      kind: 'delete-table',
      tableName,
      timestamp: Date.now(),
    };
    await this.executeWrite(op);
  }

  /**
   * Get the local ItemStore (for direct reads / anti-entropy).
   */
  getStore(): ItemStore {
    return this.store;
  }

  /**
   * Get the ReadRepairManager instance (for monitoring/testing).
   */
  getReadRepairManager(): ReadRepairManager | null {
    return this.readRepairManager;
  }

  /**
   * Get the hinted handoff queue (for monitoring/testing).
   */
  getHandoffQueue(): HintedHandoffQueue | null {
    return this.handoffQueue;
  }

  /**
   * Get the total number of pending hints across all targets.
   */
  getPendingHintCount(): number {
    return this.handoffQueue?.size() ?? 0;
  }

  /**
   * Get pending hint count for a specific target.
   */
  getPendingHintCountFor(targetNodeId: string): number {
    return this.handoffQueue?.sizeFor(targetNodeId) ?? 0;
  }

  /**
   * Manually trigger hint drain for a specific target (used in tests
   * and after partition heal detection).
   */
  async drainHintsForTarget(targetNodeId: string): Promise<number> {
    if (!this.handoffQueue) return 0;
    let drained = 0;

    for await (const hint of this.handoffQueue.drain(targetNodeId)) {
      try {
        const op: QuorumOp = JSON.parse(hint.payload.toString());
        const abortController = new AbortController();
        await this.transport.send(targetNodeId, op, abortController.signal);
        await this.handoffQueue.ack(hint.id);
        drained++;
      } catch {
        // Replay failed — nack so it stays in the queue for retry
        await this.handoffQueue.nack(hint.id);
        break; // Stop draining this target if it's still unavailable
      }
    }
    return drained;
  }

  // ─── Internal ──────────────────────────────────────────────────────────────

  /**
   * Execute a write operation via QuorumProtocol.
   */
  private async executeWrite(op: QuorumOp): Promise<QuorumOpResponse> {
    const partition = this.buildPartition();
    const consistency: ConsistencyLevel = this.resolveWriteConsistency();
    return this.protocol!.execute(
      partition,
      op,
      consistency,
      this.options.replicaTimeoutMs
    );
  }

  /**
   * Execute a read operation via QuorumProtocol.
   */
  private async executeRead(op: QuorumOp): Promise<QuorumOpResponse> {
    const partition = this.buildPartition();
    const consistency: ConsistencyLevel = this.resolveReadConsistency();
    return this.protocol!.execute(
      partition,
      op,
      consistency,
      this.options.replicaTimeoutMs
    );
  }

  /**
   * Apply an operation to the local store.
   */
  private async applyLocally(op: QuorumOp): Promise<QuorumOpResponse> {
    switch (op.kind) {
      case 'put': {
        await this.store.put(op.tableName, op.item);
        return { nodeId: this.nodeId, success: true, timestamp: op.timestamp };
      }
      case 'delete': {
        const old = await this.store.delete(op.tableName, op.key);
        return { nodeId: this.nodeId, success: true, item: old ?? undefined, timestamp: op.timestamp };
      }
      case 'create-table': {
        try {
          this.store.createTable(op.input);
        } catch (err: any) {
          if (err?.name !== 'ResourceInUseException') throw err;
        }
        return { nodeId: this.nodeId, success: true, timestamp: op.timestamp };
      }
      case 'delete-table': {
        try {
          await this.store.deleteTable(op.tableName);
        } catch (err: any) {
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { nodeId: this.nodeId, success: true, timestamp: op.timestamp };
      }
      case 'get': {
        const item = await this.store.get(op.tableName, op.key);
        return { nodeId: this.nodeId, success: true, item: item ?? undefined, timestamp: op.timestamp };
      }
      default:
        throw new Error(`Unknown quorum op kind: ${(op as any).kind}`);
    }
  }

  /**
   * Build a Partition descriptor for the QuorumProtocol.
   */
  private buildPartition(): Partition<unknown> {
    const otherReplicas = this.replicas.filter(r => r !== this.nodeId);
    const policy: ReplicationPolicy = {
      kind: 'quorum',
      rf: this.options.replicationFactor,
      r: this.options.readQuorum,
      w: this.options.writeQuorum,
    };

    return makePartition({
      id: 'default-partition',
      keyRange: { lo: null, hi: null },
      owner: this.nodeId,
      replicas: otherReplicas,
      replicationPolicy: policy,
      version: 0,
    });
  }

  /**
   * Resolve write consistency level from W configuration.
   * W=1 -> ONE, W=majority -> QUORUM, W=RF -> ALL
   */
  private resolveWriteConsistency(): ConsistencyLevel {
    const { writeQuorum, replicationFactor } = this.options;
    if (writeQuorum >= replicationFactor) return 'ALL';
    if (writeQuorum > 1) return 'QUORUM';
    return 'ONE';
  }

  /**
   * Resolve read consistency level from R configuration.
   * R=1 -> ONE, R=majority -> QUORUM, R=RF -> ALL
   */
  private resolveReadConsistency(): ConsistencyLevel {
    const { readQuorum, replicationFactor } = this.options;
    if (readQuorum >= replicationFactor) return 'ALL';
    if (readQuorum > 1) return 'QUORUM';
    return 'ONE';
  }

  /**
   * Periodically drain hints for all known targets.
   */
  private async drainHints(): Promise<void> {
    if (!this.handoffQueue) return;

    for (const replica of this.replicas) {
      if (replica === this.nodeId) continue;
      const hintCount = this.handoffQueue.sizeFor(replica);
      if (hintCount > 0) {
        try {
          await this.drainHintsForTarget(replica);
        } catch {
          // Target still unavailable — will retry on next interval
        }
      }
    }
  }

  private requireStarted(): void {
    if (!this.started || !this.protocol) {
      throw new Error('QuorumReplicationLayer not started — call start() first');
    }
  }
}

/**
 * Convenience: create a QuorumReplicationLayer with an InProcessReplicaTransport.
 * Useful for testing multi-node quorum clusters in a single process.
 */
export function createInProcessQuorumCluster(
  nodeIds: string[],
  options: QuorumReplicationOptions
): { layers: Map<string, QuorumReplicationLayer>; transport: InProcessReplicaTransport } {
  const transport = new InProcessReplicaTransport();
  const layers = new Map<string, QuorumReplicationLayer>();

  for (const nodeId of nodeIds) {
    const store = new ItemStore();
    transport.registerStore(nodeId, store);

    const layer = new QuorumReplicationLayer({
      nodeId,
      replicas: nodeIds,
      quorumOptions: options,
      store,
      replicaTransport: transport,
    });
    layers.set(nodeId, layer);
  }

  return { layers, transport };
}
