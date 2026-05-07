/**
 * ClusterManager — thin facade over the production `DistributedRaftNode`.
 *
 * This used to be a placeholder skeleton from Phase 8.1. The real Raft
 * implementation lives in `./raft/DistributedRaftNode.ts`, which wraps
 * distributed-core's `Cluster` + `RaftNode` + `DynamoStateMachine`. This
 * facade keeps the historical `ClusterManager` API surface intact for the
 * handful of callers/tests that still use it, while delegating all consensus
 * work to the real Raft node.
 *
 * Two execution modes:
 *
 *   1. Single-node (default when peers is empty or only contains self):
 *      Skips Raft entirely and operates directly against an in-process
 *      ItemStore. This preserves the prior cheap test path.
 *
 *   2. Clustered (peers contain other nodeIds):
 *      Spins up a `DistributedRaftNode` (in-memory transport by default for
 *      tests; pass `useInMemoryTransport: false` for real TCP). All writes
 *      go through Raft consensus; reads are served from the local state
 *      machine, optionally with `readIndex` for linearizability.
 *
 * New code should prefer `DistributedRaftNode` directly — it has a richer
 * API (waitForLeadership, role/leader change events, batchPut, etc.) and
 * does not pretend to be a single-node store. See `src/index.ts`.
 */

import { ItemStore } from '../store/ItemStore';
import { Item, Key } from '../types';
import { putItem } from '../operations/put-item';
import { getItem, GetItemOutput } from '../operations/get-item';
import { DistributedRaftNode } from './raft/DistributedRaftNode';

interface PutItemInput { tableName: string; item: Item }
interface GetItemInput { tableName: string; key: Key; consistentRead?: boolean }

export interface ClusterConfig {
  nodeId: string;
  /** Peer nodeIds. Including self is allowed and ignored. */
  peers: string[];
  /** HTTP/API port (kept for API back-compat; not used by the facade). */
  port?: number;
  /**
   * Cluster transport port (Raft/gossip). Default: 9000. Only used when
   * peers contains nodes other than self.
   */
  clusterPort?: number;
  /**
   * Use distributed-core's in-memory transport instead of TCP. Default: true.
   * In-memory transport is intended for tests; production deployments should
   * pass `false` (and configure `clusterPort` / `dataDir` appropriately).
   */
  useInMemoryTransport?: boolean;
  /** Raft data directory. Default: './data/raft'. */
  dataDir?: string;
}

/**
 * `ReplicatedLogEntry` is retained as an exported type for back-compat with
 * any pre-Phase-8 callers that imported it. The real Raft log entry shape
 * is owned by distributed-core; see `RaftLogEntry` if you need the canonical
 * type.
 */
export interface ReplicatedLogEntry {
  index: number;
  term: number;
  operation: 'PUT' | 'UPDATE' | 'DELETE' | 'CREATE_TABLE' | 'DELETE_TABLE';
  tableName: string;
  data: unknown;
}

export class ClusterManager {
  private readonly nodeId: string;
  private readonly peers: string[]; // peers OTHER than self
  private readonly clustered: boolean;

  // Single-node mode: a private in-process store.
  private readonly localStore: ItemStore;

  // Clustered mode: backed by the real DistributedRaftNode.
  private raftNode: DistributedRaftNode | null = null;
  private readonly raftConfig: {
    clusterPort: number;
    useInMemoryTransport: boolean;
    dataDir: string;
  };

  // Single-node mode bookkeeping (clustered mode delegates to RaftNode).
  private singleNodeStarted = false;

  constructor(config: ClusterConfig) {
    this.nodeId = config.nodeId;
    this.peers = (config.peers ?? []).filter(p => {
      // Strip self by id or by host:port-style "<id>:<port>"
      if (p === this.nodeId) return false;
      const idPart = p.includes(':') ? p.split(':')[0] : p;
      return idPart !== this.nodeId;
    });
    this.clustered = this.peers.length > 0;
    this.localStore = new ItemStore();
    this.raftConfig = {
      clusterPort: config.clusterPort ?? 9000,
      useInMemoryTransport: config.useInMemoryTransport ?? true,
      dataDir: config.dataDir ?? './data/raft',
    };
  }

  /**
   * Start the cluster node. In single-node mode this is a no-op apart from
   * marking the node as leader. In clustered mode this boots the underlying
   * `DistributedRaftNode` (which joins/forms the cluster and runs election).
   */
  async start(): Promise<void> {
    if (!this.clustered) {
      this.singleNodeStarted = true;
      return;
    }

    this.raftNode = new DistributedRaftNode({
      nodeId: this.nodeId,
      peers: this.peers,
      clusterPort: this.raftConfig.clusterPort,
      useInMemoryTransport: this.raftConfig.useInMemoryTransport,
      dataDir: this.raftConfig.dataDir,
    });
    await this.raftNode.start();
  }

  /**
   * Stop the cluster node and release any consensus resources.
   */
  async stop(): Promise<void> {
    if (this.raftNode) {
      await this.raftNode.stop();
      this.raftNode = null;
    }
    this.singleNodeStarted = false;
  }

  /**
   * Check if this node is the current leader. Single-node mode is always
   * leader once started.
   */
  isLeaderNode(): boolean {
    if (!this.clustered) return this.singleNodeStarted;
    return this.raftNode?.isLeader() ?? false;
  }

  /**
   * Get the current leader's nodeId, or null if unknown / not started.
   */
  getLeaderId(): string | null {
    if (!this.clustered) return this.singleNodeStarted ? this.nodeId : null;
    return this.raftNode?.getLeaderId() ?? null;
  }

  /**
   * Local ItemStore. In single-node mode this is the only store. In
   * clustered mode this returns the state machine's store (the authoritative
   * Raft state for this node).
   */
  getStore(): ItemStore {
    if (this.raftNode) return this.raftNode.getStore();
    return this.localStore;
  }

  /**
   * Underlying `DistributedRaftNode` (clustered mode only). Exposed for
   * callers that need richer raft APIs (waitForLeadership, event handlers,
   * batch ops). Returns null in single-node mode.
   */
  getRaftNode(): DistributedRaftNode | null {
    return this.raftNode;
  }

  /**
   * Replicated PutItem. In clustered mode this proposes through Raft; in
   * single-node mode it writes directly to the local store. Throws if this
   * node is not the leader.
   */
  async replicatedPutItem(input: PutItemInput): Promise<void> {
    if (!this.isLeaderNode()) {
      throw new Error('Not the leader — forward this request to the leader');
    }
    if (this.raftNode) {
      await this.raftNode.put(input.tableName, input.item);
      return;
    }
    putItem(this.localStore, input);
  }

  /**
   * Replicated GetItem. ConsistentRead requires the leader (in clustered
   * mode this triggers a `readIndex`); eventual reads are served locally.
   */
  async replicatedGetItem(input: GetItemInput): Promise<GetItemOutput> {
    if (input.consistentRead && !this.isLeaderNode()) {
      throw new Error('ConsistentRead requires leader — forward to leader');
    }
    // Use the same getItem path so projections / GetItemOutput shape match.
    // For a clustered consistent read we still go through `getItem` against
    // the local store, but only after `RaftNode.get(..., true)` issues a
    // readIndex to ensure our state is up-to-date with the latest commit.
    if (this.raftNode && input.consistentRead) {
      // readIndex side-effect: confirms leadership / freshness. We discard
      // the value because `getItem` returns the richer GetItemOutput shape.
      await this.raftNode.get(input.tableName, input.key, true);
    }
    return getItem(this.getStore(), input);
  }
}
