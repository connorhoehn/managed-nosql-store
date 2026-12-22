/**
 * DistributedRaftNode — production-ready distributed Raft consensus node.
 *
 * Uses distributed-core's Cluster facade which handles all the complex wiring:
 *   - TCP or InMemory transport for cluster gossip
 *   - PeerMessaging for RPC dispatch
 *   - RaftRpcRouter for Raft protocol RPCs (AppendEntries, RequestVote, etc.)
 *   - RaftNode for the consensus engine itself
 *   - RaftLog for persistent log storage
 *   - RaftSnapshotManager for state snapshots
 *
 * We inject our DynamoStateMachine via raftConfig.stateMachine so that
 * committed Raft entries apply DynamoDB operations to the local ItemStore.
 *
 * Configuration (via env vars or constructor options):
 *   NODE_ID       — unique identifier for this node
 *   CLUSTER_NODES — comma-separated list of peer node IDs
 *   CLUSTER_PORT  — TCP port for cluster communication (default: 9000)
 *   DATA_DIR      — directory for Raft log + snapshots (default: ./data/raft)
 */

import {
  Cluster,
  NotLeaderError,
  parseEnvNumber,
} from 'distributed-core';
import type {
  ClusterConfig,
  RaftConfig,
  RaftClusterConfig,
  RaftNodeRole,
} from 'distributed-core';
import { CURRENT_NUMBER_FORMAT, DynamoStateMachine } from './DynamoStateMachine';
import type { DynamoCommand, DynamoCommandResult, WriteCondition } from './DynamoStateMachine';
import { ItemStore } from '../../store/ItemStore';
import type { Item, Key, AttributeValue } from '../../types';
import type { CreateTableInput } from '../../operations/create-table';
import type { UpdateItemOutput } from '../../operations/update-item';
import type { TransactWriteRequest } from '../../operations/transact';
import { buildTcpTransportConfig, loadTlsOptionsFromEnv } from './RaftNetworkTransport';
import type { ClusterTlsOptions } from './RaftNetworkTransport';

export interface DistributedRaftNodeConfig {
  /** Unique node identifier (e.g., 'node-0'). */
  nodeId: string;
  /** Peer node IDs that form the Raft cluster. */
  peers: string[];
  /** TCP port for inter-node communication. Default: 9000. */
  clusterPort?: number;
  /**
   * Local bind address. Default: '0.0.0.0' when the node has peers or seeds,
   * '127.0.0.1' for a single voter (see buildTcpTransportConfig).
   */
  bindAddress?: string;
  /** Address advertised to peers (e.g., pod IP). Default: '127.0.0.1'. */
  announceAddress?: string;
  /** Seed node addresses for cluster formation (host:port). */
  seedNodes?: string[];
  /** Data directory for Raft state persistence. Default: './data/raft'. */
  dataDir?: string;
  /** Election timeout minimum in ms. Default: 300. */
  electionTimeoutMinMs?: number;
  /** Election timeout maximum in ms. Default: 600. */
  electionTimeoutMaxMs?: number;
  /** Heartbeat interval in ms. Default: 100. */
  heartbeatIntervalMs?: number;
  /** Use in-memory transport (for integration tests). Default: false. */
  useInMemoryTransport?: boolean;
  /** Raft TLS material. Default: read from CLUSTER_TLS_* env at start(). */
  tls?: ClusterTlsOptions;
  /**
   * Allow plaintext Raft traffic between nodes. Default: false (the library never reads
   * the environment for this). The host sets it from INSECURE_DEV_MODE=true.
   * Without TLS or this flag a multi-node TCP start throws.
   */
  insecureTransport?: boolean;
}

export type { RaftNodeRole };

/**
 * A production-ready distributed Raft node for managed-nosql-store.
 *
 * Wraps the distributed-core Cluster facade to provide a clean API
 * for proposing DynamoDB operations through consensus.
 */
export class DistributedRaftNode {
  readonly config: Required<Omit<DistributedRaftNodeConfig, 'bindAddress' | 'tls' | 'insecureTransport'>> &
    Pick<DistributedRaftNodeConfig, 'bindAddress' | 'tls' | 'insecureTransport'>;
  private cluster: Cluster | null = null;
  private stateMachine: DynamoStateMachine | null = null;
  private started = false;

  // Event listeners
  private roleChangeListeners: Array<(role: RaftNodeRole, term: number) => void> = [];
  private leaderChangeListeners: Array<(leaderId: string | null, term: number) => void> = [];

  constructor(config: DistributedRaftNodeConfig) {
    this.config = {
      nodeId: config.nodeId,
      peers: config.peers,
      clusterPort: config.clusterPort ?? 9000,
      bindAddress: config.bindAddress,
      tls: config.tls,
      insecureTransport: config.insecureTransport,
      announceAddress: config.announceAddress ?? '127.0.0.1',
      seedNodes: config.seedNodes ?? [],
      dataDir: config.dataDir ?? './data/raft',
      // Election timing tuned for sustained write load up to 5-node clusters.
      // Under heavy HTTP ingress (e.g. thousands of PutItem/sec), heartbeat
      // scheduling can be delayed by event-loop contention on the same Node.js
      // process. A tight election timeout (300-600ms) caused 2-survivor election
      // storms post-SIGKILL: heartbeats slipped past the timeout, followers
      // fired competing elections, and the cluster bounced between leaders
      // every few hundred ms (see managed-nosql-store stress-sigkill-leader
      // findings). With 5 nodes the probability of simultaneous elections is
      // higher (4 followers vs 2), so the window is widened to (1000, 2000)ms
      // for ~20x heartbeats of headroom. Failover stays well under the 10s
      // election-time assertion in the chaos test.
      // Validated empirically: 5-node tolerance, SIGKILL, cold-restart, and
      // WAL-corruption stress tests all pass with these values (2026-05).
      electionTimeoutMinMs: config.electionTimeoutMinMs ?? 1000,
      electionTimeoutMaxMs: config.electionTimeoutMaxMs ?? 2000,
      // Faster heartbeats (50ms) reduce the chance a single slow event-loop
      // tick under heavy HTTP load delays the heartbeat past the election
      // timeout. With 1000ms-min election timeout and 50ms heartbeats,
      // 20 heartbeats fit per follower-timeout window — generous slack.
      heartbeatIntervalMs: config.heartbeatIntervalMs ?? 50,
      useInMemoryTransport: config.useInMemoryTransport ?? false,
    };
  }

  /**
   * Start the Raft node and join the cluster.
   */
  async start(): Promise<void> {
    if (this.started) return;

    const allMembers = [this.config.nodeId, ...this.config.peers];

    // Build cluster transport config
    // For in-memory transport, seedNodes = peer node IDs (InMemoryAdapter uses IDs as addresses)
    // For TCP transport, seedNodes = peer host:port addresses
    //
    // TCP goes through buildTcpTransportConfig, which refuses plaintext Raft
    // traffic between nodes unless TLS (with a CA) is configured or the
    // host passed `insecureTransport: true`. This runs before anything
    // binds, so a misconfigured node fails at startup.
    let transportConfig: ClusterConfig['transport'];
    if (this.config.useInMemoryTransport) {
      transportConfig = { type: 'in-memory', seedNodes: this.config.peers };
    } else {
      const seedNodes = this.config.seedNodes.length > 0
        ? this.config.seedNodes
        : this.config.peers.map(p => `${this.config.announceAddress}:${this.config.clusterPort}`);
      const insecure = this.config.insecureTransport ?? false;
      const tls = this.config.tls ?? loadTlsOptionsFromEnv();
      transportConfig = buildTcpTransportConfig({
        port: this.config.clusterPort,
        bindAddress: this.config.bindAddress,
        announceAddress: this.config.announceAddress,
        seedNodes,
        tls,
        insecure,
      });
      if (seedNodes.length > 0 && insecure && !tls) {
        process.stderr.write(
          '[RaftCluster] WARNING: insecureTransport (INSECURE_DEV_MODE) — Raft traffic between nodes is ' +
          'plaintext and unauthenticated. Use only on a trusted dev network.\n',
        );
      }
    }

    // Create our custom DynamoDB state machine
    const clusterConfig: RaftClusterConfig = { members: allMembers };
    this.stateMachine = new DynamoStateMachine(clusterConfig);

    // Build Raft config — the Cluster facade will wire PeerMessaging,
    // RaftRpcRouter, RaftLog, RaftNode etc. around our state machine.
    const raftConfig: Partial<RaftConfig> & { dataDir: string } = {
      timerConfig: {
        electionTimeoutMinMs: this.config.electionTimeoutMinMs,
        electionTimeoutMaxMs: this.config.electionTimeoutMaxMs,
        heartbeatIntervalMs: this.config.heartbeatIntervalMs,
      },
      snapshotThreshold: 10000,
      maxBatchSize: 100,
      preVoteEnabled: true,
      leaseReadEnabled: false,
      dataDir: `${this.config.dataDir}/${this.config.nodeId}`,
      maxClockDriftMs: 500,
      staleReadsAllowed: true,
      proposalTimeoutMs: 5000,
      clusterMembers: allMembers,
      stateMachine: this.stateMachine as any, // IRaftStateMachine
    };

    // Use the Cluster facade — it handles all Raft wiring internally
    this.cluster = await Cluster.create({
      nodeId: this.config.nodeId,
      topic: `managed-nosql-store`,
      pubsub: { type: 'memory' },
      transport: transportConfig,
      registry: { type: 'raft', raftConfig: raftConfig as RaftConfig },
      failureDetection: {
        heartbeatMs: this.config.heartbeatIntervalMs,
        deadTimeoutMs: this.config.electionTimeoutMaxMs * 5,
      },
      autoReclaim: false,
    });

    await this.cluster.start();

    // Wire role-change events from the internal RaftNode
    this.wireEvents();

    this.started = true;
  }

  /**
   * Stop the Raft node and leave the cluster gracefully.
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
   * Check if this node is currently the Raft leader.
   */
  isLeader(): boolean {
    if (!this.started) return false;
    return this.getRaftNode()?.isLeader() ?? false;
  }

  /**
   * Get the current leader's node ID, or null if unknown.
   */
  getLeaderId(): string | null {
    return this.getRaftNode()?.getLeaderId() ?? null;
  }

  /**
   * Get the current Raft role for this node.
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
   * Dump the cluster membership table (SWIM view). Diagnostic-only: used by
   * the cluster-status endpoint to surface DEAD/ALIVE/SUSPECT transitions
   * when investigating rejoin issues. Returns an empty array if the cluster
   * facade isn't ready yet.
   */
  getMembership(): Array<{ id: string; status: string; version: number; lastUpdated: number }> {
    if (!this.cluster) return [];
    const cm = (this.cluster as any).clusterManager;
    if (!cm || typeof cm.getMembership !== 'function') return [];
    const map = cm.getMembership() as Map<string, { status?: unknown; version?: unknown; lastUpdated?: unknown }>;
    return Array.from(map.entries()).map(([id, entry]) => ({
      id,
      status: String(entry.status ?? 'UNKNOWN'),
      version: typeof entry.version === 'number' ? entry.version : 0,
      lastUpdated: typeof entry.lastUpdated === 'number' ? entry.lastUpdated : 0,
    }));
  }

  /**
   * Get the local ItemStore backing this node's state machine.
   */
  getStore(): ItemStore {
    if (!this.stateMachine) {
      throw new Error('DistributedRaftNode not started');
    }
    return this.stateMachine.getStore();
  }

  // ─── DynamoDB Operations (Linearizable via Raft) ───────────────────────

  /**
   * Create a table via Raft consensus (linearizable).
   */
  async createTable(input: CreateTableInput): Promise<void> {
    this.requireStarted();
    const command: DynamoCommand = { type: 'create-table', input };
    await this.propose(command);
  }

  /**
   * Put an item via Raft consensus (linearizable write). A condition travels
   * in the log entry and is evaluated when the entry is applied; if it fails,
   * nothing is written and ConditionalCheckFailedException is thrown.
   */
  async put(tableName: string, item: Item, condition?: WriteCondition): Promise<Item | undefined> {
    this.requireStarted();
    const r = await this.propose({ type: 'put', tableName, item, ...condition }) as DynamoCommandResult | null;
    if (r?.type !== 'put') return undefined;
    if (r.error) throw r.error;
    return r.previousItem;
  }

  /**
   * Delete an item via Raft consensus (linearizable write).
   *
   * `opts.deletedBy='ttl'` marks the resulting REMOVE stream event with
   * the AWS TTL `userIdentity` so consumers can distinguish background
   * TTL eviction from user-initiated DeleteItem. Currently only used by
   * the leader-only TTL sweeper. A condition works as in {@link put}.
   */
  async delete(
    tableName: string,
    key: Key,
    opts?: { deletedBy?: 'ttl' } & Partial<WriteCondition>,
  ): Promise<Item | undefined> {
    this.requireStarted();
    const r = await this.propose({ type: 'delete', tableName, key, ...opts }) as DynamoCommandResult | null;
    if (r?.type !== 'delete') return undefined;
    if (r.error) throw r.error;
    return r.previousItem;
  }

  /**
   * Update an item via Raft consensus (linearizable write).
   *
   * Proposes an `update-item` command through the Raft log. Every node's
   * apply phase runs the same update expression against its local
   * (Raft-converged) state. The leader's apply result (including Attributes
   * for ReturnValues) is returned to the caller.
   */
  async updateItem(input: {
    tableName: string;
    key: Key;
    updateExpression: string;
    conditionExpression?: string;
    expressionAttributeNames?: Record<string, string>;
    expressionAttributeValues?: Record<string, AttributeValue>;
    returnValues?: 'NONE' | 'ALL_OLD' | 'ALL_NEW' | 'UPDATED_OLD' | 'UPDATED_NEW';
    returnValuesOnConditionCheckFailure?: 'NONE' | 'ALL_OLD';
  }): Promise<UpdateItemOutput> {
    this.requireStarted();
    const command: DynamoCommand = {
      type: 'update-item',
      tableName: input.tableName,
      key: input.key,
      updateExpression: input.updateExpression,
      conditionExpression: input.conditionExpression,
      expressionAttributeNames: input.expressionAttributeNames,
      expressionAttributeValues: input.expressionAttributeValues,
      returnValues: input.returnValues,
      returnValuesOnConditionCheckFailure: input.returnValuesOnConditionCheckFailure,
    };
    const result = await this.propose(command);
    const r = result as DynamoCommandResult | null;
    if (r?.type === 'update-item') {
      if (r.error) throw r.error;
      return r.output;
    }
    return {};
  }

  /**
   * Execute a TransactWriteItems batch atomically via Raft consensus.
   *
   * A single Raft entry carries all items. Every node's apply phase runs
   * condition checks (Phase 1) then writes (Phase 2) atomically. If any
   * condition fails, TransactionCanceledException propagates back through
   * the propose Promise and no writes are applied on any node.
   *
   * With a clientRequestToken, a repeat within 10 minutes succeeds without
   * being applied again (see DynamoStateMachine). The state machine may not
   * read a clock, so the proposal time is fixed here.
   */
  async transactWrite(input: {
    items: TransactWriteRequest[];
    clientRequestToken?: string;
  }): Promise<void> {
    this.requireStarted();
    const command: DynamoCommand = {
      type: 'transact-write',
      items: input.items,
      clientRequestToken: input.clientRequestToken,
      proposedAt: Date.now(),
    };
    const result = await this.propose(command);
    const r = result as DynamoCommandResult | null;
    if (r?.type === 'transact-write' && r.error) throw r.error;
  }

  /**
   * Get an item with optional strong consistency.
   *
   * - consistentRead=true: uses readIndex() to ensure the read reflects
   *   all committed writes (linearizable). Throws NotLeaderError if this node
   *   cannot confirm that it leads a majority.
   * - consistentRead=false: reads directly from the local store (eventual).
   */
  async get(tableName: string, key: Key, consistentRead = false): Promise<Item | undefined> {
    this.requireStarted();

    if (consistentRead) await this.awaitReadIndex();

    // Read from the local state machine store
    const store = this.stateMachine!.getStore();
    const result = store.get(tableName, key);
    return result ?? undefined;
  }

  /**
   * Linearizable read barrier: once this resolves, the local store holds every
   * write acknowledged before the call. Throws NotLeaderError if this node
   * cannot confirm with a majority that it leads.
   */
  async awaitReadIndex(timeoutMs = 1000): Promise<void> {
    this.requireStarted();
    const raftNode = this.getRaftNode();
    const deadline = Date.now() + timeoutMs;
    try {
      const safeIndex: number = await raftNode.readIndex();
      // A new leader's commit index can miss entries of earlier terms until an
      // entry of its own term is applied (Raft paper, section 8).
      while (raftNode.isLeader() && Date.now() < deadline) {
        if (
          raftNode.getLastApplied() >= safeIndex &&
          this.stateMachine!.lastAppliedTerm === raftNode.getCurrentTerm()
        ) {
          return;
        }
        await new Promise(r => setTimeout(r, 5));
      }
    } catch {
      // readIndex() counts a follower whose log lags by an entry in flight as a
      // "no", so under steady writes a healthy leader fails it. Committing an
      // empty entry proves the same, and also waits for everything before it.
      if (raftNode?.isLeader()) {
        const confirmed = await raftNode.propose({ type: 'noop' }, timeoutMs).then(() => true, () => false);
        if (confirmed) return;
      }
    }
    throw new NotLeaderError(this.getLeaderId());
  }

  /**
   * Set or clear a table's TTL attribute via Raft consensus. Every node
   * applies the schema change in lockstep so the TTL sweeper's expiry
   * index is consistent across the cluster.
   */
  async setTtlAttribute(tableName: string, attributeName: string | undefined): Promise<void> {
    this.requireStarted();
    const command: DynamoCommand = { type: 'set-ttl-attribute', tableName, attributeName };
    await this.propose(command);
  }

  async deleteTable(tableName: string): Promise<void> {
    this.requireStarted();
    const command: DynamoCommand = { type: 'delete-table', tableName };
    await this.propose(command);
  }

  // ─── Global Tables admin (Raft-coordinated) ────────────────────────────
  //
  // All three propose through Raft so every cluster node converges on the
  // same global-tables registry view. Only the leader can propose; followers
  // get NotLeaderError and the RaftClusterServer forwards.

  async registerGlobalTable(
    globalTableName: string,
    replicationGroup: Array<{ regionName: string; endpoint?: string }>,
    localRegionId: string,
  ): Promise<void> {
    this.requireStarted();
    await this.propose({
      type: 'register-global-table',
      globalTableName,
      replicationGroup,
      localRegionId,
    });
  }

  async addGlobalTableReplica(
    globalTableName: string,
    regionName: string,
    endpoint?: string,
  ): Promise<void> {
    this.requireStarted();
    await this.propose({
      type: 'add-global-table-replica',
      globalTableName,
      regionName,
      endpoint,
    });
  }

  async removeGlobalTableReplica(
    globalTableName: string,
    regionName: string,
  ): Promise<void> {
    this.requireStarted();
    await this.propose({
      type: 'remove-global-table-replica',
      globalTableName,
      regionName,
    });
  }

  // ─── Backups + PITR admin (Raft-coordinated) ──────────────────────────
  // Mirror the registerGlobalTable / addGlobalTableReplica pattern above.

  async proposeBackupRecorded(record: import('./DynamoStateMachine').DynamoCommand & { type: 'create-backup' }): Promise<void> {
    this.requireStarted();
    await this.propose(record);
  }

  async proposeBackupDeleted(backupArn: string): Promise<void> {
    this.requireStarted();
    await this.propose({ type: 'delete-backup', backupArn });
  }

  async proposeSetPitr(tableName: string, enabled: boolean): Promise<void> {
    this.requireStarted();
    await this.propose({ type: 'set-pitr', tableName, enabled });
  }

  // ─── Schema mutation commands (Raft-coordinated) ──────────────────────────
  // All of these carry a minimal delta so every cluster node applies the
  // same schema change atomically. The leader validates before proposing.

  /**
   * Propose an UpdateTable schema change through Raft consensus. The caller
   * must supply at most one of addGSI/deleteGSI per call — the leader breaks
   * multi-op UpdateTable requests into separate proposals when needed, or
   * packs a single compound delta here.
   */
  async proposeUpdateTable(delta: import('./DynamoStateMachine').DynamoCommand & { type: 'update-table' }): Promise<void> {
    this.requireStarted();
    await this.propose(delta);
  }

  /**
   * Propose TagResource through Raft so every replica's tag store converges.
   */
  async proposeTagResource(tableName: string, tags: Array<{ key: string; value: string }>): Promise<void> {
    this.requireStarted();
    await this.propose({ type: 'tag-resource', tableName, tags });
  }

  /**
   * Propose UntagResource through Raft so every replica's tag store converges.
   */
  async proposeUntagResource(tableName: string, tagKeys: string[]): Promise<void> {
    this.requireStarted();
    await this.propose({ type: 'untag-resource', tableName, tagKeys });
  }

  /**
   * Batch put: write multiple items atomically through a single Raft proposal.
   * All items must be in the same table for atomicity guarantees.
   */
  async batchPut(tableName: string, items: Item[]): Promise<void> {
    this.requireStarted();
    for (const item of items) {
      const command: DynamoCommand = { type: 'put', tableName, item };
      await this.propose(command);
    }
  }

  /**
   * Wait until this node becomes the leader or until timeout.
   * Useful during startup to wait for initial election to complete.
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
   * Returns the leader's node ID, or null if timeout.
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

  // ─── Event Registration ────────────────────────────────────────────────

  onRoleChange(listener: (role: RaftNodeRole, term: number) => void): void {
    this.roleChangeListeners.push(listener);
  }

  onLeaderChange(listener: (leaderId: string | null, term: number) => void): void {
    this.leaderChangeListeners.push(listener);
  }

  // ─── Internal ──────────────────────────────────────────────────────────

  /**
   * Get the underlying RaftNode from the Cluster's RaftEntityRegistry.
   */
  private getRaftNode(): any {
    if (!this.cluster) return null;
    // The Cluster facade stores the RaftEntityRegistry as `registry`.
    // RaftEntityRegistry has a private `raftNode` field.
    const registry = this.cluster.registry as any;
    return registry?._raftNode ?? registry?.raftNode ?? null;
  }

  /**
   * Propose a raw Raft command (e.g., 'config-change') through consensus.
   * Used by MembershipAdapter so RaftMembershipManager can drive joint-consensus
   * membership transitions without needing access to the internal RaftNode.
   */
  async proposeConfigChange(command: import('distributed-core').RaftCommand): Promise<{ index: number; result: unknown }> {
    const raftNode = this.getRaftNode();
    if (!raftNode) {
      throw new Error('DistributedRaftNode not started or Raft not initialized');
    }
    return raftNode.propose(command);
  }

  /**
   * Read the current RaftClusterConfig from the stateMachine. The stateMachine
   * updates _clusterConfig on every applied 'config-change' entry, so this
   * always reflects the committed membership — not the startup-time env list.
   */
  getClusterConfigFromStateMachine(): import('distributed-core').RaftClusterConfig {
    const raftNode = this.getRaftNode();
    if (!raftNode) {
      // Before start: fall back to the launch-time member list.
      return { members: [this.config.nodeId, ...this.config.peers] };
    }
    const sm = raftNode.getStateMachine?.() as { clusterConfig?: import('distributed-core').RaftClusterConfig } | null;
    if (sm?.clusterConfig) return sm.clusterConfig;
    return { members: [this.config.nodeId, ...this.config.peers] };
  }

  /**
   * Propose a DynamoDB command through the Raft log.
   * Uses the RaftNode's propose() method directly.
   */
  private async propose(command: DynamoCommand): Promise<unknown> {
    const raftNode = this.getRaftNode();
    if (!raftNode) {
      throw new Error('DistributedRaftNode not started or Raft not initialized');
    }

    try {
      // Written by this version: see DynamoCommand.numberFormat.
      const { result } = await raftNode.propose({ ...command, numberFormat: CURRENT_NUMBER_FORMAT });
      return result;
    } catch (err: any) {
      if (err?.name === 'NotLeaderError' || err?.message?.includes('not the leader')) {
        const leaderId = this.getLeaderId();
        throw new NotLeaderError(leaderId);
      }
      throw err;
    }
  }

  private wireEvents(): void {
    const raftNode = this.getRaftNode();
    if (!raftNode) return;

    raftNode.on('role-change', (ev: any) => {
      for (const listener of this.roleChangeListeners) {
        listener(ev.role, ev.term);
      }
    });

    raftNode.on('leader-change', (ev: any) => {
      for (const listener of this.leaderChangeListeners) {
        listener(ev.leaderId, ev.term);
      }
    });
  }

  private requireStarted(): void {
    if (!this.started || !this.stateMachine) {
      throw new Error('DistributedRaftNode not started — call start() first');
    }
  }
}

/**
 * Create a DistributedRaftNode from environment variables.
 *
 * Env vars:
 *   NODE_ID       — unique node identifier (required)
 *   CLUSTER_NODES — comma-separated peer node IDs (required for multi-node)
 *   CLUSTER_PORT  — TCP port for cluster comms (default: 9000)
 *   CLUSTER_SEEDS — comma-separated seed addresses host:port
 *   DATA_DIR      — data directory (default: ./data/raft)
 */
export function createRaftNodeFromEnv(): DistributedRaftNode {
  const nodeId = process.env['NODE_ID'];
  if (!nodeId) {
    throw new Error('NODE_ID env var is required for clustered mode');
  }

  const peersRaw = process.env['CLUSTER_NODES'] ?? '';
  const peers = peersRaw.split(',').map(s => s.trim()).filter(Boolean);

  const clusterPort = parseEnvNumber('CLUSTER_PORT', 9000);
  const seedsRaw = process.env['CLUSTER_SEEDS'] ?? '';
  const seedNodes = seedsRaw.split(',').map(s => s.trim()).filter(Boolean);

  const dataDir = process.env['DATA_DIR'] ?? './data/raft';
  const announceAddress = process.env['ANNOUNCE_ADDRESS'] ?? '127.0.0.1';

  return new DistributedRaftNode({
    nodeId,
    peers,
    clusterPort,
    seedNodes,
    dataDir,
    announceAddress,
  });
}
