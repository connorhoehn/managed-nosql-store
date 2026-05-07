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
import {
  AntiEntropySweeper,
  type AntiEntropySweeperOptions,
  HttpAntiEntropyServer,
  createHttpMerkleTransportFactory,
  parsePeersEnv,
} from './antientropy';

export interface ReplicaNode {
  id: string;
  store: ItemStore;
  alive: boolean;
  becameLeaderAt?: number;
}

export interface MultiNodeClusterOptions {
  nodes: string[]; // e.g. ['node-0', 'node-1', 'node-2']
  /**
   * Anti-entropy / Merkle-sync configuration. Default: enabled with the
   * sweeper constructed but NOT auto-started — call `startAntiEntropy()`
   * to begin the periodic sweep. This keeps existing tests deterministic
   * (no background timers firing during assertions) while still exposing
   * the repair path for callers that want it.
   *
   * Set `antiEntropy: false` to skip construction entirely (e.g. for
   * cluster tests sensitive to the extra adapter allocations).
   */
  antiEntropy?: false | AntiEntropySweeperOptions;
  /**
   * HTTP anti-entropy transport configuration. Opt-in. When omitted, the
   * cluster reads the following env vars at construct time:
   *
   *   - `ANTIENTROPY_HTTP_ENABLED=1|true|yes`  — enables HTTP transport.
   *   - `ANTIENTROPY_HTTP_PORT=<int>`          — port for the standalone
   *     `HttpAntiEntropyServer` listener (one per replica). Distinct
   *     from the DDB API port. If unset, server is NOT auto-started
   *     (caller must mount via the existing API listener).
   *   - `ANTIENTROPY_PEERS=nodeId=url,...`     — comma-separated map of
   *     peer base URLs the local sweeper will reach.
   *
   * Pass an explicit object to override the env-var path entirely (e.g.
   * tests that wire transports programmatically).
   */
  http?: false | MultiNodeClusterHttpConfig;
}

export interface MultiNodeClusterHttpConfig {
  /** Enable HTTP-backed anti-entropy. Set false to disable even if env vars say otherwise. */
  enabled?: boolean;
  /** Per-replica port for the standalone listener. Optional — omit to skip auto-listen. */
  portByNode?: Record<string, number>;
  /** Per-replica base URLs (`nodeId → http://host:port`) used by every replica's sweeper. */
  peerEndpoints?: Record<string, string>;
  /** Optional headers attached to every transport request (e.g. bearer auth). */
  headers?: Record<string, string>;
  /** Per-call timeout, ms. */
  timeoutMs?: number;
}

export interface ClusterWriteResult {
  writtenTo: string[];
  skipped: string[];
}

export class MultiNodeCluster {
  private replicas: ReplicaNode[];
  private leaderIndex: number = 0;
  private electionTimestamps: number[] = [];
  private readonly antiEntropy: AntiEntropySweeper | null;
  /**
   * One HTTP anti-entropy server per replica when HTTP transport is
   * enabled. Indexed by node id. Listeners are not started until
   * `startHttpAntiEntropyServers()` is called (or env var auto-listen
   * fires below).
   */
  private readonly httpServers: Map<string, HttpAntiEntropyServer> = new Map();

  constructor(opts: MultiNodeClusterOptions) {
    this.replicas = opts.nodes.map(id => ({
      id,
      store: new ItemStore(),
      alive: true,
    }));
    this.electLeader();

    // Resolve HTTP transport config — explicit option overrides env vars.
    const httpCfg = this.resolveHttpConfig(opts.http);

    // Build per-replica HttpAntiEntropyServer instances if HTTP is on.
    // Each replica gets its OWN server bound to its OWN store; they share
    // the same per-replica `peerEndpoints` map for the client side.
    let transportFactoryOpt:
      | NonNullable<AntiEntropySweeperOptions['transportFactory']>
      | undefined;
    if (httpCfg) {
      for (const r of this.replicas) {
        this.httpServers.set(r.id, new HttpAntiEntropyServer({ store: r.store }));
      }
      if (httpCfg.peerEndpoints && Object.keys(httpCfg.peerEndpoints).length > 0) {
        const mkFactory = createHttpMerkleTransportFactory({
          peerEndpoints: httpCfg.peerEndpoints,
          headers: httpCfg.headers,
          timeoutMs: httpCfg.timeoutMs,
        });
        transportFactoryOpt = mkFactory;
      }
    }

    // Anti-entropy is constructed by default but not started — see
    // MultiNodeClusterOptions.antiEntropy for rationale.
    if (opts.antiEntropy === false) {
      this.antiEntropy = null;
    } else {
      const baseOpts = opts.antiEntropy ?? {};
      this.antiEntropy = new AntiEntropySweeper(
        () => this.replicas,
        () => this.leaderId,
        {
          ...baseOpts,
          transportFactory: baseOpts.transportFactory ?? transportFactoryOpt,
        },
      );
    }
  }

  /**
   * Start every per-replica HttpAntiEntropyServer listener configured
   * with a port. Resolves once all servers are listening. If no HTTP
   * config was supplied, this is a no-op.
   */
  async startHttpAntiEntropyServers(
    portByNode?: Record<string, number>,
  ): Promise<Map<string, number>> {
    const ports = new Map<string, number>();
    if (this.httpServers.size === 0) return ports;
    const cfgPorts =
      portByNode ?? this.envPortMap();
    for (const [id, srv] of this.httpServers) {
      const port = cfgPorts[id];
      if (port === undefined) continue;
      const bound = await srv.listen(port, '127.0.0.1');
      ports.set(id, bound);
    }
    return ports;
  }

  /** Stop every per-replica HttpAntiEntropyServer. */
  async stopHttpAntiEntropyServers(): Promise<void> {
    for (const srv of this.httpServers.values()) {
      await srv.close();
    }
  }

  /** Access a replica's HttpAntiEntropyServer (or undefined if HTTP is off). */
  getHttpAntiEntropyServer(nodeId: string): HttpAntiEntropyServer | undefined {
    return this.httpServers.get(nodeId);
  }

  private resolveHttpConfig(
    explicit: false | MultiNodeClusterHttpConfig | undefined,
  ): MultiNodeClusterHttpConfig | null {
    if (explicit === false) return null;
    if (explicit && explicit.enabled === false) return null;
    if (explicit) return explicit;
    // Fall back to env var path.
    const flag = process.env.ANTIENTROPY_HTTP_ENABLED ?? '';
    const enabled = /^(1|true|yes|on)$/i.test(flag.trim());
    if (!enabled) return null;
    return {
      enabled: true,
      peerEndpoints: parsePeersEnv(process.env.ANTIENTROPY_PEERS),
    };
  }

  private envPortMap(): Record<string, number> {
    const port = Number(process.env.ANTIENTROPY_HTTP_PORT ?? NaN);
    if (!Number.isFinite(port) || port <= 0) return {};
    // When only one port is supplied via env, attribute it to the FIRST
    // node in the cluster (the typical single-process-per-node deployment
    // pattern). Tests that need per-node ports should pass `portByNode`
    // explicitly to startHttpAntiEntropyServers().
    if (this.replicas.length === 0) return {};
    return { [this.replicas[0].id]: port };
  }

  /** Returns the sweeper (or null if disabled). Mostly for tests/dashboard. */
  get antiEntropySweeper(): AntiEntropySweeper | null {
    return this.antiEntropy;
  }

  /** Begin the periodic anti-entropy sweep. No-op if disabled. */
  startAntiEntropy(): void {
    this.antiEntropy?.start();
  }

  /** Stop the periodic anti-entropy sweep, awaiting any in-flight sweep. */
  async stopAntiEntropy(): Promise<void> {
    if (this.antiEntropy) await this.antiEntropy.stop();
  }

  /**
   * Force a single anti-entropy sweep across all (replica, table, peer)
   * combinations. Returns when convergence (or per-pair failure) is
   * observed. Used by tests and operators triggering manual repair.
   */
  async runAntiEntropySweep(): Promise<void> {
    if (this.antiEntropy) await this.antiEntropy.sweep();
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

  async createTable(input: CreateTableInput): Promise<ClusterWriteResult> {
    this.requireLeaderAlive();
    const written: string[] = [];
    const skipped: string[] = [];
    for (const r of this.replicas) {
      if (!r.alive) { skipped.push(r.id); continue; }
      await createTable(r.store, input);
      written.push(r.id);
    }
    return { writtenTo: written, skipped };
  }

  // ─── Writes (replicated to all live nodes) ──────────────────────────────

  async put(tableName: string, item: Item, conditionExpression?: string): Promise<ClusterWriteResult> {
    this.requireLeaderAlive();
    // Evaluate condition on leader first (atomic check)
    if (conditionExpression) {
      await putItem(this.leaderNode.store, { tableName, item, conditionExpression });
    } else {
      await putItem(this.leaderNode.store, { tableName, item });
    }
    const written = [this.leaderNode.id];

    // Synchronous replication to followers
    for (const r of this.replicas) {
      if (!r.alive || r === this.leaderNode) continue;
      await putItem(r.store, { tableName, item });
      written.push(r.id);
    }
    return { writtenTo: written, skipped: [] };
  }

  // ─── Reads ──────────────────────────────────────────────────────────────

  async get(tableName: string, key: Key, consistentRead = false): Promise<Item | undefined> {
    if (consistentRead) {
      this.requireLeaderAlive();
      return (await getItem(this.leaderNode.store, { tableName, key })).item;
    }
    // Eventual read: pick any live node (round-robin)
    const live = this.getLiveNodes();
    if (live.length === 0) throw new Error('No live replicas');
    const idx = Math.floor(Math.random() * live.length);
    return (await getItem(live[idx].store, { tableName, key })).item;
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

  async reviveNode(nodeId: string): Promise<void> {
    const node = this.replicas.find(r => r.id === nodeId);
    if (!node) throw new Error(`Unknown node: ${nodeId}`);
    // Catch up: copy leader's store state (full sync simulation)
    const leader = this.leaderNode;
    for (const tName of await leader.store.listTables()) {
      const schema = await leader.store.getSchema(tName);
      try { await createTable(node.store, { tableName: schema.tableName, hashKey: schema.hashKey, sortKey: schema.sortKey, gsis: [], lsis: [] }); } catch { /* already exists */ }
      for (const item of await leader.store.scan(tName)) {
        await putItem(node.store, { tableName: tName, item });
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
