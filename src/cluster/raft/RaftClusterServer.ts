/**
 * RaftClusterServer — HTTP server that runs in clustered mode.
 *
 * Routes write requests through Raft consensus for linearizable operations.
 * Read requests are served from the local state machine (eventual consistency)
 * or through readIndex (strong consistency when ConsistentRead=true).
 *
 * When this node is a follower and receives a write, it returns a
 * "NotLeaderException" with a hint to retry against the leader. In production
 * deployments, a load balancer or client-side routing handles leader discovery.
 *
 * Built on top of distributed-core's `AdmissionHttpServer` primitive
 * (handoff #373) — body-size guard, slow-loris read timeout, and admission
 * control all live in the upstream module. Only the DDB-wire / Raft-routing
 * glue lives here.
 *
 * Environment variables:
 *   NODE_ID         — unique node identifier
 *   CLUSTER_NODES   — comma-separated peer IDs
 *   CLUSTER_PORT    — TCP port for Raft/gossip (default: 9000)
 *   CLUSTER_SEEDS   — comma-separated seed addresses (host:port)
 *   PORT            — HTTP API port (default: 8000)
 *   DATA_DIR        — Raft data directory (default: ./data/raft)
 */

import http from 'http';
import * as fs from 'fs';
import * as crypto from 'crypto';
import {
  AdmissionHttpServer,
  type AdmissionRequest,
  type AdmissionResponse,
} from 'distributed-core';
import { DistributedRaftNode, DistributedRaftNodeConfig } from './DistributedRaftNode';
import { dispatch, buildTableDescription, buildItemCollectionMetrics } from '../../server/handlers';
import {
  RequestThrottle,
  RequestThrottleConfig,
} from '../../server/RequestThrottle';
import {
  PerTableThrottle,
  PerTableThrottleConfig,
  loadPerTableThrottleConfigFromEnv,
  extractTableNames,
  deriveCeilingFromWCU,
} from '../../server/PerTableThrottle';
import {
  loadThrottleConfigFromEnv,
  loadBodyLimitsFromEnv,
  ddbErrorEnvelope,
  buildThrottleErrorBody,
  type BodyLimitsEnvConfig,
} from '../../server/glue';
import { extractTraceContext, runWithTrace, currentTraceId } from '../../server/trace';
import { assertJsonDepthAndKeys, validateTableName, validateItemShape, validateExpressionLength, validateExpressionAttributeNames, validateExpressionAttributeValues } from '../../server/validation';
import { DynamoDBError, ValidationException, ConditionalCheckFailedException, TransactionCanceledException } from '../../errors';
import { evaluateCondition } from '../../expressions/condition';
import { CapacityManager, calculateItemSizeBytes } from '../../capacity/CapacityManager';
import { buildWriteCapacityWithGSIs, buildWriteCapacity, scaleConsumedCapacity, TRANSACTION_MULTIPLIER } from '../../operations/capacity';
import type { ConsumedCapacity } from '../../operations/capacity';
import { extractPartitionKeyString, mapError } from '../../server/handlers';
import { TTLSweeper } from '../../ttl/TTLSweeper';
import { deriveClusterIteratorSecret } from '../../streams/SignedShardIterator';
import type { Item, Key } from '../../types';
import { validateClientRequestToken } from '../../operations/transact';
import type { TransactWriteRequest } from '../../operations/transact';
import type { WriteCondition } from './DynamoStateMachine';
import { RaftMembershipManager } from 'distributed-core/cluster';
import { MembershipAdapter } from './MembershipAdapter';
import { safeCompare } from './safeCompare';
import { AuditLog } from '../../audit/AuditLog';
import { readAuditTail } from '../../audit/auditTail';
import { recordRaftAuditEvent } from '../../audit/raftAuditHelper';

function validateConditionInputs(b: any): void {
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
}

/** Condition of a PutItem / DeleteItem request, as carried in the log entry. */
function writeCondition(b: any): WriteCondition | undefined {
  if (!b.ConditionExpression) return undefined;
  return {
    conditionExpression: b.ConditionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  };
}

function conditionFailedResponse(b: any, existing: Item | undefined): { status: number; body: object } {
  const body: Record<string, unknown> = {
    __type: 'ConditionalCheckFailedException',
    message: 'The conditional request failed',
  };
  if (existing && b.ReturnValuesOnConditionCheckFailure === 'ALL_OLD') body['Item'] = existing;
  return { status: 400, body };
}

/** How often the adaptive-capacity sweeper runs. Matches HttpServer. */
const ADAPTIVE_CAPACITY_SWEEP_INTERVAL_MS = 30_000;

/** Daily backup-retention sweep — once per 24 hours. */
const BACKUP_RETENTION_SWEEP_INTERVAL_MS = 24 * 60 * 60 * 1000;

/** Operations that mutate state and must go through Raft consensus. */
const WRITE_OPERATIONS = new Set([
  'CreateTable',
  'DeleteTable',
  'PutItem',
  'UpdateItem',
  'DeleteItem',
  'BatchWriteItem',
  'TransactWriteItems',
  // Schema mutations beyond Create/DeleteTable. UpdateTimeToLive flips the
  // schema's ttlAttribute and must replicate so every node's TTLSweeper
  // sees the same expiry index.
  'UpdateTimeToLive',
  // UpdateTable covers many orthogonal schema sub-ops (GSI add/delete,
  // billing mode, ProvisionedThroughput, StreamSpecification, TableClass,
  // DeletionProtectionEnabled, SSESpecification). All of them mutate the
  // schema and must replicate through Raft so every follower's DescribeTable
  // returns a consistent view. Each sub-op is translated to a set of
  // `update-table` Raft commands below in proposeWrite.
  'UpdateTable',
  // Tag mutations: TagResource / UntagResource mutate per-table metadata that
  // must be consistent across replicas (ListTagsOfResource is a read-path that
  // reads from local state — it diverges if tags aren't Raft-replicated).
  'TagResource',
  'UntagResource',
  // Global Tables admin: membership changes must be Raft-coordinated so
  // every cluster node converges on the same global-tables registry view.
  'CreateGlobalTable',
  'UpdateGlobalTable',
  'UpdateGlobalTableSettings',
  // Backups + PITR: writes/mutations flow through Raft so every node
  // converges on the same registry view.
  'CreateBackup',
  'DeleteBackup',
  'UpdateContinuousBackups',
  'RestoreTableFromBackup',
  'RestoreTableToPointInTime',
]);

/** Operations that are read-only and can be served from local state. */
const READ_OPERATIONS = new Set([
  'GetItem',
  'Query',
  'Scan',
  'BatchGetItem',
  'TransactGetItems',
  'DescribeTable',
  'ListTables',
  'ListStreams',
  'DescribeStream',
  'GetShardIterator',
  'GetRecords',
  // Tag reads: local state kept in sync via TagResource / UntagResource Raft path.
  'ListTagsOfResource',
  // TTL describe: local schema kept in sync via UpdateTimeToLive Raft path.
  'DescribeTimeToLive',
  // Global Tables: describe/list are reads from the local registry view
  // (which is kept in sync via the Raft-coordinated write path).
  'DescribeGlobalTable',
  'ListGlobalTables',
  'DescribeGlobalTableSettings',
  // Backups + PITR: reads from the local registry view kept in sync via Raft.
  'DescribeBackup',
  'ListBackups',
  'DescribeContinuousBackups',
]);

/** DDB SDKs read `__type` from the JSON body regardless of HTTP status. */
const DDB_CT = 'application/x-amz-json-1.0';

export interface RaftClusterServerConfig {
  /** HTTP API port. Default: 8000. */
  httpPort?: number;
  /** HTTP bind host. Default: '0.0.0.0'. */
  httpHost?: string;
  /** Raft node configuration. */
  raft: DistributedRaftNodeConfig;
  /**
   * Request throttle / backpressure overrides. Defaults are read from env
   * vars (BACKPRESSURE_*). Pass `{ enabled: false }` to disable.
   */
  throttle?: Partial<RequestThrottleConfig>;
  /**
   * Override request body-size + read-timeout limits. Defaults are read from
   * env vars (MAX_REQUEST_BODY_BYTES, REQUEST_READ_TIMEOUT_MS).
   */
  bodyLimits?: Partial<BodyLimitsEnvConfig>;
  /**
   * Override per-table backpressure settings. Defaults are read from env
   * vars (BACKPRESSURE_PER_TABLE_ENABLED, BACKPRESSURE_TABLE_DEFAULT,
   * BACKPRESSURE_TABLE_UNKNOWN, BACKPRESSURE_TABLE_<NAME>).
   *
   * Role-aware: on followers, the throttle only gates READ operations
   * (writes bounce to the leader with NotLeaderException — throttling
   * would just waste the slot). On leaders it gates everything.
   */
  perTableThrottle?: Partial<PerTableThrottleConfig>;
  /**
   * HTTP addresses of peer nodes for snapshot replication.
   *
   * Maps nodeId → base URL (e.g. `{ 'node-1': 'http://127.0.0.1:8001' }`).
   * When set, the leader pushes the snapshot bytes to every peer listed here
   * immediately after CreateBackup commits. If unset, replication is skipped
   * and the cluster falls back to v0.4 leader-local-file behavior (any restore
   * on a different leader will trigger a pull-from-peer fallback if peers are
   * reachable via this map, or fail with ResourceNotFoundException if the map
   * is empty).
   *
   * Operators wire this via env or the config object passed to RaftClusterServer.
   */
  httpPeerEndpoints?: Record<string, string>;
  /**
   * Clock injection for the backup-retention sweeper. Defaults to Date.now().
   * Tests inject a controlled clock so they can advance simulated time without
   * sleeping. Mirrors the CapacityManager `nowFn` pattern.
   */
  retentionNowFn?: () => number;
  /**
   * Override the backup-retention sweep interval (ms). Defaults to
   * BACKUP_RETENTION_SWEEP_INTERVAL_MS (24 h). Tests pass a short interval
   * (e.g. 100 ms) so the sweeper fires during the test without waiting a day.
   */
  retentionSweepIntervalMs?: number;
  /**
   * Shared-secret token required on the admin routes (membership, snapshot,
   * backup, audit) and on /replication/inbound. Read from MNS_ADMIN_TOKEN
   * env when not supplied via config. Required: start() throws without it
   * unless the Raft node uses the in-memory transport (tests).
   */
  adminToken?: string;
  /**
   * Optional metrics sink. When provided, membership add/remove outcomes
   * and backup-retention prune counts are forwarded to Prometheus.
   * Defaults to `undefined` (no metrics recorded).
   */
  metrics?: import('../../metrics/StoreMetrics').StoreMetrics;
}

/**
 * A clustered HTTP server that routes DynamoDB API requests through Raft
 * consensus for linearizable writes.
 */
export class RaftClusterServer {
  private readonly httpPort: number;
  private readonly httpHost: string;
  private readonly raftNode: DistributedRaftNode;
  private readonly throttleMirror: RequestThrottle;
  private readonly throttleEnabled: boolean;
  private readonly perTableThrottle: PerTableThrottle;
  private readonly perTableCfg: PerTableThrottleConfig;
  private admission: AdmissionHttpServer | null = null;
  private readonly admissionConfig: ConstructorParameters<typeof AdmissionHttpServer>[0];
  private started = false;
  private _draining = false;
  /**
   * Optional GlobalTablesRegistry; when set, the 6 Global Tables admin
   * APIs are enabled. Membership changes (Create/UpdateGlobalTable) go
   * through Raft so every cluster node converges. Outbound shipping is
   * gated on `raftNode.isLeader()` so only one node per cluster ships.
   */
  private globalTablesRegistry: import('../../global-tables/GlobalTablesRegistry').GlobalTablesRegistry | undefined;
  /** Optional BackupsRegistry — mirrors globalTablesRegistry pattern. */
  private backupsRegistry: import('../../backup/BackupsRegistry').BackupsRegistry | undefined;
  /**
   * Captured after admission.start() so DescribeEndpoints returns the
   * actual bound address. Pre-listen / not-started: undefined → handlers
   * fall back to 'localhost:8000'.
   */
  private serverEndpoint: { address: string; port: number } | undefined;
  /**
   * Per-node CapacityManager. Capacity accounting is a measurement
   * surface (matches real DDB: per-router token buckets, not shared
   * consensus state) so we run one per node and report local consumption
   * via the standard ConsumedCapacity response field. The adaptive
   * partition-rebalancing sweep only runs on the leader to avoid
   * conflicting reallocation decisions across nodes.
   */
  private readonly capacityManager: CapacityManager;
  private adaptiveCapacityTimer: NodeJS.Timeout | undefined;
  /**
   * TTL sweeper. Constructed on every node so the WriteObserver-fed
   * expiry index stays warm everywhere (cheap, all in-memory). Sweep
   * gated to `raftNode.isLeader()` and routes deletes through Raft so
   * every replica emits an identical REMOVE stream event with the AWS
   * TTL userIdentity marker.
   */
  private ttlSweeper: TTLSweeper | undefined;
  /** Serializes membership changes — rejects concurrent add/remove. */
  private membershipChangeInProgress = false;
  private readonly membershipManager = new RaftMembershipManager();
  /**
   * HTTP peer endpoints for snapshot replication.
   * Populated from RaftClusterServerConfig.httpPeerEndpoints at construction.
   */
  private readonly httpPeerEndpoints: Record<string, string>;
  /** Daily backup retention sweeper. Stopped in stop(). */
  private backupRetentionTimer: NodeJS.Timeout | undefined;
  /**
   * Clock injection for the backup-retention sweeper. Defaults to Date.now()
   * in production; tests can pass a custom function to advance simulated time.
   */
  private readonly retentionNowFn: () => number;
  /** Sweep interval in ms. Overridable in tests. */
  private readonly _retentionSweepIntervalMs: number;
  /**
   * Resolved admin token (config.adminToken → env at start()). Empty only
   * with the in-memory transport, where the admin routes stay open.
   */
  private adminToken = '';
  /** Raw value from the config object — resolved at start() once env is ready. */
  private readonly _configAdminToken: string | undefined;
  /** Optional metrics sink — records membership + backup events. */
  private readonly clusterMetrics: import('../../metrics/StoreMetrics').StoreMetrics | undefined;
  /** Audit log instance. Active only when MNS_AUDIT_LOG_PATH is set. */
  private readonly auditLog: AuditLog;

  constructor(config: RaftClusterServerConfig) {
    this.httpPort = config.httpPort ?? 8000;
    // L-4: default to loopback. Operators wiring this in Docker / K8s pass
    // '0.0.0.0' explicitly (see main.ts), which is the right place to opt in
    // to a public bind. Direct library users get the safe default.
    this.httpHost = config.httpHost ?? '127.0.0.1';
    this.raftNode = new DistributedRaftNode(config.raft);

    const envCfg = loadThrottleConfigFromEnv();
    const cfg: RequestThrottleConfig = { ...envCfg, ...(config.throttle ?? {}) };
    this.throttleEnabled = cfg.enabled !== false;
    this.throttleMirror = new RequestThrottle(cfg);

    const envPerTableCfg = loadPerTableThrottleConfigFromEnv();
    this.perTableCfg = { ...envPerTableCfg, ...(config.perTableThrottle ?? {}) };
    this.perTableThrottle = new PerTableThrottle(this.perTableCfg);

    // Capacity manager wiring. Mirror HttpServer's env-driven config so
    // clustered + standalone share the same partition-bucketing behavior.
    const envBuckets = process.env['CAPACITY_PARTITION_BUCKETS'];
    const partitionBuckets = envBuckets !== undefined
      ? Math.max(0, Number.parseInt(envBuckets, 10) || 0)
      : 256;
    this.capacityManager = new CapacityManager({ partitionBuckets });

    this.httpPeerEndpoints = config.httpPeerEndpoints ?? {};
    this.retentionNowFn = config.retentionNowFn ?? (() => Date.now());
    this._retentionSweepIntervalMs = config.retentionSweepIntervalMs ?? BACKUP_RETENTION_SWEEP_INTERVAL_MS;
    // Stash the config-level token so start() can resolve it once (env may
    // not be fully populated at construction time in some test harnesses).
    this._configAdminToken = config.adminToken;
    this.clusterMetrics = config.metrics;

    // Audit log: enabled when MNS_AUDIT_LOG_PATH is set. Best-effort writes.
    this.auditLog = new AuditLog({
      filePath: process.env['MNS_AUDIT_LOG_PATH'],
      enabled: !!process.env['MNS_AUDIT_LOG_PATH'],
    });

    const envLimits = loadBodyLimitsFromEnv();
    const limits = { ...envLimits, ...(config.bodyLimits ?? {}) };

    this.admissionConfig = {
      port: this.httpPort,
      hostname: this.httpHost,
      backpressure: {
        enabled: this.throttleEnabled,
        maxInFlight: cfg.maxInFlight,
        maxQueueSize: cfg.maxQueueSize ?? cfg.maxInFlight,
      },
      bodyLimits: {
        maxBytes: limits.maxBodyBytes,
        readTimeoutMs: limits.readTimeoutMs,
      },
      onRequest: (req, res) => this.dispatchRequest(req, res),
      errorMapper: (err) => ddbErrorEnvelope(err),
    };
  }

  /**
   * Attach a GlobalTablesRegistry. Must be called before `start()` (or
   * before Raft starts applying commands) so the state machine can route
   * register-/add-/remove-global-table-replica commands to it. The
   * registry's outbound-shipping gate is set to `raftNode.isLeader()`
   * automatically.
   */
  attachGlobalTablesRegistry(reg: import('../../global-tables/GlobalTablesRegistry').GlobalTablesRegistry): void {
    this.globalTablesRegistry = reg;
    reg.setShipGate(() => this.raftNode.isLeader());
    // Attach to the state machine so Raft-committed commands flow in.
    const sm = (this.raftNode as unknown as {
      stateMachine: import('./DynamoStateMachine').DynamoStateMachine | null;
    }).stateMachine;
    if (sm && typeof (sm as { attachGlobalTablesRegistry?: unknown }).attachGlobalTablesRegistry === 'function') {
      (sm as { attachGlobalTablesRegistry: (r: typeof reg) => void }).attachGlobalTablesRegistry(reg);
    }
  }

  /** Attach a BackupsRegistry — mirrors attachGlobalTablesRegistry pattern. */
  attachBackupsRegistry(reg: import('../../backup/BackupsRegistry').BackupsRegistry): void {
    this.backupsRegistry = reg;
    const sm = (this.raftNode as unknown as {
      stateMachine: import('./DynamoStateMachine').DynamoStateMachine | null;
    }).stateMachine;
    if (sm && typeof (sm as { attachBackupsRegistry?: unknown }).attachBackupsRegistry === 'function') {
      (sm as { attachBackupsRegistry: (r: typeof reg) => void }).attachBackupsRegistry(reg);
    }
  }

  /** Exposed for tests + diagnostics. */
  get requestThrottle(): RequestThrottle { return this.throttleMirror; }
  /** Exposed for tests + admin overrides. */
  get perTableBackpressure(): PerTableThrottle { return this.perTableThrottle; }
  /** Underlying Node HTTP server (kept for back-compat). */
  get httpServer(): http.Server | null {
    return this.admission ? this.admission.nodeServer : null;
  }

  /**
   * Start both the Raft node and HTTP server.
   */
  async start(): Promise<void> {
    if (this.started) return;

    // Resolve the admin token before anything binds: config value first,
    // then env. A networked cluster refuses to start without one, because
    // the membership, snapshot, backup and /replication/inbound routes are
    // reachable by anyone who can reach the HTTP port. Only the in-memory
    // transport (single-process tests) may run without it.
    this.adminToken = this._configAdminToken ?? process.env['MNS_ADMIN_TOKEN'] ?? '';
    if (!this.adminToken) {
      if (!this.raftNode.config.useInMemoryTransport) {
        throw new Error(
          'MNS_ADMIN_TOKEN is required in cluster mode (NODE_ID is set). Set it to a ' +
          'shared secret, the same value on every node; peers and mns-admin send it as ' +
          '"Authorization: Bearer <token>" on the membership, snapshot, backup and ' +
          '/replication/inbound routes.',
        );
      }
      process.stderr.write('[RaftCluster] WARNING: admin endpoints unauthenticated (in-memory transport, no MNS_ADMIN_TOKEN)\n');
    }

    // Start Raft consensus first
    await this.raftNode.start();

    // Derive a cluster-shared HMAC secret for shard iterator tokens.
    // Every node computes the same hash over the sorted membership list,
    // so a token issued on the leader verifies on every follower (and
    // vice-versa post-leader-change). Standalone tokens use the
    // process-random default from ShardIteratorManager's constructor.
    const memberIds = [this.raftNode.config.nodeId, ...this.raftNode.config.peers].sort();
    const iteratorSecret = deriveClusterIteratorSecret(memberIds.join('|'));
    this.raftNode.getStore().streams.setIteratorSecret(iteratorSecret);

    // CreateTable / UpdateTable → per-table quota sync. Fires on each node
    // after the Raft apply phase, so every follower's local throttle has
    // the same ceilings as the leader (no leadership-change drift).
    const syncQuotaFromSchema = (schema: { tableName: string; provisionedThroughput?: { WriteCapacityUnits?: number } }): void => {
      const wcu = schema.provisionedThroughput?.WriteCapacityUnits;
      if (typeof wcu === 'number') {
        this.perTableThrottle.setQuota(
          schema.tableName,
          deriveCeilingFromWCU(wcu, this.perTableCfg.defaultMaxInFlight),
        );
      } else {
        this.perTableThrottle.removeQuota(schema.tableName);
      }
    };
    // Capacity-manager table registration. Fires on apply, so every
    // node's CapacityManager has the same configured set of tables and
    // can charge RCU/WCU + populate ConsumedCapacity response fields.
    const syncCapacityFromSchema = (schema: { tableName: string; billingMode?: string; provisionedThroughput?: { ReadCapacityUnits?: number; WriteCapacityUnits?: number } }): void => {
      const billingMode = schema.billingMode === 'PROVISIONED' ? 'PROVISIONED' : 'PAY_PER_REQUEST';
      if (billingMode === 'PROVISIONED') {
        this.capacityManager.updateTableConfig(schema.tableName, {
          billingMode: 'PROVISIONED',
          provisionedThroughput: {
            ReadCapacityUnits: schema.provisionedThroughput?.ReadCapacityUnits ?? 5,
            WriteCapacityUnits: schema.provisionedThroughput?.WriteCapacityUnits ?? 5,
          },
        });
      } else {
        this.capacityManager.updateTableConfig(schema.tableName, { billingMode: 'PAY_PER_REQUEST' });
      }
    };
    this.raftNode.getStore().addWriteObserver({
      onTableCreated: (schema): void => {
        syncQuotaFromSchema(schema);
        this.capacityManager.registerTable(schema.tableName);
        syncCapacityFromSchema(schema);
      },
      onTableUpdated: (schema): void => {
        syncQuotaFromSchema(schema);
        syncCapacityFromSchema(schema);
      },
      onTableDeleted: (tableName): void => {
        this.perTableThrottle.removeQuota(tableName);
        this.capacityManager.unregisterTable(tableName);
      },
    });

    // Leader-only adaptive-capacity sweep: rebalance per-partition WCU/RCU
    // headroom every 30s on PROVISIONED tables. Gating on isLeader() prevents
    // followers from making conflicting reallocation decisions. The check is
    // cheap (just a state read on the local Raft node) so the tick itself
    // runs everywhere; only the body short-circuits on followers.
    this.adaptiveCapacityTimer = setInterval(() => {
      if (!this.raftNode.isLeader()) return;
      for (const tableName of this.capacityManager.listTables()) {
        try {
          this.capacityManager.runAdaptiveCapacity(tableName);
        } catch {
          // Defensive: a misconfigured table shouldn't kill the sweeper.
        }
      }
    }, ADAPTIVE_CAPACITY_SWEEP_INTERVAL_MS);
    this.adaptiveCapacityTimer.unref?.();

    // TTL sweeper: leader-only, routes deletes through Raft so every
    // replica's REMOVE stream event is identical. Followers keep the
    // expiry index warm via the WriteObserver so when leadership flips
    // the new leader starts sweeping the same set on the very next tick.
    this.ttlSweeper = new TTLSweeper(this.raftNode.getStore(), {
      sweepIntervalMs: 300_000,
      shouldSweep: () => this.raftNode.isLeader(),
      deleteFn: async (tableName, key) => {
        // Leader-only by the time we get here; propose through Raft so
        // the apply phase delete fires on every replica with
        // `deletedBy: 'ttl'` -> AWS TTL userIdentity on the stream record.
        // The condition keeps an item whose TTL was extended meanwhile.
        const ttlAttribute = this.raftNode.getStore().getTtlAttribute(tableName);
        if (!ttlAttribute) return;
        await this.raftNode.delete(tableName, key, {
          deletedBy: 'ttl',
          conditionExpression: '#ttl <= :now',
          expressionAttributeNames: { '#ttl': ttlAttribute },
          expressionAttributeValues: { ':now': { N: String(Math.floor(Date.now() / 1000)) } },
        });
      },
    });
    this.ttlSweeper.start();

    // Backup-retention sweeper: daily, leader-only. Fires computeRetentionDeletions
    // and proposes a delete-backup Raft command for each prunable ARN. Each
    // follower applies the existing delete-backup path so every node's registry
    // stays consistent. The sweeper fires at the configured interval (24 h in
    // production, shorter in tests via retentionSweepIntervalMs).
    this.backupRetentionTimer = setInterval(() => {
      this.tickRetentionSweep().catch(err => {
        process.stderr.write(`[BackupRetention] sweep error: ${err instanceof Error ? err.message : String(err)}\n`);
      });
    }, this._retentionSweepIntervalMs);
    this.backupRetentionTimer.unref?.();

    // Construct + start the AdmissionHttpServer. We construct here (not in
    // the ctor) so each `start()` after a `stop()` gets a fresh listener.
    this.admission = new AdmissionHttpServer(this.admissionConfig);
    await this.admission.start();

    // Capture the bound endpoint so DescribeEndpoints reports the real
    // address. `address()` returns null when the listener isn't bound
    // (defensive — admission.start() shouldn't resolve otherwise).
    const addr = this.admission.nodeServer.address();
    if (addr && typeof addr === 'object') {
      const host = addr.address === '::' || addr.address === '0.0.0.0' ? 'localhost' : addr.address;
      this.serverEndpoint = { address: host, port: addr.port };
    }

    this.started = true;
    console.log(
      `[RaftCluster] Node ${this.raftNode.config.nodeId} (${this.raftNode.getRole()}) started — ` +
      `HTTP on ${this.httpHost}:${this.httpPort}, ` +
      `leader: ${this.raftNode.getLeaderId() ?? 'electing...'}`
    );
  }

  /**
   * Stop both HTTP server and Raft node.
   *
   * Order matters for fast failover: stop the Raft node FIRST so peers
   * detect the departure immediately and begin a new election. Then close
   * the HTTP admission layer. Closing idle keep-alive sockets before
   * admission.stop() prevents the ~30s hang from Node's default
   * keep-alive idle timeout.
   */
  async stop(): Promise<void> {
    if (!this.started) return;

    if (this.adaptiveCapacityTimer) {
      clearInterval(this.adaptiveCapacityTimer);
      this.adaptiveCapacityTimer = undefined;
    }
    if (this.ttlSweeper) {
      this.ttlSweeper.stop();
      this.ttlSweeper = undefined;
    }
    if (this.backupRetentionTimer) {
      clearInterval(this.backupRetentionTimer);
      this.backupRetentionTimer = undefined;
    }

    // Stop the Raft node first so peers detect departure and begin a new
    // election immediately, rather than waiting for the HTTP drain to finish.
    this.auditLog.close();
    await this.raftNode.stop();

    if (this.admission) {
      // Drop idle keep-alive sockets so nodeServer.close() inside
      // admission.stop() is not held open by lingering connections.
      // Node 18.2+ (guaranteed by engines: >=20) ships both APIs.
      this.admission.nodeServer.closeIdleConnections();
      await this.admission.stop();
      this.admission = null;
    }

    this.started = false;
  }

  /** Whether the server is currently draining (rejecting new requests). */
  get draining(): boolean { return this._draining; }

  /**
   * Initiate graceful drain: reject new write/read requests with 503 and
   * wait for in-flight requests to complete (or timeout). Then calls stop().
   *
   * Mirrors `HttpServer.drain()` so SIGTERM in clustered mode has the same
   * shutdown semantics as standalone. Without this, in-flight `PutItem`
   * proposals get aborted mid-replication when the Raft node shuts down,
   * leaving partial commit/apply state.
   *
   * The `/cluster/status` endpoint stays available during drain so
   * operators can monitor in-flight progress.
   *
   * @param timeoutMs Maximum time to wait for in-flight requests (default 10000ms).
   */
  async drain(timeoutMs = 10_000): Promise<void> {
    this._draining = true;
    if (!this.admission) {
      await this.stop();
      return;
    }
    // Drop idle keep-alive sockets immediately — they're not in-flight and
    // would otherwise hold nodeServer.close() open until their idle timeout.
    this.admission.nodeServer.closeIdleConnections();
    const deadline = Date.now() + timeoutMs;
    while (this.admission.inFlightCount() > 0 && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    if (this.admission.inFlightCount() > 0) {
      process.stderr.write(
        `Drain timeout: ${this.admission.inFlightCount()} requests still in-flight after ${timeoutMs}ms\n`
      );
    }
    await this.stop();
  }

  /**
   * Get the underlying DistributedRaftNode.
   */
  getRaftNode(): DistributedRaftNode {
    return this.raftNode;
  }

  private dispatchRequest(req: AdmissionRequest, res: AdmissionResponse): Promise<void> | void {
    // Trace context: echo X-Amzn-Trace-Id / traceparent on responses.
    // Captured here at dispatch entry; threaded to handleWrite/handleRead
    // so success-path responses correlate with the upstream trace, and
    // bound to the async chain so error-mapping deep in the stack can log
    // the trace id without an explicit parameter.
    const trace = extractTraceContext(req.headers);
    return runWithTrace(trace, () => this.dispatchRequestInner(req, res, trace));
  }

  private dispatchRequestInner(
    req: AdmissionRequest,
    res: AdmissionResponse,
    trace: ReturnType<typeof extractTraceContext>,
  ): Promise<void> | void {
    // Health/status endpoint — stays available during drain so operators
    // can observe shutdown progress.
    if (req.method === 'GET' && req.url === '/cluster/status') {
      res.json(200, {
        nodeId: this.raftNode.config.nodeId,
        role: this.raftNode.getRole(),
        leader: this.raftNode.getLeaderId(),
        term: this.raftNode.getCurrentTerm(),
      });
      return;
    }

    // Diagnostic: SWIM membership view (status/version per peer). Used by
    // chaos tests to investigate rejoin scenarios where a restarted peer
    // stays DEAD in survivors' membership tables.
    if (req.method === 'GET' && req.url === '/cluster/members') {
      res.json(200, { members: this.raftNode.getMembership() });
      return;
    }

    // Cross-region replication ingress — peer regions POST ReplicationEvents here.
    // Mirrors the same endpoint in HttpServer so Global Tables work in cluster mode.
    // Inbound events are applied directly on every node (idempotent store.put/delete
    // with originRegion set), bypassing Raft consensus — the originating cluster
    // already serialised the write through its own Raft log, so we don't need to
    // re-serialise on the receiving side. This also avoids a latency amplification
    // loop where replication would stall waiting for a remote Raft majority.
    //
    // Peers present the shared MNS_ADMIN_TOKEN (HttpReplicationTransport sends
    // it). A missing or wrong token is 401: this is a node-to-node route, not
    // part of the DynamoDB wire API, so it does not use the 400 envelope.
    if (req.method === 'POST' && req.url === '/replication/inbound') {
      if (!this.authorizeAdmin(req, res, 401)) return;
      return this.handleReplicationInbound(req, res);
    }

    // Audit tail endpoint: GET /audit/tail?lines=N&since=<ms>
    if (req.method === 'GET' && req.url?.startsWith('/audit/tail')) {
      return this.handleAuditTail(req, res);
    }

    // Dynamic Raft membership — leader-only admin endpoints.
    // Joint-consensus protocol is handled by RaftMembershipManager (distributed-core).
    if (req.method === 'POST' && (req.url === '/cluster/membership/add' || req.url === '/cluster/membership/remove')) {
      if (!this.authorizeAdmin(req, res)) return;
      return this.handleMembershipChange(req, res);
    }

    // Snapshot replication: receive snapshot bytes from the leader.
    // Bypasses the admission body-size cap — snapshots can be large.
    if (req.method === 'POST' && req.url === '/backup/snapshot-replicate') {
      if (!this.authorizeAdmin(req, res)) return;
      return this.handleSnapshotReplicate(req, res);
    }

    // Manual retention prune trigger: leader-only. Returns the count of ARNs
    // scheduled for deletion. Used by `mns-admin backups prune`.
    if (req.method === 'POST' && req.url === '/backup/prune') {
      if (!this.authorizeAdmin(req, res)) return;
      return this.handleBackupPrune(res);
    }

    // Backup record import: leader-only admin endpoint for disaster recovery.
    // Registers a pre-existing backup record (whose snapshot file has already
    // been copied to BACKUP_DIR) into the new cluster's BackupsRegistry via
    // a Raft proposal so every node converges. Used in Path A DR procedure
    // when bootstrapping a fresh cluster from survived backup files.
    if (req.method === 'POST' && req.url === '/backup/import') {
      if (!this.authorizeAdmin(req, res)) return;
      return this.handleBackupImport(req, res);
    }

    // Snapshot fetch: peer-pull fallback for restore on a node that missed
    // the push (e.g. was offline during CreateBackup).
    const fetchMatch = req.method === 'GET' && req.url?.match(/^\/backup\/snapshot\/([^/]+)$/);
    if (fetchMatch) {
      if (!this.authorizeAdmin(req, res)) return;
      return this.handleSnapshotFetch(fetchMatch[1], res);
    }

    // Drain guard: once `drain()` has been called, reject new writes/reads
    // with 503 so the in-flight queue can empty. Without this, SIGTERM
    // aborts proposals mid-replication.
    if (this._draining) {
      res.json(503, { __type: 'ServiceUnavailableException', message: 'Server is shutting down' }, {
        'Content-Type': DDB_CT,
      });
      return;
    }

    if (req.method !== 'POST') {
      res.json(405, { __type: 'MethodNotAllowedException' }, { 'Content-Type': DDB_CT });
      return;
    }

    // M-1: coerce duplicate-header array to first value. See HttpServer.ts.
    const rawTarget = req.headers['x-amz-target'];
    const target = Array.isArray(rawTarget) ? rawTarget[0] : rawTarget;
    if (!target || typeof target !== 'string') {
      res.json(400, { __type: 'MissingAction', message: 'X-Amz-Target required' }, {
        'Content-Type': DDB_CT,
      });
      return;
    }

    let body: Record<string, unknown>;
    try {
      // H-4: see HttpServer.ts for rationale.
      if (req.body) assertJsonDepthAndKeys(req.body);
      body = req.body ? JSON.parse(req.body) : {};
    } catch (err) {
      if (err instanceof ValidationException) {
        res.json(400, { __type: 'ValidationException', message: err.message }, {
          'Content-Type': DDB_CT,
        });
        return;
      }
      // M-3: include sanitized parse error. See HttpServer.ts.
      const detail = err instanceof Error ? err.message : String(err);
      res.json(400, {
        __type: 'SerializationException',
        message: `Invalid JSON body: ${detail.slice(0, 200)}`,
      }, { 'Content-Type': DDB_CT });
      return;
    }

    // Mirror admission counter (see HttpServer.ts for rationale).
    let mirrored = false;
    if (this.throttleEnabled) {
      mirrored = this.throttleMirror.tryAcquire();
    }
    const releaseMirror = (): void => {
      if (mirrored) {
        mirrored = false;
        this.throttleMirror.release();
      }
    };

    const opName = target.split('.').pop() ?? '';

    // Per-table backpressure. Role-aware: writes on a follower will bounce
    // to the leader via NotLeaderException — there's no point consuming a
    // per-table slot for work we won't perform. So followers only throttle
    // reads. Leaders throttle everything.
    const skipPerTable = WRITE_OPERATIONS.has(opName) && !this.raftNode.isLeader();
    const tableNames = skipPerTable ? [] : extractTableNames(body);
    const perTable = skipPerTable
      ? { admitted: true, release: (): void => undefined }
      : tableNames.length === 0
        ? this.perTableThrottle.tryAcquire(null)
        : tableNames.length === 1
          ? this.perTableThrottle.tryAcquire(tableNames[0])
          : this.perTableThrottle.tryAcquireMulti(tableNames);
    if (!perTable.admitted) {
      releaseMirror();
      res.json(429, buildThrottleErrorBody(
        tableNames.length === 0
          ? 'Server is at capacity for unattributed requests.'
          : `Rate of requests exceeds the allowed throughput for table(s): ${tableNames.join(', ')}`,
      ), { 'Content-Type': DDB_CT, ...trace.headers });
      return;
    }

    return this.routeOperation(opName, body, res, trace.headers, req).finally(() => {
      perTable.release();
      releaseMirror();
    });
  }

  /**
   * Handle POST /cluster/membership/add and /cluster/membership/remove.
   *
   * Leader-only. Serialized: a 409 is returned if another change is in flight
   * (RaftMembershipManager also guards internally, but we add a server-level
   * gate so the 409 is returned before touching the RaftMembershipManager state).
   */
  private async handleMembershipChange(req: AdmissionRequest, res: AdmissionResponse): Promise<void> {
    if (!this.raftNode.isLeader()) {
      res.json(503, {
        __type: 'NotLeaderException',
        message: `Membership changes must be sent to the leader. Current leader: ${this.raftNode.getLeaderId() ?? 'unknown'}`,
        leader: this.raftNode.getLeaderId(),
      });
      return;
    }

    if (this.membershipChangeInProgress) {
      res.json(409, { __type: 'ConflictException', message: 'A membership change is already in progress' });
      return;
    }

    let body: { nodeId?: string };
    try {
      body = req.body ? JSON.parse(req.body) : {};
    } catch {
      res.json(400, { __type: 'SerializationException', message: 'Invalid JSON body' });
      return;
    }

    const nodeId = body.nodeId;
    if (typeof nodeId !== 'string' || !nodeId) {
      res.json(400, { __type: 'ValidationException', message: '`nodeId` (string) is required' });
      return;
    }

    this.membershipChangeInProgress = true;
    const isAdd = req.url === '/cluster/membership/add';
    const adapter = new MembershipAdapter(this.raftNode);

    try {
      if (isAdd) {
        await this.membershipManager.addServer(nodeId, adapter);
      } else {
        await this.membershipManager.removeServer(nodeId, adapter);
      }
      // Record successful membership change for Prometheus alerting.
      if (isAdd) {
        this.clusterMetrics?.recordMembershipAdd(true);
      } else {
        this.clusterMetrics?.recordMembershipRemove(true);
      }
      const config = adapter.getClusterConfig();
      res.json(200, { [isAdd ? 'added' : 'removed']: nodeId, config: { members: config.members } });
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      // Record failure before returning so the counter updates even on 409.
      if (isAdd) {
        this.clusterMetrics?.recordMembershipAdd(false);
      } else {
        this.clusterMetrics?.recordMembershipRemove(false);
      }
      // "already a member" / "not a member" → 409 so callers can treat
      // double-add / double-remove as idempotent at the client level.
      if (/already a member|not a member/i.test(msg)) {
        res.json(409, { __type: 'ConflictException', message: msg });
        return;
      }
      if (/not leader/i.test(msg)) {
        res.json(503, { __type: 'NotLeaderException', message: msg, leader: this.raftNode.getLeaderId() });
        return;
      }
      process.stderr.write(`[MembershipChange] ${msg}\n`);
      res.json(500, { __type: 'InternalServerError', message: 'Membership change failed' });
    } finally {
      this.membershipChangeInProgress = false;
    }
  }

  /**
   * Receive an inbound replication event from a peer region.
   *
   * Applies directly on every node — idempotent store.put/delete with originRegion
   * set so the local WriteObserver won't re-ship (loop prevention). Bypasses Raft
   * because the originating cluster already serialised the write through its own log.
   */
  private async handleReplicationInbound(req: AdmissionRequest, res: AdmissionResponse): Promise<void> {
    if (!this.globalTablesRegistry) {
      res.json(404, { error: 'global-tables-not-enabled' });
      return;
    }
    let event: import('../../cluster/GlobalTables').ReplicationEvent;
    try {
      event = JSON.parse(req.body ?? '');
    } catch {
      res.json(400, { error: 'malformed-replication-event' });
      return;
    }
    try {
      await this.globalTablesRegistry.applyInbound(event);
      res.json(200, { ok: true });
    } catch (err) {
      res.json(500, {
        error: 'replication-apply-failed',
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }

  /**
   * Route an operation to the appropriate handler based on whether it's
   * a read or write operation.
   *
   * - Writes: must go through Raft consensus (propose to leader)
   * - Reads: served from local state machine (optionally with readIndex for consistency)
   */
  private async routeOperation(
    opName: string,
    body: Record<string, unknown>,
    res: AdmissionResponse,
    traceHeaders: Record<string, string> = {},
    req?: import('distributed-core').AdmissionRequest,
  ): Promise<void> {
    if (WRITE_OPERATIONS.has(opName)) {
      await this.handleWrite(opName, body, res, traceHeaders, req);
    } else if (READ_OPERATIONS.has(opName)) {
      await this.handleRead(opName, body, res, traceHeaders);
    } else {
      res.json(400, {
        __type: 'UnknownOperationException',
        message: `Unknown operation: ${opName}`,
      }, { 'Content-Type': DDB_CT, ...traceHeaders });
    }
  }

  /**
   * Handle write operations by proposing them through Raft consensus.
   * Only the leader can accept writes. If this node is not the leader,
   * return NotLeaderException with a hint about the current leader.
   */
  private async handleWrite(
    opName: string,
    body: Record<string, unknown>,
    res: AdmissionResponse,
    traceHeaders: Record<string, string> = {},
    req?: import('distributed-core').AdmissionRequest,
  ): Promise<void> {
    const baseHeaders = { 'Content-Type': DDB_CT, ...traceHeaders };
    if (!this.raftNode.isLeader()) {
      const leaderId = this.raftNode.getLeaderId();
      res.json(503, {
        __type: 'NotLeaderException',
        message: `This node is not the leader. Current leader: ${leaderId ?? 'unknown (election in progress)'}`,
        leader: leaderId,
      }, baseHeaders);
      return;
    }

    const t0 = Date.now();
    let result: { status: number; body: object };
    try {
      result = await this.proposeWrite(opName, body);
      res.json(result.status, result.body, baseHeaders);
    } catch (err: unknown) {
      const e = err as { name?: string; message?: string };
      if (e?.name === 'NotLeaderError' || e?.message?.includes('not the leader')) {
        res.json(503, {
          __type: 'NotLeaderException',
          message: 'Leadership lost during write. Retry against the new leader.',
          leader: this.raftNode.getLeaderId(),
        }, baseHeaders);
        return;
      }
      // Bad input, including errors found while applying the entry.
      if (err instanceof DynamoDBError) {
        const { status, body: errorBody } = mapError(err);
        res.json(status, errorBody, baseHeaders);
        return;
      }
      // L-1: log server-side, don't leak internals. Trace id tag lets
      // operators correlate with the upstream distributed trace.
      const traceId = currentTraceId();
      const traceTag = traceId ? `traceId=${traceId} ` : '';
      process.stderr.write(`[InternalServerError] ${traceTag}${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
      res.json(500, {
        __type: 'InternalServerError',
        message: 'Internal server error',
      }, baseHeaders);
      return;
    }
    // Audit — best-effort, never throws to caller.
    try {
      const latencyMs = Date.now() - t0;
      const nodeId = this.raftNode.config.nodeId;
      recordRaftAuditEvent(this.auditLog, opName, body, result.status, latencyMs, nodeId, req);
    } catch { /* best-effort */ }
  }

  /**
   * Propose a write operation through Raft consensus. Translates the DynamoDB
   * wire-format request into DynamoCommands and proposes them through the Raft log.
   *
   * For simple operations (PutItem, DeleteItem, CreateTable, DeleteTable), we
   * propose a single Raft command. For complex operations that involve
   * condition expressions or multiple items (UpdateItem, BatchWriteItem,
   * TransactWriteItems), we evaluate conditions locally on the leader's
   * authoritative state, then propose the resulting mutations.
   */
  private async proposeWrite(opName: string, body: Record<string, unknown>): Promise<{ status: number; body: object }> {
    const b = body as any;

    switch (opName) {
      case 'CreateTable': {
        const keySchema = b.KeySchema as Array<{ AttributeName: string; KeyType: string }>;
        const hashKeyEntry = keySchema.find((k: any) => k.KeyType === 'HASH')!;
        const rangeKeyEntry = keySchema.find((k: any) => k.KeyType === 'RANGE');
        const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
        const attrType = (name: string) => attrDefs.find((a: any) => a.AttributeName === name)?.AttributeType ?? 'S';

        const ss = b.StreamSpecification as { StreamEnabled?: boolean; StreamViewType?: string } | undefined;
        const tagsRaw = b.Tags as Array<{ Key: string; Value: string }> | undefined;
        const sseSpecRaw = b.SSESpecification as { Enabled?: boolean; SSEType?: 'AES256' | 'KMS'; KMSMasterKeyId?: string } | undefined;

        // Bug 3 fix: propagate ALL CreateTable fields through Raft so every
        // node creates the table with the complete schema: LSIs, BillingMode,
        // ProvisionedThroughput, Tags, DeletionProtectionEnabled, TableClass,
        // SSESpecification.
        await this.raftNode.createTable({
          tableName: b.TableName,
          hashKey: { name: hashKeyEntry.AttributeName, type: attrType(hashKeyEntry.AttributeName) as any },
          sortKey: rangeKeyEntry ? { name: rangeKeyEntry.AttributeName, type: attrType(rangeKeyEntry.AttributeName) as any } : undefined,
          gsis: b.GlobalSecondaryIndexes?.map((g: any) => {
            const gsiHash = g.KeySchema.find((k: any) => k.KeyType === 'HASH');
            const gsiRange = g.KeySchema.find((k: any) => k.KeyType === 'RANGE');
            const proj = g.Projection?.ProjectionType ?? 'ALL';
            return {
              indexName: g.IndexName,
              hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
              sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
              projection: proj === 'INCLUDE' ? { INCLUDE: g.Projection?.NonKeyAttributes ?? [] } : proj,
            };
          }),
          lsis: b.LocalSecondaryIndexes?.map((l: any) => {
            const lsiRange = l.KeySchema.find((k: any) => k.KeyType === 'RANGE');
            const proj = l.Projection?.ProjectionType ?? 'ALL';
            return {
              indexName: l.IndexName,
              sortKey: { name: lsiRange.AttributeName, type: attrType(lsiRange.AttributeName) as any },
              projection: proj === 'INCLUDE' ? { INCLUDE: l.Projection?.NonKeyAttributes ?? [] } : proj,
            };
          }),
          // Propagate streams through Raft so every node enables the
          // stream + agrees on the view type. Without this CreateTable
          // with StreamSpecification was silently dropping the stream
          // config in cluster mode.
          streamEnabled: ss?.StreamEnabled === true,
          streamViewType: ss?.StreamViewType as any,
          billingMode: b.BillingMode,
          provisionedThroughput: b.ProvisionedThroughput,
          tags: tagsRaw,
          deletionProtectionEnabled: b.DeletionProtectionEnabled === true ? true : undefined,
          tableClass: b.TableClass,
          sseSpecification: sseSpecRaw
            ? { enabled: sseSpecRaw.Enabled, sseType: sseSpecRaw.SSEType, kmsMasterKeyId: sseSpecRaw.KMSMasterKeyId }
            : undefined,
        });
        // Bug 4 fix: return full TableDescription shape (not a stub) by reading
        // back the schema from the now-applied local store.
        const storeForCreate = this.raftNode.getStore();
        const schemaForCreate = storeForCreate.getSchema(b.TableName);
        return { status: 200, body: { TableDescription: buildTableDescription(schemaForCreate, 'CREATING', 0, 0, storeForCreate) } };
      }

      case 'DeleteTable': {
        // Mirror the standalone handler's DeletionProtectionEnabled guard so
        // cluster mode rejects DeleteTable the same way as standalone mode.
        // We check on the leader before proposing — the Raft log entry only
        // lands if the table is genuinely deletable at this moment.
        const storeForDel = this.raftNode.getStore();
        let schemaBeforeDelete: import('../../types').TableSchema | undefined;
        try {
          schemaBeforeDelete = storeForDel.getSchema(b.TableName);
          if (schemaBeforeDelete.deletionProtectionEnabled === true) {
            return {
              status: 400,
              body: {
                __type: 'ResourceInUseException',
                message: `Table "${b.TableName}" cannot be deleted while DeletionProtection is enabled. Use UpdateTable to set DeletionProtectionEnabled=false first.`,
              },
            };
          }
        } catch {
          // Table not found — let deleteTable surface the proper error.
        }
        // Bug 4 fix: capture the full schema BEFORE deletion so we can return
        // a full TableDescription in the response (not a stub).
        await this.raftNode.deleteTable(b.TableName);
        if (schemaBeforeDelete) {
          return { status: 200, body: { TableDescription: buildTableDescription(schemaBeforeDelete, 'DELETING', 0, 0) } };
        }
        return { status: 200, body: { TableDescription: { TableName: b.TableName, TableStatus: 'DELETING' } } };
      }

      case 'PutItem': {
        const store = this.raftNode.getStore();
        validateTableName(b.TableName);
        validateItemShape(b.Item, 'Item');
        validateConditionInputs(b);
        const item = b.Item as Item;
        // Bug 2 fix: PutItem with ConditionExpression was calling dispatch()
        // which wrote the item to the leader's store as a side-effect, then
        // raftNode.put() wrote it again through Raft (double-write on leader,
        // single-write on followers → diverged state + duplicate stream events).
        // Instead, evaluate the condition directly (read-only) and only proceed
        // to raftNode.put() if it passes. This only saves a log entry: the
        // condition travels in the entry and is decided when that is applied,
        // because another write can be applied in between.
        if (b.ConditionExpression) {
          const schema = store.getSchema(b.TableName);
          const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
          if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
          const existing = store.get(b.TableName, key) ?? {} as Item;
          const ctx = {
            expressionAttributeNames: b.ExpressionAttributeNames as Record<string, string> | undefined,
            expressionAttributeValues: b.ExpressionAttributeValues as Record<string, import('../../types').AttributeValue> | undefined,
          };
          if (!evaluateCondition(b.ConditionExpression as string, existing, ctx)) {
            return conditionFailedResponse(b, store.get(b.TableName, key));
          }
        }
        // Charge local capacity before the proposal so throughput shows up
        // on the leader's metrics even when the apply completes elsewhere.
        try {
          const pk = extractPartitionKeyString(store, b.TableName, item);
          this.capacityManager.consumeWrite(b.TableName, pk, calculateItemSizeBytes(item));
        } catch { /* schema may not be wired yet on first PutItem after a crash */ }
        const previousItem = await this.raftNode.put(b.TableName, item, writeCondition(b))
          .catch(err => err instanceof ConditionalCheckFailedException ? err : Promise.reject(err));
        if (previousItem instanceof ConditionalCheckFailedException) {
          return conditionFailedResponse(b, previousItem.item as Item | undefined);
        }
        const responseBody: Record<string, unknown> = {};
        if (b.ReturnValues === 'ALL_OLD' && previousItem) {
          responseBody['Attributes'] = previousItem;
        }
        const cc = buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, b.TableName, item, store.getSchema(b.TableName));
        if (cc) responseBody['ConsumedCapacity'] = cc;
        // Bug 6 fix: include ItemCollectionMetrics when the table has LSIs.
        const icmPut = buildItemCollectionMetrics(store, b.TableName, item, b.ReturnItemCollectionMetrics as string | undefined);
        if (icmPut) responseBody['ItemCollectionMetrics'] = icmPut;
        return { status: 200, body: responseBody };
      }

      case 'DeleteItem': {
        const store = this.raftNode.getStore();
        validateTableName(b.TableName);
        validateItemShape(b.Key, 'Key');
        validateConditionInputs(b);
        const key = b.Key as Key;
        // Bug 1 fix: DeleteItem with ConditionExpression was bypassed entirely —
        // the condition was never checked, so writes that should have been
        // rejected by a failing condition were accepted silently.
        // Mirror the corrected PutItem pattern: evaluate the condition read-only
        // against the leader's current state; only proceed to raftNode.delete()
        // if the condition passes (or if there is no condition at all). As for
        // PutItem, the check that decides happens when the entry is applied.
        if (b.ConditionExpression) {
          const existing = store.get(b.TableName, key);
          const evalBase = existing ?? {} as Item;
          const ctx = {
            expressionAttributeNames: b.ExpressionAttributeNames as Record<string, string> | undefined,
            expressionAttributeValues: b.ExpressionAttributeValues as Record<string, import('../../types').AttributeValue> | undefined,
          };
          if (!evaluateCondition(b.ConditionExpression as string, evalBase, ctx)) {
            return conditionFailedResponse(b, existing);
          }
        }
        try {
          const pk = extractPartitionKeyString(store, b.TableName, key);
          // DeleteItem charges 1 WCU regardless of item size (matches DDB).
          this.capacityManager.consumeWrite(b.TableName, pk, 0);
        } catch { /* schema lookup may fail for missing table — DDB would 4xx downstream */ }
        const previousItem = await this.raftNode.delete(b.TableName, key, writeCondition(b))
          .catch(err => err instanceof ConditionalCheckFailedException ? err : Promise.reject(err));
        if (previousItem instanceof ConditionalCheckFailedException) {
          return conditionFailedResponse(b, previousItem.item as Item | undefined);
        }
        const responseBody: Record<string, unknown> = {};
        if (b.ReturnValues === 'ALL_OLD' && previousItem) {
          responseBody['Attributes'] = previousItem;
        }
        // DeleteItem ConsumedCapacity uses the deleted item's size when present
        // (or 0 when no item existed — still charged 1 WCU for the attempted delete).
        const cc = buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, b.TableName, previousItem ?? key, store.getSchema(b.TableName));
        if (cc) responseBody['ConsumedCapacity'] = cc;
        // Bug 6 fix: include ItemCollectionMetrics when the table has LSIs.
        const icmDel = buildItemCollectionMetrics(store, b.TableName, key, b.ReturnItemCollectionMetrics as string | undefined);
        if (icmDel) responseBody['ItemCollectionMetrics'] = icmDel;
        return { status: 200, body: previousItem || cc || icmDel ? responseBody : {} };
      }

      case 'UpdateItem': {
        // DATA LOSS FIX: previously called dispatch() which wrote directly to the
        // leader's local store without a Raft proposal — writes were permanently
        // lost on leader failover. Now routed through Raft so every replica applies
        // the same update expression deterministically.
        const store = this.raftNode.getStore();
        validateTableName(b.TableName);
        validateItemShape(b.Key, 'Key');
        validateExpressionLength(b.UpdateExpression, 'UpdateExpression');
        validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
        validateExpressionAttributeNames(b.ExpressionAttributeNames);
        validateExpressionAttributeValues(b.ExpressionAttributeValues);

        const tableName: string = b.TableName;
        const key = b.Key as Key;

        // Fast-fail: evaluate ConditionExpression read-only against leader's state
        // before proposing (avoid a round-trip through Raft for a condition that
        // would fail anyway). When ReturnValuesOnConditionCheckFailure=ALL_OLD the
        // pre-image must come from the apply path, but the condition will still fail
        // on every replica, so fast-fail is safe in that case too.
        if (b.ConditionExpression) {
          const existing = store.get(tableName, key);
          // Evaluate against the existing item only (none -> {}), as DynamoDB does.
          const base: Item = existing ?? {};
          const ctx = {
            expressionAttributeNames: b.ExpressionAttributeNames as Record<string, string> | undefined,
            expressionAttributeValues: b.ExpressionAttributeValues as Record<string, import('../../types').AttributeValue> | undefined,
          };
          if (!evaluateCondition(b.ConditionExpression as string, base, ctx)) {
            return conditionFailedResponse(b, existing);
          }
        }

        // Capture pre-image for capacity accounting before the update.
        const preImage = store.get(tableName, key);
        try {
          const pk = extractPartitionKeyString(store, tableName, key);
          this.capacityManager.consumeWrite(tableName, pk, calculateItemSizeBytes(preImage));
        } catch { /* schema may not be wired yet */ }

        let out;
        try {
          out = await this.raftNode.updateItem({
            tableName,
            key,
            updateExpression: b.UpdateExpression,
            conditionExpression: b.ConditionExpression,
            returnValues: b.ReturnValues,
            returnValuesOnConditionCheckFailure: b.ReturnValuesOnConditionCheckFailure,
            expressionAttributeNames: b.ExpressionAttributeNames,
            expressionAttributeValues: b.ExpressionAttributeValues,
          });
        } catch (err: any) {
          // ConditionalCheckFailedException: condition was pre-checked but the item
          // changed between the leader's fast-fail read and the apply (race condition).
          if (err instanceof ConditionalCheckFailedException) {
            return conditionFailedResponse(b, err.item as Item | undefined);
          }
          // Other errors (ValidationException, etc.) propagate to handleWrite → 500.
          throw err;
        }

        // Post-apply: compute capacity against max(pre, post) image.
        const updatedItem = store.get(tableName, key);
        const responseBody: Record<string, unknown> = {};
        if (out.attributes) responseBody['Attributes'] = out.attributes;

        const schema = store.getSchema(tableName);
        const preBytes = calculateItemSizeBytes(preImage);
        const postBytes = calculateItemSizeBytes(updatedItem);
        const capacityImage = postBytes >= preBytes ? (updatedItem ?? key) : (preImage ?? key);
        const cc = buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, tableName, capacityImage as Item, schema);
        if (cc) responseBody['ConsumedCapacity'] = cc;
        const icm = buildItemCollectionMetrics(store, tableName, key, b.ReturnItemCollectionMetrics as string | undefined);
        if (icm) responseBody['ItemCollectionMetrics'] = icm;
        return { status: 200, body: responseBody };
      }

      case 'BatchWriteItem': {
        // DATA LOSS FIX: previously called dispatch() which wrote directly to the
        // leader's local store without a Raft proposal. Now each Put/Delete is
        // routed individually through Raft (BatchWriteItem is NOT atomic in AWS —
        // partial failures return UnprocessedItems). Reuses existing raftNode.put()
        // and raftNode.delete() which are already on the Raft path.
        if (b.RequestItems === undefined || b.RequestItems === null ||
            typeof b.RequestItems !== 'object' || Array.isArray(b.RequestItems)) {
          return { status: 400, body: { __type: 'ValidationException', message: 'RequestItems must be a non-empty object' } };
        }
        const store = this.raftNode.getStore();
        const rawRequestItems: Record<string, any[]> = {};
        for (const [tableName, reqs] of Object.entries(b.RequestItems as Record<string, unknown>)) {
          validateTableName(tableName);
          if (!Array.isArray(reqs)) {
            return { status: 400, body: { __type: 'ValidationException', message: `RequestItems["${tableName}"] must be an array of WriteRequests` } };
          }
          rawRequestItems[tableName] = reqs;
          for (const r of reqs) {
            if (r?.PutRequest) {
              validateItemShape(r.PutRequest.Item, 'Item');
            } else if (r?.DeleteRequest) {
              validateItemShape(r.DeleteRequest.Key, 'Key');
            } else {
              return { status: 400, body: { __type: 'ValidationException', message: 'Invalid WriteRequest: must contain PutRequest or DeleteRequest' } };
            }
          }
        }

        // Validate table existence BEFORE proposing. If the table doesn't exist
        // the Raft apply would throw ResourceNotFoundException on every node and
        // crash the apply loop. DDB returns ResourceNotFoundException for the
        // entire BatchWriteItem call when any table is missing.
        for (const tableName of Object.keys(rawRequestItems)) {
          try {
            store.getSchema(tableName);
          } catch (err: any) {
            if (err?.name === 'ResourceNotFoundException') {
              return { status: 400, body: { __type: 'ResourceNotFoundException', message: err.message } };
            }
            throw err;
          }
        }

        const unprocessedItems: Record<string, Array<{ PutRequest?: { Item: Item }; DeleteRequest?: { Key: Key } }>> = {};

        for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
          for (const r of reqs) {
            try {
              if (r?.PutRequest) {
                const item = r.PutRequest.Item as Item;
                try {
                  const pk = extractPartitionKeyString(store, tableName, item);
                  this.capacityManager.consumeWrite(tableName, pk, calculateItemSizeBytes(item));
                } catch { /* schema may not be wired yet */ }
                await this.raftNode.put(tableName, item);
              } else if (r?.DeleteRequest) {
                const key = r.DeleteRequest.Key as Key;
                try {
                  const pk = extractPartitionKeyString(store, tableName, key);
                  const existingItem = store.get(tableName, key);
                  this.capacityManager.consumeWrite(tableName, pk, calculateItemSizeBytes(existingItem));
                } catch { /* schema may not be wired yet */ }
                await this.raftNode.delete(tableName, key);
              }
            } catch {
              // Raft propose failed — route this request to UnprocessedItems.
              if (!unprocessedItems[tableName]) unprocessedItems[tableName] = [];
              if (r?.PutRequest) {
                unprocessedItems[tableName].push({ PutRequest: { Item: r.PutRequest.Item } });
              } else if (r?.DeleteRequest) {
                unprocessedItems[tableName].push({ DeleteRequest: { Key: r.DeleteRequest.Key } });
              }
            }
          }
        }

        const responseBody: Record<string, unknown> = { UnprocessedItems: unprocessedItems };

        // Build per-table ConsumedCapacity for processed items.
        if (b.ReturnConsumedCapacity && b.ReturnConsumedCapacity !== 'NONE') {
          const consumedCapacityList: ConsumedCapacity[] = [];
          for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
            const unprocessedCount = unprocessedItems[tableName]?.length ?? 0;
            const processedCount = reqs.length - unprocessedCount;
            if (processedCount <= 0) continue;
            const schema = (() => { try { return store.getSchema(tableName); } catch { return undefined; } })();
            let total: ConsumedCapacity | undefined;
            const merge = (cc: ConsumedCapacity | undefined): void => {
              if (!cc) return;
              if (!total) { total = cc; return; }
              total.CapacityUnits = (total.CapacityUnits ?? 0) + (cc.CapacityUnits ?? 0);
              total.WriteCapacityUnits = (total.WriteCapacityUnits ?? 0) + (cc.WriteCapacityUnits ?? 0);
              if (total.Table && cc.Table) {
                total.Table.CapacityUnits += cc.Table.CapacityUnits;
                total.Table.WriteCapacityUnits = (total.Table.WriteCapacityUnits ?? 0) + (cc.Table.WriteCapacityUnits ?? 0);
              } else if (cc.Table) {
                total.Table = { ...cc.Table };
              }
              if (cc.GlobalSecondaryIndexes) {
                total.GlobalSecondaryIndexes = total.GlobalSecondaryIndexes ?? {};
                for (const [name, gsi] of Object.entries(cc.GlobalSecondaryIndexes)) {
                  const prev = total.GlobalSecondaryIndexes[name];
                  total.GlobalSecondaryIndexes[name] = prev
                    ? { CapacityUnits: prev.CapacityUnits + gsi.CapacityUnits, WriteCapacityUnits: (prev.WriteCapacityUnits ?? 0) + (gsi.WriteCapacityUnits ?? 0) }
                    : { ...gsi };
                }
              }
            };
            for (let i = 0; i < processedCount; i++) {
              const r = reqs[i];
              if (r?.PutRequest) {
                const item = r.PutRequest.Item as Item;
                merge(schema
                  ? buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, tableName, item, schema)
                  : buildWriteCapacity(b.ReturnConsumedCapacity, tableName, item));
              } else if (r?.DeleteRequest) {
                const flat: ConsumedCapacity = { TableName: tableName, CapacityUnits: 1, WriteCapacityUnits: 1 };
                if (b.ReturnConsumedCapacity === 'INDEXES') flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
                merge(flat);
              }
            }
            if (total) consumedCapacityList.push(total);
          }
          if (consumedCapacityList.length > 0) responseBody['ConsumedCapacity'] = consumedCapacityList;
        }

        // ItemCollectionMetrics for batch writes.
        if (b.ReturnItemCollectionMetrics === 'SIZE') {
          const icmMap: Record<string, object[]> = {};
          for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
            const unprocessedCount = unprocessedItems[tableName]?.length ?? 0;
            const processedCount = reqs.length - unprocessedCount;
            const metrics: object[] = [];
            for (let i = 0; i < processedCount; i++) {
              const r = reqs[i];
              const keyOrItem = r?.PutRequest ? r.PutRequest.Item : r?.DeleteRequest?.Key;
              if (keyOrItem) {
                const icm = buildItemCollectionMetrics(store, tableName, keyOrItem, 'SIZE');
                if (icm) metrics.push(icm);
              }
            }
            if (metrics.length > 0) icmMap[tableName] = metrics;
          }
          if (Object.keys(icmMap).length > 0) responseBody['ItemCollectionMetrics'] = icmMap;
        }

        return { status: 200, body: responseBody };
      }

      case 'TransactWriteItems': {
        // DATA LOSS FIX: previously called dispatch() which wrote directly to the
        // leader's local store without a Raft proposal. Now routed through Raft as a
        // single atomic entry: every replica's apply runs conditions (Phase 1) then
        // writes (Phase 2). Either all replicas commit or all throw
        // TransactionCanceledException — atomicity preserved across the cluster.
        if (b.TransactItems !== undefined && !Array.isArray(b.TransactItems)) {
          return { status: 400, body: { __type: 'ValidationException', message: 'TransactItems must be an array' } };
        }
        if (b.ClientRequestToken !== undefined) validateClientRequestToken(b.ClientRequestToken);
        const store = this.raftNode.getStore();
        const rawTransactItems: any[] = b.TransactItems ?? [];

        // Validate and map from wire format to internal format.
        const transactItems: TransactWriteRequest[] = [];
        for (const t of rawTransactItems) {
          if (t.ConditionCheck) {
            validateTableName(t.ConditionCheck.TableName);
            validateItemShape(t.ConditionCheck.Key, 'Key');
            validateExpressionLength(t.ConditionCheck.ConditionExpression, 'ConditionExpression');
            validateExpressionAttributeNames(t.ConditionCheck.ExpressionAttributeNames);
            validateExpressionAttributeValues(t.ConditionCheck.ExpressionAttributeValues);
            transactItems.push({ ConditionCheck: { tableName: t.ConditionCheck.TableName, key: t.ConditionCheck.Key, conditionExpression: t.ConditionCheck.ConditionExpression, expressionAttributeNames: t.ConditionCheck.ExpressionAttributeNames, expressionAttributeValues: t.ConditionCheck.ExpressionAttributeValues } });
          } else if (t.Put) {
            validateTableName(t.Put.TableName);
            validateItemShape(t.Put.Item, 'Item');
            validateExpressionLength(t.Put.ConditionExpression, 'ConditionExpression');
            validateExpressionAttributeNames(t.Put.ExpressionAttributeNames);
            validateExpressionAttributeValues(t.Put.ExpressionAttributeValues);
            transactItems.push({ Put: { tableName: t.Put.TableName, item: t.Put.Item, conditionExpression: t.Put.ConditionExpression, expressionAttributeNames: t.Put.ExpressionAttributeNames, expressionAttributeValues: t.Put.ExpressionAttributeValues } });
          } else if (t.Update) {
            validateTableName(t.Update.TableName);
            validateItemShape(t.Update.Key, 'Key');
            validateExpressionLength(t.Update.UpdateExpression, 'UpdateExpression');
            validateExpressionLength(t.Update.ConditionExpression, 'ConditionExpression');
            validateExpressionAttributeNames(t.Update.ExpressionAttributeNames);
            validateExpressionAttributeValues(t.Update.ExpressionAttributeValues);
            transactItems.push({ Update: { tableName: t.Update.TableName, key: t.Update.Key, updateExpression: t.Update.UpdateExpression, conditionExpression: t.Update.ConditionExpression, expressionAttributeNames: t.Update.ExpressionAttributeNames, expressionAttributeValues: t.Update.ExpressionAttributeValues } });
          } else if (t.Delete) {
            validateTableName(t.Delete.TableName);
            validateItemShape(t.Delete.Key, 'Key');
            validateExpressionLength(t.Delete.ConditionExpression, 'ConditionExpression');
            validateExpressionAttributeNames(t.Delete.ExpressionAttributeNames);
            validateExpressionAttributeValues(t.Delete.ExpressionAttributeValues);
            transactItems.push({ Delete: { tableName: t.Delete.TableName, key: t.Delete.Key, conditionExpression: t.Delete.ConditionExpression, expressionAttributeNames: t.Delete.ExpressionAttributeNames, expressionAttributeValues: t.Delete.ExpressionAttributeValues } });
          } else {
            return { status: 400, body: { __type: 'ValidationException', message: 'Invalid TransactWriteItem' } };
          }
        }

        // Capture pre-images for Update entries before the transaction for
        // capacity accounting (DDB charges max(pre, post) for Update WCU).
        const updatePreImages = new Map<number, Item | undefined>();
        for (let i = 0; i < rawTransactItems.length; i++) {
          const t = rawTransactItems[i];
          if (t.Update) {
            updatePreImages.set(i, store.get(t.Update.TableName, t.Update.Key as Key));
          }
        }

        // Consume write capacity before the proposal.
        for (let i = 0; i < rawTransactItems.length; i++) {
          const t = rawTransactItems[i];
          try {
            if (t.Put) {
              const item = t.Put.Item as Item;
              const pk = extractPartitionKeyString(store, t.Put.TableName, item);
              this.capacityManager.consumeWrite(t.Put.TableName, pk, calculateItemSizeBytes(item));
            } else if (t.Update) {
              const key = t.Update.Key as Key;
              const pk = extractPartitionKeyString(store, t.Update.TableName, key);
              this.capacityManager.consumeWrite(t.Update.TableName, pk, calculateItemSizeBytes(updatePreImages.get(i)));
            } else if (t.Delete) {
              const key = t.Delete.Key as Key;
              const pk = extractPartitionKeyString(store, t.Delete.TableName, key);
              const existingItem = store.get(t.Delete.TableName, key);
              this.capacityManager.consumeWrite(t.Delete.TableName, pk, calculateItemSizeBytes(existingItem));
            }
          } catch { /* schema may not be wired yet */ }
        }

        // Propose through Raft — throws TransactionCanceledException if any condition fails.
        try {
          await this.raftNode.transactWrite({ items: transactItems, clientRequestToken: b.ClientRequestToken });
        } catch (err: any) {
          if (err instanceof TransactionCanceledException) {
            const reasons = err.cancellationReasons.map((r: { Code: string; Message: string; Item?: Record<string, unknown> }) =>
              r.Code === 'None' ? { Code: r.Code, ...(r.Item !== undefined ? { Item: r.Item } : {}) } : r,
            );
            return { status: 400, body: { __type: 'TransactionCanceledException', message: err.message, CancellationReasons: reasons } };
          }
          if (err instanceof ConditionalCheckFailedException) {
            return { status: 400, body: { __type: 'TransactionCanceledException', message: 'Transaction cancelled, please refer cancellationReasons for specific reasons', CancellationReasons: [{ Code: 'ConditionalCheckFailed', Message: err.message }] } };
          }
          throw err;
        }

        // Build response.
        const responseBody: Record<string, unknown> = {};
        if (b.ReturnConsumedCapacity && b.ReturnConsumedCapacity !== 'NONE') {
          const perTableCC = new Map<string, ConsumedCapacity>();
          const addToTable = (cc: ConsumedCapacity): void => {
            const existing = perTableCC.get(cc.TableName);
            if (!existing) { perTableCC.set(cc.TableName, cc); return; }
            existing.CapacityUnits = (existing.CapacityUnits ?? 0) + (cc.CapacityUnits ?? 0);
            existing.WriteCapacityUnits = (existing.WriteCapacityUnits ?? 0) + (cc.WriteCapacityUnits ?? 0);
            if (existing.Table && cc.Table) {
              existing.Table.CapacityUnits += cc.Table.CapacityUnits;
              existing.Table.WriteCapacityUnits = (existing.Table.WriteCapacityUnits ?? 0) + (cc.Table.WriteCapacityUnits ?? 0);
            } else if (cc.Table) {
              existing.Table = { ...cc.Table };
            }
            if (cc.GlobalSecondaryIndexes) {
              existing.GlobalSecondaryIndexes = existing.GlobalSecondaryIndexes ?? {};
              for (const [name, gsi] of Object.entries(cc.GlobalSecondaryIndexes)) {
                const prev = existing.GlobalSecondaryIndexes[name];
                existing.GlobalSecondaryIndexes[name] = prev
                  ? { CapacityUnits: prev.CapacityUnits + gsi.CapacityUnits, WriteCapacityUnits: (prev.WriteCapacityUnits ?? 0) + (gsi.WriteCapacityUnits ?? 0) }
                  : { ...gsi };
              }
            }
          };
          for (let i = 0; i < rawTransactItems.length; i++) {
            const t = rawTransactItems[i];
            if (t.Put) {
              const schema = store.getSchema(t.Put.TableName);
              const cc = buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, t.Put.TableName, t.Put.Item as Item, schema);
              if (cc) addToTable(cc);
            } else if (t.Update) {
              const schema = store.getSchema(t.Update.TableName);
              const preImg = updatePreImages.get(i);
              const postImg = store.get(t.Update.TableName, t.Update.Key as Key);
              const preBytes = calculateItemSizeBytes(preImg);
              const postBytes = calculateItemSizeBytes(postImg);
              const capacityImage = postBytes >= preBytes
                ? (postImg ?? preImg ?? (t.Update.Key as Item))
                : (preImg ?? (t.Update.Key as Item));
              const cc = buildWriteCapacityWithGSIs(b.ReturnConsumedCapacity, t.Update.TableName, capacityImage, schema);
              if (cc) addToTable(cc);
            } else if (t.Delete) {
              const flat: ConsumedCapacity = { TableName: t.Delete.TableName, CapacityUnits: 1, WriteCapacityUnits: 1 };
              if (b.ReturnConsumedCapacity === 'INDEXES') flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
              addToTable(flat);
            } else if (t.ConditionCheck) {
              const flat: ConsumedCapacity = { TableName: t.ConditionCheck.TableName, CapacityUnits: 1, WriteCapacityUnits: 1 };
              if (b.ReturnConsumedCapacity === 'INDEXES') flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
              addToTable(flat);
            }
          }
          const consumedCapacityList: ConsumedCapacity[] = [];
          for (const cc of perTableCC.values()) {
            const scaled = scaleConsumedCapacity(cc, TRANSACTION_MULTIPLIER);
            if (scaled) consumedCapacityList.push(scaled);
          }
          responseBody['ConsumedCapacity'] = consumedCapacityList;
        }

        // ItemCollectionMetrics for transact writes.
        if (b.ReturnItemCollectionMetrics === 'SIZE') {
          const icmMap: Record<string, object[]> = {};
          for (const t of rawTransactItems) {
            if (t.Put) {
              const icm = buildItemCollectionMetrics(store, t.Put.TableName, t.Put.Item, 'SIZE');
              if (icm) {
                if (!icmMap[t.Put.TableName]) icmMap[t.Put.TableName] = [];
                icmMap[t.Put.TableName].push(icm);
              }
            } else if (t.Delete) {
              const icm = buildItemCollectionMetrics(store, t.Delete.TableName, t.Delete.Key, 'SIZE');
              if (icm) {
                if (!icmMap[t.Delete.TableName]) icmMap[t.Delete.TableName] = [];
                icmMap[t.Delete.TableName].push(icm);
              }
            }
          }
          if (Object.keys(icmMap).length > 0) responseBody['ItemCollectionMetrics'] = icmMap;
        }

        return { status: 200, body: responseBody };
      }

      case 'UpdateTable': {
        // UpdateTable covers many orthogonal schema sub-operations. We validate
        // the payload locally on the leader first (re-using the standalone handler
        // for validation and the ReplicaUpdates / globalTablesRegistry path), then
        // translate every mutating sub-op into one or more `update-table` Raft
        // commands so every follower applies the identical schema delta.
        //
        // IMPORTANT: We do NOT call dispatch(store, 'UpdateTable', ...) here
        // because that would mutate the leader's local store directly before Raft
        // commits the change — followers would never see the mutation (double-apply
        // bug). Instead we perform validation + Raft proposal only; the apply phase
        // on every node (including the leader) does the actual store mutation.
        const store = this.raftNode.getStore();
        const TableName: string = b.TableName;
        if (typeof TableName !== 'string' || !TableName) {
          return { status: 400, body: { __type: 'ValidationException', message: 'TableName is required' } };
        }

        // ReplicaUpdates v2019: route through globalTablesRegistry via dispatch
        // (this path mutates the registry, not the table schema, so it's already
        // Raft-coordinated via register-/add-/remove-global-table-replica commands).
        if (Array.isArray(b.ReplicaUpdates) && b.ReplicaUpdates.length > 0) {
          return await dispatch(store, 'DynamoDB_20120810.UpdateTable', body, this.buildDispatchCtx());
        }

        // Validate GSI key schemas (mirrors handleUpdateTable validation).
        if (b.GlobalSecondaryIndexUpdates !== undefined && !Array.isArray(b.GlobalSecondaryIndexUpdates)) {
          return { status: 400, body: { __type: 'ValidationException', message: 'GlobalSecondaryIndexUpdates must be an array' } };
        }
        const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
        const attrType = (name: string) => attrDefs.find((a: any) => a.AttributeName === name)?.AttributeType ?? 'S';

        // Each GSI create/delete becomes its own Raft proposal (DynamoDB also
        // applies GSI changes one at a time). Billing + misc fields are batched
        // into a single proposal at the end.
        const gsiUpdates: Array<any> = b.GlobalSecondaryIndexUpdates ?? [];
        for (const u of gsiUpdates) {
          if (u?.Create) {
            const gsiHash = u.Create.KeySchema?.find((k: any) => k.KeyType === 'HASH');
            const gsiRange = u.Create.KeySchema?.find((k: any) => k.KeyType === 'RANGE');
            if (!gsiHash) {
              return { status: 400, body: { __type: 'ValidationException', message: 'GSI Create missing HASH key' } };
            }
            const proj = u.Create.Projection?.ProjectionType ?? 'ALL';
            await this.raftNode.proposeUpdateTable({
              type: 'update-table',
              tableName: TableName,
              addGSI: {
                indexName: u.Create.IndexName,
                hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
                sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
                projection: proj === 'INCLUDE'
                  ? { INCLUDE: u.Create.Projection?.NonKeyAttributes ?? [] }
                  : proj,
              },
            });
          } else if (u?.Delete) {
            await this.raftNode.proposeUpdateTable({
              type: 'update-table',
              tableName: TableName,
              deleteGSI: u.Delete.IndexName,
            });
          }
          // GSI Update (PPR provisioning change): no-op per update-table.ts.
        }

        // Billing mode, provisioned throughput, stream toggle, deletion protection,
        // table class, SSE — batch into a single Raft proposal when any are set.
        const hasBillingChange = b.BillingMode !== undefined || b.ProvisionedThroughput !== undefined;
        const ss = b.StreamSpecification as { StreamEnabled?: boolean; StreamViewType?: string } | undefined;
        const hasStreamChange = ss && (typeof ss.StreamEnabled === 'boolean');
        const hasDeletionProtection = typeof b.DeletionProtectionEnabled === 'boolean';
        const hasTableClass = b.TableClass !== undefined;
        const sseRaw = b.SSESpecification as { Enabled?: boolean; SSEType?: 'AES256' | 'KMS'; KMSMasterKeyId?: string } | undefined;
        const hasSSE = sseRaw !== undefined;

        if (hasBillingChange || hasStreamChange || hasDeletionProtection || hasTableClass || hasSSE) {
          // Validate billing consistency before proposing (mirrors update-table.ts).
          if (b.BillingMode === 'PROVISIONED') {
            const pt = b.ProvisionedThroughput as { ReadCapacityUnits?: number; WriteCapacityUnits?: number } | undefined;
            if (!pt || !pt.ReadCapacityUnits || !pt.WriteCapacityUnits) {
              const existingSchema = store.getSchema(TableName);
              const existingPT = existingSchema?.provisionedThroughput;
              if (!existingPT) {
                return { status: 400, body: { __type: 'ValidationException', message: 'ProvisionedThroughput is required when BillingMode is PROVISIONED' } };
              }
            }
          }

          await this.raftNode.proposeUpdateTable({
            type: 'update-table',
            tableName: TableName,
            billingMode: b.BillingMode,
            provisionedThroughput: b.ProvisionedThroughput,
            streamEnabled: hasStreamChange ? ss!.StreamEnabled : undefined,
            streamViewType: hasStreamChange && ss!.StreamEnabled ? ss!.StreamViewType as any : undefined,
            deletionProtectionEnabled: hasDeletionProtection ? b.DeletionProtectionEnabled : undefined,
            tableClass: hasTableClass ? b.TableClass : undefined,
            sseSpecification: hasSSE ? { enabled: sseRaw!.Enabled, sseType: sseRaw!.SSEType, kmsMasterKeyId: sseRaw!.KMSMasterKeyId } : undefined,
          });
        }

        // Bug 4 fix: read back the now-applied schema and return a full
        // TableDescription shape via buildTableDescription (not a hand-crafted
        // stub that had raw internal Projection shapes and was missing LSIs,
        // BillingMode, SSE, DeletionProtectionEnabled, etc.).
        // apply is synchronous on the leader's state machine — by the time
        // proposeUpdateTable returns, the commit has already applied locally.
        const updatedSchema = store.getSchema(TableName);
        const updatedItemCount = store.getItemCount(TableName);
        const updatedSizeBytes = store.getTableSizeBytes(TableName);
        return {
          status: 200,
          body: {
            TableDescription: buildTableDescription(updatedSchema, 'UPDATING', updatedItemCount, updatedSizeBytes, store, this.globalTablesRegistry),
          },
        };
      }

      case 'TagResource': {
        // Validate table exists on leader before proposing (fail-fast).
        const store = this.raftNode.getStore();
        const resourceArn: string = b.ResourceArn ?? '';
        // Extract table name from the ARN (last segment after '/'). Falls back
        // to treating the value as a raw table name for test environments where
        // full ARNs may not be used.
        const tableName = resourceArn.includes('/')
          ? resourceArn.split('/').pop() ?? resourceArn
          : resourceArn;
        const tagsRaw = b.Tags as Array<{ Key: string; Value: string }> | undefined;
        if (!Array.isArray(tagsRaw) || tagsRaw.length === 0) {
          return { status: 400, body: { __type: 'ValidationException', message: 'Tags must be a non-empty list' } };
        }
        // Verify table exists (throws ResourceNotFoundException if not).
        try { store.getSchema(tableName); } catch (e: any) {
          if (e?.name === 'ResourceNotFoundException') {
            return { status: 400, body: { __type: 'ResourceNotFoundException', message: e.message } };
          }
          throw e;
        }
        await this.raftNode.proposeTagResource(
          tableName,
          tagsRaw.map(t => ({ key: t.Key, value: t.Value })),
        );
        return { status: 200, body: {} };
      }

      case 'UntagResource': {
        const store = this.raftNode.getStore();
        const resourceArn: string = b.ResourceArn ?? '';
        const tableName = resourceArn.includes('/')
          ? resourceArn.split('/').pop() ?? resourceArn
          : resourceArn;
        const tagKeys = b.TagKeys as string[] | undefined;
        if (!Array.isArray(tagKeys) || tagKeys.length === 0) {
          return { status: 400, body: { __type: 'ValidationException', message: 'TagKeys must be a non-empty list' } };
        }
        try { store.getSchema(tableName); } catch (e: any) {
          if (e?.name === 'ResourceNotFoundException') {
            return { status: 400, body: { __type: 'ResourceNotFoundException', message: e.message } };
          }
          throw e;
        }
        await this.raftNode.proposeUntagResource(tableName, tagKeys);
        return { status: 200, body: {} };
      }

      case 'UpdateTimeToLive': {
        // Validate before proposing so a bogus payload doesn't burn a Raft slot.
        const spec = b.TimeToLiveSpecification as { Enabled?: boolean; AttributeName?: string } | undefined;
        if (!spec || typeof spec.Enabled !== 'boolean') {
          return { status: 400, body: { __type: 'ValidationException', message: 'TimeToLiveSpecification.Enabled is required' } };
        }
        const attr = spec.Enabled ? (spec.AttributeName ?? undefined) : undefined;
        if (spec.Enabled && typeof attr !== 'string') {
          return { status: 400, body: { __type: 'ValidationException', message: 'TimeToLiveSpecification.AttributeName is required when Enabled=true' } };
        }
        await this.raftNode.setTtlAttribute(b.TableName, attr);
        return {
          status: 200,
          body: {
            TimeToLiveSpecification: {
              Enabled: spec.Enabled,
              AttributeName: attr ?? '',
            },
          },
        };
      }

      case 'CreateGlobalTable': {
        const b2 = body as {
          GlobalTableName?: string;
          ReplicationGroup?: Array<{ RegionName: string; Endpoint?: string }>;
        };
        if (!b2.GlobalTableName || !Array.isArray(b2.ReplicationGroup)) {
          return { status: 400, body: { __type: 'ValidationException', message: 'GlobalTableName and ReplicationGroup are required' } };
        }
        const localRegion = this.globalTablesRegistry?.getLocalRegionId() ?? '';
        await this.raftNode.registerGlobalTable(
          b2.GlobalTableName,
          b2.ReplicationGroup.map(r => ({ regionName: r.RegionName, endpoint: r.Endpoint })),
          localRegion,
        );
        // Read back the description from the (now-applied) local registry.
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.DescribeGlobalTable`, body, this.buildDispatchCtx());
      }

      case 'UpdateGlobalTable': {
        const b2 = body as {
          GlobalTableName?: string;
          ReplicaUpdates?: Array<{ Create?: { RegionName: string; Endpoint?: string }; Delete?: { RegionName: string } }>;
        };
        if (!b2.GlobalTableName || !Array.isArray(b2.ReplicaUpdates)) {
          return { status: 400, body: { __type: 'ValidationException', message: 'GlobalTableName and ReplicaUpdates are required' } };
        }
        for (const u of b2.ReplicaUpdates) {
          if (u.Create) {
            await this.raftNode.addGlobalTableReplica(b2.GlobalTableName, u.Create.RegionName, u.Create.Endpoint);
          } else if (u.Delete) {
            await this.raftNode.removeGlobalTableReplica(b2.GlobalTableName, u.Delete.RegionName);
          }
        }
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.DescribeGlobalTable`, body, this.buildDispatchCtx());
      }

      case 'UpdateGlobalTableSettings': {
        // Settings updates are a no-op on the local store (we have no
        // billing plane). Still routed here so cluster nodes see a
        // consistent ack pattern; the registry's UpdateGlobalTableSettings
        // handler echoes the current settings shape.
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.UpdateGlobalTableSettings`, body, this.buildDispatchCtx());
      }

      // ─── Backups + PITR (leader-only file work + Raft-coordinated registry) ──

      case 'CreateBackup': {
        if (!this.backupsRegistry) {
          return { status: 400, body: { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' } };
        }
        // Leader creates the snapshot file locally, then proposes the record
        // so every node's registry converges. After the Raft proposal applies
        // we push the raw snapshot bytes to every peer that has an HTTP
        // endpoint configured so any future leader can restore from the file.
        const record = this.backupsRegistry.createBackup({
          tableName: b.TableName,
          backupName: b.BackupName,
        });
        await this.raftNode.proposeBackupRecorded({
          type: 'create-backup',
          backupId: record.backupId,
          backupArn: record.backupArn,
          backupName: record.backupName,
          tableName: record.tableName,
          creationDateTime: record.creationDateTime,
          backupSizeBytes: record.backupSizeBytes,
          itemCount: record.itemCount,
          // createBackup always returns status:'AVAILABLE' and backupType:'USER';
          // the union types are wider but the narrowed literals are what the
          // DynamoCommand variant expects.
          status: record.status as 'AVAILABLE',
          backupType: record.backupType as 'USER',
          snapshotId: record.snapshotId,
        });

        // Record successful backup creation for Prometheus alerting.
        this.clusterMetrics?.recordBackupCreated(record.backupSizeBytes);

        // Best-effort push to every peer. We do this AFTER the Raft proposal
        // commits so the registry record is visible on all nodes before the
        // file lands. Unreachable peers are logged but don't fail the request.
        this.pushSnapshotToPeers(record.backupArn, record.snapshotId).catch(err => {
          process.stderr.write(`[SnapshotReplication] push failed: ${err instanceof Error ? err.message : String(err)}\n`);
        });

        return {
          status: 200,
          body: {
            BackupDetails: {
              BackupArn: record.backupArn,
              BackupName: record.backupName,
              BackupSizeBytes: record.backupSizeBytes,
              BackupStatus: record.status,
              BackupType: record.backupType,
              BackupCreationDateTime: record.creationDateTime / 1000,
            },
          },
        };
      }

      case 'DeleteBackup': {
        if (!this.backupsRegistry) {
          return { status: 400, body: { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' } };
        }
        // Validate the record exists before proposing deletion.
        const toDelete = this.backupsRegistry.describeBackup(b.BackupArn);
        await this.raftNode.proposeBackupDeleted(b.BackupArn);
        return {
          status: 200,
          body: {
            BackupDescription: {
              BackupDetails: {
                BackupArn: toDelete.backupArn,
                BackupName: toDelete.backupName,
                BackupSizeBytes: toDelete.backupSizeBytes,
                BackupStatus: 'DELETED',
                BackupType: toDelete.backupType,
                BackupCreationDateTime: toDelete.creationDateTime / 1000,
              },
              SourceTableDetails: {
                TableName: toDelete.tableName,
                ItemCount: toDelete.itemCount,
                TableSizeBytes: toDelete.backupSizeBytes,
              },
            },
          },
        };
      }

      case 'UpdateContinuousBackups': {
        if (!this.backupsRegistry) {
          return { status: 400, body: { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' } };
        }
        const spec = (b.PointInTimeRecoverySpecification as { PointInTimeRecoveryEnabled?: boolean } | undefined);
        if (!spec || typeof spec !== 'object') {
          return { status: 400, body: { __type: 'ValidationException', message: 'PointInTimeRecoverySpecification is required' } };
        }
        const pitrEnabled = spec.PointInTimeRecoveryEnabled === true;
        await this.raftNode.proposeSetPitr(b.TableName, pitrEnabled);
        // Return the updated state from the local registry (apply is sync on leader).
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.DescribeContinuousBackups`, body, this.buildDispatchCtx());
      }

      case 'RestoreTableFromBackup': {
        if (!this.backupsRegistry) {
          return { status: 400, body: { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' } };
        }
        // If the snapshot file isn't local (e.g. we became leader after
        // CreateBackup ran on a different node), attempt to pull it from a
        // peer before giving up. This makes restore resilient to leader
        // changes that happen between CreateBackup and RestoreTableFromBackup.
        if (!this.backupsRegistry.snapshotExists(b.BackupArn)) {
          const pulled = await this.pullSnapshotFromPeer(b.BackupArn);
          if (!pulled) {
            return {
              status: 400,
              body: {
                __type: 'ResourceNotFoundException',
                message: 'Snapshot file not available on the current leader or any reachable peer.',
              },
            };
          }
        }
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.RestoreTableFromBackup`, body, this.buildDispatchCtx());
      }

      case 'RestoreTableToPointInTime': {
        if (!this.backupsRegistry) {
          return { status: 400, body: { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' } };
        }
        // PITR restore creates a snapshot from current state on this node.
        // If the PITR snapshot was created on a different leader the WAL files
        // may not be here — cross-leader snapshot replication is not yet
        // implemented. Fall through to the handler which will surface any
        // missing snapshot via a ResourceNotFoundException.
        return await dispatch(this.raftNode.getStore(), `DynamoDB_20120810.RestoreTableToPointInTime`, body, this.buildDispatchCtx());
      }

      default:
        return { status: 400, body: { __type: 'UnknownOperationException', message: `Unknown write operation: ${opName}` } };
    }
  }

  /**
   * Handle read operations from the local state machine.
   * ConsistentRead=true triggers a readIndex to ensure linearizability.
   */
  private async handleRead(
    opName: string,
    body: Record<string, unknown>,
    res: AdmissionResponse,
    traceHeaders: Record<string, string> = {},
  ): Promise<void> {
    const baseHeaders = { 'Content-Type': DDB_CT, ...traceHeaders };
    const store = this.raftNode.getStore();
    // Bug 5 fix: for BatchGetItem, ConsistentRead is nested per-table inside
    // RequestItems[tableName].ConsistentRead — not at the top level. Scan all
    // per-table flags so a follower correctly gates strongly-consistent batch reads.
    let consistentRead = (body as any).ConsistentRead === true;
    if (!consistentRead && opName === 'BatchGetItem') {
      const requestItems = (body as any).RequestItems as Record<string, { ConsistentRead?: boolean }> | undefined;
      if (requestItems) {
        consistentRead = Object.values(requestItems).some(t => t?.ConsistentRead === true);
      }
    }

    if (consistentRead) {
      // A node cut off from the majority still believes it leads, so isLeader()
      // is not enough: the read index is confirmed with a majority. 503 makes
      // the SDK retry.
      try {
        await this.raftNode.awaitReadIndex();
      } catch {
        const leaderId = this.raftNode.getLeaderId();
        res.json(503, {
          __type: 'NotLeaderException',
          message: `Consistent reads must be served by the leader. Current leader: ${leaderId ?? 'unknown'}`,
          leader: leaderId,
        }, baseHeaders);
        return;
      }
    }

    const target = `DynamoDB_20120810.${opName}`;
    // Pass the global-tables registry + bound endpoint through so
    // DescribeGlobalTable / ListGlobalTables / DescribeGlobalTableSettings /
    // DescribeEndpoints serve from the Raft-coordinated local view.
    const result = await dispatch(store, target, body, this.buildDispatchCtx());
    res.json(result.status, result.body, baseHeaders);
  }

  /**
   * Build the DispatchContext for handler calls. Includes the global-tables
   * registry and the bound server endpoint (when started). Recreated each
   * call so the endpoint reflects the current bind even if the server was
   * restarted on a new port.
   */
  private buildDispatchCtx(): import('../../server/handlers').DispatchContext {
    return {
      capacityManager: this.capacityManager,
      globalTablesRegistry: this.globalTablesRegistry,
      backupsRegistry: this.backupsRegistry,
      serverEndpoint: this.serverEndpoint,
      auditLog: this.auditLog,
    };
  }

  // ─── Backup retention ─────────────────────────────────────────────────────

  /**
   * Run one retention sweep tick. Called by the daily timer and by the
   * `POST /backup/prune` handler. Leader-only: followers return immediately
   * so the same Raft commands aren't proposed twice (once per node).
   *
   * Fires `proposeBackupDeleted` for each prunable ARN in sequence to avoid
   * swamping the Raft pipeline. Returns the pruned ARN count.
   */
  async tickRetentionSweep(): Promise<number> {
    if (!this.backupsRegistry) return 0;
    // Only the leader drives pruning; followers rely on the apply path.
    if (!this.raftNode.isLeader()) return 0;

    const arns = this.backupsRegistry.computeRetentionDeletions(this.retentionNowFn());
    for (const arn of arns) {
      try {
        await this.raftNode.proposeBackupDeleted(arn);
      } catch (err) {
        process.stderr.write(`[BackupRetention] failed to delete ${arn}: ${err instanceof Error ? err.message : String(err)}\n`);
      }
    }
    // Record pruned count for Prometheus alerting.
    this.clusterMetrics?.recordBackupRetentionPruned(arns.length);
    return arns.length;
  }

  /**
   * Handle POST /backup/import — disaster recovery: register a pre-existing
   * backup record into the cluster's BackupsRegistry via Raft consensus.
   *
   * The snapshot file must already exist in this node's BACKUP_DIR (i.e. the
   * operator copied the survived .json.gz and .meta.json files before calling
   * this endpoint). This endpoint only registers the *record* so every node
   * in the new cluster knows about the backup ARN. The snapshot file itself
   * is pushed to peers after the record is committed (best-effort).
   *
   * Request body:
   *   { backupArn, snapshotId, tableName, itemCount, backupSizeBytes,
   *     backupName?, creationDateTime? }
   *
   * Response: 200 { imported: true, backupArn } or 4xx on error.
   *
   * Leader-only — returns 503 NotLeaderException on followers.
   */
  private async handleBackupImport(req: AdmissionRequest, res: AdmissionResponse): Promise<void> {
    if (!this.raftNode.isLeader()) {
      res.json(503, {
        __type: 'NotLeaderException',
        message: `Backup import must be sent to the leader. Current leader: ${this.raftNode.getLeaderId() ?? 'unknown'}`,
        leader: this.raftNode.getLeaderId(),
      }, { 'Content-Type': DDB_CT });
      return;
    }
    if (!this.backupsRegistry) {
      res.json(400, { __type: 'ResourceNotFoundException', message: 'Backups are not enabled on this node' }, { 'Content-Type': DDB_CT });
      return;
    }

    // Read request body.
    let raw: string;
    if (req.body) {
      raw = req.body;
    } else {
      raw = await new Promise<string>((resolve, reject) => {
        const chunks: Buffer[] = [];
        (req as unknown as NodeJS.ReadableStream).on('data', (c: Buffer) => chunks.push(c));
        (req as unknown as NodeJS.ReadableStream).on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
        (req as unknown as NodeJS.ReadableStream).on('error', reject);
      });
    }

    let body: {
      backupArn?: string;
      snapshotId?: string;
      tableName?: string;
      itemCount?: number;
      backupSizeBytes?: number;
      backupName?: string;
      creationDateTime?: number;
    };
    try {
      body = JSON.parse(raw);
    } catch {
      res.json(400, { __type: 'SerializationException', message: 'Invalid JSON body' }, { 'Content-Type': DDB_CT });
      return;
    }

    const { backupArn, snapshotId, tableName, itemCount, backupSizeBytes } = body;
    if (!backupArn || typeof backupArn !== 'string') {
      res.json(400, { __type: 'ValidationException', message: '`backupArn` (string) is required' }, { 'Content-Type': DDB_CT });
      return;
    }
    if (!snapshotId || typeof snapshotId !== 'string') {
      res.json(400, { __type: 'ValidationException', message: '`snapshotId` (string) is required' }, { 'Content-Type': DDB_CT });
      return;
    }
    if (!tableName || typeof tableName !== 'string') {
      res.json(400, { __type: 'ValidationException', message: '`tableName` (string) is required' }, { 'Content-Type': DDB_CT });
      return;
    }
    if (typeof itemCount !== 'number') {
      res.json(400, { __type: 'ValidationException', message: '`itemCount` (number) is required' }, { 'Content-Type': DDB_CT });
      return;
    }
    if (typeof backupSizeBytes !== 'number') {
      res.json(400, { __type: 'ValidationException', message: '`backupSizeBytes` (number) is required' }, { 'Content-Type': DDB_CT });
      return;
    }

    // Snapshot file must be present on this node's disk so that
    // RestoreTableFromBackup can read it after the record is registered.
    const snapMgr = (this.backupsRegistry as any).snapshotManager as import('../../backup/SnapshotManager').SnapshotManager | undefined;
    if (snapMgr && !snapMgr.snapshotExists(snapshotId)) {
      res.json(400, {
        __type: 'ResourceNotFoundException',
        message: `Snapshot file for snapshotId "${snapshotId}" not found in BACKUP_DIR. ` +
          'Copy the .json.gz (and .meta.json) files to the leader\'s snapshot directory before importing.',
      }, { 'Content-Type': DDB_CT });
      return;
    }

    // Extract backupId from the ARN (last path segment after /backup/).
    const backupIdMatch = backupArn.match(/\/backup\/(.+)$/);
    const backupId = backupIdMatch ? backupIdMatch[1] : `imported-${Date.now()}`;

    const creationDateTime = typeof body.creationDateTime === 'number' ? body.creationDateTime : Date.now();
    const backupName = typeof body.backupName === 'string' ? body.backupName : `imported-${snapshotId}`;

    try {
      await this.raftNode.proposeBackupRecorded({
        type: 'create-backup',
        backupId,
        backupArn,
        backupName,
        tableName,
        creationDateTime,
        backupSizeBytes,
        itemCount,
        status: 'AVAILABLE',
        backupType: 'USER',
        snapshotId,
      });
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      process.stderr.write(`[BackupImport] propose failed: ${msg}\n`);
      res.json(500, { __type: 'InternalServerError', message: 'Failed to propose backup record' }, { 'Content-Type': DDB_CT });
      return;
    }

    // Best-effort push to peers so they can also serve RestoreTableFromBackup.
    this.pushSnapshotToPeers(backupArn, snapshotId).catch(err => {
      process.stderr.write(`[BackupImport] snapshot push failed: ${err instanceof Error ? err.message : String(err)}\n`);
    });

    res.json(200, { imported: true, backupArn });
  }

  /** Handle POST /backup/prune — manual trigger for the retention sweeper. */
  private async handleBackupPrune(res: AdmissionResponse): Promise<void> {
    if (!this.raftNode.isLeader()) {
      res.json(503, {
        error: 'NotLeaderException',
        message: `Backup prune must be sent to the leader. Current leader: ${this.raftNode.getLeaderId() ?? 'unknown'}`,
        leader: this.raftNode.getLeaderId(),
      });
      return;
    }
    try {
      const count = await this.tickRetentionSweep();
      res.json(200, { pruned: count });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      process.stderr.write(`[BackupPrune] error: ${msg}\n`);
      res.json(500, { error: 'InternalServerError', message: msg });
    }
  }

  // ─── Admin auth ───────────────────────────────────────────────────────────

  /**
   * Check `Authorization: Bearer <MNS_ADMIN_TOKEN>` with a timing-safe
   * comparison. Writes the rejection and returns false when it fails.
   * Admin routes answer 400 AccessDeniedException (the DynamoDB envelope the
   * CLI and SDK callers already parse); /replication/inbound passes 401.
   * With no token configured (in-memory transport only — start() refuses a
   * networked cluster without one) every request is let through.
   */
  private authorizeAdmin(req: AdmissionRequest, res: AdmissionResponse, status: 400 | 401 = 400): boolean {
    if (!this.adminToken) return true;
    const raw = req.headers['authorization'];
    const got = (Array.isArray(raw) ? raw[0] : raw) ?? '';
    if (safeCompare(got, `Bearer ${this.adminToken}`)) return true;
    res.json(status, { __type: 'AccessDeniedException', message: 'Unauthorized' }, { 'Content-Type': DDB_CT });
    return false;
  }

  // ─── Audit tail ───────────────────────────────────────────────────────────

  /** GET /audit/tail?lines=N&since=<ms> — return recent audit events. */
  private handleAuditTail(req: AdmissionRequest, res: AdmissionResponse): void {
    if (!this.authorizeAdmin(req, res)) return;

    const filePath = process.env['MNS_AUDIT_LOG_PATH'];
    if (!filePath) {
      res.json(404, { error: 'audit-log-not-enabled', message: 'Set MNS_AUDIT_LOG_PATH to enable the audit log' });
      return;
    }

    const url = new URL(req.url ?? '', 'http://localhost');
    const lines = Math.min(10000, Math.max(1, parseInt(url.searchParams.get('lines') ?? '100', 10) || 100));
    const sinceRaw = url.searchParams.get('since');
    const since = sinceRaw ? (isNaN(Number(sinceRaw)) ? Date.parse(sinceRaw) : Number(sinceRaw)) : undefined;

    try {
      const events = readAuditTail(filePath, { lines, since });
      res.json(200, { events });
    } catch (err) {
      res.json(500, { error: 'audit-tail-error', message: err instanceof Error ? err.message : String(err) });
    }
  }

  // ─── Snapshot replication helpers ─────────────────────────────────────────

  /**
   * Push the snapshot bytes to every peer in httpPeerEndpoints. Called
   * after CreateBackup's Raft proposal commits. Best-effort: per-peer
   * timeout of 10 s; unreachable peers are logged but don't fail the caller.
   */
  private async pushSnapshotToPeers(backupArn: string, snapshotId: string): Promise<void> {
    if (!this.backupsRegistry) return;
    const peerEntries = Object.entries(this.httpPeerEndpoints);
    if (peerEntries.length === 0) return;

    let bytes: Buffer;
    try {
      bytes = (this.backupsRegistry as any).snapshotManager.readSnapshotBytes(snapshotId) as Buffer;
    } catch (err) {
      process.stderr.write(`[SnapshotReplication] cannot read snapshot ${snapshotId}: ${err instanceof Error ? err.message : String(err)}\n`);
      return;
    }

    const checksum = crypto.createHash('sha256').update(bytes).digest('hex');
    const b64 = bytes.toString('base64');
    const payload = JSON.stringify({ backupArn, snapshotId, bytes: b64, checksum });

    const PUSH_TIMEOUT_MS = 10_000;
    await Promise.all(
      peerEntries.map(([nodeId, baseUrl]) =>
        this.postToPeer(baseUrl, '/backup/snapshot-replicate', payload, PUSH_TIMEOUT_MS)
          .then(({ status }) => {
            const ok = status === 200;
            // Record push outcome for Prometheus replication error alerting.
            this.clusterMetrics?.recordBackupReplicationPush(ok);
            if (!ok) {
              process.stderr.write(`[SnapshotReplication] peer ${nodeId} responded ${status} for arn=${backupArn}\n`);
            }
          })
          .catch(err => {
            // Network-level failure counts as a push failure.
            this.clusterMetrics?.recordBackupReplicationPush(false);
            process.stderr.write(`[SnapshotReplication] push to ${nodeId} (${baseUrl}) failed: ${err instanceof Error ? err.message : String(err)}\n`);
          }),
      ),
    );
  }

  /**
   * Pull the snapshot for a given backupArn from any reachable peer. Returns
   * true if the file was successfully fetched and written locally.
   *
   * This is the fallback for RestoreTableFromBackup when the current leader
   * does not have the snapshot on disk (e.g. it became leader after the
   * backup was created on a different node).
   */
  private async pullSnapshotFromPeer(backupArn: string): Promise<boolean> {
    if (!this.backupsRegistry) return false;
    const peerEntries = Object.entries(this.httpPeerEndpoints);
    if (peerEntries.length === 0) return false;

    // Look up the snapshotId from the local registry (the record propagated
    // via Raft even if the file didn't).
    const record = (this.backupsRegistry as any).backups?.get(backupArn) as
      | { snapshotId: string }
      | undefined;
    if (!record) return false;
    const { snapshotId } = record;

    for (const [nodeId, baseUrl] of peerEntries) {
      try {
        const { status, body } = await this.getFromPeer(baseUrl, `/backup/snapshot/${snapshotId}`, 30_000);
        if (status !== 200 || !body) continue;

        let parsed: { bytes?: string; checksum?: string };
        try {
          parsed = JSON.parse(body);
        } catch {
          process.stderr.write(`[SnapshotReplication] peer ${nodeId} returned unparseable body for ${snapshotId}\n`);
          continue;
        }

        if (!parsed.bytes) continue;

        const buf = Buffer.from(parsed.bytes, 'base64');

        // Verify checksum if provided.
        if (parsed.checksum) {
          const actual = crypto.createHash('sha256').update(buf).digest('hex');
          if (actual !== parsed.checksum) {
            process.stderr.write(`[SnapshotReplication] checksum mismatch from peer ${nodeId} for ${snapshotId}: expected ${parsed.checksum} got ${actual}\n`);
            continue;
          }
        }

        (this.backupsRegistry as any).snapshotManager.writeSnapshotBytes(snapshotId, buf);
        // Record successful pull for Prometheus alerting.
        this.clusterMetrics?.recordBackupReplicationPull(true);
        return true;
      } catch (err) {
        // Network or write failure: record as a pull failure.
        this.clusterMetrics?.recordBackupReplicationPull(false);
        process.stderr.write(`[SnapshotReplication] pull from ${nodeId} (${baseUrl}) failed: ${err instanceof Error ? err.message : String(err)}\n`);
      }
    }
    return false;
  }

  /**
   * Receive snapshot bytes from a peer (or the leader), verify checksum, and
   * write them to disk. Idempotent.
   */
  private async handleSnapshotReplicate(req: AdmissionRequest, res: AdmissionResponse): Promise<void> {
    if (!this.backupsRegistry) {
      res.json(400, { error: 'Backups not enabled' });
      return;
    }

    // Read raw body. AdmissionHttpServer may have already consumed it into
    // req.body (string). If not, stream it.
    let raw: string;
    if (req.body) {
      raw = req.body;
    } else {
      raw = await new Promise<string>((resolve, reject) => {
        const chunks: Buffer[] = [];
        (req as unknown as NodeJS.ReadableStream).on('data', (c: Buffer) => chunks.push(c));
        (req as unknown as NodeJS.ReadableStream).on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
        (req as unknown as NodeJS.ReadableStream).on('error', reject);
      });
    }

    let payload: { backupArn?: string; snapshotId?: string; bytes?: string; checksum?: string };
    try {
      payload = JSON.parse(raw);
    } catch {
      res.json(400, { error: 'Invalid JSON' });
      return;
    }

    const { backupArn, snapshotId, bytes: b64, checksum } = payload;
    if (!backupArn || !snapshotId || !b64) {
      res.json(400, { error: 'backupArn, snapshotId, and bytes are required' });
      return;
    }

    const buf = Buffer.from(b64, 'base64');

    // Verify checksum when provided; reject on mismatch (corrupt payload).
    if (checksum) {
      const actual = crypto.createHash('sha256').update(buf).digest('hex');
      if (actual !== checksum) {
        process.stderr.write(`[SnapshotReplicate] checksum mismatch for ${snapshotId}: expected ${checksum} got ${actual}\n`);
        res.json(400, { error: 'Checksum mismatch' });
        return;
      }
    }

    (this.backupsRegistry as any).snapshotManager.writeSnapshotBytes(snapshotId, buf);
    res.json(200, { ok: true, snapshotId });
  }

  /**
   * Serve snapshot bytes for a given snapshotId so peers can pull it.
   * Returns 404 when the snapshot is not on this node's disk.
   */
  private handleSnapshotFetch(snapshotId: string, res: AdmissionResponse): void {
    if (!this.backupsRegistry) {
      res.json(400, { error: 'Backups not enabled' });
      return;
    }
    let buf: Buffer;
    try {
      buf = (this.backupsRegistry as any).snapshotManager.readSnapshotBytes(snapshotId) as Buffer;
    } catch {
      res.json(404, { error: 'Snapshot not found' });
      return;
    }
    const checksum = crypto.createHash('sha256').update(buf).digest('hex');
    res.json(200, { snapshotId, bytes: buf.toString('base64'), checksum });
  }

  /**
   * Make an HTTP POST to a peer node. Returns status + response body string.
   * Rejects on network error or timeout.
   */
  private postToPeer(
    baseUrl: string,
    path: string,
    body: string,
    timeoutMs: number,
  ): Promise<{ status: number; body: string }> {
    return new Promise((resolve, reject) => {
      const url = new URL(path, baseUrl);
      const extraHeaders: Record<string, string> = this.adminToken
        ? { Authorization: `Bearer ${this.adminToken}` }
        : {};
      const opts: http.RequestOptions = {
        hostname: url.hostname,
        port: url.port ? Number(url.port) : 80,
        path: url.pathname,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(body),
          ...extraHeaders,
        },
      };
      const req = http.request(opts, rsp => {
        let raw = '';
        rsp.on('data', (c: string | Buffer) => { raw += c; });
        rsp.on('end', () => resolve({ status: rsp.statusCode ?? 0, body: raw }));
      });
      req.on('error', reject);
      req.setTimeout(timeoutMs, () => {
        req.destroy(new Error(`POST ${path} timed out after ${timeoutMs}ms`));
      });
      req.write(body);
      req.end();
    });
  }

  /**
   * Make an HTTP GET to a peer node. Returns status + response body string.
   * Rejects on network error or timeout.
   */
  private getFromPeer(
    baseUrl: string,
    path: string,
    timeoutMs: number,
  ): Promise<{ status: number; body: string }> {
    return new Promise((resolve, reject) => {
      const url = new URL(path, baseUrl);
      const extraHeaders: Record<string, string> = this.adminToken
        ? { Authorization: `Bearer ${this.adminToken}` }
        : {};
      const opts: http.RequestOptions = {
        hostname: url.hostname,
        port: url.port ? Number(url.port) : 80,
        path: url.pathname,
        method: 'GET',
        headers: Object.keys(extraHeaders).length ? extraHeaders : undefined,
      };
      const req = http.request(opts, rsp => {
        let raw = '';
        rsp.on('data', (c: string | Buffer) => { raw += c; });
        rsp.on('end', () => resolve({ status: rsp.statusCode ?? 0, body: raw }));
      });
      req.on('error', reject);
      req.setTimeout(timeoutMs, () => {
        req.destroy(new Error(`GET ${path} timed out after ${timeoutMs}ms`));
      });
      req.end();
    });
  }
}
