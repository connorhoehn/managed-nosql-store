/**
 * HttpServer — the data-plane DDB-wire-protocol HTTP entrypoint.
 *
 * Built on top of distributed-core's `AdmissionHttpServer` primitive
 * (handoff #373) — that ships the body-size guard, slow-loris read timeout,
 * and admission-control gating that this file used to hand-roll. We're left
 * with the DDB-specific glue:
 *
 *   - `X-Amz-Target` parsing → operation name → handler dispatch
 *   - Response shaping for the dashboard GET routes (HTML + metrics JSON)
 *   - Per-operation latency / error metric recording
 *   - DDB-shaped error envelope for handler errors (via `ddbErrorEnvelope`)
 *
 * Public API kept stable:
 *   - constructor signature (`HttpServerOptions`, including `throttle` +
 *     `bodyLimits` overrides).
 *   - `start()` / `stop()` lifecycle.
 *   - `requestThrottle` getter — tests pre-saturate this counter to drive
 *     synthetic backpressure scenarios. The mirror keeps the legacy
 *     `RequestThrottle` semantics (acquire/release on a counter) in lock-
 *     step with AdmissionHttpServer's own admission state.
 *   - `metrics` (`StoreMetrics`) — unchanged.
 *   - `itemStore` getter — unchanged.
 */

import http from 'http';
import fs from 'fs';
import path from 'path';
import {
  AdmissionHttpServer,
  type AdmissionRequest,
  type AdmissionResponse,
} from 'distributed-core';
import { ItemStore } from '../store/ItemStore';
import { TTLSweeper } from '../ttl/TTLSweeper';
import { dispatch, DispatchContext } from './handlers';
import { StoreMetrics, OperationName, HotPartition } from '../metrics/StoreMetrics';
import {
  RequestThrottle,
  RequestThrottleConfig,
} from './RequestThrottle';
import {
  PerTableThrottle,
  PerTableThrottleConfig,
  loadPerTableThrottleConfigFromEnv,
  extractTableNames,
  deriveCeilingFromWCU,
} from './PerTableThrottle';
import {
  loadThrottleConfigFromEnv,
  loadBodyLimitsFromEnv,
  loadColdStorageConfigFromEnv,
  ddbErrorEnvelope,
  buildThrottleErrorBody,
  type BodyLimitsEnvConfig,
  type ColdStorageEnvConfig,
} from './glue';
import { extractTraceContext, runWithTrace, currentTraceId } from './trace';
import { LRUBytesPolicy, FaultThresholdPolicy } from '../store/TieredKVStore';
import { JsonColdStore } from '../store/JsonColdStore';
import { DiskKVStore } from '../store/lsm/DiskKVStore';
import type { ColdItemStore } from '../store/ItemStore';
import { assertJsonDepthAndKeys } from './validation';
import { ValidationException } from '../errors';
import { CapacityManager, calculateItemSizeBytes } from '../capacity';
import { CrossPartitionTransactionCoordinator } from '../cluster/CrossPartitionTransaction';
import { AuditLog } from '../audit/AuditLog';
import { readAuditTail } from '../audit/auditTail';
import { SchemaPersistence } from '../store/SchemaPersistence';
import { safeCompare } from '../cluster/raft/safeCompare';
import { isLoopbackHost } from '../config/insecureDevMode';

/** First value of a possibly-repeated header, or '' when absent. */
function firstHeader(value: string | string[] | undefined): string {
  return (Array.isArray(value) ? value[0] : value) ?? '';
}

export interface HttpServerOptions {
  port?: number;
  host?: string;
  /** TTL sweep interval in seconds (default 300). Set to 0 to disable. */
  ttlSweepIntervalSeconds?: number;
  /**
   * Override request throttle / backpressure settings. Defaults are read
   * from env vars (BACKPRESSURE_*). Pass `{ enabled: false }` to disable.
   */
  throttle?: Partial<RequestThrottleConfig>;
  /**
   * Override per-table backpressure settings. Defaults are read from env
   * vars (BACKPRESSURE_PER_TABLE_ENABLED, BACKPRESSURE_TABLE_DEFAULT,
   * BACKPRESSURE_TABLE_UNKNOWN, BACKPRESSURE_TABLE_<NAME>).
   */
  perTableThrottle?: Partial<PerTableThrottleConfig>;
  /**
   * Override request body-size + read-timeout limits. Defaults are read from
   * env vars (MAX_REQUEST_BODY_BYTES, REQUEST_READ_TIMEOUT_MS).
   */
  bodyLimits?: Partial<BodyLimitsEnvConfig>;
  /**
   * Capacity manager for per-table RCU/WCU throttling. If not provided,
   * a default instance is created (all tables default to PAY_PER_REQUEST
   * until explicitly registered).
   */
  capacityManager?: CapacityManager;
  /** Cross-partition transaction coordinator. */
  crossPartitionCoordinator?: CrossPartitionTransactionCoordinator;
  /**
   * Global Tables registry. When set, the 6 Global Tables admin APIs and
   * the `/replication/inbound` endpoint are enabled. Without it, those
   * APIs short-circuit with a typed `ResourceNotFoundException` so SDK
   * consumers can detect that Global Tables aren't configured.
   */
  globalTablesRegistry?: import('../global-tables/GlobalTablesRegistry').GlobalTablesRegistry;
  /**
   * Directory for durable storage (cold-tier item data + schema persistence).
   * When set, table schemas are persisted to `<dataDir>/schemas.json` on every
   * schema mutation so they survive a process restart. Defaults to the
   * `DATA_DIR` environment variable, then `./data`. Set to empty string `''`
   * to explicitly disable persistence.
   */
  dataDir?: string;
  /**
   * Shared admin/replication secret (`Authorization: Bearer <token>`).
   * `/replication/inbound` and `/audit/tail` answer 401 without it. The
   * host passes it from MNS_ADMIN_TOKEN; this class never reads the env.
   */
  adminToken?: string;
  /**
   * Auth hook for the data API (POST DynamoDB requests). Return false to
   * answer 401. Required when listening on a non-loopback host unless
   * `insecure` is set.
   */
  authorize?: (req: AdmissionRequest) => boolean;
  /**
   * Allow a non-loopback bind with no admin token / data auth hook (dev
   * only). Default: false. The host sets it from INSECURE_DEV_MODE=true.
   */
  insecure?: boolean;
}

// Map X-Amz-Target action names to OperationName enum values. Keep this in
// sync with the OperationName union in StoreMetrics.ts and the HANDLERS map
// in handlers.ts — an op missing here logs as UnknownOperationException on
// the metrics dashboard even though dispatch routes it correctly.
const TARGET_TO_OP: Record<string, OperationName> = {
  'DynamoDB_20120810.PutItem': 'PutItem',
  'DynamoDB_20120810.GetItem': 'GetItem',
  'DynamoDB_20120810.UpdateItem': 'UpdateItem',
  'DynamoDB_20120810.DeleteItem': 'DeleteItem',
  'DynamoDB_20120810.Query': 'Query',
  'DynamoDB_20120810.Scan': 'Scan',
  'DynamoDB_20120810.BatchGetItem': 'BatchGetItem',
  'DynamoDB_20120810.BatchWriteItem': 'BatchWriteItem',
  'DynamoDB_20120810.TransactWriteItems': 'TransactWriteItems',
  'DynamoDB_20120810.TransactGetItems': 'TransactGetItems',
  'DynamoDB_20120810.CreateTable': 'CreateTable',
  'DynamoDB_20120810.DeleteTable': 'DeleteTable',
  'DynamoDB_20120810.DescribeTable': 'DescribeTable',
  'DynamoDB_20120810.ListTables': 'ListTables',
  'DynamoDB_20120810.UpdateTable': 'UpdateTable',
  'DynamoDB_20120810.UpdateTimeToLive': 'UpdateTimeToLive',
  'DynamoDB_20120810.DescribeTimeToLive': 'DescribeTimeToLive',
  'DynamoDB_20120810.ListStreams': 'ListStreams',
  'DynamoDB_20120810.DescribeStream': 'DescribeStream',
  'DynamoDB_20120810.GetShardIterator': 'GetShardIterator',
  'DynamoDB_20120810.GetRecords': 'GetRecords',
  'DynamoDB_20120810.TagResource': 'TagResource',
  'DynamoDB_20120810.UntagResource': 'UntagResource',
  'DynamoDB_20120810.ListTagsOfResource': 'ListTagsOfResource',
  'DynamoDB_20120810.ExecuteStatement': 'ExecuteStatement',
  'DynamoDB_20120810.BatchExecuteStatement': 'BatchExecuteStatement',
  'DynamoDB_20120810.ExecuteTransaction': 'ExecuteTransaction',
  'DynamoDB_20120810.DescribeEndpoints': 'DescribeEndpoints',
  'DynamoDB_20120810.DescribeLimits': 'DescribeLimits',
  'DynamoDB_20120810.CreateGlobalTable': 'CreateGlobalTable',
  'DynamoDB_20120810.UpdateGlobalTable': 'UpdateGlobalTable',
  'DynamoDB_20120810.DescribeGlobalTable': 'DescribeGlobalTable',
  'DynamoDB_20120810.ListGlobalTables': 'ListGlobalTables',
  'DynamoDB_20120810.DescribeGlobalTableSettings': 'DescribeGlobalTableSettings',
  'DynamoDB_20120810.UpdateGlobalTableSettings': 'UpdateGlobalTableSettings',
  'DynamoDB_20120810.CreateBackup': 'CreateBackup',
  'DynamoDB_20120810.DeleteBackup': 'DeleteBackup',
  'DynamoDB_20120810.DescribeBackup': 'DescribeBackup',
  'DynamoDB_20120810.ListBackups': 'ListBackups',
  'DynamoDB_20120810.RestoreTableFromBackup': 'RestoreTableFromBackup',
  'DynamoDB_20120810.DescribeContinuousBackups': 'DescribeContinuousBackups',
  'DynamoDB_20120810.UpdateContinuousBackups': 'UpdateContinuousBackups',
  'DynamoDB_20120810.RestoreTableToPointInTime': 'RestoreTableToPointInTime',
};

/** DDB SDKs read `__type` from the JSON body regardless of HTTP status. */
const DDB_CT = 'application/x-amz-json-1.0';

/**
 * M-7: dashboard HTML lookup paths. Resolved once at module load against
 * `__dirname`, never per-request. Exposed for test assertions; do not derive
 * from request input.
 */
export const DASHBOARD_CANDIDATES: readonly string[] = Object.freeze([
  path.resolve(__dirname, '../../ops/dashboard.html'),
  path.resolve(__dirname, '../../../ops/dashboard.html'),
]);

/** How often the adaptive-capacity sweeper runs. */
const ADAPTIVE_CAPACITY_SWEEP_INTERVAL_MS = 30_000;
/** How many partitions to surface in `dashboardSnapshot.hotPartitions`. */
const HOT_PARTITION_TOP_K = 10;

export class HttpServer {
  private readonly admission: AdmissionHttpServer;
  private store: ItemStore;
  private ttlSweeper: TTLSweeper | undefined;
  private adaptiveCapacityTimer: NodeJS.Timeout | undefined;
  private coldStorageSweepTimer: NodeJS.Timeout | undefined;
  private readonly coldStorageCfg: ColdStorageEnvConfig;
  /** Per-table cold stores so we can dispose them at shutdown. */
  private readonly coldStores = new Map<string, ColdItemStore>();
  readonly metrics: StoreMetrics;
  /** Mirror counter for the `requestThrottle` getter (tests use it). */
  private readonly throttleMirror: RequestThrottle;
  private readonly throttleEnabled: boolean;
  /** Per-table in-flight ceiling — applied post-parse, before dispatch. */
  private readonly perTableThrottle: PerTableThrottle;
  /** Capacity manager for per-table RCU/WCU throttling. */
  readonly capacityManager: CapacityManager;
  /** Full dispatch context for extended operations. */
  private readonly dispatchCtx: DispatchContext;
  /** Audit log instance. Active only when MNS_AUDIT_LOG_PATH is set. */
  private readonly auditLog: AuditLog;
  /** Schema persistence instance. Active when dataDir is set. */
  private readonly schemaPersistence: SchemaPersistence | undefined;
  /** When true, new requests are rejected with 503. */
  private _draining = false;

  constructor(store?: ItemStore, private options: HttpServerOptions = {}) {
    // Fail closed: an exposed bind needs credentials unless the host opted
    // into insecure mode. Loopback (the default) needs nothing.
    const bindHost = options.host ?? '127.0.0.1';
    if (!isLoopbackHost(bindHost) && !options.insecure) {
      if (!options.adminToken) {
        throw new Error(
          `HttpServer refuses to bind ${bindHost} without an adminToken (MNS_ADMIN_TOKEN). ` +
          'Set it, bind 127.0.0.1, or pass `insecure: true` (the host sets it from INSECURE_DEV_MODE=true).',
        );
      }
      if (!options.authorize) {
        throw new Error(
          `HttpServer refuses to bind ${bindHost} without a data API \`authorize\` hook. ` +
          'Pass one, bind 127.0.0.1, or pass `insecure: true` (the host sets it from INSECURE_DEV_MODE=true).',
        );
      }
    }
    // Resolve dataDir: explicit option > DATA_DIR env > undefined (disabled).
    // An empty string or undefined opts out of persistence (legacy behavior).
    const rawDataDir = options.dataDir !== undefined
      ? options.dataDir
      : process.env['DATA_DIR'];
    if (rawDataDir && !store) {
      // Only create schema persistence for the store we own. When a caller
      // passes in an explicit `store`, they own its lifecycle and persistence
      // setup — we don't touch it. This keeps the cluster path (which passes
      // its own ItemStore) free of standalone schema persistence.
      this.schemaPersistence = new SchemaPersistence({ dataDir: rawDataDir });
    }
    this.store = store ?? new ItemStore(undefined, this.schemaPersistence);
    this.metrics = new StoreMetrics();
    // Production CapacityManager opts into cardinality-capped partition
    // bookkeeping so a workload with high hash-key cardinality (UUIDs,
    // hashes) doesn't allocate one token bucket per unique key. Default
    // 256 buckets matches the "small fixed number of physical partitions"
    // model. Operator can override via `CAPACITY_PARTITION_BUCKETS`; set
    // to `0` to disable bucketing (per-key isolation, unbounded memory).
    const envBuckets = process.env['CAPACITY_PARTITION_BUCKETS'];
    const partitionBuckets = envBuckets !== undefined
      ? Math.max(0, Number.parseInt(envBuckets, 10) || 0)
      : 256;
    this.capacityManager = options.capacityManager ?? new CapacityManager({ partitionBuckets });
    // Audit log: enabled when MNS_AUDIT_LOG_PATH is set. Best-effort writes —
    // a failed append emits to stderr but never fails the operation.
    this.auditLog = new AuditLog({
      filePath: process.env['MNS_AUDIT_LOG_PATH'],
      enabled: !!process.env['MNS_AUDIT_LOG_PATH'],
    });
    this.dispatchCtx = {
      capacityManager: this.capacityManager,
      crossPartitionCoordinator: options.crossPartitionCoordinator,
      globalTablesRegistry: options.globalTablesRegistry,
      auditLog: this.auditLog,
    };

    const envCfg = loadThrottleConfigFromEnv();
    const cfg: RequestThrottleConfig = { ...envCfg, ...(options.throttle ?? {}) };
    this.throttleEnabled = cfg.enabled !== false;
    this.throttleMirror = new RequestThrottle(cfg);

    const envPerTableCfg = loadPerTableThrottleConfigFromEnv();
    const perTableCfg = { ...envPerTableCfg, ...(options.perTableThrottle ?? {}) };
    this.perTableThrottle = new PerTableThrottle(perTableCfg);

    // CreateTable / DeleteTable → per-table quota sync. When a caller creates
    // a table with `ProvisionedThroughput`, derive a backpressure ceiling
    // from WCU so noisy-neighbor isolation reflects the operator's intent.
    // DeleteTable drops the explicit override; the table falls back to
    // BACKPRESSURE_TABLE_DEFAULT until re-created.
    const syncQuotaFromSchema = (schema: { tableName: string; provisionedThroughput?: { WriteCapacityUnits?: number } }): void => {
      const wcu = schema.provisionedThroughput?.WriteCapacityUnits;
      if (typeof wcu === 'number') {
        this.perTableThrottle.setQuota(
          schema.tableName,
          deriveCeilingFromWCU(wcu, perTableCfg.defaultMaxInFlight),
        );
      } else {
        // Switched away from PROVISIONED (or never had a quota) — fall back
        // to the default ceiling.
        this.perTableThrottle.removeQuota(schema.tableName);
      }
    };
    this.store.addWriteObserver({
      onTableCreated: syncQuotaFromSchema,
      onTableUpdated: syncQuotaFromSchema,
      onTableDeleted: (tableName): void => {
        this.perTableThrottle.removeQuota(tableName);
      },
    });

    // Cold-storage auto-wire: when COLD_STORAGE_DATA_DIR is set, every new
    // table gets a JSON-encoded DiskKVStore cold tier + LRUBytesPolicy hot
    // budget. Existing tables are not retro-attached — operators wanting
    // cold storage on a pre-existing table can use `store.enableColdStorage`
    // directly with their own backend.
    this.coldStorageCfg = loadColdStorageConfigFromEnv();
    if (this.coldStorageCfg.enabled) {
      const cfg = this.coldStorageCfg;
      this.store.addWriteObserver({
        onTableCreated: (schema): void => {
          try {
            const tableDir = path.join(cfg.dataDir, sanitizeForFs(schema.tableName));
            const disk = new DiskKVStore({ dataDir: tableDir });
            // `start()` recovers existing SSTables/WAL; safe on a fresh dir.
            void disk.start();
            const cold = new JsonColdStore(disk);
            const policy = new LRUBytesPolicy<string>(cfg.hotBudgetBytes);
            const promotion = cfg.promotionThreshold > 0
              ? new FaultThresholdPolicy<string>(cfg.promotionThreshold)
              : undefined;
            this.coldStores.set(schema.tableName, cold);
            this.store.enableColdStorage(schema.tableName, cold, policy, promotion);
          } catch (err) {
            process.stderr.write(
              `[ColdStorage] failed to enable for table '${schema.tableName}': ${
                err instanceof Error ? err.message : String(err)
              }\n`,
            );
          }
        },
        onTableDeleted: (tableName): void => {
          // `deleteTable` already removed the TableData, so `enableColdStorage`
          // would throw ResourceNotFoundException. We just need to drop our
          // local handle and stop the cold-tier backend.
          const cs = this.coldStores.get(tableName);
          if (cs) {
            this.coldStores.delete(tableName);
            void cs.stop?.();
          }
        },
      });
    }

    const envLimits = loadBodyLimitsFromEnv();
    const limits = { ...envLimits, ...(options.bodyLimits ?? {}) };

    this.metrics.setBackpressureProvider(() => this.throttleMirror.stats());
    this.metrics.setPerTableBackpressureProvider(() => this.perTableThrottle.stats());
    this.metrics.setHotPartitionProvider(() => this.collectHotPartitions());
    if (this.coldStorageCfg.enabled) {
      this.metrics.setColdStorageProvider(() => {
        // Side-effect on snapshot: sync the aggregate Prometheus counters
        // from the monotonic totals held by ItemStore. Keeps Prometheus
        // alerting (`rate(cold_storage_faults_total[5m])`) and the
        // dashboard JSON in sync without a separate timer or callback wire.
        const evictionTotals = this.store.getColdEvictionTotals();
        const faultsTotal = this.store.getColdFaultTotal();
        this.metrics.syncColdCounters({
          evictionsTotal: evictionTotals.evictionsTotal,
          failuresTotal: evictionTotals.failuresTotal,
          faultsTotal,
        });
        return {
          ...evictionTotals,
          perTable: Array.from(this.coldStores.keys()).reduce(
          (acc, tableName) => {
            const stats = this.store.getColdTierStats(tableName);
            acc[tableName] = {
              enabled: true,
              hotItems: stats?.hotItems ?? 0,
              hotBytes: stats?.hotBytes ?? 0,
              coldFaultsTotal: stats?.coldFaultsTotal ?? 0,
            };
            return acc;
          },
            {} as Record<string, { enabled: boolean; hotItems: number; hotBytes: number; coldFaultsTotal: number }>,
          ),
        };
      });
    }

    this.admission = new AdmissionHttpServer({
      port: options.port ?? 8000,
      hostname: options.host ?? '127.0.0.1',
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
    });
  }

  get itemStore(): ItemStore { return this.store; }
  /** Exposed for tests + diagnostics. */
  get requestThrottle(): RequestThrottle { return this.throttleMirror; }
  /** Exposed for tests + admin overrides (`setQuota` / `removeQuota`). */
  get perTableBackpressure(): PerTableThrottle { return this.perTableThrottle; }
  /** Underlying Node HTTP server (kept for back-compat with tests reading `.server.address()`). */
  get server(): http.Server { return this.admission.nodeServer; }

  async start(): Promise<void> {
    // Schema recovery: load persisted schemas before any write observers or
    // sweepers start. This ensures tables are visible to all subsequent
    // operations without any race between schema load and new writes.
    if (this.schemaPersistence) {
      await this.schemaPersistence.initialize();
      const state = await this.schemaPersistence.load();
      if (state) {
        this.store.loadSchemaState(state);
      }
    }

    const sweepInterval = (this.options.ttlSweepIntervalSeconds ?? 300) * 1000;
    if (sweepInterval > 0) {
      this.ttlSweeper = new TTLSweeper(this.store, {
        sweepIntervalMs: sweepInterval,
        metrics: this.metrics,
      });
      this.ttlSweeper.start();
    }
    // After admission.start() resolves, the server has bound a port; capture
    // it so DescribeEndpoints can return the real endpoint. Pre-listen the
    // dispatchCtx falls back to localhost:8000 (the AWS default).
    const captureEndpoint = (): void => {
      const addr = this.admission.nodeServer.address();
      if (addr && typeof addr === 'object') {
        const host = addr.address === '::' || addr.address === '0.0.0.0' ? 'localhost' : addr.address;
        this.dispatchCtx.serverEndpoint = { address: host, port: addr.port };
      }
    };
    // Adaptive capacity sweeper: re-balance per-partition WCU/RCU budgets every
    // 30s by reallocating headroom from cold partitions to hot ones (only
    // affects PROVISIONED tables). Without this, `CapacityManager.runAdaptiveCapacity`
    // is dead code — it exists but is never invoked, so partition-level
    // throttling stays at the static even-split.
    this.adaptiveCapacityTimer = setInterval(() => {
      for (const tableName of this.capacityManager.listTables()) {
        try {
          this.capacityManager.runAdaptiveCapacity(tableName);
        } catch {
          // Defensive: a misconfigured table shouldn't kill the sweeper.
        }
      }
    }, ADAPTIVE_CAPACITY_SWEEP_INTERVAL_MS);
    this.adaptiveCapacityTimer.unref?.();

    // Cold-storage eviction sweeper: spill overflow hot-tier items to disk
    // every COLD_STORAGE_SWEEP_INTERVAL_MS. No-op when cold storage is not
    // configured (the per-table eviction policy reports zero victims).
    if (this.coldStorageCfg.enabled) {
      this.coldStorageSweepTimer = setInterval(() => {
        // Bounded concurrency: skip tables that the reactive (over-budget)
        // trigger or a previous sweep tick is already evicting. The
        // `ItemStore.isEvictionInProgress` check covers both sources of
        // eviction in one place — see `ItemStore.scheduleEviction`.
        // Cumulative counters live inside ItemStore so reactive and timer
        // sweeps both bump them; the dashboard provider reads them via
        // `getColdEvictionTotals`.
        for (const tableName of this.coldStores.keys()) {
          if (this.store.isEvictionInProgress(tableName)) continue;
          void this.store.evictColdTier(tableName);
        }
      }, this.coldStorageCfg.sweepIntervalMs);
      this.coldStorageSweepTimer.unref?.();
    }

    return this.admission.start().then(() => {
      captureEndpoint();
    });
  }

  /**
   * Stop the server.
   *
   * @param opts.forceCloseConnections When `true`, calls `closeAllConnections()`
   *   before closing the listener — terminates even mid-request sockets
   *   immediately. Use for test teardown or kill-signal equivalents.
   *   Default: close idle keep-alive sockets only (no in-flight impact).
   */
  async stop(opts?: { forceCloseConnections?: boolean }): Promise<void> {
    if (this.ttlSweeper) { this.ttlSweeper.stop(); this.ttlSweeper = undefined; }
    if (this.coldStorageSweepTimer) {
      clearInterval(this.coldStorageSweepTimer);
      this.coldStorageSweepTimer = undefined;
    }
    // Close per-table cold stores so LSM file handles + WAL writers drain.
    for (const cs of this.coldStores.values()) {
      try { await cs.stop?.(); } catch { /* best-effort */ }
    }
    this.coldStores.clear();
    if (this.adaptiveCapacityTimer) {
      clearInterval(this.adaptiveCapacityTimer);
      this.adaptiveCapacityTimer = undefined;
    }
    this.auditLog.close();
    // Drop keep-alive sockets BEFORE calling admission.stop() so
    // nodeServer.close() is not held open by idle connections.
    // Node 18.2+ (guaranteed by engines: >=20) ships both APIs.
    if (opts?.forceCloseConnections) {
      this.admission.nodeServer.closeAllConnections();
    } else {
      this.admission.nodeServer.closeIdleConnections();
    }
    await this.admission.stop();
  }

  /**
   * Build the top-K hot-partition list across every registered table. Used by
   * the dashboard provider. Returns at most `HOT_PARTITION_TOP_K` entries
   * ordered by `max(readUtil, writeUtil)` descending; filters out partitions
   * below 10% utilization on both axes so the list isn't dominated by noise.
   */
  private collectHotPartitions(): HotPartition[] {
    const all: HotPartition[] = [];
    for (const tableName of this.capacityManager.listTables()) {
      const stats = this.capacityManager.getPartitionStats(tableName);
      for (const [partition, { readUtil, writeUtil }] of stats) {
        if (readUtil < 0.1 && writeUtil < 0.1) continue;
        all.push({ table: tableName, partition, readUtil, writeUtil });
      }
    }
    all.sort((a, b) => Math.max(b.readUtil, b.writeUtil) - Math.max(a.readUtil, a.writeUtil));
    return all.slice(0, HOT_PARTITION_TOP_K);
  }

  /** Whether the server is currently draining (rejecting new requests). */
  get draining(): boolean { return this._draining; }

  /**
   * Initiate graceful drain: reject new requests with 503 and wait for
   * in-flight requests to complete (or timeout). Then calls stop().
   *
   * @param timeoutMs Maximum time to wait for in-flight requests (default 10000ms).
   */
  async drain(timeoutMs = 10_000): Promise<void> {
    this._draining = true;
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
    // After the timeout window, force-close any remaining connections so
    // admission.stop() doesn't hang on stragglers.
    await this.stop({ forceCloseConnections: true });
  }

  private async dispatchRequest(req: AdmissionRequest, res: AdmissionResponse): Promise<void> {
    // Trace context: echo X-Amzn-Trace-Id / traceparent on responses so this
    // server is a cooperative participant in someone else's distributed
    // trace. No generation, no exporters — caller-driven only.
    const trace = extractTraceContext(req.headers);
    // Bind the trace context to the async chain so error-mapping and
    // stderr logs deep in the call stack can correlate without an
    // explicit parameter on every signature.
    return runWithTrace(trace, () => this.dispatchRequestInner(req, res, trace));
  }

  private async dispatchRequestInner(
    req: AdmissionRequest,
    res: AdmissionResponse,
    trace: ReturnType<typeof extractTraceContext>,
  ): Promise<void> {
    // ─── Drain guard: reject new requests during graceful shutdown ────────────
    if (this._draining) {
      res.json(503, { __type: 'ServiceUnavailableException', message: 'Server is shutting down' }, {
        'Content-Type': DDB_CT,
      });
      return;
    }

    // ─── Dashboard + audit routes (GET only) ─────────────────────────────────
    if (req.method === 'GET') {
      if (req.url === '/dashboard' || req.url === '/dashboard/') {
        return this.serveDashboard(res);
      }
      if (req.url === '/dashboard/metrics') {
        return this.serveMetrics(res);
      }
      // Audit tail endpoint: returns last N events, optionally filtered by
      // a `since` timestamp. Requires the admin token (401 without it).
      if (req.url?.startsWith('/audit/tail')) {
        return this.serveAuditTail(req, res);
      }
      res.text(404, 'Not Found');
      return;
    }

    // ─── Cross-region replication ingress ─────────────────────────────────
    // Peer regions POST replication events here. Body is the JSON-encoded
    // `ReplicationEvent` from `src/cluster/GlobalTables.ts`. We accept,
    // route to the GlobalTablesRegistry (which routes to the right
    // table's GlobalTableReplicator.applyRemoteMutation), and ack 200.
    // Requires the admin token (401 without it, as in cluster mode).
    if (req.method === 'POST' && req.url === '/replication/inbound') {
      const inboundToken = this.options.adminToken ?? '';
      if (!inboundToken || !safeCompare(firstHeader(req.headers['authorization']), `Bearer ${inboundToken}`)) {
        res.json(401, { __type: 'AccessDeniedException', message: 'Unauthorized' });
        return;
      }
      if (!this.dispatchCtx.globalTablesRegistry) {
        res.json(404, { error: 'global-tables-not-enabled' });
        return;
      }
      let event: import('../cluster/GlobalTables').ReplicationEvent;
      try {
        event = JSON.parse(req.body ?? '');
      } catch {
        res.json(400, { error: 'malformed-replication-event' });
        return;
      }
      try {
        await this.dispatchCtx.globalTablesRegistry.applyInbound(event);
        res.json(200, { ok: true });
      } catch (err) {
        res.json(500, {
          error: 'replication-apply-failed',
          message: err instanceof Error ? err.message : String(err),
        });
      }
      return;
    }

    if (req.method !== 'POST') {
      res.json(405, { __type: 'MethodNotAllowedException', message: 'Only POST is supported' }, {
        'Content-Type': DDB_CT,
      });
      return;
    }

    if (this.options.authorize && !this.options.authorize(req)) {
      res.json(401, { __type: 'AccessDeniedException', message: 'Unauthorized' }, { 'Content-Type': DDB_CT });
      return;
    }

    // M-1: Node returns string[] when the client sends the header twice.
    // Coerce to the first value (matches DDB's API-gateway behavior).
    const rawTarget = req.headers['x-amz-target'];
    const target = Array.isArray(rawTarget) ? rawTarget[0] : rawTarget;
    if (!target || typeof target !== 'string') {
      res.json(400, { __type: 'MissingAction', message: 'X-Amz-Target header required' }, {
        'Content-Type': DDB_CT,
      });
      return;
    }

    let body: Record<string, unknown>;
    try {
      // H-4: pre-scan raw body for excessive nesting / key count BEFORE
      // handing to native JSON.parse. This is an O(n) string walk that
      // bounds the worst-case shape an attacker can present to V8.
      if (req.body) assertJsonDepthAndKeys(req.body);
      body = req.body ? JSON.parse(req.body) : {};
    } catch (err) {
      // Distinguish ValidationException (depth/key cap) from JSON syntax
      // errors so DDB SDK clients see the appropriate __type.
      if (err instanceof ValidationException) {
        res.json(400, { __type: 'ValidationException', message: err.message }, {
          'Content-Type': DDB_CT,
        });
        return;
      }
      // M-3: include sanitized parse error so clients debugging sigv4 /
      // wire-format mistakes see the cause. Truncate to bound info leak.
      const detail = err instanceof Error ? err.message : String(err);
      res.json(400, {
        __type: 'SerializationException',
        message: `Invalid JSON body: ${detail.slice(0, 200)}`,
      }, { 'Content-Type': DDB_CT });
      return;
    }

    // Mirror admission counter so `requestThrottle.stats()` reports requests
    // observed through the admission path. We do NOT gate on this — the
    // upstream AdmissionHttpServer already gated; by the time we land here
    // the slot is already held in its bookkeeping. The mirror just gives
    // tests visibility into accepted/in-flight numbers.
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

    // Per-table backpressure. Runs *after* parse so we know which table(s)
    // the request touches. Over-quota returns 429 ProvisionedThroughput-
    // ExceededException — the same envelope the global throttle uses, so
    // AWS SDKs retry it identically.
    const tableNames = extractTableNames(body);
    const perTable = tableNames.length === 0
      ? this.perTableThrottle.tryAcquire(null)
      : tableNames.length === 1
        ? this.perTableThrottle.tryAcquire(tableNames[0])
        : this.perTableThrottle.tryAcquireMulti(tableNames);
    if (!perTable.admitted) {
      this.metrics.recordThrottled();
      releaseMirror();
      res.json(429, buildThrottleErrorBody(
        tableNames.length === 0
          ? 'Server is at capacity for unattributed requests.'
          : `Rate of requests exceeds the allowed throughput for table(s): ${tableNames.join(', ')}`,
      ), { 'Content-Type': DDB_CT, ...trace.headers });
      return;
    }

    const t0 = Date.now();
    let dispatched: { status: number; body: object };
    try {
      dispatched = await dispatch(this.store, target, body, this.dispatchCtx);
    } finally {
      perTable.release();
      releaseMirror();
    }
    const latencyMs = Date.now() - t0;

    const op = TARGET_TO_OP[target];
    if (op) {
      const isError = dispatched.status >= 400;
      this.metrics.record(op, latencyMs, isError);

      // Per-error-type counter so operators can alert on e.g.
      // ConditionalCheckFailedException spikes without joining op-level data.
      if (isError) {
        const errorType = (dispatched.body as { __type?: string }).__type;
        if (errorType) this.metrics.recordErrorByType(errorType);
      }

      // Refresh per-table stats after write operations
      if (['PutItem', 'UpdateItem', 'DeleteItem', 'BatchWriteItem', 'TransactWriteItems', 'CreateTable', 'DeleteTable'].includes(op)) {
        await this.refreshTableStats();
      }
    } else if (
      // M-2: target is shaped like DDB but the op name is unknown. Bump a
      // dedicated counter so an attacker spamming unknown targets is visible
      // on the dashboard. (TARGET_TO_OP is a curated subset — the dispatch
      // path may still handle the op; only flag a true UnknownOperationException.)
      dispatched.status === 400 &&
      (dispatched.body as { __type?: string }).__type === 'UnknownOperationException'
    ) {
      this.metrics.recordUnknownTarget();
    }

    // Track HTTP response status-class distribution for error-rate dashboards.
    this.metrics.recordHttpResponse(dispatched.status);

    // Audit logging — best-effort; never throws back to the caller.
    try {
      const auditOp = op ?? target.split('.').pop() ?? target;
      recordAuditEvent(this.auditLog, auditOp, body, dispatched.status, latencyMs, 'standalone', req);
    } catch { /* best-effort */ }

    res.json(dispatched.status, dispatched.body, { 'Content-Type': DDB_CT, ...trace.headers });
  }

  private async refreshTableStats(): Promise<void> {
    const tableNames = await this.store.listTables();
    for (const name of tableNames) {
      const items = await this.store.scan(name);
      // Use the same sizer as the capacity path (`calculateItemSizeBytes`)
      // so dashboard table-size and ConsumedCapacity reports agree. The
      // previous `JSON.stringify(items).length` over-counts due to JSON
      // overhead (`{`, `}`, `"`, `:`, `,`, attribute-type wrappers).
      let bytes = 0;
      for (const item of items) bytes += calculateItemSizeBytes(item);
      this.metrics.setTableStats(name, items.length, bytes);
    }
  }

  private serveDashboard(res: AdmissionResponse): void {
    // M-7: the candidate paths must be static constants derived only from
    // __dirname, never from req.url or any user input. If you ever need a
    // configurable dashboard root, validate the resolved path stays inside
    // an expected base directory via `path.relative` + startsWith check.
    for (const p of DASHBOARD_CANDIDATES) {
      if (fs.existsSync(p)) {
        res.raw(200, fs.readFileSync(p, 'utf8'), { 'Content-Type': 'text/html; charset=utf-8' });
        return;
      }
    }
    res.text(404, 'Dashboard HTML not found. Run from project root.');
  }

  private serveMetrics(res: AdmissionResponse): void {
    const snap = this.metrics.dashboardSnapshot();
    res.json(200, snap);
  }

  /** GET /audit/tail?lines=N&since=<ms> — return recent audit events. */
  private serveAuditTail(req: AdmissionRequest, res: AdmissionResponse): void {
    // Requires the admin token; without one configured nobody can read it.
    const adminToken = this.options.adminToken ?? '';
    if (!adminToken || !safeCompare(firstHeader(req.headers['authorization']), `Bearer ${adminToken}`)) {
      res.json(401, { __type: 'AccessDeniedException', message: 'Unauthorized' });
      return;
    }

    const filePath = process.env['MNS_AUDIT_LOG_PATH'];
    if (!filePath) {
      res.json(404, { error: 'audit-log-not-enabled', message: 'Set MNS_AUDIT_LOG_PATH to enable the audit log' });
      return;
    }

    // Parse query string params.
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
}

/**
 * Coerce a table name into a filesystem-safe directory segment. DDB
 * names match `[a-zA-Z0-9_.-]{3,255}` so this is mostly a defensive
 * pass-through, but `.` / `..` slip through the regex; resolve relative
 * to the data dir before use to defeat any traversal trick a non-DDB
 * call site might trigger.
 */
function sanitizeForFs(name: string): string {
  // Strip path separators and dot-prefixed names.
  const cleaned = name.replace(/[/\\]/g, '_');
  if (cleaned === '.' || cleaned === '..' || cleaned === '') return '_table';
  return cleaned;
}

/** Operations that require item-level fanout in the audit log. */
const AUDIT_WRITE_OPS = new Set([
  'PutItem', 'UpdateItem', 'DeleteItem', 'BatchWriteItem', 'TransactWriteItems',
]);
const AUDIT_ADMIN_OPS = new Set([
  'CreateTable', 'DeleteTable', 'UpdateTable', 'UpdateTimeToLive',
  'TagResource', 'UntagResource',
  'CreateGlobalTable', 'UpdateGlobalTable', 'UpdateGlobalTableSettings',
  'CreateBackup', 'DeleteBackup', 'UpdateContinuousBackups',
  'RestoreTableFromBackup', 'RestoreTableToPointInTime',
]);

/**
 * Extract caller IP from the request. Uses x-forwarded-for (first entry)
 * when present (load-balancer / proxy scenario), falls back to the socket
 * remote address for direct connections.
 */
function extractCallerIp(req: AdmissionRequest): string | undefined {
  const fwd = req.headers['x-forwarded-for'];
  if (fwd) {
    const first = Array.isArray(fwd) ? fwd[0] : fwd;
    return first.split(',')[0]?.trim();
  }
  return (req as unknown as { socket?: { remoteAddress?: string } }).socket?.remoteAddress;
}

/**
 * Fire the appropriate AuditLog method for the given operation. Called from
 * `dispatchRequestInner` after dispatch completes (success or error). The
 * `nodeId` is the Raft node id in cluster mode or 'standalone' in single-node
 * mode. Batch ops (BatchWriteItem, TransactWriteItems) fan out one event per
 * item from the raw request body.
 */
function recordAuditEvent(
  auditLog: AuditLog,
  opName: string,
  body: Record<string, unknown>,
  status: number,
  latencyMs: number,
  nodeId: string,
  req: AdmissionRequest,
): void {
  const traceId = currentTraceId();
  const callerIp = extractCallerIp(req);
  const b = body as any;

  if (AUDIT_WRITE_OPS.has(opName)) {
    if (opName === 'BatchWriteItem') {
      const reqItems: Record<string, any[]> = b.RequestItems ?? {};
      for (const [tableName, reqs] of Object.entries(reqItems)) {
        if (!Array.isArray(reqs)) continue;
        for (const r of reqs) {
          if (r?.PutRequest) {
            auditLog.recordWrite({ op: 'PutItem', table: tableName, key: r.PutRequest.Item, status, latencyMs, traceId, callerIp, nodeId });
          } else if (r?.DeleteRequest) {
            auditLog.recordWrite({ op: 'DeleteItem', table: tableName, key: r.DeleteRequest.Key, status, latencyMs, traceId, callerIp, nodeId });
          }
        }
      }
      return;
    }

    if (opName === 'TransactWriteItems') {
      const txnId = b.ClientRequestToken as string | undefined ?? `txn-${Date.now()}`;
      const rawItems: any[] = b.TransactItems ?? [];
      const items = rawItems.flatMap((t: any) => {
        if (t?.Put) return [{ op: 'PutItem', table: t.Put.TableName, key: t.Put.Item }];
        if (t?.Update) return [{ op: 'UpdateItem', table: t.Update.TableName, key: t.Update.Key }];
        if (t?.Delete) return [{ op: 'DeleteItem', table: t.Delete.TableName, key: t.Delete.Key }];
        return [];
      });
      auditLog.recordTransactWrite({ txnId, items, status, traceId, callerIp, nodeId });
      return;
    }

    // PutItem / UpdateItem / DeleteItem
    const key = b.Item ?? b.Key;
    auditLog.recordWrite({ op: opName, table: b.TableName, key, status, latencyMs, traceId, callerIp, nodeId });
    return;
  }

  if (AUDIT_ADMIN_OPS.has(opName)) {
    const target = b.TableName ?? b.GlobalTableName ?? b.ResourceArn ?? b.BackupArn;
    auditLog.recordAdmin({ op: opName, target, status, traceId, callerIp, nodeId });
  }
}

