import { MetricsRegistry } from 'distributed-core';

// Type aliases for distributed-core metric types
type Counter = ReturnType<MetricsRegistry['counter']>;
type Gauge = ReturnType<MetricsRegistry['gauge']>;
type Histogram = ReturnType<MetricsRegistry['histogram']>;
// `RegistrySnapshot` was demoted from the root barrel in distributed-core
// v0.39.0; reach into the implementation via `MetricsRegistry['getSnapshot']`
// so the inferred type stays portable without a deep import.
type RegistrySnapshot = ReturnType<MetricsRegistry['getSnapshot']>;

/**
 * Operation names tracked by the store. Mirrors the X-Amz-Target action names
 * the HTTP front-door dispatches (and the subset of those for which we emit
 * latency histograms). Exported because `HttpServer` maps target headers to
 * these names before calling `record()`.
 */
export type OperationName =
  | 'PutItem' | 'GetItem' | 'UpdateItem' | 'DeleteItem'
  | 'Query' | 'Scan'
  | 'BatchGetItem' | 'BatchWriteItem'
  | 'TransactWriteItems' | 'TransactGetItems'
  | 'CreateTable' | 'DeleteTable' | 'DescribeTable' | 'ListTables' | 'UpdateTable'
  | 'UpdateTimeToLive' | 'DescribeTimeToLive'
  | 'ListStreams' | 'DescribeStream' | 'GetShardIterator' | 'GetRecords'
  | 'TagResource' | 'UntagResource' | 'ListTagsOfResource'
  | 'ExecuteStatement' | 'BatchExecuteStatement' | 'ExecuteTransaction'
  | 'DescribeEndpoints' | 'DescribeLimits'
  | 'CreateGlobalTable' | 'UpdateGlobalTable' | 'DescribeGlobalTable'
  | 'ListGlobalTables' | 'DescribeGlobalTableSettings' | 'UpdateGlobalTableSettings'
  | 'CreateBackup' | 'DeleteBackup' | 'DescribeBackup' | 'ListBackups'
  | 'RestoreTableFromBackup' | 'DescribeContinuousBackups'
  | 'UpdateContinuousBackups' | 'RestoreTableToPointInTime';

/** Live admission-control / backpressure stats. Provided by RequestThrottle. */
export interface BackpressureSnapshot {
  enabled: boolean;
  inFlight: number;
  maxInFlight: number;
  totalAccepted: number;
  totalRejected: number;
}

/**
 * Dashboard-shaped metrics snapshot served at `/dashboard/metrics`. Designed
 * to keep the bespoke ops dashboard (`ops/dashboard.html`) working without
 * exposing the full Prometheus-style sample list. Real scraping should hit
 * the Prometheus exporter at `MetricsServer` (port 9090).
 *
 * Note: `p95` is included for backward-compat with the legacy dashboard;
 * distributed-core's `Histogram.getSnapshot()` exposes p50/p90/p99 — we
 * surface `p90` in the `p95` slot as the closest available approximation.
 */
export interface DashboardSnapshot {
  uptimeSeconds: number;
  opsTotal: Record<string, number>;
  opsPerSec: number;
  /**
   * Per-op latency stats. `min`/`max`/`mean`/`sum` are exposed alongside
   * percentiles so operators can spot long-tail regressions (a worsening
   * `max` is the earliest signal before a percentile shifts visibly).
   */
  latency: Record<string, {
    p50: number;
    p95: number;
    p99: number;
    count: number;
    min: number;
    max: number;
    mean: number;
    sum: number;
  }>;
  errors: number;
  tables: Record<string, { itemCount: number; estimatedBytes: number; gsiLagMs: number }>;
  /** Throttled requests count (subset of `errors`). Always present. */
  throttled: number;
  /** Requests with an unknown X-Amz-Target. Used to detect probing / wire-format bugs. */
  unknownTarget: number;
  /** Live throttle/backpressure stats. Present when a provider is registered. */
  backpressure?: BackpressureSnapshot;
  /** Live per-table throttle stats. Present when a provider is registered. */
  perTableBackpressure?: PerTableBackpressureSnapshot;
  /**
   * Top-K hottest partitions across all tables, ordered by max(read,write)
   * utilization. Empty array when no PROVISIONED tables have observable
   * load. Use this to spot noisy partitions before they get throttled.
   */
  hotPartitions?: HotPartition[];
  /** Cold-tier storage state. Present only when a cold tier is configured. */
  coldStorage?: ColdStorageSnapshot;
}

export interface HotPartition {
  table: string;
  partition: string;
  readUtil: number;
  writeUtil: number;
}

/**
 * Cold-tier storage snapshot. Present only when the operator wired a
 * cold tier (e.g., `COLD_STORAGE_DATA_DIR` is set). Tables without a
 * cold tier do not appear in `perTable`.
 */
export interface ColdStorageSnapshot {
  /** Cumulative eviction count since process start. */
  evictionsTotal: number;
  /**
   * Cumulative count of cold-tier write failures (disk full, EACCES,
   * corrupted SSTable). Items remain in hot RAM on failure, so this is a
   * warning signal rather than data loss. Non-zero values warrant checking
   * disk health.
   */
  failuresTotal: number;
  /** Per-table cold-tier state. */
  perTable: Record<string, {
    /** True if the table currently has a cold tier wired. */
    enabled: boolean;
    /** Current hot-tier item count. */
    hotItems: number;
    /**
     * Estimated hot-tier byte size, sourced from the eviction policy's
     * bookkeeping. Approximate by design — see `LRUBytesPolicy.sizeHint`.
     */
    hotBytes: number;
    /**
     * Cumulative cold-tier read count for this table since process start.
     * Bumps on every cold fault from `getAllTiers` / `prefetch` /
     * `scanAllTiers` / `queryByHashKeyAllTiers`. High values signal that
     * the hot budget is too small for the working set.
     */
    coldFaultsTotal: number;
  }>;
}

export interface PerTableBackpressureSnapshot {
  enabled: boolean;
  unknown: { inFlight: number; totalAccepted: number; totalRejected: number; maxInFlight: number };
  perTable: Record<string, { inFlight: number; totalAccepted: number; totalRejected: number; maxInFlight: number }>;
}

const RPS_WINDOW_SECONDS = 60;

/**
 * Maximum number of distinct table_name label values tracked in Prometheus
 * counters/gauges. Beyond this limit a synthetic `<over-cardinality>` label
 * is used so the registry doesn't grow without bound in workloads with many
 * tables. Configurable via `METRICS_TABLE_CARDINALITY_LIMIT` env var.
 */
export const DEFAULT_TABLE_CARDINALITY_LIMIT = 1000;
export const OVER_CARDINALITY_LABEL = '<over-cardinality>';

/**
 * Read the cardinality limit from env (or fall back to default).
 * Exported so tests can assert on the value.
 */
export function resolveCardinalityLimit(): number {
  const raw = process.env['METRICS_TABLE_CARDINALITY_LIMIT'];
  if (raw !== undefined) {
    const parsed = Number.parseInt(raw, 10);
    if (Number.isFinite(parsed) && parsed > 0) return parsed;
  }
  return DEFAULT_TABLE_CARDINALITY_LIMIT;
}

/**
 * Bucket-per-second rolling RPS tracker. Lifted unchanged from the legacy
 * `LocalMetrics`; distributed-core's `MetricsRegistry` does not provide a
 * rolling-window rate primitive, so we keep this small helper.
 */
class RpsTracker {
  private buckets: number[];
  private bucketTs: number[];
  private readonly N = RPS_WINDOW_SECONDS;

  constructor() {
    this.buckets = new Array(this.N).fill(0);
    this.bucketTs = new Array(this.N).fill(0);
  }

  record(): void {
    const now = Math.floor(Date.now() / 1000);
    const slot = now % this.N;
    if (this.bucketTs[slot] !== now) {
      this.buckets[slot] = 0;
      this.bucketTs[slot] = now;
    }
    this.buckets[slot]++;
  }

  rps(): number {
    const now = Math.floor(Date.now() / 1000);
    let total = 0;
    for (let i = 0; i < this.N; i++) {
      if (now - this.bucketTs[i] < this.N) total += this.buckets[i];
    }
    return total / this.N;
  }
}

/**
 * Metrics for managed-nosql-store
 *
 * Tracks:
 * - Operation counts (PutItem, GetItem, Query, Scan, etc.)
 * - Latency percentiles (p50, p95, p99)
 * - Per-table size (item count, bytes)
 * - GSI lag (always 0 in this implementation, included for completeness)
 * - Error counts broken out by __type (enables per-error-class alerting)
 * - Backup lifecycle events (created, deleted, pruned)
 * - Membership add/remove counts
 * - TTL sweep cycle + eviction counts
 * - Snapshot install duration
 *
 * All metrics flow through a `MetricsRegistry` so the Prometheus exporter
 * (`MetricsServer`) sees them. The dashboard-shaped JSON snapshot is
 * derived from those same handles — there is no parallel storage.
 *
 * **Cardinality discipline:** `table_name` labels are capped at
 * `METRICS_TABLE_CARDINALITY_LIMIT` (default 1000). Tables beyond the cap
 * fall back to the `OVER_CARDINALITY_LABEL` sentinel so the registry
 * doesn't grow without bound.
 */
export class StoreMetrics {
  private registry: MetricsRegistry;
  private readonly startedAt = Date.now();

  /** Maximum number of distinct table_name labels before falling back to sentinel. */
  private readonly cardinalityLimit: number;
  /** Tracks which table names have a registered metric; used for cap enforcement. */
  private readonly seenTableNames = new Set<string>();

  // Operation counters
  private putItemCount: Counter;
  private getItemCount: Counter;
  private updateItemCount: Counter;
  private deleteItemCount: Counter;
  private queryCount: Counter;
  private scanCount: Counter;
  private batchGetCount: Counter;
  private batchWriteCount: Counter;
  private transactWriteCount: Counter;
  private transactGetCount: Counter;
  /** Generic counters lazily created for ops without a dedicated handle. */
  private extraCounters: Map<OperationName, Counter> = new Map();

  // Latency histograms (ms)
  private putItemLatency: Histogram;
  private getItemLatency: Histogram;
  private updateItemLatency: Histogram;
  private deleteItemLatency: Histogram;
  private queryLatency: Histogram;
  private scanLatency: Histogram;
  /** Generic latency histograms lazily created for ops without a dedicated handle. */
  private extraLatencies: Map<OperationName, Histogram> = new Map();

  // Per-table gauges
  private tableItemCount: Map<string, Gauge> = new Map();
  private tableSizeBytes: Map<string, Gauge> = new Map();

  // GSI lag (always 0 for synchronous GSI writes)
  private gsiLagMs: Gauge;

  // Error + throttle counters
  private errorCount: Counter;
  private throttledCount: Counter;
  private unknownTargetCount: Counter;

  /**
   * Per-error-type counters. Lazily allocated on first call to
   * `recordErrorByType()`. Operators alert on
   * `rate(mns_errors_by_type_total{error_type="ConditionalCheckFailedException"}[5m])`.
   */
  private errorByTypeCounters: Map<string, Counter> = new Map();

  // Cold-tier counters (aggregate; per-table breakdown lives on
  // DashboardSnapshot.coldStorage.perTable). Lazily allocated on first
  // sync from `ItemStore.getColdEvictionTotals()` so they only show up in
  // Prometheus output when cold storage is actually enabled.
  private coldEvictionsCounter: Counter | null = null;
  private coldFailuresCounter: Counter | null = null;
  private coldFaultsCounter: Counter | null = null;
  /**
   * Last-synced totals from `ItemStore` so the snapshot callback can
   * compute deltas instead of resetting the (monotonic-by-contract)
   * Prometheus counters.
   */
  private coldSyncedEvictions = 0;
  private coldSyncedFailures = 0;
  private coldSyncedFaults = 0;

  // ─── Backup metrics ────────────────────────────────────────────────────────

  /** Total CreateBackup calls that succeeded. Alertable: unexpected drop signals backup failures. */
  private backupCreatedTotal: Counter;
  /** Total DeleteBackup calls that succeeded. */
  private backupDeletedTotal: Counter;
  /** Total backups pruned by the retention sweeper (count-based or time-based). */
  private backupRetentionPrunedTotal: Counter;
  /** Total snapshot push attempts from leader to peer nodes. */
  private backupReplicationPushTotal: Counter;
  /** Total snapshot push failures (peer unreachable, write error, etc.). */
  private backupReplicationPushFailedTotal: Counter;
  /** Total snapshot pull attempts by a node that missed the push. */
  private backupReplicationPullTotal: Counter;
  /** Total snapshot pull failures. */
  private backupReplicationPullFailedTotal: Counter;
  /** Distribution of snapshot sizes (bytes) so operators can track growth. */
  private backupSnapshotSizeBytes: Histogram;
  /** Distribution of backup restore durations (ms). */
  private backupRestoreDurationMs: Histogram;

  // ─── Membership metrics ────────────────────────────────────────────────────

  /** Total successful node-add operations (cluster grew). */
  private membershipAddTotal: Counter;
  /** Total failed node-add operations (serialization conflict, not-leader, etc.). */
  private membershipAddFailedTotal: Counter;
  /** Total successful node-remove operations. */
  private membershipRemoveTotal: Counter;
  /** Total failed node-remove operations. */
  private membershipRemoveFailedTotal: Counter;

  // ─── TTL metrics ───────────────────────────────────────────────────────────

  /** Total TTL sweep cycles that ran (leader-gated; increments once per sweep tick). */
  private ttlSweepCyclesTotal: Counter;
  /** Total items evicted across all sweep cycles since process start. */
  private ttlItemsEvictedTotal: Counter;

  // ─── Snapshot install metrics ──────────────────────────────────────────────

  /** Distribution of Raft snapshot install durations (ms). */
  private snapshotInstallDurationMs: Histogram;
  /** Total Raft snapshot installs (leader pushes state to lagging follower). */
  private snapshotInstallsTotal: Counter;

  // ─── HTTP metrics ──────────────────────────────────────────────────────────

  /** HTTP response count keyed by status-code class (2xx, 4xx, 5xx). */
  private httpResponseByStatusCounters: Map<string, Counter> = new Map();

  // Rolling-window RPS (not exposed in Prometheus output; powers dashboard JSON only)
  private rps = new RpsTracker();

  // Live backpressure stats (registered by HttpServer)
  private backpressureProvider: (() => BackpressureSnapshot) | null = null;
  private perTableBackpressureProvider: (() => PerTableBackpressureSnapshot) | null = null;
  private hotPartitionProvider: (() => HotPartition[]) | null = null;
  private coldStorageProvider: (() => ColdStorageSnapshot) | null = null;

  constructor(nodeId = 'managed-nosql-store') {
    this.cardinalityLimit = resolveCardinalityLimit();

    this.registry = new MetricsRegistry(nodeId, {
      namespace: 'mns',
      defaultLabels: { service: 'managed-nosql-store' },
    });

    // Operation counters
    this.putItemCount = this.registry.counter('operations_total', {
      operation: 'PutItem',
    }, 'Total DynamoDB API operations dispatched');
    this.getItemCount = this.registry.counter('operations_total', {
      operation: 'GetItem',
    }, 'Total DynamoDB API operations dispatched');
    this.updateItemCount = this.registry.counter('operations_total', {
      operation: 'UpdateItem',
    }, 'Total DynamoDB API operations dispatched');
    this.deleteItemCount = this.registry.counter('operations_total', {
      operation: 'DeleteItem',
    }, 'Total DynamoDB API operations dispatched');
    this.queryCount = this.registry.counter('operations_total', {
      operation: 'Query',
    }, 'Total DynamoDB API operations dispatched');
    this.scanCount = this.registry.counter('operations_total', {
      operation: 'Scan',
    }, 'Total DynamoDB API operations dispatched');
    this.batchGetCount = this.registry.counter('operations_total', {
      operation: 'BatchGetItem',
    }, 'Total DynamoDB API operations dispatched');
    this.batchWriteCount = this.registry.counter('operations_total', {
      operation: 'BatchWriteItem',
    }, 'Total DynamoDB API operations dispatched');
    this.transactWriteCount = this.registry.counter('operations_total', {
      operation: 'TransactWriteItems',
    }, 'Total DynamoDB API operations dispatched');
    this.transactGetCount = this.registry.counter('operations_total', {
      operation: 'TransactGetItems',
    }, 'Total DynamoDB API operations dispatched');

    // Latency histograms
    this.putItemLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'PutItem',
    }, undefined, 'Per-operation latency distribution in milliseconds');
    this.getItemLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'GetItem',
    }, undefined, 'Per-operation latency distribution in milliseconds');
    this.updateItemLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'UpdateItem',
    }, undefined, 'Per-operation latency distribution in milliseconds');
    this.deleteItemLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'DeleteItem',
    }, undefined, 'Per-operation latency distribution in milliseconds');
    this.queryLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'Query',
    }, undefined, 'Per-operation latency distribution in milliseconds');
    this.scanLatency = this.registry.histogram('operations_latency_ms', {
      operation: 'Scan',
    }, undefined, 'Per-operation latency distribution in milliseconds');

    // GSI lag (always 0 for synchronous writes)
    this.gsiLagMs = this.registry.gauge('gsi_lag_ms', {}, 'GSI replication lag in milliseconds (0 for synchronous writes)');

    // Error + throttle counters
    this.errorCount = this.registry.counter('errors_total', {}, 'Total errors across all operations and error types');
    // Dot-form per distributed-core house style (see docs/observability/prometheus.md).
    // The Prometheus exporter mangles dots → underscores at the wire boundary,
    // producing the canonical scrapable name `mns_requests_throttled_total`.
    this.throttledCount = this.registry.counter('requests_throttled_total', {}, 'Total requests rejected by the admission-control throttle');
    this.unknownTargetCount = this.registry.counter('requests_unknown_target_total', {}, 'Total requests with an unrecognised X-Amz-Target (probing / wire bugs)');

    // ─── Backup metrics ──────────────────────────────────────────────────────
    this.backupCreatedTotal = this.registry.counter('backup_snapshots_created_total', {},
      'Total successful CreateBackup operations');
    this.backupDeletedTotal = this.registry.counter('backup_snapshots_deleted_total', {},
      'Total successful DeleteBackup operations');
    this.backupRetentionPrunedTotal = this.registry.counter('backup_retention_pruned_total', {},
      'Total backups pruned by the retention policy sweeper');
    this.backupReplicationPushTotal = this.registry.counter('backup_replication_push_total', {},
      'Total snapshot push attempts from leader to peer nodes');
    this.backupReplicationPushFailedTotal = this.registry.counter('backup_replication_push_failed_total', {},
      'Total snapshot push failures to peer nodes');
    this.backupReplicationPullTotal = this.registry.counter('backup_replication_pull_total', {},
      'Total snapshot pull attempts by a node that missed the push');
    this.backupReplicationPullFailedTotal = this.registry.counter('backup_replication_pull_failed_total', {},
      'Total snapshot pull failures');
    this.backupSnapshotSizeBytes = this.registry.histogram('backup_snapshot_size_bytes', {},
      undefined, 'Distribution of snapshot sizes in bytes at backup creation time');
    this.backupRestoreDurationMs = this.registry.histogram('backup_restore_duration_ms', {},
      undefined, 'Distribution of backup restore durations in milliseconds');

    // ─── Membership metrics ──────────────────────────────────────────────────
    this.membershipAddTotal = this.registry.counter('membership_add_total', {},
      'Total successful cluster node-add operations');
    this.membershipAddFailedTotal = this.registry.counter('membership_add_failed_total', {},
      'Total failed cluster node-add operations (conflict, not-leader, timeout)');
    this.membershipRemoveTotal = this.registry.counter('membership_remove_total', {},
      'Total successful cluster node-remove operations');
    this.membershipRemoveFailedTotal = this.registry.counter('membership_remove_failed_total', {},
      'Total failed cluster node-remove operations');

    // ─── TTL metrics ─────────────────────────────────────────────────────────
    this.ttlSweepCyclesTotal = this.registry.counter('ttl_sweep_cycles_total', {},
      'Total TTL sweep cycles that ran on this node (leader-gated in cluster mode)');
    this.ttlItemsEvictedTotal = this.registry.counter('ttl_items_evicted_total', {},
      'Total items expired and deleted by the TTL sweeper across all tables');

    // ─── Snapshot install metrics ─────────────────────────────────────────────
    this.snapshotInstallDurationMs = this.registry.histogram('raft_snapshot_install_duration_ms', {},
      undefined, 'Distribution of Raft snapshot install durations in milliseconds');
    this.snapshotInstallsTotal = this.registry.counter('raft_snapshot_installs_total', {},
      'Total Raft snapshot installs (leader pushing state to lagging follower)');
  }

  // ─── Operation tracking ──────────────────────────────────────────────────

  recordPutItem(latencyMs: number): void {
    this.putItemCount.inc();
    this.putItemLatency.observe(latencyMs);
    this.rps.record();
  }

  recordGetItem(latencyMs: number): void {
    this.getItemCount.inc();
    this.getItemLatency.observe(latencyMs);
    this.rps.record();
  }

  recordUpdateItem(latencyMs: number): void {
    this.updateItemCount.inc();
    this.updateItemLatency.observe(latencyMs);
    this.rps.record();
  }

  recordDeleteItem(latencyMs: number): void {
    this.deleteItemCount.inc();
    this.deleteItemLatency.observe(latencyMs);
    this.rps.record();
  }

  recordQuery(latencyMs: number): void {
    this.queryCount.inc();
    this.queryLatency.observe(latencyMs);
    this.rps.record();
  }

  recordScan(latencyMs: number): void {
    this.scanCount.inc();
    this.scanLatency.observe(latencyMs);
    this.rps.record();
  }

  recordBatchGet(): void {
    this.batchGetCount.inc();
    this.rps.record();
  }

  recordBatchWrite(): void {
    this.batchWriteCount.inc();
    this.rps.record();
  }

  recordTransactWrite(): void {
    this.transactWriteCount.inc();
    this.rps.record();
  }

  recordTransactGet(): void {
    this.transactGetCount.inc();
    this.rps.record();
  }

  recordError(): void {
    this.errorCount.inc();
  }

  /**
   * Record an error keyed by its DDB `__type` value. Enables per-error-class
   * alerting (e.g., alert when ConditionalCheckFailedException rate spikes —
   * a sign of application-level optimistic-lock contention).
   *
   * Also bumps `errors_total` so the aggregate remains consistent.
   */
  recordErrorByType(errorType: string): void {
    this.errorCount.inc();
    let c = this.errorByTypeCounters.get(errorType);
    if (!c) {
      c = this.registry.counter('errors_by_type_total', { error_type: errorType },
        'Total errors broken out by DynamoDB __type; use for per-class alerting');
      this.errorByTypeCounters.set(errorType, c);
    }
    c.inc();
  }

  /**
   * Generic recording entry point — used by `HttpServer` after dispatching a
   * DDB action. Routes to a dedicated counter+histogram when one exists,
   * else lazily creates a labeled pair for the named operation.
   */
  record(op: OperationName, latencyMs: number, isError = false): void {
    switch (op) {
      case 'PutItem': this.recordPutItem(latencyMs); break;
      case 'GetItem': this.recordGetItem(latencyMs); break;
      case 'UpdateItem': this.recordUpdateItem(latencyMs); break;
      case 'DeleteItem': this.recordDeleteItem(latencyMs); break;
      case 'Query': this.recordQuery(latencyMs); break;
      case 'Scan': this.recordScan(latencyMs); break;
      case 'BatchGetItem': this.recordBatchGet(); this.batchGetLatencyHist().observe(latencyMs); break;
      case 'BatchWriteItem': this.recordBatchWrite(); this.batchWriteLatencyHist().observe(latencyMs); break;
      case 'TransactWriteItems': this.recordTransactWrite(); this.transactWriteLatencyHist().observe(latencyMs); break;
      case 'TransactGetItems': this.recordTransactGet(); this.transactGetLatencyHist().observe(latencyMs); break;
      default: {
        // Lazy: ops we don't have dedicated handles for (CreateTable, ListTables,
        // GetRecords, …). One counter + one histogram per operation label.
        let counter = this.extraCounters.get(op);
        if (!counter) {
          counter = this.registry.counter('operations_total', { operation: op },
            'Total DynamoDB API operations dispatched');
          this.extraCounters.set(op, counter);
        }
        counter.inc();
        let hist = this.extraLatencies.get(op);
        if (!hist) {
          hist = this.registry.histogram('operations_latency_ms', { operation: op },
            undefined, 'Per-operation latency distribution in milliseconds');
          this.extraLatencies.set(op, hist);
        }
        hist.observe(latencyMs);
        this.rps.record();
      }
    }
    if (isError) this.errorCount.inc();
  }

  /** Lazy handles for batch/transact latency histograms (kept off the constructor hot-path). */
  private batchGetLatencyHist(): Histogram {
    let h = this.extraLatencies.get('BatchGetItem');
    if (!h) {
      h = this.registry.histogram('operations_latency_ms', { operation: 'BatchGetItem' },
        undefined, 'Per-operation latency distribution in milliseconds');
      this.extraLatencies.set('BatchGetItem', h);
    }
    return h;
  }
  private batchWriteLatencyHist(): Histogram {
    let h = this.extraLatencies.get('BatchWriteItem');
    if (!h) {
      h = this.registry.histogram('operations_latency_ms', { operation: 'BatchWriteItem' },
        undefined, 'Per-operation latency distribution in milliseconds');
      this.extraLatencies.set('BatchWriteItem', h);
    }
    return h;
  }
  private transactWriteLatencyHist(): Histogram {
    let h = this.extraLatencies.get('TransactWriteItems');
    if (!h) {
      h = this.registry.histogram('operations_latency_ms', { operation: 'TransactWriteItems' },
        undefined, 'Per-operation latency distribution in milliseconds');
      this.extraLatencies.set('TransactWriteItems', h);
    }
    return h;
  }
  private transactGetLatencyHist(): Histogram {
    let h = this.extraLatencies.get('TransactGetItems');
    if (!h) {
      h = this.registry.histogram('operations_latency_ms', { operation: 'TransactGetItems' },
        undefined, 'Per-operation latency distribution in milliseconds');
      this.extraLatencies.set('TransactGetItems', h);
    }
    return h;
  }

  /** Increment the rolling throttled-request count (admission rejections). */
  recordThrottled(): void {
    this.throttledCount.inc();
    this.errorCount.inc();
  }

  /**
   * M-2: record an unknown X-Amz-Target. Lets operators spot probing /
   * wire-format bugs that would otherwise be invisible (the request returns
   * 400 UnknownOperationException but is not mapped to any OperationName,
   * so the standard per-op metrics never see it).
   */
  recordUnknownTarget(): void {
    this.unknownTargetCount.inc();
    this.errorCount.inc();
  }

  /**
   * Record an HTTP response by status code class (2xx, 4xx, 5xx).
   * Enables alerting on error-rate ratios without joining op-level counters.
   */
  recordHttpResponse(statusCode: number): void {
    const cls = statusCode >= 500 ? '5xx'
      : statusCode >= 400 ? '4xx'
      : statusCode >= 200 ? '2xx'
      : 'other';
    let c = this.httpResponseByStatusCounters.get(cls);
    if (!c) {
      c = this.registry.counter('http_responses_total', { status_class: cls },
        'Total HTTP responses bucketed by status class (2xx, 4xx, 5xx)');
      this.httpResponseByStatusCounters.set(cls, c);
    }
    c.inc();
  }

  // ─── Backup metrics ────────────────────────────────────────────────────────

  /** Record a successful CreateBackup; also record snapshot size. */
  recordBackupCreated(sizeBytes: number): void {
    this.backupCreatedTotal.inc();
    this.backupSnapshotSizeBytes.observe(sizeBytes);
  }

  /** Record a successful DeleteBackup. */
  recordBackupDeleted(): void {
    this.backupDeletedTotal.inc();
  }

  /**
   * Record N backups pruned by the retention sweeper in one sweep tick.
   * Count may be 0 when the sweeper ran but nothing was eligible.
   */
  recordBackupRetentionPruned(count: number): void {
    if (count > 0) this.backupRetentionPrunedTotal.inc(count);
  }

  /** Record a snapshot push from leader → peer. */
  recordBackupReplicationPush(success: boolean): void {
    this.backupReplicationPushTotal.inc();
    if (!success) this.backupReplicationPushFailedTotal.inc();
  }

  /** Record a snapshot pull by a non-leader node that missed the push. */
  recordBackupReplicationPull(success: boolean): void {
    this.backupReplicationPullTotal.inc();
    if (!success) this.backupReplicationPullFailedTotal.inc();
  }

  /** Record duration of a RestoreTableFromBackup or RestoreTableToPointInTime call. */
  recordBackupRestoreDuration(durationMs: number): void {
    this.backupRestoreDurationMs.observe(durationMs);
  }

  // ─── Membership metrics ────────────────────────────────────────────────────

  /** Record the outcome of a /cluster/membership/add request. */
  recordMembershipAdd(success: boolean): void {
    if (success) {
      this.membershipAddTotal.inc();
    } else {
      this.membershipAddFailedTotal.inc();
    }
  }

  /** Record the outcome of a /cluster/membership/remove request. */
  recordMembershipRemove(success: boolean): void {
    if (success) {
      this.membershipRemoveTotal.inc();
    } else {
      this.membershipRemoveFailedTotal.inc();
    }
  }

  // ─── TTL metrics ───────────────────────────────────────────────────────────

  /**
   * Record one TTL sweep cycle completion. `itemsEvicted` is the count of
   * items deleted during this tick. Call once per `sweep()` invocation.
   */
  recordTtlSweepCycle(itemsEvicted: number): void {
    this.ttlSweepCyclesTotal.inc();
    if (itemsEvicted > 0) this.ttlItemsEvictedTotal.inc(itemsEvicted);
  }

  // ─── Snapshot install metrics ──────────────────────────────────────────────

  /** Record a Raft snapshot install and how long it took. */
  recordSnapshotInstall(durationMs: number): void {
    this.snapshotInstallsTotal.inc();
    this.snapshotInstallDurationMs.observe(durationMs);
  }

  /**
   * Sync the aggregate cold-tier counters from monotonic totals held by
   * `ItemStore`. Computes the delta against `coldSynced*` and `inc()`s
   * the Prometheus counters by that delta so the registry's
   * monotonic-counter contract is preserved.
   *
   * Lazy: counters are allocated on first call to keep the metrics
   * registry clean when cold storage is not configured. The dashboard
   * provider in `HttpServer` calls this every scrape; bumps happen in
   * `ItemStore.evictColdTier` and the cold-fault paths, but those
   * mutations don't have direct access to this registry — sync via the
   * exposed totals on every snapshot keeps things decoupled.
   */
  syncColdCounters(totals: {
    evictionsTotal: number;
    failuresTotal: number;
    faultsTotal: number;
  }): void {
    if (!this.coldEvictionsCounter) {
      this.coldEvictionsCounter = this.registry.counter('cold_storage_evictions_total', {},
        'Total items evicted from hot tier to cold (disk) storage');
      this.coldFailuresCounter = this.registry.counter('cold_storage_failures_total', {},
        'Total cold-tier write failures (disk full, EACCES, corrupted SSTable)');
      this.coldFaultsCounter = this.registry.counter('cold_storage_faults_total', {},
        'Total cold-tier read faults (hot miss, item fetched from disk)');
    }
    const dE = totals.evictionsTotal - this.coldSyncedEvictions;
    const dFail = totals.failuresTotal - this.coldSyncedFailures;
    const dFault = totals.faultsTotal - this.coldSyncedFaults;
    if (dE > 0) this.coldEvictionsCounter.inc(dE);
    if (dFail > 0) this.coldFailuresCounter!.inc(dFail);
    if (dFault > 0) this.coldFaultsCounter!.inc(dFault);
    this.coldSyncedEvictions = totals.evictionsTotal;
    this.coldSyncedFailures = totals.failuresTotal;
    this.coldSyncedFaults = totals.faultsTotal;
  }

  /** Register a callback returning live backpressure stats (no allocation when unset). */
  setBackpressureProvider(provider: (() => BackpressureSnapshot) | null): void {
    this.backpressureProvider = provider;
  }

  /** Register a callback returning live per-table throttle stats. */
  setPerTableBackpressureProvider(
    provider: (() => PerTableBackpressureSnapshot) | null,
  ): void {
    this.perTableBackpressureProvider = provider;
  }

  /** Register a callback returning the top-K hottest partitions. */
  setHotPartitionProvider(provider: (() => HotPartition[]) | null): void {
    this.hotPartitionProvider = provider;
  }

  /** Register a callback returning cold-tier storage state. */
  setColdStorageProvider(provider: (() => ColdStorageSnapshot) | null): void {
    this.coldStorageProvider = provider;
  }

  /**
   * Resolve a table name for use as a Prometheus label, enforcing the
   * cardinality cap. Returns the name unchanged when below the limit,
   * or `OVER_CARDINALITY_LABEL` once more than `cardinalityLimit` distinct
   * names have been observed.
   */
  private resolveTableLabel(tableName: string): string {
    if (this.seenTableNames.has(tableName)) return tableName;
    if (this.seenTableNames.size >= this.cardinalityLimit) return OVER_CARDINALITY_LABEL;
    this.seenTableNames.add(tableName);
    return tableName;
  }

  // Per-table metrics
  setTableItemCount(tableName: string, count: number): void {
    const label = this.resolveTableLabel(tableName);
    if (!this.tableItemCount.has(tableName)) {
      this.tableItemCount.set(
        tableName,
        this.registry.gauge('table_item_count', { table: label },
          'Current item count for the named table'),
      );
    }
    this.tableItemCount.get(tableName)!.set(count);
  }

  setTableSizeBytes(tableName: string, bytes: number): void {
    const label = this.resolveTableLabel(tableName);
    if (!this.tableSizeBytes.has(tableName)) {
      this.tableSizeBytes.set(
        tableName,
        this.registry.gauge('table_size_bytes', { table: label },
          'Estimated hot-tier byte footprint for the named table'),
      );
    }
    this.tableSizeBytes.get(tableName)!.set(bytes);
  }

  /** Convenience: set both per-table gauges in one call. */
  setTableStats(tableName: string, itemCount: number, estimatedBytes: number): void {
    this.setTableItemCount(tableName, itemCount);
    this.setTableSizeBytes(tableName, estimatedBytes);
  }

  /** Drop a table's gauges (after DeleteTable). Safe to call for unknown tables. */
  removeTable(tableName: string): void {
    this.tableItemCount.delete(tableName);
    this.tableSizeBytes.delete(tableName);
    // NB: the underlying MetricsRegistry has no remove API — the gauges
    // remain registered and continue to surface in Prometheus output at
    // their last value. The dashboard JSON drops them via this map.
  }

  // GSI lag (always 0 for synchronous GSI writes)
  setGSILag(lagMs: number): void {
    this.gsiLagMs.set(lagMs);
  }

  // Export metrics
  getRegistry(): MetricsRegistry {
    return this.registry;
  }

  /** Raw Prometheus-shaped registry snapshot. Used by `MetricsServer`. */
  snapshot(): RegistrySnapshot {
    return this.registry.getSnapshot();
  }

  /**
   * Dashboard-shaped JSON snapshot. Aggregates counters, derives latency
   * percentiles from the histograms, and includes live throttle/backpressure
   * state. Served at `/dashboard/metrics` for the bespoke ops dashboard.
   */
  dashboardSnapshot(): DashboardSnapshot {
    const counters: Array<[OperationName, Counter]> = [
      ['PutItem', this.putItemCount],
      ['GetItem', this.getItemCount],
      ['UpdateItem', this.updateItemCount],
      ['DeleteItem', this.deleteItemCount],
      ['Query', this.queryCount],
      ['Scan', this.scanCount],
      ['BatchGetItem', this.batchGetCount],
      ['BatchWriteItem', this.batchWriteCount],
      ['TransactWriteItems', this.transactWriteCount],
      ['TransactGetItems', this.transactGetCount],
    ];
    const opsTotal: Record<string, number> = {};
    for (const [name, c] of counters) {
      const v = c.get();
      if (v > 0) opsTotal[name] = v;
    }
    for (const [name, c] of this.extraCounters) {
      const v = c.get();
      if (v > 0) opsTotal[name] = v;
    }

    const histograms: Array<[OperationName, Histogram]> = [
      ['PutItem', this.putItemLatency],
      ['GetItem', this.getItemLatency],
      ['UpdateItem', this.updateItemLatency],
      ['DeleteItem', this.deleteItemLatency],
      ['Query', this.queryLatency],
      ['Scan', this.scanLatency],
    ];
    const latency: DashboardSnapshot['latency'] = {};
    const captureLatency = (name: string, snap: ReturnType<Histogram['getSnapshot']>): void => {
      if (snap.count === 0) return;
      latency[name] = {
        p50: snap.p50,
        p95: snap.p90,
        p99: snap.p99,
        count: snap.count,
        min: snap.min,
        max: snap.max,
        mean: snap.mean,
        sum: snap.sum,
      };
    };
    for (const [name, h] of histograms) captureLatency(name, h.getSnapshot());
    for (const [name, h] of this.extraLatencies) captureLatency(name, h.getSnapshot());

    const tables: DashboardSnapshot['tables'] = {};
    for (const [name, gauge] of this.tableItemCount) {
      const bytesGauge = this.tableSizeBytes.get(name);
      tables[name] = {
        itemCount: gauge.get(),
        estimatedBytes: bytesGauge ? bytesGauge.get() : 0,
        gsiLagMs: this.gsiLagMs.get(),
      };
    }

    const out: DashboardSnapshot = {
      uptimeSeconds: (Date.now() - this.startedAt) / 1000,
      opsTotal,
      opsPerSec: this.rps.rps(),
      latency,
      errors: this.errorCount.get(),
      tables,
      throttled: this.throttledCount.get(),
      unknownTarget: this.unknownTargetCount.get(),
    };
    if (this.backpressureProvider) {
      out.backpressure = this.backpressureProvider();
    }
    if (this.perTableBackpressureProvider) {
      out.perTableBackpressure = this.perTableBackpressureProvider();
    }
    if (this.hotPartitionProvider) {
      const hots = this.hotPartitionProvider();
      if (hots.length > 0) out.hotPartitions = hots;
    }
    if (this.coldStorageProvider) {
      out.coldStorage = this.coldStorageProvider();
    }
    return out;
  }
}
