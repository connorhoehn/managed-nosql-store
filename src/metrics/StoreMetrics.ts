import { MetricsRegistry } from 'distributed-core';

// Type aliases for distributed-core metric types
type Counter = ReturnType<MetricsRegistry['counter']>;
type Gauge = ReturnType<MetricsRegistry['gauge']>;
type Histogram = ReturnType<MetricsRegistry['histogram']>;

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
 * - Error counts
 *
 * All metrics flow through a `MetricsRegistry` so the Prometheus exporter
 * (`MetricsServer`) sees them. The dashboard-shaped JSON snapshot is
 * derived from those same handles — there is no parallel storage.
 */
export class StoreMetrics {
  private registry: MetricsRegistry;
  private readonly startedAt = Date.now();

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

  // Rolling-window RPS (not exposed in Prometheus output; powers dashboard JSON only)
  private rps = new RpsTracker();

  // Live backpressure stats (registered by HttpServer)
  private backpressureProvider: (() => BackpressureSnapshot) | null = null;
  private perTableBackpressureProvider: (() => PerTableBackpressureSnapshot) | null = null;
  private hotPartitionProvider: (() => HotPartition[]) | null = null;
  private coldStorageProvider: (() => ColdStorageSnapshot) | null = null;

  constructor(nodeId = 'managed-nosql-store') {
    this.registry = new MetricsRegistry(nodeId, {
      namespace: 'ddb',
      defaultLabels: { service: 'managed-nosql-store' },
    });

    // Operation counters
    this.putItemCount = this.registry.counter('operations.total', {
      operation: 'PutItem',
    });
    this.getItemCount = this.registry.counter('operations.total', {
      operation: 'GetItem',
    });
    this.updateItemCount = this.registry.counter('operations.total', {
      operation: 'UpdateItem',
    });
    this.deleteItemCount = this.registry.counter('operations.total', {
      operation: 'DeleteItem',
    });
    this.queryCount = this.registry.counter('operations.total', {
      operation: 'Query',
    });
    this.scanCount = this.registry.counter('operations.total', {
      operation: 'Scan',
    });
    this.batchGetCount = this.registry.counter('operations.total', {
      operation: 'BatchGetItem',
    });
    this.batchWriteCount = this.registry.counter('operations.total', {
      operation: 'BatchWriteItem',
    });
    this.transactWriteCount = this.registry.counter('operations.total', {
      operation: 'TransactWriteItems',
    });
    this.transactGetCount = this.registry.counter('operations.total', {
      operation: 'TransactGetItems',
    });

    // Latency histograms
    this.putItemLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'PutItem',
    });
    this.getItemLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'GetItem',
    });
    this.updateItemLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'UpdateItem',
    });
    this.deleteItemLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'DeleteItem',
    });
    this.queryLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'Query',
    });
    this.scanLatency = this.registry.histogram('operations.latency_ms', {
      operation: 'Scan',
    });

    // GSI lag (always 0 for synchronous writes)
    this.gsiLagMs = this.registry.gauge('gsi.lag_ms', {});

    // Error + throttle counters
    this.errorCount = this.registry.counter('errors.total', {});
    // Dot-form per distributed-core house style (see docs/observability/prometheus.md).
    // The Prometheus exporter mangles dots → underscores at the wire boundary,
    // producing the canonical scrapable name `ddb_requests_throttled_total`.
    this.throttledCount = this.registry.counter('requests.throttled.total', {});
    this.unknownTargetCount = this.registry.counter('requests.unknown_target.total', {});
  }

  // Operation tracking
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
          counter = this.registry.counter('operations.total', { operation: op });
          this.extraCounters.set(op, counter);
        }
        counter.inc();
        let hist = this.extraLatencies.get(op);
        if (!hist) {
          hist = this.registry.histogram('operations.latency_ms', { operation: op });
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
      h = this.registry.histogram('operations.latency_ms', { operation: 'BatchGetItem' });
      this.extraLatencies.set('BatchGetItem', h);
    }
    return h;
  }
  private batchWriteLatencyHist(): Histogram {
    let h = this.extraLatencies.get('BatchWriteItem');
    if (!h) {
      h = this.registry.histogram('operations.latency_ms', { operation: 'BatchWriteItem' });
      this.extraLatencies.set('BatchWriteItem', h);
    }
    return h;
  }
  private transactWriteLatencyHist(): Histogram {
    let h = this.extraLatencies.get('TransactWriteItems');
    if (!h) {
      h = this.registry.histogram('operations.latency_ms', { operation: 'TransactWriteItems' });
      this.extraLatencies.set('TransactWriteItems', h);
    }
    return h;
  }
  private transactGetLatencyHist(): Histogram {
    let h = this.extraLatencies.get('TransactGetItems');
    if (!h) {
      h = this.registry.histogram('operations.latency_ms', { operation: 'TransactGetItems' });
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
      this.coldEvictionsCounter = this.registry.counter('cold_storage.evictions.total', {});
      this.coldFailuresCounter = this.registry.counter('cold_storage.failures.total', {});
      this.coldFaultsCounter = this.registry.counter('cold_storage.faults.total', {});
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

  // Per-table metrics
  setTableItemCount(tableName: string, count: number): void {
    if (!this.tableItemCount.has(tableName)) {
      this.tableItemCount.set(
        tableName,
        this.registry.gauge('table.item_count', { table: tableName })
      );
    }
    this.tableItemCount.get(tableName)!.set(count);
  }

  setTableSizeBytes(tableName: string, bytes: number): void {
    if (!this.tableSizeBytes.has(tableName)) {
      this.tableSizeBytes.set(
        tableName,
        this.registry.gauge('table.size_bytes', { table: tableName })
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
  snapshot() {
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
