import { MetricsRegistry } from 'distributed-core';

// Type aliases for distributed-core metric types
type Counter = ReturnType<MetricsRegistry['counter']>;
type Gauge = ReturnType<MetricsRegistry['gauge']>;
type Histogram = ReturnType<MetricsRegistry['histogram']>;

/**
 * Metrics for managed-nosql-store
 *
 * Tracks:
 * - Operation counts (PutItem, GetItem, Query, Scan, etc.)
 * - Latency percentiles (p50, p95, p99)
 * - Per-table size (item count, bytes)
 * - GSI lag (always 0 in this implementation, included for completeness)
 * - Error counts
 */
export class StoreMetrics {
  private registry: MetricsRegistry;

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

  // Latency histograms (ms)
  private putItemLatency: Histogram;
  private getItemLatency: Histogram;
  private updateItemLatency: Histogram;
  private deleteItemLatency: Histogram;
  private queryLatency: Histogram;
  private scanLatency: Histogram;

  // Per-table gauges
  private tableItemCount: Map<string, Gauge> = new Map();
  private tableSizeBytes: Map<string, Gauge> = new Map();

  // GSI lag (always 0 for synchronous GSI writes)
  private gsiLagMs: Gauge;

  // Error counter
  private errorCount: Counter;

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

    // Error counter
    this.errorCount = this.registry.counter('errors.total', {});
  }

  // Operation tracking
  recordPutItem(latencyMs: number): void {
    this.putItemCount.inc();
    this.putItemLatency.observe(latencyMs);
  }

  recordGetItem(latencyMs: number): void {
    this.getItemCount.inc();
    this.getItemLatency.observe(latencyMs);
  }

  recordUpdateItem(latencyMs: number): void {
    this.updateItemCount.inc();
    this.updateItemLatency.observe(latencyMs);
  }

  recordDeleteItem(latencyMs: number): void {
    this.deleteItemCount.inc();
    this.deleteItemLatency.observe(latencyMs);
  }

  recordQuery(latencyMs: number): void {
    this.queryCount.inc();
    this.queryLatency.observe(latencyMs);
  }

  recordScan(latencyMs: number): void {
    this.scanCount.inc();
    this.scanLatency.observe(latencyMs);
  }

  recordBatchGet(): void {
    this.batchGetCount.inc();
  }

  recordBatchWrite(): void {
    this.batchWriteCount.inc();
  }

  recordTransactWrite(): void {
    this.transactWriteCount.inc();
  }

  recordTransactGet(): void {
    this.transactGetCount.inc();
  }

  recordError(): void {
    this.errorCount.inc();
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

  // GSI lag (always 0 for synchronous GSI writes)
  setGSILag(lagMs: number): void {
    this.gsiLagMs.set(lagMs);
  }

  // Export metrics
  getRegistry(): MetricsRegistry {
    return this.registry;
  }

  snapshot() {
    return this.registry.getSnapshot();
  }
}
