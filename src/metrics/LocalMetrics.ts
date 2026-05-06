/**
 * Lightweight, zero-dependency metrics tracker for managed-nosql-store.
 *
 * Tracks per-operation counts and rolling latency percentiles (p50/p95/p99)
 * using a fixed-size ring buffer. Also tracks a 60-second rolling RPS window.
 */

export type OperationName =
  | 'PutItem' | 'GetItem' | 'UpdateItem' | 'DeleteItem'
  | 'Query' | 'Scan'
  | 'BatchGetItem' | 'BatchWriteItem'
  | 'TransactWriteItems' | 'TransactGetItems'
  | 'CreateTable' | 'DeleteTable' | 'DescribeTable' | 'ListTables'
  | 'UpdateTimeToLive'
  | 'ListStreams' | 'DescribeStream' | 'GetShardIterator' | 'GetRecords';

const RING_SIZE = 1024;
const RPS_WINDOW_SECONDS = 60;

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
}

class LatencyBuffer {
  private buf: Float64Array;
  private head = 0;
  private count = 0;

  constructor() {
    this.buf = new Float64Array(RING_SIZE);
  }

  record(ms: number): void {
    this.buf[this.head] = ms;
    this.head = (this.head + 1) % RING_SIZE;
    if (this.count < RING_SIZE) this.count++;
  }

  percentiles(): { p50: number; p95: number; p99: number } {
    const slice = Array.from(this.buf.slice(0, this.count)).sort((a, b) => a - b);
    return {
      p50: percentile(slice, 50),
      p95: percentile(slice, 95),
      p99: percentile(slice, 99),
    };
  }

  get sampleCount(): number { return this.count; }
}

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

export interface BackpressureSnapshot {
  enabled: boolean;
  inFlight: number;
  maxInFlight: number;
  totalAccepted: number;
  totalRejected: number;
}

export interface MetricsSnapshot {
  uptimeSeconds: number;
  opsTotal: Record<string, number>;
  opsPerSec: number;
  latency: Record<string, { p50: number; p95: number; p99: number; count: number }>;
  errors: number;
  tables: Record<string, { itemCount: number; estimatedBytes: number; gsiLagMs: number }>;
  /** Throttled requests count (subset of `errors`). Always present. */
  throttled: number;
  /** Live throttle/backpressure stats. Present when a provider is registered. */
  backpressure?: BackpressureSnapshot;
}

export class LocalMetrics {
  private readonly startedAt = Date.now();
  private opCounts: Partial<Record<OperationName, number>> = {};
  private latencyBuffers: Partial<Record<OperationName, LatencyBuffer>> = {};
  private rps = new RpsTracker();
  private errors = 0;
  private throttled = 0;
  private backpressureProvider: (() => BackpressureSnapshot) | null = null;
  private tableData: Map<string, { itemCount: number; estimatedBytes: number }> = new Map();

  record(op: OperationName, latencyMs: number, isError = false): void {
    this.opCounts[op] = (this.opCounts[op] ?? 0) + 1;
    if (!this.latencyBuffers[op]) this.latencyBuffers[op] = new LatencyBuffer();
    this.latencyBuffers[op]!.record(latencyMs);
    this.rps.record();
    if (isError) this.errors++;
  }

  setTableStats(tableName: string, itemCount: number, estimatedBytes: number): void {
    this.tableData.set(tableName, { itemCount, estimatedBytes });
  }

  removeTable(tableName: string): void {
    this.tableData.delete(tableName);
  }

  /** Increment the rolling throttled-request count (admission rejections). */
  recordThrottled(): void {
    this.throttled++;
    this.errors++;
  }

  /** Register a callback returning live backpressure stats (no allocation when unset). */
  setBackpressureProvider(provider: (() => BackpressureSnapshot) | null): void {
    this.backpressureProvider = provider;
  }

  snapshot(): MetricsSnapshot {
    const latency: MetricsSnapshot['latency'] = {};
    for (const [op, buf] of Object.entries(this.latencyBuffers) as [OperationName, LatencyBuffer][]) {
      latency[op] = { ...buf.percentiles(), count: buf.sampleCount };
    }

    const tables: MetricsSnapshot['tables'] = {};
    for (const [name, data] of this.tableData) {
      tables[name] = { ...data, gsiLagMs: 0 };
    }

    const snap: MetricsSnapshot = {
      uptimeSeconds: (Date.now() - this.startedAt) / 1000,
      opsTotal: { ...this.opCounts } as Record<string, number>,
      opsPerSec: this.rps.rps(),
      latency,
      errors: this.errors,
      tables,
      throttled: this.throttled,
    };

    if (this.backpressureProvider) {
      snap.backpressure = this.backpressureProvider();
    }
    return snap;
  }
}
