/**
 * sustained.ts — target-RPS sustained-throughput harness.
 *
 * Unlike the benchmark harness (close-loop saturated throughput), this harness
 * drives a TARGET operations-per-second rate using a token-bucket pacer.
 * Workers acquire a slot from the pacer before each op, so the aggregate
 * rate stays near `targetRps` regardless of server latency — until the server
 * can no longer keep up, at which point in-flight depth grows and we report it.
 *
 * Metrics collected per-second:
 *   - opsThisSecond / errorsThisSecond
 *   - heap / rss snapshots every 5s
 *
 * The run writes a structured JSON report to /tmp/mns-scale-<timestamp>.json
 * and a human summary to stdout. The caller (test or CLI) can assert against
 * the returned SustainedResult.
 */

import * as fs from 'fs';
import { performance } from 'node:perf_hooks';
import * as v8 from 'v8';
import { HttpServer } from '../server/HttpServer';
import { makeDdbCall } from '../bench/workloads';
import type { DdbCall, WorkloadFn } from '../bench/workloads';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface SustainedOptions {
  /** Workload factory — must export setup() + run() like WorkloadFn. */
  workload: WorkloadFn;
  /** Duration of the measurement window in minutes. */
  durationMin: number;
  /** Target aggregate operations per second. */
  targetRps: number;
  /** Number of concurrent async workers racing for RPS budget. */
  concurrency: number;
  /** Number of items pre-seeded into the table. Default 1000. */
  tableSize?: number;
  /** If set, use this base URL instead of spinning up an in-process server. */
  baseUrl?: string;
}

export interface SecondBucket {
  second: number;       // elapsed seconds since measurement start
  ops: number;
  errors: number;
  inFlightMax: number;  // peak in-flight count during this second
}

export interface MemSnapshot {
  elapsedMs: number;
  heapUsedMb: number;
  rssMb: number;
  heapTotalMb: number;
  externalMb: number;
  gcCount: number;      // v8 heap statistics gc_count if available
}

export interface LatencySample {
  opName: string;
  latencyMs: number;
}

export interface SustainedResult {
  durationMin: number;
  targetRps: number;
  concurrency: number;
  tableSize: number;
  actualDurationMs: number;
  totalOps: number;
  totalErrors: number;
  /** Per-op latency samples (raw, unsorted). */
  latencySamples: LatencySample[];
  /** Per-second throughput/error/in-flight buckets. */
  buckets: SecondBucket[];
  /** Memory snapshots taken every 5s. */
  memSnapshots: MemSnapshot[];
  /** Linear regression slope of heapUsedMb vs time (MB/s). Positive = growth. */
  heapGrowthMbPerMin: number;
  /** Linear regression slope of rss vs time. */
  rssGrowthMbPerMin: number;
  /** p50/p95/p99/p999 across all operations (sorted). */
  p50Ms: number;
  p95Ms: number;
  p99Ms: number;
  p999Ms: number;
  /** Throughput percentile compliance: fraction of seconds within 10% of target. */
  rpsComplianceFraction: number;
}

// ---------------------------------------------------------------------------
// Token-bucket pacer
// ---------------------------------------------------------------------------

/**
 * A lightweight token bucket that issues one permit per (1000/targetRps) ms.
 * Workers call `acquire()` and await; the bucket issues tokens at the target
 * rate so aggregate throughput converges to targetRps.
 */
class TokenBucket {
  private tokens: number;
  private readonly maxTokens: number;
  private lastRefillAt: number;
  private readonly msPerToken: number;
  private readonly waiters: Array<() => void> = [];

  constructor(targetRps: number) {
    this.msPerToken = 1000 / targetRps;
    // Allow short bursts up to 2x the per-second quota.
    this.maxTokens = Math.ceil(targetRps * 2);
    this.tokens = Math.ceil(targetRps); // start with 1s of tokens
    this.lastRefillAt = performance.now();
  }

  private refill(): void {
    const now = performance.now();
    const elapsed = now - this.lastRefillAt;
    const newTokens = elapsed / this.msPerToken;
    if (newTokens >= 1) {
      this.tokens = Math.min(this.maxTokens, this.tokens + Math.floor(newTokens));
      this.lastRefillAt = now;
      // Wake up any waiters.
      while (this.tokens > 0 && this.waiters.length > 0) {
        this.tokens--;
        const resolve = this.waiters.shift()!;
        resolve();
      }
    }
  }

  acquire(): Promise<void> {
    this.refill();
    if (this.tokens > 0) {
      this.tokens--;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  /** Drive the refill loop. Call every ~10ms from a setInterval. */
  tick(): void {
    this.refill();
  }

  /**
   * Drain all pending waiters so workers can exit after `done=true`.
   * Must be called after clearing the tick interval.
   */
  shutdown(): void {
    while (this.waiters.length > 0) {
      const resolve = this.waiters.shift()!;
      resolve();
    }
  }
}

// ---------------------------------------------------------------------------
// Percentile helper
// ---------------------------------------------------------------------------

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
}

// ---------------------------------------------------------------------------
// Linear regression slope (MB/minute)
// ---------------------------------------------------------------------------

function regressionSlopePerMin(points: Array<{ elapsedMs: number; value: number }>): number {
  if (points.length < 2) return 0;
  const n = points.length;
  // Convert elapsedMs to minutes for the slope unit.
  const xs = points.map(p => p.elapsedMs / 60_000);
  const ys = points.map(p => p.value);
  const sumX = xs.reduce((a, b) => a + b, 0);
  const sumY = ys.reduce((a, b) => a + b, 0);
  const sumXY = xs.reduce((s, x, i) => s + x * ys[i], 0);
  const sumX2 = xs.reduce((s, x) => s + x * x, 0);
  const denom = n * sumX2 - sumX * sumX;
  if (denom === 0) return 0;
  return (n * sumXY - sumX * sumY) / denom;
}

// ---------------------------------------------------------------------------
// Main harness
// ---------------------------------------------------------------------------

export async function runSustained(opts: SustainedOptions): Promise<SustainedResult> {
  const tableSize = opts.tableSize ?? 1000;
  const durationMs = opts.durationMin * 60 * 1000;

  let server: HttpServer | undefined;
  let baseUrl: string;

  if (opts.baseUrl) {
    baseUrl = opts.baseUrl;
  } else {
    server = new HttpServer(undefined, {
      port: 0,
      host: '127.0.0.1',
      ttlSweepIntervalSeconds: 0,
      throttle: { enabled: false },
    });
    await server.start();
    const addr = server.server.address();
    if (!addr || typeof addr === 'string') throw new Error('Could not determine server port');
    baseUrl = `http://127.0.0.1:${addr.port}`;
  }

  const call: DdbCall = makeDdbCall(baseUrl);

  // Setup / seed.
  await opts.workload.setup(call, tableSize);

  // State shared across workers and the metrics collector.
  const latencySamples: LatencySample[] = [];
  const buckets: SecondBucket[] = [];
  const memSnapshots: MemSnapshot[] = [];

  let done = false;
  let inFlight = 0;
  let totalOps = 0;
  let totalErrors = 0;

  // Current-second counters; flushed into buckets every second.
  let curSecOps = 0;
  let curSecErrors = 0;
  let curSecInFlightMax = 0;

  const bucket = new TokenBucket(opts.targetRps);
  const startMs = performance.now();
  let gcCountBase = 0;
  try {
    gcCountBase = v8.getHeapStatistics().number_of_native_contexts;
  } catch { /* not available in all environments */ }

  // ── Memory sampler (every 5s) ──────────────────────────────────────────
  const MEM_INTERVAL_MS = 5_000;
  const memInterval = setInterval(() => {
    const mu = process.memoryUsage();
    let gcCount = 0;
    try {
      gcCount = v8.getHeapStatistics().number_of_native_contexts - gcCountBase;
    } catch { /* */ }
    memSnapshots.push({
      elapsedMs: performance.now() - startMs,
      heapUsedMb: mu.heapUsed / 1_048_576,
      rssMb: mu.rss / 1_048_576,
      heapTotalMb: mu.heapTotal / 1_048_576,
      externalMb: mu.external / 1_048_576,
      gcCount,
    });
  }, MEM_INTERVAL_MS);

  // ── Per-second bucket flusher ──────────────────────────────────────────
  let currentSecond = 0;
  const bucketInterval = setInterval(() => {
    buckets.push({
      second: currentSecond++,
      ops: curSecOps,
      errors: curSecErrors,
      inFlightMax: curSecInFlightMax,
    });
    curSecOps = 0;
    curSecErrors = 0;
    curSecInFlightMax = 0;
  }, 1_000);

  // ── Token bucket tick ──────────────────────────────────────────────────
  const bucketTick = setInterval(() => bucket.tick(), 10);

  // ── Worker pool ───────────────────────────────────────────────────────
  const workers = Array.from({ length: opts.concurrency }, async () => {
    while (!done) {
      // Rate-limit: wait for a token before issuing the op.
      await bucket.acquire();
      if (done) break;

      inFlight++;
      if (inFlight > curSecInFlightMax) curSecInFlightMax = inFlight;

      const t0 = performance.now();
      let opName = 'unknown';
      try {
        opName = await opts.workload.run(call, tableSize);
        const latencyMs = performance.now() - t0;
        latencySamples.push({ opName, latencyMs });
        curSecOps++;
        totalOps++;
      } catch {
        curSecErrors++;
        totalErrors++;
      } finally {
        inFlight--;
      }
    }
  });

  // ── Duration timer ─────────────────────────────────────────────────────
  await new Promise<void>((resolve) => setTimeout(resolve, durationMs));

  done = true;
  clearInterval(memInterval);
  clearInterval(bucketInterval);
  clearInterval(bucketTick);
  // Wake up any workers that are blocked waiting for a bucket token.
  bucket.shutdown();

  // Flush remaining partial second.
  if (curSecOps > 0 || curSecErrors > 0) {
    buckets.push({
      second: currentSecond,
      ops: curSecOps,
      errors: curSecErrors,
      inFlightMax: curSecInFlightMax,
    });
  }

  // Let workers drain (they check done before the next acquire).
  await Promise.allSettled(workers);

  const actualDurationMs = performance.now() - startMs;

  if (server) await server.stop();

  // ── Percentiles ────────────────────────────────────────────────────────
  const allLatencies = latencySamples.map(s => s.latencyMs).sort((a, b) => a - b);

  // ── Memory growth regression ───────────────────────────────────────────
  const heapPoints = memSnapshots.map(m => ({ elapsedMs: m.elapsedMs, value: m.heapUsedMb }));
  const rssPoints = memSnapshots.map(m => ({ elapsedMs: m.elapsedMs, value: m.rssMb }));
  const heapGrowthMbPerMin = regressionSlopePerMin(heapPoints);
  const rssGrowthMbPerMin = regressionSlopePerMin(rssPoints);

  // ── RPS compliance ─────────────────────────────────────────────────────
  const lo = opts.targetRps * 0.9;
  const hi = opts.targetRps * 1.1;
  const compliant = buckets.filter(b => b.ops >= lo && b.ops <= hi).length;
  const rpsComplianceFraction = buckets.length > 0 ? compliant / buckets.length : 0;

  const result: SustainedResult = {
    durationMin: opts.durationMin,
    targetRps: opts.targetRps,
    concurrency: opts.concurrency,
    tableSize,
    actualDurationMs,
    totalOps,
    totalErrors,
    latencySamples,
    buckets,
    memSnapshots,
    heapGrowthMbPerMin,
    rssGrowthMbPerMin,
    p50Ms: percentile(allLatencies, 50),
    p95Ms: percentile(allLatencies, 95),
    p99Ms: percentile(allLatencies, 99),
    p999Ms: percentile(allLatencies, 99.9),
    rpsComplianceFraction,
  };

  // ── JSON report ────────────────────────────────────────────────────────
  const ts = Date.now();
  const reportPath = `/tmp/mns-scale-${ts}.json`;
  try {
    // Omit raw samples from the file (can be very large); keep aggregates.
    const reportData = {
      ...result,
      latencySamples: `(${result.latencySamples.length} samples omitted — use result object)`,
    };
    fs.writeFileSync(reportPath, JSON.stringify(reportData, null, 2));
  } catch { /* best-effort */ }

  // ── Human summary ─────────────────────────────────────────────────────
  const avgRps = (totalOps / (actualDurationMs / 1000)).toFixed(1);
  const heapFirst = memSnapshots[0]?.heapUsedMb ?? 0;
  const heapLast = memSnapshots[memSnapshots.length - 1]?.heapUsedMb ?? 0;

  const summary = [
    '',
    '┌─ sustained-throughput run summary ────────────────────────────────',
    `│  target RPS:       ${opts.targetRps}   actual avg: ${avgRps} ops/s`,
    `│  duration:         ${opts.durationMin} min  (${(actualDurationMs / 1000).toFixed(1)}s actual)`,
    `│  concurrency:      ${opts.concurrency}`,
    `│  total ops:        ${totalOps.toLocaleString()}   errors: ${totalErrors}`,
    `│  RPS compliance:   ${(rpsComplianceFraction * 100).toFixed(1)}% of seconds within 10% of target`,
    `│  latency:          p50=${result.p50Ms.toFixed(1)}ms  p95=${result.p95Ms.toFixed(1)}ms  p99=${result.p99Ms.toFixed(1)}ms  p99.9=${result.p999Ms.toFixed(1)}ms`,
    `│  heap:             start=${heapFirst.toFixed(1)}MB  end=${heapLast.toFixed(1)}MB  slope=${heapGrowthMbPerMin.toFixed(3)}MB/min`,
    `│  rss:              slope=${rssGrowthMbPerMin.toFixed(3)}MB/min`,
    `│  report:           ${reportPath}`,
    '└───────────────────────────────────────────────────────────────────',
    '',
  ].join('\n');

  process.stdout.write(summary);

  return result;
}
