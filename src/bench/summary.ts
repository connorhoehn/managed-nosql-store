/**
 * summary.ts — format benchmark results as human-readable text or JSON.
 *
 * The histogram is a plain sorted number[] — caller must sort() before
 * passing. No external histogram library needed at these sample sizes.
 */

export interface OpStats {
  samples: number[];   // sorted latency samples in ms (use perf_hooks for sub-ms)
  errors: number;
}

export interface BenchResult {
  workload: string;
  concurrency: number;
  durationSeconds: number;
  tableSize: number;
  totalOps: number;
  elapsedMs: number;
  errors: number;
  byOp: Record<string, OpStats>;
}

/** Pick a percentile from a sorted array. Returns 0 for empty. */
function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
}

/** Round to 1 decimal place for display. */
function r1(n: number): string {
  return n.toFixed(1);
}

/** Format throughput as comma-separated integer string. */
function fmtOps(n: number): string {
  return Math.round(n).toLocaleString('en-US');
}

/** Pad a string on the right to at least `width` chars. */
function padRight(s: string, width: number): string {
  return s.length >= width ? s : s + ' '.repeat(width - s.length);
}

export function formatText(result: BenchResult, version: string): string {
  const throughput = result.totalOps / (result.elapsedMs / 1000);

  const lines: string[] = [
    `managed-nosql-store benchmark v${version}`,
    `workload: ${result.workload}   concurrency: ${result.concurrency}   duration: ${result.durationSeconds}s   table-size: ${result.tableSize}`,
    '',
    `throughput:    ${fmtOps(throughput)} ops/sec`,
    `total ops:     ${result.totalOps.toLocaleString('en-US')}`,
    `errors:        ${result.errors}`,
    '',
    'latency (ms):',
  ];

  for (const [op, stats] of Object.entries(result.byOp)) {
    if (stats.samples.length === 0) continue;
    const p50 = percentile(stats.samples, 50);
    const p95 = percentile(stats.samples, 95);
    const p99 = percentile(stats.samples, 99);
    const p999 = percentile(stats.samples, 99.9);
    lines.push(
      `  ${padRight(op, 10)} p50=${r1(p50)}   p95=${r1(p95)}   p99=${r1(p99)}  p99.9=${r1(p999)}`,
    );
  }

  return lines.join('\n');
}

export interface JsonOutput {
  version: string;
  workload: string;
  concurrency: number;
  durationSeconds: number;
  tableSize: number;
  throughput: number;
  totalOps: number;
  errors: number;
  byOp: Record<string, {
    count: number;
    errors: number;
    p50: number;
    p95: number;
    p99: number;
    p999: number;
  }>;
}

export function formatJson(result: BenchResult, version: string): JsonOutput {
  const throughput = result.totalOps / (result.elapsedMs / 1000);

  const byOp: JsonOutput['byOp'] = {};
  for (const [op, stats] of Object.entries(result.byOp)) {
    byOp[op] = {
      count: stats.samples.length,
      errors: stats.errors,
      p50: percentile(stats.samples, 50),
      p95: percentile(stats.samples, 95),
      p99: percentile(stats.samples, 99),
      p999: percentile(stats.samples, 99.9),
    };
  }

  return {
    version,
    workload: result.workload,
    concurrency: result.concurrency,
    durationSeconds: result.durationSeconds,
    tableSize: result.tableSize,
    throughput,
    totalOps: result.totalOps,
    errors: result.errors,
    byOp,
  };
}
