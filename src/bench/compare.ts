/**
 * compare.ts — side-by-side benchmark comparison runner.
 *
 * Runs the same workload against two targets and prints a side-by-side table.
 *
 * USAGE
 * ─────
 * Compare this store against itself on two different concurrency levels
 * (both use an in-process server — no external endpoint needed):
 *
 *   BENCH_CONCURRENCY=8  npx tsx src/bench/compare.ts
 *   BENCH_CONCURRENCY=32 npx tsx src/bench/compare.ts
 *
 * Or, compare against a running dynamodb-local (you bring it):
 *
 *   # Terminal 1: start dynamodb-local (no AWS account needed)
 *   docker run -p 8001:8000 amazon/dynamodb-local
 *
 *   # Terminal 2: run comparison
 *   BENCH_ENDPOINT_A=http://127.0.0.1:8000 \
 *   BENCH_ENDPOINT_B=http://127.0.0.1:8001 \
 *   BENCH_ENDPOINT_A_LABEL="managed-nosql-store" \
 *   BENCH_ENDPOINT_B_LABEL="dynamodb-local" \
 *   npx tsx src/bench/compare.ts
 *
 * ENV KNOBS (shared with index.ts):
 *   BENCH_WORKLOAD          mixed | write-heavy | read-heavy  (default: mixed)
 *   BENCH_DURATION_SECONDS                                    (default: 30)
 *   BENCH_CONCURRENCY                                         (default: 32)
 *   BENCH_WARMUP_SECONDS                                      (default: 5)
 *   BENCH_TABLE_SIZE                                          (default: 100000)
 *
 * ADDITIONAL KNOBS:
 *   BENCH_ENDPOINT_A        URL of first target  (default: in-process server)
 *   BENCH_ENDPOINT_B        URL of second target (default: in-process server)
 *   BENCH_ENDPOINT_A_LABEL  display label for A  (default: "in-process-a")
 *   BENCH_ENDPOINT_B_LABEL  display label for B  (default: "in-process-b")
 *
 * NOTE: When BENCH_ENDPOINT_A or BENCH_ENDPOINT_B are omitted, an in-process
 * HttpServer is started for that slot. Both slots run sequentially (not
 * concurrently) to avoid port conflicts and CPU contention on a dev box.
 */

import { runBench, HarnessOptions } from './harness';
import type { BenchResult } from './summary';
// With module=commonjs, `require` is available directly in the CJS runtime.
// eslint-disable-next-line @typescript-eslint/no-var-requires, @typescript-eslint/no-unsafe-assignment
const pkg: { version: string } = require('../../package.json');

const workload = process.env['BENCH_WORKLOAD'] ?? 'mixed';
const durationSeconds = parseInt(process.env['BENCH_DURATION_SECONDS'] ?? '30', 10);
const concurrency = parseInt(process.env['BENCH_CONCURRENCY'] ?? '32', 10);
const warmupSeconds = parseInt(process.env['BENCH_WARMUP_SECONDS'] ?? '5', 10);
const tableSize = parseInt(process.env['BENCH_TABLE_SIZE'] ?? '100000', 10);

const endpointA = process.env['BENCH_ENDPOINT_A'];
const endpointB = process.env['BENCH_ENDPOINT_B'];
const labelA = process.env['BENCH_ENDPOINT_A_LABEL'] ?? (endpointA ?? 'in-process-a');
const labelB = process.env['BENCH_ENDPOINT_B_LABEL'] ?? (endpointB ?? 'in-process-b');

function r1(n: number): string { return n.toFixed(1); }
function fmtOps(n: number): string { return Math.round(n).toLocaleString('en-US'); }
function padRight(s: string, w: number): string { return s.length >= w ? s : s + ' '.repeat(w - s.length); }
function padLeft(s: string, w: number): string { return s.length >= w ? s : ' '.repeat(w - s.length) + s; }

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
}

function printComparison(a: BenchResult, b: BenchResult, la: string, lb: string): void {
  const tpA = a.totalOps / (a.elapsedMs / 1000);
  const tpB = b.totalOps / (b.elapsedMs / 1000);
  const COL = 22;

  process.stdout.write(`\nmanaged-nosql-store benchmark compare v${pkg.version}\n`);
  process.stdout.write(`workload: ${workload}   concurrency: ${concurrency}   duration: ${durationSeconds}s\n\n`);

  // Header
  process.stdout.write(`${padRight('', 14)} ${padLeft(la.slice(0, COL), COL)}   ${padLeft(lb.slice(0, COL), COL)}\n`);
  process.stdout.write(`${'-'.repeat(14)} ${'-'.repeat(COL)}   ${'-'.repeat(COL)}\n`);

  process.stdout.write(`${padRight('throughput', 14)} ${padLeft(fmtOps(tpA) + ' ops/s', COL)}   ${padLeft(fmtOps(tpB) + ' ops/s', COL)}\n`);
  process.stdout.write(`${padRight('total ops', 14)} ${padLeft(String(a.totalOps), COL)}   ${padLeft(String(b.totalOps), COL)}\n`);
  process.stdout.write(`${padRight('errors', 14)} ${padLeft(String(a.errors), COL)}   ${padLeft(String(b.errors), COL)}\n`);

  // Latency per op
  const allOps = new Set([...Object.keys(a.byOp), ...Object.keys(b.byOp)]);
  process.stdout.write('\nlatency (ms):\n');

  for (const op of allOps) {
    const statsA = a.byOp[op];
    const statsB = b.byOp[op];
    for (const pct of [50, 95, 99] as const) {
      const vA = statsA ? r1(percentile(statsA.samples, pct)) : 'n/a';
      const vB = statsB ? r1(percentile(statsB.samples, pct)) : 'n/a';
      const label = `${op} p${pct}`;
      process.stdout.write(`  ${padRight(label, 12)} ${padLeft(vA, COL)}   ${padLeft(vB, COL)}\n`);
    }
  }
  process.stdout.write('\n');
}

async function main(): Promise<void> {
  const sharedOpts: Omit<HarnessOptions, 'baseUrl'> = {
    workload,
    durationSeconds,
    concurrency,
    warmupSeconds,
    tableSize,
  };

  process.stdout.write(`Running slot A (${labelA})...\n`);
  const resultA = await runBench({ ...sharedOpts, baseUrl: endpointA });

  process.stdout.write(`Running slot B (${labelB})...\n`);
  const resultB = await runBench({ ...sharedOpts, baseUrl: endpointB });

  printComparison(resultA, resultB, labelA, labelB);
}

main().catch((err) => {
  process.stderr.write(`compare failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
