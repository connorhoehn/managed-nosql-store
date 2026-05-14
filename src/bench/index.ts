/**
 * index.ts — benchmark entry point.
 *
 * Env knobs (all optional):
 *   BENCH_WORKLOAD          mixed | write-heavy | read-heavy  (default: mixed)
 *   BENCH_DURATION_SECONDS  measurement window in seconds     (default: 30)
 *   BENCH_CONCURRENCY       concurrent worker coroutines      (default: 32)
 *   BENCH_WARMUP_SECONDS    warm-up window, discarded         (default: 5)
 *   BENCH_TABLE_SIZE        rows pre-seeded for read paths    (default: 100000)
 *   BENCH_JSON              set to "1" for machine-readable JSON output
 */

import { runBench } from './harness';
import { formatText, formatJson } from './summary';

// Read package.json version at startup.
// With module=commonjs, `require` is available directly in the CJS runtime.
// ts-node/tsx resolve __dirname to src/bench; tsc outputs to dist/bench.
// Both resolve ../../package.json correctly.
// eslint-disable-next-line @typescript-eslint/no-var-requires, @typescript-eslint/no-unsafe-assignment
const pkg: { version: string } = require('../../package.json');

const workload = process.env['BENCH_WORKLOAD'] ?? 'mixed';
const durationSeconds = parseInt(process.env['BENCH_DURATION_SECONDS'] ?? '30', 10);
const concurrency = parseInt(process.env['BENCH_CONCURRENCY'] ?? '32', 10);
const warmupSeconds = parseInt(process.env['BENCH_WARMUP_SECONDS'] ?? '5', 10);
const tableSize = parseInt(process.env['BENCH_TABLE_SIZE'] ?? '100000', 10);
const emitJson = process.env['BENCH_JSON'] === '1';

async function main(): Promise<void> {
  const result = await runBench({
    workload,
    durationSeconds,
    concurrency,
    warmupSeconds,
    tableSize,
  });

  if (emitJson) {
    const out = formatJson(result, pkg.version);
    process.stdout.write(JSON.stringify(out, null, 2) + '\n');
  } else {
    const out = formatText(result, pkg.version);
    process.stdout.write(out + '\n');
  }
}

main().catch((err) => {
  process.stderr.write(`bench failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
