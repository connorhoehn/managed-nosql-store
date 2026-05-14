/**
 * bench-smoke.test.ts — shape assertions for the benchmark harness.
 *
 * Runs the harness with a tiny workload (1s duration, 0s warmup, 4
 * concurrency, 100 rows) and asserts output structure. We do NOT
 * assert any latency thresholds — those are machine-dependent.
 */

import { describe, it, expect } from 'vitest';
import { spawnSync } from 'child_process';
import path from 'path';

const ROOT = path.resolve(__dirname, '..');

/** Run the bench entry point with given env overrides. */
function runBench(extraEnv: Record<string, string>): { stdout: string; stderr: string; status: number } {
  const result = spawnSync('npx', ['tsx', 'src/bench/index.ts'], {
    cwd: ROOT,
    env: {
      ...process.env,
      BENCH_DURATION_SECONDS: '1',
      BENCH_WARMUP_SECONDS: '0',
      BENCH_CONCURRENCY: '4',
      BENCH_TABLE_SIZE: '100',
      ...extraEnv,
    },
    encoding: 'utf8',
    // Allow up to 60s — setup + 1s bench + teardown should be well within that.
    timeout: 60_000,
  });

  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status ?? -1,
  };
}

describe('bench smoke — text output', () => {
  it('exits 0 and contains expected headers', () => {
    const { stdout, stderr, status } = runBench({ BENCH_WORKLOAD: 'mixed' });
    if (status !== 0) {
      throw new Error(`bench exited ${status}. stderr:\n${stderr}\nstdout:\n${stdout}`);
    }
    expect(status).toBe(0);
    expect(stdout).toContain('throughput:');
    expect(stdout).toContain('latency');
    expect(stdout).toContain('PutItem');
    expect(stdout).toContain('GetItem');
  });

  it('write-heavy workload outputs PutItem row', () => {
    const { stdout, status } = runBench({ BENCH_WORKLOAD: 'write-heavy' });
    expect(status).toBe(0);
    expect(stdout).toContain('PutItem');
    expect(stdout).toContain('throughput:');
  });

  it('read-heavy workload outputs GetItem row', () => {
    const { stdout, status } = runBench({ BENCH_WORKLOAD: 'read-heavy' });
    expect(status).toBe(0);
    expect(stdout).toContain('GetItem');
    expect(stdout).toContain('throughput:');
  });
});

describe('bench smoke — JSON output', () => {
  it('emits valid JSON with required shape when BENCH_JSON=1', () => {
    const { stdout, status } = runBench({ BENCH_WORKLOAD: 'mixed', BENCH_JSON: '1' });
    expect(status).toBe(0);

    let parsed: Record<string, unknown>;
    expect(() => {
      parsed = JSON.parse(stdout) as Record<string, unknown>;
    }).not.toThrow();

    // Top-level shape
    expect(parsed!).toHaveProperty('throughput');
    expect(typeof parsed!['throughput']).toBe('number');
    expect(parsed!).toHaveProperty('totalOps');
    expect(parsed!).toHaveProperty('errors');
    expect(parsed!).toHaveProperty('workload', 'mixed');

    // byOp shape — mixed workload always produces PutItem and GetItem
    const byOp = parsed!['byOp'] as Record<string, unknown>;
    expect(byOp).toBeDefined();
    expect(byOp).toHaveProperty('PutItem');
    expect(byOp).toHaveProperty('GetItem');

    // Each op entry must have p95
    const putItem = byOp['PutItem'] as Record<string, unknown>;
    expect(putItem).toHaveProperty('p95');
    expect(typeof putItem['p95']).toBe('number');

    const getItem = byOp['GetItem'] as Record<string, unknown>;
    expect(getItem).toHaveProperty('p95');
    expect(typeof getItem['p95']).toBe('number');
  });

  it('JSON output contains p50, p99, p999 fields', () => {
    const { stdout, status } = runBench({ BENCH_WORKLOAD: 'mixed', BENCH_JSON: '1' });
    expect(status).toBe(0);

    const parsed = JSON.parse(stdout) as Record<string, unknown>;
    const byOp = parsed['byOp'] as Record<string, Record<string, unknown>>;

    for (const opStats of Object.values(byOp)) {
      expect(opStats).toHaveProperty('p50');
      expect(opStats).toHaveProperty('p95');
      expect(opStats).toHaveProperty('p99');
      expect(opStats).toHaveProperty('p999');
    }
  });
});
