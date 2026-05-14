/**
 * harness.ts — benchmark runner.
 *
 * Spins up an in-process HttpServer on a random available port, runs setup,
 * warm-up, then the timed measurement window, then shuts down and returns a
 * BenchResult ready for summary formatting.
 *
 * Concurrency model: `BENCH_CONCURRENCY` async worker loops each run
 * operations back-to-back (no wait between ops). This models saturated
 * throughput — not a target-RPS pacer. At higher concurrency and faster
 * ops you get more throughput; at lower concurrency you get lower
 * queue depth and better latency. That's the trade-off operators care about.
 */

import { performance } from 'node:perf_hooks';
import { HttpServer } from '../server/HttpServer';
import { makeDdbCall, WORKLOADS, WorkloadFn, DdbCall } from './workloads';
import type { BenchResult, OpStats } from './summary';

export interface HarnessOptions {
  workload: string;
  durationSeconds: number;
  concurrency: number;
  warmupSeconds: number;
  tableSize: number;
  /** Override the base URL instead of spinning up an in-process server. */
  baseUrl?: string;
}

interface RunState {
  recording: boolean;
  done: boolean;
  byOp: Record<string, OpStats>;
  errors: number;
  totalOps: number;
}

async function workerLoop(
  call: DdbCall,
  wl: WorkloadFn,
  tableSize: number,
  state: RunState,
): Promise<void> {
  while (!state.done) {
    let opName = 'unknown';
    const t0 = performance.now();
    try {
      opName = await wl.run(call, tableSize);
      const latencyMs = performance.now() - t0;

      if (state.recording) {
        if (!state.byOp[opName]) {
          state.byOp[opName] = { samples: [], errors: 0 };
        }
        state.byOp[opName].samples.push(latencyMs);
        state.totalOps++;
      }
    } catch {
      if (state.recording) {
        state.errors++;
        if (!state.byOp[opName]) {
          state.byOp[opName] = { samples: [], errors: 0 };
        }
        state.byOp[opName].errors++;
      }
    }
  }
}

export async function runBench(opts: HarnessOptions): Promise<BenchResult> {
  const wl = WORKLOADS[opts.workload];
  if (!wl) {
    throw new Error(
      `Unknown workload: "${opts.workload}". Valid: ${Object.keys(WORKLOADS).join(', ')}`,
    );
  }

  let server: HttpServer | undefined;
  let baseUrl: string;

  if (opts.baseUrl) {
    baseUrl = opts.baseUrl;
  } else {
    // Spin up an in-process server on a random port.
    // Disable throttle and TTL sweep for bench — we want raw throughput.
    server = new HttpServer(undefined, {
      port: 0, // OS picks a free port
      host: '127.0.0.1',
      ttlSweepIntervalSeconds: 0,
      throttle: { enabled: false },
    });
    await server.start();
    const addr = server.server.address();
    if (!addr || typeof addr === 'string') {
      throw new Error('Could not determine server port');
    }
    baseUrl = `http://127.0.0.1:${addr.port}`;
  }

  const call = makeDdbCall(baseUrl);

  // Table setup (seed data etc.)
  await wl.setup(call, opts.tableSize);

  const state: RunState = {
    recording: false,
    done: false,
    byOp: {},
    errors: 0,
    totalOps: 0,
  };

  // Start concurrent workers.
  const workers = Array.from({ length: opts.concurrency }, () =>
    workerLoop(call, wl, opts.tableSize, state),
  );

  // Warm-up phase — workers run but samples are discarded.
  if (opts.warmupSeconds > 0) {
    await new Promise<void>((resolve) => setTimeout(resolve, opts.warmupSeconds * 1000));
  }

  // Measurement phase — flip recording flag, capture start time.
  state.recording = true;
  const measureStart = performance.now();

  await new Promise<void>((resolve) =>
    setTimeout(resolve, opts.durationSeconds * 1000),
  );

  const elapsedMs = performance.now() - measureStart;

  // Stop workers.
  state.done = true;
  // Workers are in tight async loops; let Node drain the microtask queue
  // so they all exit cleanly before we shut down the server.
  await Promise.allSettled(workers);

  if (server) {
    await server.stop();
  }

  // Sort each op's samples once for percentile computation.
  for (const stats of Object.values(state.byOp)) {
    stats.samples.sort((a, b) => a - b);
  }

  return {
    workload: opts.workload,
    concurrency: opts.concurrency,
    durationSeconds: opts.durationSeconds,
    tableSize: opts.tableSize,
    totalOps: state.totalOps,
    elapsedMs,
    errors: state.errors,
    byOp: state.byOp,
  };
}
