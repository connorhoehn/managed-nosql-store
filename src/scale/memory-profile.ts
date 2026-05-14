/**
 * memory-profile.ts — workload memory profiler.
 *
 * Snapshots process.memoryUsage() + v8.getHeapStatistics() before and after
 * a configurable workload, and at periodic intervals during the run.
 *
 * The generated MemoryProfileReport can be used to assert against peak heap
 * thresholds and detect accidental in-memory accumulation.
 *
 * A markdown summary is printed to stdout for human inspection.
 * A JSON report is written to /tmp/mns-memory-profile-<timestamp>.json.
 */

import * as fs from 'fs';
import * as v8 from 'v8';
import { performance } from 'node:perf_hooks';
import { HttpServer } from '../server/HttpServer';
import type { DdbCall, WorkloadFn } from '../bench/workloads';
import { makeDdbCall } from '../bench/workloads';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface MemorySnapshot {
  label: string;
  elapsedMs: number;
  heapUsedMb: number;
  heapTotalMb: number;
  rssMb: number;
  externalMb: number;
  /** v8 heap statistics fields (best-effort; 0 when not available). */
  totalHeapSizeV8Mb: number;
  usedHeapSizeV8Mb: number;
  heapSizeLimitMb: number;
  numberOfGcCalls: number;      // number_of_native_contexts as a gc proxy
  mallocedMemoryMb: number;
}

export interface MemoryProfileReport {
  workloadName: string;
  totalOps: number;
  durationMs: number;
  snapshots: MemorySnapshot[];
  peakHeapMb: number;
  peakRssMb: number;
  finalHeapMb: number;
  finalRssMb: number;
  heapGrowthMb: number;        // final - initial
  rssGrowthMb: number;
  gcCallsDelta: number;
}

export interface MemoryProfileOptions {
  workload: WorkloadFn;
  workloadName: string;
  /** Total operations to execute. */
  opCount: number;
  /** Number of concurrent workers. Default 8. */
  concurrency?: number;
  /** Snapshot interval in ops. Default 1000. */
  snapshotEveryOps?: number;
  tableSize?: number;
  baseUrl?: string;
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function takeSnapshot(label: string, startMs: number): MemorySnapshot {
  const mu = process.memoryUsage();
  let v8stats = {
    total_heap_size: 0,
    used_heap_size: 0,
    heap_size_limit: 0,
    number_of_native_contexts: 0,
    malloced_memory: 0,
  };
  try {
    v8stats = v8.getHeapStatistics() as typeof v8stats;
  } catch { /* not always available */ }

  return {
    label,
    elapsedMs: performance.now() - startMs,
    heapUsedMb: mu.heapUsed / 1_048_576,
    heapTotalMb: mu.heapTotal / 1_048_576,
    rssMb: mu.rss / 1_048_576,
    externalMb: mu.external / 1_048_576,
    totalHeapSizeV8Mb: v8stats.total_heap_size / 1_048_576,
    usedHeapSizeV8Mb: v8stats.used_heap_size / 1_048_576,
    heapSizeLimitMb: v8stats.heap_size_limit / 1_048_576,
    numberOfGcCalls: v8stats.number_of_native_contexts,
    mallocedMemoryMb: v8stats.malloced_memory / 1_048_576,
  };
}

// ---------------------------------------------------------------------------
// Main entry point
// ---------------------------------------------------------------------------

export async function runMemoryProfile(opts: MemoryProfileOptions): Promise<MemoryProfileReport> {
  const tableSize = opts.tableSize ?? 1000;
  const concurrency = opts.concurrency ?? 8;
  const snapshotEvery = opts.snapshotEveryOps ?? 1000;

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
    if (!addr || typeof addr === 'string') throw new Error('no server port');
    baseUrl = `http://127.0.0.1:${addr.port}`;
  }

  const call: DdbCall = makeDdbCall(baseUrl);
  await opts.workload.setup(call, tableSize);

  const startMs = performance.now();
  const snapshots: MemorySnapshot[] = [];

  // Initial snapshot.
  snapshots.push(takeSnapshot('initial', startMs));

  let totalOps = 0;
  let done = false;

  // Shared op counter — workers race to claim op slots.
  const workers = Array.from({ length: concurrency }, async () => {
    while (!done) {
      let myOp: number;
      // Atomically claim an op index.
      myOp = totalOps++;
      if (myOp >= opts.opCount) {
        done = true;
        break;
      }

      try {
        await opts.workload.run(call, tableSize);
      } catch { /* count but don't stop */ }

      // Periodic snapshot.
      if (myOp > 0 && myOp % snapshotEvery === 0) {
        snapshots.push(takeSnapshot(`after-${myOp}-ops`, startMs));
      }
    }
  });

  await Promise.allSettled(workers);

  const durationMs = performance.now() - startMs;

  // Final snapshot.
  snapshots.push(takeSnapshot('final', startMs));

  if (server) await server.stop();

  const peakHeapMb = Math.max(...snapshots.map(s => s.heapUsedMb));
  const peakRssMb = Math.max(...snapshots.map(s => s.rssMb));
  const initialHeap = snapshots[0].heapUsedMb;
  const finalHeap = snapshots[snapshots.length - 1].heapUsedMb;
  const initialRss = snapshots[0].rssMb;
  const finalRss = snapshots[snapshots.length - 1].rssMb;
  const gcDelta = snapshots[snapshots.length - 1].numberOfGcCalls - snapshots[0].numberOfGcCalls;

  const report: MemoryProfileReport = {
    workloadName: opts.workloadName,
    totalOps: Math.min(totalOps, opts.opCount),
    durationMs,
    snapshots,
    peakHeapMb,
    peakRssMb,
    finalHeapMb: finalHeap,
    finalRssMb: finalRss,
    heapGrowthMb: finalHeap - initialHeap,
    rssGrowthMb: finalRss - initialRss,
    gcCallsDelta: gcDelta,
  };

  // ── JSON report ─────────────────────────────────────────────────────────
  const ts = Date.now();
  const reportPath = `/tmp/mns-memory-profile-${ts}.json`;
  try {
    fs.writeFileSync(reportPath, JSON.stringify(report, null, 2));
  } catch { /* best-effort */ }

  // ── Markdown summary ────────────────────────────────────────────────────
  const md = [
    '',
    `## Memory Profile: ${opts.workloadName}`,
    '',
    `| Metric | Value |`,
    `|--------|-------|`,
    `| Total ops | ${report.totalOps.toLocaleString()} |`,
    `| Duration | ${(durationMs / 1000).toFixed(2)}s |`,
    `| Peak heap | ${peakHeapMb.toFixed(1)} MB |`,
    `| Peak RSS | ${peakRssMb.toFixed(1)} MB |`,
    `| Final heap | ${finalHeap.toFixed(1)} MB |`,
    `| Final RSS | ${finalRss.toFixed(1)} MB |`,
    `| Heap growth (final-init) | ${(finalHeap - initialHeap).toFixed(1)} MB |`,
    `| RSS growth (final-init) | ${(finalRss - initialRss).toFixed(1)} MB |`,
    `| GC context delta | ${gcDelta} |`,
    `| Report | ${reportPath} |`,
    '',
  ].join('\n');

  process.stdout.write(md);

  return report;
}
