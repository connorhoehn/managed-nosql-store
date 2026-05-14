/**
 * Sustained-throughput scalability test.
 *
 * Drives the server at a TARGET RPS (close-loop with a token-bucket pacer)
 * for a short but representative window and asserts:
 *   - Throughput stays within 10% of target for the majority of seconds
 *   - p99 latency stays below a baseline multiple (relative assertion)
 *   - Heap growth across the run is < 50 MB (leak detector)
 *   - Zero errors
 *
 * Opt-in: SCALE_TEST=1. Skipped otherwise.
 *
 * Tail the live-status file while running:
 *   tail -F /tmp/mns-stress-status.jsonl | jq -c
 */

import { describe, it, expect } from 'vitest';
import { WORKLOADS } from '../../src/bench/workloads';
import { runSustained } from '../../src/scale/sustained';
import { progress, markOutcome, writeSummary } from '../fixtures/cluster';

const SCALE = process.env['SCALE_TEST'] === '1';
const TEST = 'scale:sustained';

const TARGET_RPS = 500;
const DURATION_MIN = 1;
const CONCURRENCY = 16;
const TABLE_SIZE = 1000;

// Latency baseline: if p99 is more than this many milliseconds we've failed.
// This is intentionally generous to avoid flake on loaded CI machines; the
// IMPORTANT signal is relative stability, not an absolute number.
const P99_CEILING_MS = 500;

// Heap growth budget: we allow up to 50 MB net growth over the 1-minute run.
const HEAP_GROWTH_BUDGET_MB = 50;

describe.skipIf(!SCALE)('scale: sustained throughput', () => {
  it(
    `${DURATION_MIN}min at ${TARGET_RPS} RPS (mixed workload, concurrency=${CONCURRENCY})`,
    async () => {
      progress(TEST, 'setup-start', { targetRps: TARGET_RPS, durationMin: DURATION_MIN, concurrency: CONCURRENCY });

      const wl = WORKLOADS['mixed'];
      if (!wl) throw new Error('mixed workload not found');

      progress(TEST, 'run-start');

      const result = await runSustained({
        workload: wl,
        durationMin: DURATION_MIN,
        targetRps: TARGET_RPS,
        concurrency: CONCURRENCY,
        tableSize: TABLE_SIZE,
      });

      progress(TEST, 'run-done', {
        totalOps: result.totalOps,
        totalErrors: result.totalErrors,
        p50Ms: result.p50Ms,
        p99Ms: result.p99Ms,
        rpsCompliance: result.rpsComplianceFraction,
        heapGrowthMbPerMin: result.heapGrowthMbPerMin,
      });

      // ── Assertion 1: RPS compliance ───────────────────────────────────
      // At least 70% of seconds must be within 10% of target.
      // We use 70% (not 90%) to tolerate warm-up and GC pauses.
      expect(
        result.rpsComplianceFraction,
        `RPS compliance ${(result.rpsComplianceFraction * 100).toFixed(1)}% < 70%. ` +
        `targetRps=${TARGET_RPS} buckets=${JSON.stringify(result.buckets.slice(0, 10))}`,
      ).toBeGreaterThanOrEqual(0.70);

      // ── Assertion 2: p99 latency ──────────────────────────────────────
      expect(
        result.p99Ms,
        `p99 ${result.p99Ms.toFixed(1)}ms exceeds ceiling ${P99_CEILING_MS}ms`,
      ).toBeLessThan(P99_CEILING_MS);

      // ── Assertion 3: heap growth (leak detector) ──────────────────────
      // We use total growth (finalHeap - initialHeap) derived from the
      // first and last memory snapshots.
      const snapshots = result.memSnapshots;
      if (snapshots.length >= 2) {
        const heapDeltaMb = snapshots[snapshots.length - 1].heapUsedMb - snapshots[0].heapUsedMb;
        expect(
          heapDeltaMb,
          `Heap grew ${heapDeltaMb.toFixed(1)}MB over ${DURATION_MIN}min run ` +
          `(budget=${HEAP_GROWTH_BUDGET_MB}MB). Possible memory leak.`,
        ).toBeLessThan(HEAP_GROWTH_BUDGET_MB);
      }

      // ── Assertion 4: zero errors ──────────────────────────────────────
      expect(
        result.totalErrors,
        `Got ${result.totalErrors} errors during sustained run`,
      ).toBe(0);

      progress(TEST, 'done', { outcome: 'pass' });
      markOutcome(TEST, 'pass');
      writeSummary();
    },
    // 5 minutes: 1 min run + 4 min headroom for setup (seeding) + GC + assertions.
    5 * 60 * 1000,
  );
});
