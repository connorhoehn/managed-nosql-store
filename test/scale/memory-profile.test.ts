/**
 * Memory profile scalability test.
 *
 * Captures heap and RSS snapshots before/after configurable workloads.
 * Asserts peak heap < 256 MB to catch accidental in-memory accumulation.
 *
 * Workloads:
 *   baseline: 10k items written, 10k reads.
 *   write-heavy: 10k unique-key PutItems (no seeding).
 *   read-heavy: 10k GetItems against a seeded table.
 *
 * Opt-in: SCALE_TEST=1. Skipped otherwise.
 */

import { describe, it, expect } from 'vitest';
import { WORKLOADS } from '../../src/bench/workloads';
import { runMemoryProfile } from '../../src/scale/memory-profile';
import { progress, markOutcome, writeSummary } from '../fixtures/cluster';

const SCALE = process.env['SCALE_TEST'] === '1';
const TEST = 'scale:memory-profile';

// Peak heap budget (MB). Catches obvious accumulation but not minor growth.
const PEAK_HEAP_MB_BUDGET = 256;

describe.skipIf(!SCALE)('scale: memory profile', () => {
  it(
    'baseline workload (10k writes + 10k reads): peak heap < 256 MB',
    async () => {
      progress(TEST, 'baseline-start');

      const wl = WORKLOADS['mixed'];
      if (!wl) throw new Error('mixed workload not found');

      const report = await runMemoryProfile({
        workload: wl,
        workloadName: 'mixed-baseline',
        opCount: 20_000,
        concurrency: 8,
        tableSize: 2000,
        snapshotEveryOps: 2000,
      });

      progress(TEST, 'baseline-done', {
        peakHeapMb: report.peakHeapMb,
        peakRssMb: report.peakRssMb,
        heapGrowthMb: report.heapGrowthMb,
        gcDelta: report.gcCallsDelta,
      });

      expect(
        report.peakHeapMb,
        `Peak heap ${report.peakHeapMb.toFixed(1)}MB exceeds budget ${PEAK_HEAP_MB_BUDGET}MB`,
      ).toBeLessThan(PEAK_HEAP_MB_BUDGET);

      markOutcome(TEST, 'pass');
      writeSummary();
    },
    5 * 60 * 1000, // 5 min ceiling for 20k ops
  );

  it(
    'write-heavy workload (10k unique writes): peak heap < 256 MB',
    async () => {
      progress(TEST, 'write-heavy-start');

      const wl = WORKLOADS['write-heavy'];
      if (!wl) throw new Error('write-heavy workload not found');

      const report = await runMemoryProfile({
        workload: wl,
        workloadName: 'write-heavy-10k',
        opCount: 10_000,
        concurrency: 8,
        tableSize: 1000,
        snapshotEveryOps: 1000,
      });

      progress(TEST, 'write-heavy-done', {
        peakHeapMb: report.peakHeapMb,
        finalHeapMb: report.finalHeapMb,
        heapGrowthMb: report.heapGrowthMb,
      });

      expect(
        report.peakHeapMb,
        `Peak heap ${report.peakHeapMb.toFixed(1)}MB exceeds budget ${PEAK_HEAP_MB_BUDGET}MB`,
      ).toBeLessThan(PEAK_HEAP_MB_BUDGET);

      markOutcome(TEST, 'pass');
      writeSummary();
    },
    5 * 60 * 1000,
  );

  it(
    'read-heavy workload (10k reads against seeded table): peak heap < 256 MB',
    async () => {
      progress(TEST, 'read-heavy-start');

      const wl = WORKLOADS['read-heavy'];
      if (!wl) throw new Error('read-heavy workload not found');

      const report = await runMemoryProfile({
        workload: wl,
        workloadName: 'read-heavy-10k',
        opCount: 10_000,
        concurrency: 8,
        tableSize: 2000,
        snapshotEveryOps: 1000,
      });

      progress(TEST, 'read-heavy-done', {
        peakHeapMb: report.peakHeapMb,
        finalHeapMb: report.finalHeapMb,
        heapGrowthMb: report.heapGrowthMb,
      });

      expect(
        report.peakHeapMb,
        `Peak heap ${report.peakHeapMb.toFixed(1)}MB exceeds budget ${PEAK_HEAP_MB_BUDGET}MB`,
      ).toBeLessThan(PEAK_HEAP_MB_BUDGET);

      markOutcome(TEST, 'pass');
      writeSummary();
    },
    5 * 60 * 1000,
  );
});
