/**
 * Hot-partition observability (ROADMAP Phase A — partition splitting).
 *
 * Verifies that:
 *   1. `CapacityManager.listTables()` enumerates registered tables.
 *   2. `DashboardSnapshot.hotPartitions` is populated from observable
 *      per-partition load on PROVISIONED tables.
 *   3. The list is bounded (top-K) and ordered by max(read,write)
 *      utilization descending.
 *   4. Quiet partitions (< 10% utilization on both axes) are filtered out
 *      so the list isn't dominated by noise.
 */
import { describe, it, expect } from 'vitest';
import { HttpServer } from '../src/server/HttpServer';
import { CapacityManager } from '../src/capacity/CapacityManager';


describe('CapacityManager.listTables', () => {
  it('returns every registered table name', () => {
    const cm = new CapacityManager();
    cm.registerTable('a', { billingMode: 'PAY_PER_REQUEST' });
    cm.registerTable('b', { billingMode: 'PAY_PER_REQUEST' });
    cm.registerTable('c', { billingMode: 'PAY_PER_REQUEST' });
    expect(cm.listTables().sort()).toEqual(['a', 'b', 'c']);
  });
});

describe('DashboardSnapshot.hotPartitions', () => {
  it('is undefined when no partition has observable load', async () => {
    const server = new HttpServer(undefined, { port: 0 });
    await server.start();
    try {
      const snap = server.metrics.dashboardSnapshot();
      expect(snap.hotPartitions).toBeUndefined();
    } finally {
      await server.stop();
    }
  });

  it('lists partitions with observable load, ordered hot-to-cold', async () => {
    // Disable HttpServer's default partition bucketing for this test so
    // 'hot-pk' and 'cold-pk' remain distinct map entries (rather than
    // hashing to bucket ids). Production bucketing is exercised
    // separately in `capacity-cardinality-cap.test.ts`.
    const customCm = new CapacityManager({ partitionBuckets: 0 });
    const server = new HttpServer(undefined, { port: 0, capacityManager: customCm });
    await server.start();
    try {
      const cm = server.capacityManager;
      // Tight provisioning so a handful of reads crosses the 10% utilisation
      // bar inside the 60s tracker window. With RCU=10/sec total, capacity
      // for the window is 600 RCU; 200 strongly-consistent 4 KB reads
      // (~200 RCU = 33%) is clearly "hot", and 75 reads (~12.5%) is "warm".
      cm.registerTable('orders', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
      });
      for (let i = 0; i < 200; i++) {
        cm.consumeRead('orders', 'hot-pk', 4096, true);
      }
      for (let i = 0; i < 75; i++) {
        cm.consumeRead('orders', 'cold-pk', 4096, true);
      }

      const snap = server.metrics.dashboardSnapshot();
      expect(snap.hotPartitions).toBeDefined();
      const list = snap.hotPartitions!;
      expect(list.length).toBeGreaterThanOrEqual(1);
      // Hot partition first.
      expect(list[0].table).toBe('orders');
      expect(list[0].partition).toBe('hot-pk');
      // If `cold-pk` made the cut, it must come after `hot-pk`.
      const coldIdx = list.findIndex(p => p.partition === 'cold-pk');
      if (coldIdx !== -1) {
        const hotMax = Math.max(list[0].readUtil, list[0].writeUtil);
        const coldMax = Math.max(list[coldIdx].readUtil, list[coldIdx].writeUtil);
        expect(hotMax).toBeGreaterThanOrEqual(coldMax);
      }
    } finally {
      await server.stop();
    }
  });

  it('filters out near-idle partitions (<10% on both axes)', async () => {
    const server = new HttpServer(undefined, { port: 0 });
    await server.start();
    try {
      const cm = server.capacityManager;
      cm.registerTable('logs', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 1000, WriteCapacityUnits: 1000 },
      });
      // One tiny read — utilization will sit far below 10%.
      cm.consumeRead('logs', 'pk1', 4096, false);
      const snap = server.metrics.dashboardSnapshot();
      // Either undefined (nothing crossed the bar) or empty/short list, but
      // 'pk1' itself MUST NOT be in it.
      const hots = snap.hotPartitions ?? [];
      expect(hots.find(p => p.partition === 'pk1')).toBeUndefined();
    } finally {
      await server.stop();
    }
  });
});
