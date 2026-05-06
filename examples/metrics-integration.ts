#!/usr/bin/env tsx
/**
 * Example: Metrics integration with Prometheus scraping
 *
 * Usage:
 *   tsx examples/metrics-integration.ts
 *
 * Then visit http://localhost:9090/metrics in your browser to see Prometheus output.
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { StoreMetrics } from '../src/metrics/StoreMetrics';
import { MetricsServer } from '../src/metrics/MetricsServer';

async function main() {
  // Setup store and metrics
  const store = new ItemStore();
  const metrics = new StoreMetrics();
  const metricsServer = new MetricsServer(metrics, 9090);

  await metricsServer.start();

  // Create test table
  createTable(store, {
    tableName: 'users',
    hashKey: { name: 'userId', type: 'S' },
    gsis: [
      {
        indexName: 'by-status',
        hashKey: { name: 'status', type: 'S' },
        projection: 'ALL',
      },
    ],
  });

  console.log('[Demo] Running operations with metrics tracking...\n');

  // Simulate workload
  for (let i = 0; i < 100; i++) {
    const startPut = Date.now();
    putItem(store, {
      tableName: 'users',
      item: {
        userId: { S: `user-${i}` },
        name: { S: `User ${i}` },
        status: { S: i % 3 === 0 ? 'active' : 'pending' },
      },
    });
    metrics.recordPutItem(Date.now() - startPut);

    const startGet = Date.now();
    getItem(store, {
      tableName: 'users',
      key: { userId: { S: `user-${i}` } },
    });
    metrics.recordGetItem(Date.now() - startGet);

    if (i % 10 === 0) {
      const startQuery = Date.now();
      query(store, {
        tableName: 'users',
        indexName: 'by-status',
        keyConditionExpression: '#status = :status',
        expressionAttributeNames: { '#status': 'status' },
        expressionAttributeValues: { ':status': { S: 'active' } },
      });
      metrics.recordQuery(Date.now() - startQuery);
    }
  }

  // Update per-table metrics
  metrics.setTableItemCount('users', 100);
  metrics.setTableSizeBytes('users', 100 * 200); // ~200 bytes/item
  metrics.setGSILag(0); // Synchronous GSI writes

  console.log('[Demo] Workload complete. Metrics available at:');
  console.log('  http://localhost:9090/metrics\n');

  console.log('[Demo] Sample metrics snapshot:');
  const snapshot = metrics.snapshot();
  for (const metric of snapshot.slice(0, 10)) {
    console.log(`  ${metric.name}{${JSON.stringify(metric.labels)}} = ${JSON.stringify(metric.value)}`);
  }

  console.log('\n[Demo] Press Ctrl+C to stop...');

  // Keep server running
  await new Promise(() => {});
}

main().catch(err => {
  console.error('[Error]', err);
  process.exit(1);
});
