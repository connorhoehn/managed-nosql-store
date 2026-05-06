#!/usr/bin/env tsx
/**
 * Example: Operational Dashboard + Metrics
 *
 * Starts the DDB-compatible HttpServer (which already serves both the
 * operational dashboard at `/dashboard` and a JSON metrics snapshot at
 * `/dashboard/metrics`) plus the Prometheus MetricsServer on port 9090.
 * Simulates a workload directly against the underlying ItemStore so the
 * dashboard has live data to display.
 *
 * Usage:
 *   tsx examples/dashboard-demo.ts
 *
 * Then visit:
 *   - Dashboard: http://localhost:8080/dashboard
 *   - Dashboard JSON metrics: http://localhost:8080/dashboard/metrics
 *   - Prometheus metrics: http://localhost:9090/metrics
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { StoreMetrics } from '../src/metrics/StoreMetrics';
import { MetricsServer } from '../src/metrics/MetricsServer';
import { HttpServer } from '../src/server/HttpServer';

async function main() {
  console.log('=== Operational Dashboard Demo ===\n');

  // Setup
  const store = new ItemStore();
  const metrics = new StoreMetrics();
  const metricsServer = new MetricsServer(metrics, 9090);

  // HttpServer serves both the DDB API and the operational dashboard
  // (`/dashboard` + `/dashboard/metrics`). No separate dashboard server needed.
  const httpServer = new HttpServer(store, { port: 8080, host: '127.0.0.1' });

  await metricsServer.start();
  await httpServer.start();

  // Create tables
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

  createTable(store, {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'timestamp', type: 'N' },
  });

  console.log('[Demo] Tables created: users, orders\n');

  // Seed initial data
  console.log('[Demo] Seeding 1000 items...');
  for (let i = 0; i < 1000; i++) {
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
  }

  // Update per-table metrics
  metrics.setTableItemCount('users', 1000);
  metrics.setTableSizeBytes('users', 1000 * 200);
  metrics.setTableItemCount('orders', 0);
  metrics.setTableSizeBytes('orders', 0);
  metrics.setGSILag(0);

  console.log('Initial data loaded\n');

  console.log('[Demo] Dashboard available at:');
  console.log('  http://localhost:8080/dashboard\n');
  console.log('[Demo] Prometheus metrics available at:');
  console.log('  http://localhost:9090/metrics\n');

  console.log('[Demo] Running continuous workload...\n');

  // Continuous workload
  let orderId = 0;
  setInterval(() => {
    // 10 PutItems
    for (let i = 0; i < 10; i++) {
      const startPut = Date.now();
      putItem(store, {
        tableName: 'orders',
        item: {
          orderId: { S: `order-${orderId++}` },
          timestamp: { N: String(Date.now()) },
          amount: { N: String(Math.floor(Math.random() * 1000)) },
        },
      });
      metrics.recordPutItem(Date.now() - startPut);
    }

    // 5 GetItems
    for (let i = 0; i < 5; i++) {
      const startGet = Date.now();
      getItem(store, {
        tableName: 'users',
        key: { userId: { S: `user-${Math.floor(Math.random() * 1000)}` } },
      });
      metrics.recordGetItem(Date.now() - startGet);
    }

    // 2 Queries
    for (let i = 0; i < 2; i++) {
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

    // 1 Scan
    const startScan = Date.now();
    scan(store, {
      tableName: 'orders',
      limit: 100,
    });
    metrics.recordScan(Date.now() - startScan);

    // Update table metrics
    metrics.setTableItemCount('orders', orderId);
    metrics.setTableSizeBytes('orders', orderId * 150);
  }, 1000); // Every second

  // Keep running
  await new Promise(() => {});
}

main().catch(err => {
  console.error('[Error]', err);
  process.exit(1);
});
