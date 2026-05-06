#!/usr/bin/env tsx
/**
 * Throughput + latency benchmarks for managed-nosql-store
 *
 * Measures ops/sec and latency percentiles (p50/p95/p99) for:
 * - PutItem
 * - GetItem
 * - Query (base table + GSI)
 * - Scan
 * - Stream consumption
 *
 * Usage:
 *   tsx bench/throughput.ts
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { StreamManager } from '../src/streams/StreamManager';

interface BenchResult {
  operation: string;
  totalOps: number;
  durationMs: number;
  opsPerSec: number;
  p50: number;
  p95: number;
  p99: number;
  avgMs: number;
}

function percentile(latencies: number[], p: number): number {
  const sorted = [...latencies].sort((a, b) => a - b);
  const index = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[index];
}

function formatNumber(n: number, decimals = 2): string {
  return n.toFixed(decimals);
}

function printResult(result: BenchResult): void {
  console.log(`\n${result.operation}`);
  console.log(`  Total ops:    ${result.totalOps}`);
  console.log(`  Duration:     ${formatNumber(result.durationMs)} ms`);
  console.log(`  Throughput:   ${formatNumber(result.opsPerSec)} ops/sec`);
  console.log(`  Latency (ms):`);
  console.log(`    p50:        ${formatNumber(result.p50, 3)}`);
  console.log(`    p95:        ${formatNumber(result.p95, 3)}`);
  console.log(`    p99:        ${formatNumber(result.p99, 3)}`);
  console.log(`    avg:        ${formatNumber(result.avgMs, 3)}`);
}

async function benchPutItem(store: ItemStore, numOps: number): Promise<BenchResult> {
  const latencies: number[] = [];
  const start = Date.now();

  for (let i = 0; i < numOps; i++) {
    const opStart = Date.now();
    putItem(store, {
      tableName: 'bench-table',
      item: {
        pk: { S: `item-${i}` },
        sk: { S: 'v1' },
        payload: { S: 'x'.repeat(100) },
        timestamp: { N: String(Date.now()) },
        status: { S: i % 3 === 0 ? 'active' : 'pending' },
      },
    });
    latencies.push(Date.now() - opStart);
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'PutItem',
    totalOps: numOps,
    durationMs,
    opsPerSec: (numOps / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function benchGetItem(store: ItemStore, numOps: number): Promise<BenchResult> {
  const latencies: number[] = [];
  const start = Date.now();

  for (let i = 0; i < numOps; i++) {
    const opStart = Date.now();
    getItem(store, {
      tableName: 'bench-table',
      key: { pk: { S: `item-${i}` }, sk: { S: 'v1' } },
    });
    latencies.push(Date.now() - opStart);
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'GetItem',
    totalOps: numOps,
    durationMs,
    opsPerSec: (numOps / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function benchQuery(store: ItemStore, numOps: number): Promise<BenchResult> {
  const latencies: number[] = [];
  const start = Date.now();

  for (let i = 0; i < numOps; i++) {
    const opStart = Date.now();
    query(store, {
      tableName: 'bench-table',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: `item-${i}` } },
    });
    latencies.push(Date.now() - opStart);
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'Query (base table)',
    totalOps: numOps,
    durationMs,
    opsPerSec: (numOps / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function benchQueryGSI(store: ItemStore, numOps: number): Promise<BenchResult> {
  const latencies: number[] = [];
  const start = Date.now();

  for (let i = 0; i < numOps; i++) {
    const opStart = Date.now();
    query(store, {
      tableName: 'bench-table',
      indexName: 'by-status',
      keyConditionExpression: '#status = :status',
      expressionAttributeNames: { '#status': 'status' },
      expressionAttributeValues: { ':status': { S: i % 2 === 0 ? 'active' : 'pending' } },
    });
    latencies.push(Date.now() - opStart);
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'Query (GSI)',
    totalOps: numOps,
    durationMs,
    opsPerSec: (numOps / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function benchScan(store: ItemStore, numScans: number): Promise<BenchResult> {
  const latencies: number[] = [];
  const start = Date.now();

  for (let i = 0; i < numScans; i++) {
    const opStart = Date.now();
    scan(store, {
      tableName: 'bench-table',
      limit: 100,
    });
    latencies.push(Date.now() - opStart);
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'Scan (limit 100)',
    totalOps: numScans,
    durationMs,
    opsPerSec: (numScans / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function benchStreamConsumption(
  store: ItemStore,
  streamManager: StreamManager,
  numRecords: number
): Promise<BenchResult> {
  const streamArn = streamManager.enableStream('bench-table', 'NEW_IMAGE');

  // Populate stream
  for (let i = 0; i < numRecords; i++) {
    streamManager.appendToChangeFeed({
      tableName: 'bench-table',
      eventName: 'INSERT',
      newImage: {
        pk: { S: `stream-item-${i}` },
        sk: { S: 'v1' },
        data: { S: `data-${i}` },
      },
      sequenceNumber: String(i).padStart(21, '0'),
      approximateCreationDateTime: Date.now(),
    });
  }

  const desc = streamManager.describeStream(streamArn);
  const shardId = desc.streamDescription.shards[0].shardId;

  let shardIterator = streamManager.getShardIterator({
    streamArn,
    shardId,
    shardIteratorType: 'TRIM_HORIZON',
  });

  const latencies: number[] = [];
  const start = Date.now();
  let recordsConsumed = 0;

  while (shardIterator) {
    const opStart = Date.now();
    const result = streamManager.getRecords(
      { shardIterator, limit: 100 },
      { tableName: 'bench-table', hashKey: { name: 'pk', type: 'S' } }
    );
    latencies.push(Date.now() - opStart);

    recordsConsumed += result.records.length;
    shardIterator = result.nextShardIterator;

    if (result.records.length === 0) break;
  }

  const durationMs = Date.now() - start;

  return {
    operation: 'Stream consumption',
    totalOps: recordsConsumed,
    durationMs,
    opsPerSec: (recordsConsumed / durationMs) * 1000,
    p50: percentile(latencies, 50),
    p95: percentile(latencies, 95),
    p99: percentile(latencies, 99),
    avgMs: latencies.reduce((a, b) => a + b, 0) / latencies.length,
  };
}

async function main() {
  console.log('=== managed-nosql-store Throughput & Latency Benchmarks ===\n');

  const store = new ItemStore();
  const streamManager = new StreamManager();

  // Setup
  createTable(store, {
    tableName: 'bench-table',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    gsis: [
      {
        indexName: 'by-status',
        hashKey: { name: 'status', type: 'S' },
        projection: 'ALL',
      },
    ],
  });

  const numOps = 10000;

  // Run benchmarks
  console.log('Warming up...');
  for (let i = 0; i < 100; i++) {
    putItem(store, {
      tableName: 'bench-table',
      item: { pk: { S: `warmup-${i}` }, sk: { S: 'v1' } },
    });
  }

  console.log('Running benchmarks...\n');

  const results: BenchResult[] = [];

  results.push(await benchPutItem(store, numOps));
  printResult(results[results.length - 1]);

  results.push(await benchGetItem(store, numOps));
  printResult(results[results.length - 1]);

  results.push(await benchQuery(store, numOps));
  printResult(results[results.length - 1]);

  results.push(await benchQueryGSI(store, numOps));
  printResult(results[results.length - 1]);

  results.push(await benchScan(store, 100));
  printResult(results[results.length - 1]);

  results.push(await benchStreamConsumption(store, streamManager, 1000));
  printResult(results[results.length - 1]);

  // Summary table
  console.log('\n=== Summary ===\n');
  console.log('Operation               | Throughput (ops/sec) | p50 (ms) | p95 (ms) | p99 (ms)');
  console.log('------------------------|----------------------|----------|----------|----------');
  for (const result of results) {
    const op = result.operation.padEnd(23);
    const throughput = formatNumber(result.opsPerSec, 0).padStart(20);
    const p50 = formatNumber(result.p50, 3).padStart(8);
    const p95 = formatNumber(result.p95, 3).padStart(8);
    const p99 = formatNumber(result.p99, 3).padStart(8);
    console.log(`${op} | ${throughput} | ${p50} | ${p95} | ${p99}`);
  }

  console.log('\n✓ Benchmark complete');
}

main().catch(err => {
  console.error('Benchmark failed:', err);
  process.exit(1);
});
