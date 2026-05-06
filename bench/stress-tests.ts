#!/usr/bin/env tsx
/**
 * Stress tests for adversarial workloads
 *
 * Tests:
 * 1. Hot partition: all writes to single PK
 * 2. High-cardinality GSI: 1M+ unique GSI key values
 * 3. Large items: near 400KB item size limit
 *
 * Usage:
 *   npx tsx bench/stress-tests.ts
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';
import { getItem } from '../src/operations/get-item';

interface StressResult {
  testName: string;
  totalOps: number;
  durationMs: number;
  opsPerSec: number;
  memoryMB: number;
  bottlenecks: string[];
}

function getMemoryUsageMB(): number {
  const used = process.memoryUsage();
  return Math.round(used.heapUsed / 1024 / 1024);
}

function printResult(result: StressResult): void {
  console.log(`\n=== ${result.testName} ===`);
  console.log(`  Total ops:    ${result.totalOps.toLocaleString()}`);
  console.log(`  Duration:     ${result.durationMs.toLocaleString()} ms`);
  console.log(`  Throughput:   ${result.opsPerSec.toFixed(2)} ops/sec`);
  console.log(`  Memory usage: ${result.memoryMB} MB`);
  if (result.bottlenecks.length > 0) {
    console.log(`  Bottlenecks identified:`);
    for (const bottleneck of result.bottlenecks) {
      console.log(`    - ${bottleneck}`);
    }
  }
}

async function testHotPartition(): Promise<StressResult> {
  console.log('\n[1/3] Hot partition test (10k writes to single PK)...');

  const store = new ItemStore();
  createTable(store, {
    tableName: 'hot-partition',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });

  const memBefore = getMemoryUsageMB();
  const start = Date.now();

  // All writes to same partition key
  const hotPK = 'hot-partition-key';
  for (let i = 0; i < 10000; i++) {
    putItem(store, {
      tableName: 'hot-partition',
      item: {
        pk: { S: hotPK },
        sk: { S: `item-${i}` },
        value: { N: String(i) },
        payload: { S: 'x'.repeat(100) },
      },
    });
  }

  const durationMs = Date.now() - start;
  const memAfter = getMemoryUsageMB();

  // Verify all items accessible
  const queryResult = query(store, {
    tableName: 'hot-partition',
    keyConditionExpression: 'pk = :pk',
    expressionAttributeValues: { ':pk': { S: hotPK } },
  });

  const bottlenecks: string[] = [];
  if (queryResult.items.length !== 10000) {
    bottlenecks.push(`Query returned ${queryResult.items.length} items, expected 10000`);
  }

  // Hot partition query performance degradation
  const queryStart = Date.now();
  query(store, {
    tableName: 'hot-partition',
    keyConditionExpression: 'pk = :pk',
    expressionAttributeValues: { ':pk': { S: hotPK } },
  });
  const queryDuration = Date.now() - queryStart;

  if (queryDuration > 100) {
    bottlenecks.push(
      `Query on hot partition took ${queryDuration}ms (>100ms threshold) — linear scan of 10k items`
    );
  }

  return {
    testName: 'Hot Partition (10k items, single PK)',
    totalOps: 10000,
    durationMs,
    opsPerSec: (10000 / durationMs) * 1000,
    memoryMB: memAfter - memBefore,
    bottlenecks,
  };
}

async function testHighCardinalityGSI(): Promise<StressResult> {
  console.log('\n[2/3] High-cardinality GSI test (100k unique GSI key values)...');

  const store = new ItemStore();
  createTable(store, {
    tableName: 'high-cardinality',
    hashKey: { name: 'pk', type: 'S' },
    gsis: [
      {
        indexName: 'by-userId',
        hashKey: { name: 'userId', type: 'S' },
        projection: 'KEYS_ONLY',
      },
    ],
  });

  const memBefore = getMemoryUsageMB();
  const start = Date.now();

  // 100k items with unique userId (high cardinality)
  const numItems = 100000;
  for (let i = 0; i < numItems; i++) {
    putItem(store, {
      tableName: 'high-cardinality',
      item: {
        pk: { S: `item-${i}` },
        userId: { S: `user-${i}` }, // Each user appears once (max cardinality)
        data: { S: `data-${i}` },
      },
    });

    if (i > 0 && i % 25000 === 0) {
      console.log(`  Progress: ${i.toLocaleString()} / ${numItems.toLocaleString()}`);
    }
  }

  const durationMs = Date.now() - start;
  const memAfter = getMemoryUsageMB();

  // Test GSI query performance
  const gsiQueryStart = Date.now();
  query(store, {
    tableName: 'high-cardinality',
    indexName: 'by-userId',
    keyConditionExpression: 'userId = :userId',
    expressionAttributeValues: { ':userId': { S: 'user-50000' } },
  });
  const gsiQueryDuration = Date.now() - gsiQueryStart;

  const bottlenecks: string[] = [];

  if (memAfter - memBefore > 500) {
    bottlenecks.push(
      `High memory usage: ${memAfter - memBefore} MB for 100k items (5 KB/item avg) — GSI KEYS_ONLY projection should be lighter`
    );
  }

  if (gsiQueryDuration > 10) {
    bottlenecks.push(
      `GSI query took ${gsiQueryDuration}ms — high cardinality may cause Map lookup overhead`
    );
  }

  return {
    testName: 'High-Cardinality GSI (100k unique keys)',
    totalOps: numItems,
    durationMs,
    opsPerSec: (numItems / durationMs) * 1000,
    memoryMB: memAfter - memBefore,
    bottlenecks,
  };
}

async function testLargeItems(): Promise<StressResult> {
  console.log('\n[3/3] Large item test (items near 400KB limit)...');

  const store = new ItemStore();
  createTable(store, {
    tableName: 'large-items',
    hashKey: { name: 'pk', type: 'S' },
  });

  const memBefore = getMemoryUsageMB();
  const start = Date.now();

  // DDB item size limit: 400 KB
  // We'll create items with ~380 KB payload to stay under limit
  const payloadSize = 380 * 1024; // 380 KB
  const largePayload = 'x'.repeat(payloadSize);

  const numItems = 100;
  for (let i = 0; i < numItems; i++) {
    putItem(store, {
      tableName: 'large-items',
      item: {
        pk: { S: `large-item-${i}` },
        payload: { S: largePayload },
        metadata: { S: `item-${i}` },
      },
    });
  }

  const durationMs = Date.now() - start;
  const memAfter = getMemoryUsageMB();

  // Test retrieval performance
  const getStart = Date.now();
  getItem(store, {
    tableName: 'large-items',
    key: { pk: { S: 'large-item-50' } },
  });
  const getDuration = Date.now() - getStart;

  const bottlenecks: string[] = [];

  const expectedMemoryMB = (numItems * payloadSize) / (1024 * 1024);
  const actualMemoryMB = memAfter - memBefore;

  if (actualMemoryMB > expectedMemoryMB * 1.5) {
    bottlenecks.push(
      `Memory overhead: ${actualMemoryMB} MB actual vs ${expectedMemoryMB.toFixed(0)} MB expected (1.5x+ multiplier suggests data structure overhead)`
    );
  }

  if (getDuration > 5) {
    bottlenecks.push(
      `GetItem on large item took ${getDuration}ms (>5ms threshold) — Map.get() should be O(1)`
    );
  }

  const avgThroughput = (numItems / durationMs) * 1000;
  if (avgThroughput < 100) {
    bottlenecks.push(
      `Low throughput: ${avgThroughput.toFixed(2)} ops/sec — string allocation for large payloads dominates`
    );
  }

  return {
    testName: 'Large Items (100 items @ 380KB each)',
    totalOps: numItems,
    durationMs,
    opsPerSec: (numItems / durationMs) * 1000,
    memoryMB: memAfter - memBefore,
    bottlenecks,
  };
}

async function main() {
  console.log('=== Stress Tests (Adversarial Workloads) ===');
  console.log(`Starting memory: ${getMemoryUsageMB()} MB\n`);

  const results: StressResult[] = [];

  results.push(await testHotPartition());
  printResult(results[results.length - 1]);

  results.push(await testHighCardinalityGSI());
  printResult(results[results.length - 1]);

  results.push(await testLargeItems());
  printResult(results[results.length - 1]);

  // Summary
  console.log('\n=== Summary ===\n');
  console.log('Test                               | Ops/sec  | Memory (MB) | Bottlenecks');
  console.log('-----------------------------------|----------|-------------|-------------');
  for (const result of results) {
    const name = result.testName.padEnd(34);
    const opsPerSec = result.opsPerSec.toFixed(2).padStart(8);
    const memoryMB = String(result.memoryMB).padStart(11);
    const bottleneckCount = result.bottlenecks.length;
    console.log(`${name} | ${opsPerSec} | ${memoryMB} | ${bottleneckCount} found`);
  }

  const totalBottlenecks = results.reduce((sum, r) => sum + r.bottlenecks.length, 0);
  console.log(`\n✓ Stress tests complete. ${totalBottlenecks} bottleneck(s) identified.`);
  console.log(`Final memory: ${getMemoryUsageMB()} MB`);
}

main().catch(err => {
  console.error('Stress test failed:', err);
  process.exit(1);
});
