#!/usr/bin/env tsx
/**
 * Benchmark orchestrator for managed-nosql-store
 *
 * Runs each benchmark sequentially, collects all results into a single report,
 * prints a formatted summary table, and writes JSON results to bench/results.json.
 *
 * Always exits 0 (benchmarks are informational).
 *
 * Usage:
 *   npx tsx bench/run-all.ts
 */
import fs from 'fs';
import path from 'path';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

// ─── Shared utilities ──────────────────────────────────────────────────────────

function makeRequest(port: number, target: string, body: object): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = http.request(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': target,
          'Content-Length': Buffer.byteLength(payload),
        },
      },
      (res) => {
        let data = '';
        res.on('data', (chunk) => (data += chunk));
        res.on('end', () => resolve({ status: res.statusCode ?? 500, body: data }));
      },
    );
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

function percentile(sorted: number[], p: number): number {
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, idx)];
}

// ─── Latency Benchmark (inline) ────────────────────────────────────────────────

interface LatencyResult {
  operation: string;
  p50Us: number;
  p95Us: number;
  p99Us: number;
  maxUs: number;
  avgUs: number;
}

async function runLatencyBench(port: number): Promise<{ results: LatencyResult[] }> {
  const WARMUP = 500;
  const MEASURE = 10000;

  await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
    TableName: 'latency-bench',
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'S' },
    ],
    BillingMode: 'PAY_PER_REQUEST',
  });

  // Seed data
  for (let i = 0; i < WARMUP + MEASURE + 500; i++) {
    await makeRequest(port, 'DynamoDB_20120810.PutItem', {
      TableName: 'latency-bench',
      Item: { pk: { S: `rk-${i}` }, sk: { S: 'v1' }, data: { S: `v-${i}` }, counter: { N: '0' } },
    });
  }

  async function measureOp(
    opName: string,
    target: string,
    bodyFn: (i: number) => object,
  ): Promise<LatencyResult> {
    for (let i = 0; i < WARMUP; i++) {
      await makeRequest(port, target, bodyFn(i));
    }
    const latencies: number[] = [];
    for (let i = 0; i < MEASURE; i++) {
      const start = process.hrtime.bigint();
      await makeRequest(port, target, bodyFn(WARMUP + i));
      const end = process.hrtime.bigint();
      latencies.push(Number(end - start) / 1000);
    }
    const sorted = [...latencies].sort((a, b) => a - b);
    const sum = sorted.reduce((a, b) => a + b, 0);
    return {
      operation: opName,
      p50Us: Math.round(percentile(sorted, 50)),
      p95Us: Math.round(percentile(sorted, 95)),
      p99Us: Math.round(percentile(sorted, 99)),
      maxUs: Math.round(sorted[sorted.length - 1]),
      avgUs: Math.round(sum / sorted.length),
    };
  }

  const results: LatencyResult[] = [];
  console.error('  [latency] PutItem...');
  results.push(await measureOp('PutItem', 'DynamoDB_20120810.PutItem', (i) => ({
    TableName: 'latency-bench',
    Item: { pk: { S: `pk-${i}` }, sk: { S: 'v1' }, data: { S: `p-${i}` } },
  })));
  console.error('  [latency] GetItem...');
  results.push(await measureOp('GetItem', 'DynamoDB_20120810.GetItem', (i) => ({
    TableName: 'latency-bench',
    Key: { pk: { S: `rk-${i}` }, sk: { S: 'v1' } },
  })));
  console.error('  [latency] Query...');
  results.push(await measureOp('Query', 'DynamoDB_20120810.Query', (i) => ({
    TableName: 'latency-bench',
    KeyConditionExpression: 'pk = :pk',
    ExpressionAttributeValues: { ':pk': { S: `rk-${i}` } },
  })));
  console.error('  [latency] UpdateItem...');
  results.push(await measureOp('UpdateItem', 'DynamoDB_20120810.UpdateItem', (i) => ({
    TableName: 'latency-bench',
    Key: { pk: { S: `rk-${i}` }, sk: { S: 'v1' } },
    UpdateExpression: 'SET #c = #c + :inc',
    ExpressionAttributeNames: { '#c': 'counter' },
    ExpressionAttributeValues: { ':inc': { N: '1' } },
  })));
  console.error('  [latency] DeleteItem...');
  results.push(await measureOp('DeleteItem', 'DynamoDB_20120810.DeleteItem', (i) => ({
    TableName: 'latency-bench',
    Key: { pk: { S: `rk-${i}` }, sk: { S: 'v1' } },
  })));

  await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'latency-bench' });
  return { results };
}

// ─── Contention Benchmark (inline) ─────────────────────────────────────────────

interface ContentionResult {
  scenario: string;
  opsPerSec: number;
  successRate: number;
  conditionalOpsPerSec: number;
  conditionalSuccessRate: number;
}

async function runContentionBench(port: number): Promise<{ results: ContentionResult[] }> {
  const WRITERS = 10;
  const OPS_PER_WRITER = 500;

  async function runWriter(
    writerId: number,
    numOps: number,
    keyFn: (opIdx: number) => string,
    conditional: boolean,
  ): Promise<{ successes: number; failures: number }> {
    let successes = 0;
    let failures = 0;
    for (let i = 0; i < numOps; i++) {
      const body: Record<string, unknown> = {
        TableName: 'contention-all',
        Item: {
          pk: { S: keyFn(i) },
          sk: { S: `w${writerId}-op${i}` },
          writer: { N: String(writerId) },
        },
      };
      if (conditional) body.ConditionExpression = 'attribute_not_exists(pk)';
      const r = await makeRequest(port, 'DynamoDB_20120810.PutItem', body);
      if (r.status < 300) successes++;
      else failures++;
    }
    return { successes, failures };
  }

  async function runScenario(numPKs: number, conditional: boolean) {
    const keyFn = (opIdx: number) => `pk-${opIdx % numPKs}`;
    const start = process.hrtime.bigint();
    const results = await Promise.all(
      Array.from({ length: WRITERS }, (_, id) => runWriter(id, OPS_PER_WRITER, keyFn, conditional)),
    );
    const durationMs = Number(process.hrtime.bigint() - start) / 1e6;
    const successes = results.reduce((s, r) => s + r.successes, 0);
    const failures = results.reduce((s, r) => s + r.failures, 0);
    const total = successes + failures;
    return {
      opsPerSec: Math.round((total / durationMs) * 1000),
      successRate: total > 0 ? Math.round((successes / total) * 10000) / 10000 : 0,
    };
  }

  await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
    TableName: 'contention-all',
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'S' },
    ],
    BillingMode: 'PAY_PER_REQUEST',
  });

  const scenarios = [
    { name: 'Hot partition (1 PK)', pks: 1 },
    { name: 'Moderate spread (10 PKs)', pks: 10 },
    { name: 'No contention (1000 PKs)', pks: 1000 },
  ];

  const results: ContentionResult[] = [];
  for (const s of scenarios) {
    console.error(`  [contention] ${s.name} (unconditional)...`);
    const unconditional = await runScenario(s.pks, false);

    // Reset table
    await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'contention-all' });
    await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
      TableName: 'contention-all',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
      BillingMode: 'PAY_PER_REQUEST',
    });

    console.error(`  [contention] ${s.name} (conditional)...`);
    const conditional = await runScenario(s.pks, true);

    // Reset table
    await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'contention-all' });
    await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
      TableName: 'contention-all',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
      BillingMode: 'PAY_PER_REQUEST',
    });

    results.push({
      scenario: s.name,
      opsPerSec: unconditional.opsPerSec,
      successRate: unconditional.successRate,
      conditionalOpsPerSec: conditional.opsPerSec,
      conditionalSuccessRate: conditional.successRate,
    });
  }

  await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'contention-all' });
  return { results };
}

// ─── Sustained Load Benchmark (inline) ─────────────────────────────────────────

interface SustainedLoadResult {
  durationSec: number;
  totalOps: number;
  opsPerSec: number;
  initialHeapMB: number;
  peakHeapMB: number;
  finalHeapMB: number;
  growthRateMBPerSec: number;
}

async function runSustainedLoadBench(port: number): Promise<{ results: SustainedLoadResult }> {
  const DURATION_SEC = 30;
  const READ_RATIO = 0.7;

  await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
    TableName: 'sustained-all',
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'S' },
    ],
    BillingMode: 'PAY_PER_REQUEST',
  });

  // Seed
  const SEED = 500;
  for (let i = 0; i < SEED; i++) {
    await makeRequest(port, 'DynamoDB_20120810.PutItem', {
      TableName: 'sustained-all',
      Item: { pk: { S: `k-${i}` }, sk: { S: 'v1' }, data: { S: `d-${i}` } },
    });
  }

  const initialHeapMB = process.memoryUsage().heapUsed / (1024 * 1024);
  let peakHeapMB = initialHeapMB;
  let totalOps = 0;
  let writeIdx = SEED;

  const startTime = process.hrtime.bigint();
  const endTime = startTime + BigInt(DURATION_SEC) * 1_000_000_000n;

  while (process.hrtime.bigint() < endTime) {
    if (Math.random() < READ_RATIO) {
      const idx = Math.floor(Math.random() * writeIdx);
      await makeRequest(port, 'DynamoDB_20120810.GetItem', {
        TableName: 'sustained-all',
        Key: { pk: { S: `k-${idx % writeIdx}` }, sk: { S: 'v1' } },
      });
    } else {
      await makeRequest(port, 'DynamoDB_20120810.PutItem', {
        TableName: 'sustained-all',
        Item: { pk: { S: `k-${writeIdx}` }, sk: { S: 'v1' }, data: { S: `d-${writeIdx}` } },
      });
      writeIdx++;
    }
    totalOps++;

    // Sample memory every ~100 ops
    if (totalOps % 100 === 0) {
      const currentHeap = process.memoryUsage().heapUsed / (1024 * 1024);
      if (currentHeap > peakHeapMB) peakHeapMB = currentHeap;
    }
  }

  const finalHeapMB = process.memoryUsage().heapUsed / (1024 * 1024);
  if (finalHeapMB > peakHeapMB) peakHeapMB = finalHeapMB;

  const actualDurationSec = Number(process.hrtime.bigint() - startTime) / 1e9;
  const growthRate = (finalHeapMB - initialHeapMB) / actualDurationSec;

  await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'sustained-all' });

  return {
    results: {
      durationSec: Math.round(actualDurationSec),
      totalOps,
      opsPerSec: Math.round(totalOps / actualDurationSec),
      initialHeapMB: Math.round(initialHeapMB * 100) / 100,
      peakHeapMB: Math.round(peakHeapMB * 100) / 100,
      finalHeapMB: Math.round(finalHeapMB * 100) / 100,
      growthRateMBPerSec: Math.round(growthRate * 1000) / 1000,
    },
  };
}

// ─── Orchestrator ──────────────────────────────────────────────────────────────

async function main() {
  console.error('=== Performance Benchmark Suite ===\n');

  const server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const port = (server.server.address() as any).port as number;
  console.error(`Server started on port ${port}\n`);

  const report: Record<string, unknown> = {
    timestamp: new Date().toISOString(),
    nodeVersion: process.version,
    platform: process.platform,
    arch: process.arch,
  };

  // 1. Latency
  console.error('[1/3] Running latency benchmark...');
  try {
    const latency = await runLatencyBench(port);
    report.latency = latency.results;
    console.error('  Done.\n');
  } catch (err) {
    console.error(`  FAILED: ${err}\n`);
    report.latency = { error: String(err) };
  }

  // 2. Contention
  console.error('[2/3] Running contention benchmark...');
  try {
    const contention = await runContentionBench(port);
    report.contention = contention.results;
    console.error('  Done.\n');
  } catch (err) {
    console.error(`  FAILED: ${err}\n`);
    report.contention = { error: String(err) };
  }

  // 3. Sustained Load
  console.error('[3/3] Running sustained load benchmark...');
  try {
    const sustained = await runSustainedLoadBench(port);
    report.sustainedLoad = sustained.results;
    console.error('  Done.\n');
  } catch (err) {
    console.error(`  FAILED: ${err}\n`);
    report.sustainedLoad = { error: String(err) };
  }

  await server.stop();

  // ─── Summary Table ─────────────────────────────────────────────────────────
  console.error('=== Summary ===\n');

  // Latency summary
  if (Array.isArray(report.latency)) {
    console.error('Latency (microseconds):');
    console.error('  Operation    |    p50 |    p95 |    p99 |    max |    avg');
    console.error('  -------------|--------|--------|--------|--------|--------');
    for (const r of report.latency as LatencyResult[]) {
      const op = r.operation.padEnd(12);
      console.error(`  ${op} | ${String(r.p50Us).padStart(6)} | ${String(r.p95Us).padStart(6)} | ${String(r.p99Us).padStart(6)} | ${String(r.maxUs).padStart(6)} | ${String(r.avgUs).padStart(6)}`);
    }
    console.error('');
  }

  // Contention summary
  if (Array.isArray(report.contention)) {
    console.error('Contention (ops/sec):');
    console.error('  Scenario                    | ops/sec | success% | cond ops/sec | cond success%');
    console.error('  ----------------------------|---------|----------|--------------|---------------');
    for (const r of report.contention as ContentionResult[]) {
      const name = r.scenario.padEnd(28);
      const successPct = (r.successRate * 100).toFixed(1).padStart(7);
      const condSuccessPct = (r.conditionalSuccessRate * 100).toFixed(1).padStart(13);
      console.error(`  ${name} | ${String(r.opsPerSec).padStart(7)} | ${successPct}% | ${String(r.conditionalOpsPerSec).padStart(12)} | ${condSuccessPct}%`);
    }
    console.error('');
  }

  // Sustained load summary
  if (report.sustainedLoad && !(report.sustainedLoad as any).error) {
    const sl = report.sustainedLoad as SustainedLoadResult;
    console.error('Sustained Load:');
    console.error(`  Duration:         ${sl.durationSec}s`);
    console.error(`  Total ops:        ${sl.totalOps}`);
    console.error(`  Throughput:       ${sl.opsPerSec} ops/sec`);
    console.error(`  Initial heap:     ${sl.initialHeapMB} MB`);
    console.error(`  Peak heap:        ${sl.peakHeapMB} MB`);
    console.error(`  Final heap:       ${sl.finalHeapMB} MB`);
    console.error(`  Growth rate:      ${sl.growthRateMBPerSec} MB/sec`);
    console.error('');
  }

  // Write JSON results
  const resultsPath = path.join(__dirname, 'results.json');
  fs.writeFileSync(resultsPath, JSON.stringify(report, null, 2));
  console.error(`Results written to ${resultsPath}`);

  // Output JSON to stdout as well
  console.log(JSON.stringify(report, null, 2));

  // Always exit 0 — benchmarks are informational
  process.exit(0);
}

main().catch((err) => {
  console.error('Benchmark orchestrator error:', err);
  // Still exit 0 — benchmarks are informational
  process.exit(0);
});
