#!/usr/bin/env tsx
/**
 * Writer contention benchmark for managed-nosql-store
 *
 * Scenarios:
 *   1. Hot partition: all writers target the same partition key
 *   2. Moderate spread: writers across 10 different partition keys
 *   3. No contention: writers across 1000 partition keys
 *
 * For each scenario: measures throughput (ops/sec) with 10 concurrent writers.
 * Includes conditional writes (ConditionExpression: attribute_not_exists) to
 * measure retry overhead.
 *
 * Reports throughput + success rate for each scenario.
 *
 * Usage:
 *   npx tsx bench/contention.ts
 */
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

interface ContentionResult {
  scenario: string;
  partitionKeys: number;
  concurrentWriters: number;
  totalOps: number;
  successfulOps: number;
  failedOps: number;
  durationMs: number;
  opsPerSec: number;
  successRate: number;
  conditionalWriteOpsPerSec: number;
  conditionalWriteSuccessRate: number;
}

const WRITERS = 10;
const OPS_PER_WRITER = 500;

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

async function runWriter(
  port: number,
  writerId: number,
  numOps: number,
  keyFn: (opIdx: number) => string,
  conditional: boolean,
): Promise<{ successes: number; failures: number }> {
  let successes = 0;
  let failures = 0;

  for (let i = 0; i < numOps; i++) {
    const pk = keyFn(i);
    const body: Record<string, unknown> = {
      TableName: 'contention-bench',
      Item: {
        pk: { S: pk },
        sk: { S: `w${writerId}-op${i}` },
        writer: { N: String(writerId) },
        seq: { N: String(i) },
        data: { S: `payload-${writerId}-${i}` },
      },
    };

    if (conditional) {
      body.ConditionExpression = 'attribute_not_exists(pk)';
    }

    const result = await makeRequest(port, 'DynamoDB_20120810.PutItem', body);
    if (result.status >= 200 && result.status < 300) {
      successes++;
    } else {
      failures++;
    }
  }

  return { successes, failures };
}

async function runScenario(
  port: number,
  name: string,
  numPartitionKeys: number,
  conditional: boolean,
): Promise<{ opsPerSec: number; successRate: number; totalOps: number; successes: number; failures: number; durationMs: number }> {
  const keyFn = (opIdx: number): string => {
    const keyIdx = opIdx % numPartitionKeys;
    return `pk-${keyIdx}`;
  };

  const start = process.hrtime.bigint();

  const writerPromises = Array.from({ length: WRITERS }, (_, writerId) =>
    runWriter(port, writerId, OPS_PER_WRITER, keyFn, conditional),
  );
  const writerResults = await Promise.all(writerPromises);

  const end = process.hrtime.bigint();
  const durationMs = Number(end - start) / 1e6;

  const totalSuccesses = writerResults.reduce((s, r) => s + r.successes, 0);
  const totalFailures = writerResults.reduce((s, r) => s + r.failures, 0);
  const totalOps = totalSuccesses + totalFailures;

  return {
    opsPerSec: (totalOps / durationMs) * 1000,
    successRate: totalOps > 0 ? totalSuccesses / totalOps : 0,
    totalOps,
    successes: totalSuccesses,
    failures: totalFailures,
    durationMs,
  };
}

async function main() {
  const server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const port = (server.server.address() as any).port as number;

  // Create test table
  await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
    TableName: 'contention-bench',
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

  const scenarios: { name: string; partitionKeys: number }[] = [
    { name: 'Hot partition (1 PK)', partitionKeys: 1 },
    { name: 'Moderate spread (10 PKs)', partitionKeys: 10 },
    { name: 'No contention (1000 PKs)', partitionKeys: 1000 },
  ];

  const results: ContentionResult[] = [];

  for (const scenario of scenarios) {
    console.error(`Running scenario: ${scenario.name} (unconditional writes)...`);
    const unconditional = await runScenario(port, scenario.name, scenario.partitionKeys, false);

    // Clean table for conditional writes by recreating
    await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'contention-bench' });
    await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
      TableName: 'contention-bench',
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

    console.error(`Running scenario: ${scenario.name} (conditional writes)...`);
    const conditional = await runScenario(port, scenario.name, scenario.partitionKeys, true);

    // Clean table for next scenario
    await makeRequest(port, 'DynamoDB_20120810.DeleteTable', { TableName: 'contention-bench' });
    await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
      TableName: 'contention-bench',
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
      scenario: scenario.name,
      partitionKeys: scenario.partitionKeys,
      concurrentWriters: WRITERS,
      totalOps: unconditional.totalOps,
      successfulOps: unconditional.successes,
      failedOps: unconditional.failures,
      durationMs: Math.round(unconditional.durationMs),
      opsPerSec: Math.round(unconditional.opsPerSec),
      successRate: unconditional.successRate,
      conditionalWriteOpsPerSec: Math.round(conditional.opsPerSec),
      conditionalWriteSuccessRate: conditional.successRate,
    });
  }

  await server.stop();

  const output = {
    benchmark: 'contention',
    timestamp: new Date().toISOString(),
    config: { writers: WRITERS, opsPerWriter: OPS_PER_WRITER },
    results,
  };
  console.log(JSON.stringify(output, null, 2));

  return output;
}

export { main as runContentionBench };

main().catch((err) => {
  console.error('Contention benchmark failed:', err);
  process.exit(1);
});
