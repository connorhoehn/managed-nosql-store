#!/usr/bin/env tsx
/**
 * High-resolution latency benchmark for managed-nosql-store
 *
 * Uses process.hrtime.bigint() for sub-millisecond precision.
 * Measures Get, Put, Query, UpdateItem, DeleteItem individually.
 *
 * - Warmup phase: 500 ops discarded
 * - Measurement phase: 10000 ops per operation type
 * - Reports p50/p95/p99/max for each operation
 * - Outputs structured JSON to stdout
 *
 * Usage:
 *   npx tsx bench/latency.ts
 */
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

interface LatencyResult {
  operation: string;
  totalOps: number;
  warmupOps: number;
  p50Us: number;
  p95Us: number;
  p99Us: number;
  maxUs: number;
  avgUs: number;
}

const WARMUP_OPS = 500;
const MEASURE_OPS = 10000;

function percentile(sorted: number[], p: number): number {
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, idx)];
}

function makeRequest(port: number, target: string, body: object): Promise<string> {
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
        res.on('end', () => resolve(data));
      },
    );
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

async function measureOp(
  port: number,
  opName: string,
  target: string,
  bodyFn: (i: number) => object,
): Promise<LatencyResult> {
  // Warmup
  for (let i = 0; i < WARMUP_OPS; i++) {
    await makeRequest(port, target, bodyFn(i));
  }

  // Measurement
  const latencies: number[] = [];
  for (let i = 0; i < MEASURE_OPS; i++) {
    const start = process.hrtime.bigint();
    await makeRequest(port, target, bodyFn(WARMUP_OPS + i));
    const end = process.hrtime.bigint();
    latencies.push(Number(end - start) / 1000); // nanoseconds -> microseconds
  }

  const sorted = [...latencies].sort((a, b) => a - b);
  const sum = sorted.reduce((a, b) => a + b, 0);

  return {
    operation: opName,
    totalOps: MEASURE_OPS,
    warmupOps: WARMUP_OPS,
    p50Us: Math.round(percentile(sorted, 50)),
    p95Us: Math.round(percentile(sorted, 95)),
    p99Us: Math.round(percentile(sorted, 99)),
    maxUs: Math.round(sorted[sorted.length - 1]),
    avgUs: Math.round(sum / sorted.length),
  };
}

async function main() {
  const server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const port = (server.server.address() as any).port as number;

  // Create test table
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

  // Seed some data for Get/Query/Delete operations
  for (let i = 0; i < WARMUP_OPS + MEASURE_OPS + 1000; i++) {
    await makeRequest(port, 'DynamoDB_20120810.PutItem', {
      TableName: 'latency-bench',
      Item: {
        pk: { S: `read-key-${i}` },
        sk: { S: 'v1' },
        data: { S: `value-${i}` },
        counter: { N: '0' },
      },
    });
  }

  const results: LatencyResult[] = [];

  // PutItem
  console.error('Benchmarking PutItem...');
  results.push(
    await measureOp(port, 'PutItem', 'DynamoDB_20120810.PutItem', (i) => ({
      TableName: 'latency-bench',
      Item: {
        pk: { S: `put-key-${i}` },
        sk: { S: 'v1' },
        data: { S: `payload-${i}` },
      },
    })),
  );

  // GetItem
  console.error('Benchmarking GetItem...');
  results.push(
    await measureOp(port, 'GetItem', 'DynamoDB_20120810.GetItem', (i) => ({
      TableName: 'latency-bench',
      Key: {
        pk: { S: `read-key-${i}` },
        sk: { S: 'v1' },
      },
    })),
  );

  // Query
  console.error('Benchmarking Query...');
  results.push(
    await measureOp(port, 'Query', 'DynamoDB_20120810.Query', (i) => ({
      TableName: 'latency-bench',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: `read-key-${i}` } },
    })),
  );

  // UpdateItem
  console.error('Benchmarking UpdateItem...');
  results.push(
    await measureOp(port, 'UpdateItem', 'DynamoDB_20120810.UpdateItem', (i) => ({
      TableName: 'latency-bench',
      Key: {
        pk: { S: `read-key-${i}` },
        sk: { S: 'v1' },
      },
      UpdateExpression: 'SET #c = #c + :inc',
      ExpressionAttributeNames: { '#c': 'counter' },
      ExpressionAttributeValues: { ':inc': { N: '1' } },
    })),
  );

  // DeleteItem
  console.error('Benchmarking DeleteItem...');
  results.push(
    await measureOp(port, 'DeleteItem', 'DynamoDB_20120810.DeleteItem', (i) => ({
      TableName: 'latency-bench',
      Key: {
        pk: { S: `read-key-${i}` },
        sk: { S: 'v1' },
      },
    })),
  );

  await server.stop();

  // Output structured JSON to stdout
  const output = {
    benchmark: 'latency',
    timestamp: new Date().toISOString(),
    config: { warmupOps: WARMUP_OPS, measureOps: MEASURE_OPS },
    results,
  };
  console.log(JSON.stringify(output, null, 2));

  return output;
}

export { main as runLatencyBench };

main().catch((err) => {
  console.error('Latency benchmark failed:', err);
  process.exit(1);
});
