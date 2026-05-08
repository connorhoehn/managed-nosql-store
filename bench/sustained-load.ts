#!/usr/bin/env tsx
/**
 * Sustained load memory stability benchmark for managed-nosql-store
 *
 * Runs a mixed read/write workload (70% reads, 30% writes) for 30 seconds.
 * Samples process.memoryUsage() every second.
 *
 * Reports:
 *   - Initial heapUsed
 *   - Peak heapUsed
 *   - Final heapUsed
 *   - Growth rate (MB/sec)
 *   - Memory timeline summary
 *
 * Usage:
 *   npx tsx bench/sustained-load.ts
 */
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

interface MemorySample {
  elapsedSec: number;
  heapUsedMB: number;
  rssMB: number;
}

interface SustainedLoadResult {
  durationSec: number;
  totalOps: number;
  readOps: number;
  writeOps: number;
  opsPerSec: number;
  initialHeapMB: number;
  peakHeapMB: number;
  finalHeapMB: number;
  growthRateMBPerSec: number;
  timeline: MemorySample[];
}

const DURATION_SEC = 30;
const READ_RATIO = 0.7;

function makeRequest(port: number, target: string, body: object): Promise<void> {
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
        res.on('data', () => {}); // drain
        res.on('end', () => resolve());
      },
    );
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

async function main() {
  const server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const port = (server.server.address() as any).port as number;

  // Create test table
  await makeRequest(port, 'DynamoDB_20120810.CreateTable', {
    TableName: 'sustained-bench',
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

  // Seed initial data for reads
  const SEED_COUNT = 1000;
  console.error('Seeding initial data...');
  for (let i = 0; i < SEED_COUNT; i++) {
    await makeRequest(port, 'DynamoDB_20120810.PutItem', {
      TableName: 'sustained-bench',
      Item: {
        pk: { S: `key-${i}` },
        sk: { S: 'v1' },
        data: { S: `seed-value-${i}` },
        counter: { N: '0' },
      },
    });
  }

  console.error(`Running sustained load for ${DURATION_SEC} seconds (${READ_RATIO * 100}% reads, ${(1 - READ_RATIO) * 100}% writes)...`);

  const timeline: MemorySample[] = [];
  let totalOps = 0;
  let readOps = 0;
  let writeOps = 0;
  let writeCounter = SEED_COUNT;

  // Take initial memory sample
  const initialMem = process.memoryUsage();
  const initialHeapMB = initialMem.heapUsed / (1024 * 1024);

  const startTime = process.hrtime.bigint();
  const endTime = startTime + BigInt(DURATION_SEC) * 1_000_000_000n;

  // Start memory sampling interval
  let lastSampleSec = 0;
  const sampleMemory = (): void => {
    const elapsedNs = Number(process.hrtime.bigint() - startTime);
    const elapsedSec = Math.round(elapsedNs / 1e9);
    if (elapsedSec > lastSampleSec) {
      lastSampleSec = elapsedSec;
      const mem = process.memoryUsage();
      timeline.push({
        elapsedSec,
        heapUsedMB: Math.round((mem.heapUsed / (1024 * 1024)) * 100) / 100,
        rssMB: Math.round((mem.rss / (1024 * 1024)) * 100) / 100,
      });
    }
  };

  // Run workload
  while (process.hrtime.bigint() < endTime) {
    const isRead = Math.random() < READ_RATIO;

    if (isRead) {
      const keyIdx = Math.floor(Math.random() * Math.min(writeCounter, SEED_COUNT + writeCounter));
      await makeRequest(port, 'DynamoDB_20120810.GetItem', {
        TableName: 'sustained-bench',
        Key: {
          pk: { S: `key-${keyIdx % (SEED_COUNT + writeOps)}` },
          sk: { S: 'v1' },
        },
      });
      readOps++;
    } else {
      await makeRequest(port, 'DynamoDB_20120810.PutItem', {
        TableName: 'sustained-bench',
        Item: {
          pk: { S: `key-${writeCounter}` },
          sk: { S: 'v1' },
          data: { S: `sustained-value-${writeCounter}` },
          ts: { N: String(Date.now()) },
        },
      });
      writeCounter++;
      writeOps++;
    }

    totalOps++;
    sampleMemory();
  }

  // Final memory sample
  const finalMem = process.memoryUsage();
  const finalHeapMB = finalMem.heapUsed / (1024 * 1024);
  const peakHeapMB = Math.max(initialHeapMB, finalHeapMB, ...timeline.map((s) => s.heapUsedMB));

  const actualDurationNs = Number(process.hrtime.bigint() - startTime);
  const actualDurationSec = actualDurationNs / 1e9;

  const growthRateMBPerSec = (finalHeapMB - initialHeapMB) / actualDurationSec;

  await server.stop();

  const result: SustainedLoadResult = {
    durationSec: Math.round(actualDurationSec),
    totalOps,
    readOps,
    writeOps,
    opsPerSec: Math.round(totalOps / actualDurationSec),
    initialHeapMB: Math.round(initialHeapMB * 100) / 100,
    peakHeapMB: Math.round(peakHeapMB * 100) / 100,
    finalHeapMB: Math.round(finalHeapMB * 100) / 100,
    growthRateMBPerSec: Math.round(growthRateMBPerSec * 1000) / 1000,
    timeline,
  };

  const output = {
    benchmark: 'sustained-load',
    timestamp: new Date().toISOString(),
    config: { durationSec: DURATION_SEC, readRatio: READ_RATIO },
    results: result,
  };
  console.log(JSON.stringify(output, null, 2));

  return output;
}

export { main as runSustainedLoadBench };

main().catch((err) => {
  console.error('Sustained load benchmark failed:', err);
  process.exit(1);
});
