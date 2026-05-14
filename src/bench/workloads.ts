/**
 * workloads.ts — workload registry for the benchmark harness.
 *
 * A WorkloadFn receives a bound `call` helper that fires a single DDB op
 * and returns the HTTP status. Each invocation of the WorkloadFn runs one
 * logical operation (the harness calls it concurrently to reach the desired
 * concurrency level).
 *
 * Table setup:
 *   - All workloads use tableName "bench_table" with hash key "pk" (S).
 *   - Seeded workloads pre-populate the table before the timed window.
 *   - The harness calls `setup()` once before the warm-up phase.
 */

import http from 'http';
import { performance } from 'node:perf_hooks';

export type DdbCall = (target: string, body: object) => Promise<{ status: number; latencyMs: number }>;

export interface WorkloadFn {
  /** Called once before warm-up. Must create the table and seed data. */
  setup: (call: DdbCall, tableSize: number) => Promise<void>;
  /** Called repeatedly during bench. Returns op name (for stats bucketing). */
  run: (call: DdbCall, tableSize: number) => Promise<string>;
}

export const TABLE_NAME = 'bench_table';

/** Create a single call helper bound to the given base URL. */
export function makeDdbCall(baseUrl: string): DdbCall {
  return (target: string, body: object): Promise<{ status: number; latencyMs: number }> => {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const url = new URL(baseUrl);
      const options: http.RequestOptions = {
        hostname: url.hostname,
        port: parseInt(url.port, 10),
        path: '/',
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(payload),
        },
      };
      const t0 = performance.now();
      const req = http.request(options, (res) => {
        // Drain response body — must consume to free socket.
        res.resume();
        res.on('end', () => {
          resolve({ status: res.statusCode ?? 0, latencyMs: performance.now() - t0 });
        });
      });
      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  };
}

/** Generate a random key in the seeded key space [0, tableSize). */
function randKey(tableSize: number): string {
  return `key-${Math.floor(Math.random() * tableSize)}`;
}

/** Seed the table with `tableSize` items in parallel batches. */
async function seedTable(call: DdbCall, tableSize: number): Promise<void> {
  // Create table first.
  await call('CreateTable', {
    TableName: TABLE_NAME,
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  });

  // BatchWriteItem: max 25 items per call.
  const BATCH = 25;
  const batches = Math.ceil(tableSize / BATCH);

  // Use moderate concurrency so we don't overwhelm the server during setup.
  const SETUP_CONCURRENCY = 16;
  let batchIdx = 0;

  const worker = async (): Promise<void> => {
    while (batchIdx < batches) {
      const myBatch = batchIdx++;
      const start = myBatch * BATCH;
      const end = Math.min(start + BATCH, tableSize);
      const requests = [];
      for (let i = start; i < end; i++) {
        requests.push({
          PutRequest: {
            Item: {
              pk: { S: `key-${i}` },
              val: { S: `value-${i}` },
              n: { N: String(i) },
            },
          },
        });
      }
      await call('BatchWriteItem', { RequestItems: { [TABLE_NAME]: requests } });
    }
  };

  const workers = Array.from({ length: Math.min(SETUP_CONCURRENCY, batches) }, worker);
  await Promise.all(workers);
}

// ─── Workload: mixed ─────────────────────────────────────────────────────────
// 60% GetItem, 30% PutItem, 10% Query against seeded table.

const mixed: WorkloadFn = {
  async setup(call, tableSize) {
    await seedTable(call, tableSize);
  },
  async run(call, tableSize): Promise<string> {
    const roll = Math.random();
    if (roll < 0.6) {
      // GetItem
      await call('GetItem', {
        TableName: TABLE_NAME,
        Key: { pk: { S: randKey(tableSize) } },
      });
      return 'GetItem';
    } else if (roll < 0.9) {
      // PutItem
      const k = randKey(tableSize);
      await call('PutItem', {
        TableName: TABLE_NAME,
        Item: { pk: { S: k }, val: { S: `bench-${Date.now()}` } },
      });
      return 'PutItem';
    } else {
      // Query (uses ExpressionAttributeValues)
      await call('Query', {
        TableName: TABLE_NAME,
        KeyConditionExpression: 'pk = :pk',
        ExpressionAttributeValues: { ':pk': { S: randKey(tableSize) } },
        Limit: 1,
      });
      return 'Query';
    }
  },
};

// ─── Workload: write-heavy ────────────────────────────────────────────────────
// 100% PutItem against a fresh (empty) table.

const writeHeavy: WorkloadFn = {
  async setup(call) {
    // No pre-seeding — write-heavy creates a fresh empty table.
    await call('CreateTable', {
      TableName: TABLE_NAME,
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
  },
  async run(call): Promise<string> {
    // Each write uses a random UUID-ish key to avoid hot-partition effects.
    const k = `key-${Math.random().toString(36).slice(2)}`;
    await call('PutItem', {
      TableName: TABLE_NAME,
      Item: { pk: { S: k }, ts: { N: String(Date.now()) } },
    });
    return 'PutItem';
  },
};

// ─── Workload: read-heavy ─────────────────────────────────────────────────────
// 100% GetItem against seeded table.

const readHeavy: WorkloadFn = {
  async setup(call, tableSize) {
    await seedTable(call, tableSize);
  },
  async run(call, tableSize): Promise<string> {
    await call('GetItem', {
      TableName: TABLE_NAME,
      Key: { pk: { S: randKey(tableSize) } },
    });
    return 'GetItem';
  },
};

export const WORKLOADS: Record<string, WorkloadFn> = {
  mixed,
  'write-heavy': writeHeavy,
  'read-heavy': readHeavy,
};
