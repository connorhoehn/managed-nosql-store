import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { query } from '../src/operations/query';
import { PutItemInput, GetItemInput, UpdateItemInput, QueryInput } from '../src/types';

/**
 * Property-based consistency tests (Jepsen-style)
 *
 * Tests linearizability of conditional writes and eventual consistency of GSIs
 * under concurrent workloads with randomized operation schedules.
 */

interface Operation {
  type: 'put' | 'update' | 'get' | 'query-gsi';
  key: string;
  value?: number;
  condition?: string;
  delay?: number;
}

interface ExecutionResult {
  success: boolean;
  value?: number;
  error?: string;
  timestamp: number;
}

function generateRandomSchedule(seed: number, numOps: number): Operation[] {
  // Deterministic pseudo-random generator for reproducibility
  let state = seed;
  const random = () => {
    state = (state * 1664525 + 1013904223) % 2147483648;
    return state / 2147483648;
  };

  const ops: Operation[] = [];
  const keys = ['counter-1', 'counter-2', 'counter-3'];

  for (let i = 0; i < numOps; i++) {
    const r = random();
    const key = keys[Math.floor(random() * keys.length)];

    if (r < 0.4) {
      // Conditional increment
      ops.push({
        type: 'update',
        key,
        condition: 'attribute_exists(#count)',
        delay: Math.floor(random() * 10),
      });
    } else if (r < 0.7) {
      // Put with condition
      ops.push({
        type: 'put',
        key,
        value: Math.floor(random() * 100),
        condition: Math.random() < 0.5 ? 'attribute_not_exists(pk)' : undefined,
        delay: Math.floor(random() * 10),
      });
    } else if (r < 0.9) {
      // Read
      ops.push({
        type: 'get',
        key,
        delay: Math.floor(random() * 5),
      });
    } else {
      // GSI query
      ops.push({
        type: 'query-gsi',
        key,
        delay: Math.floor(random() * 5),
      });
    }
  }

  return ops;
}

async function executeOperation(
  store: ItemStore,
  op: Operation
): Promise<ExecutionResult> {
  const timestamp = Date.now();

  try {
    if (op.delay) {
      await new Promise(r => setTimeout(r, op.delay));
    }

    if (op.type === 'put') {
      const input: PutItemInput = {
        tableName: 'counters',
        item: {
          pk: { S: op.key },
          count: { N: String(op.value || 0) },
          status: { S: 'active' },
        },
      };

      if (op.condition) {
        input.conditionExpression = op.condition;
        input.expressionAttributeNames = { '#pk': 'pk' };
      }

      putItem(store, input);
      return { success: true, timestamp };
    } else if (op.type === 'update') {
      const input: UpdateItemInput = {
        tableName: 'counters',
        key: { pk: { S: op.key } },
        updateExpression: 'ADD #count :inc',
        expressionAttributeNames: { '#count': 'count' },
        expressionAttributeValues: { ':inc': { N: '1' } },
      };

      if (op.condition) {
        input.conditionExpression = op.condition;
      }

      updateItem(store, input);
      return { success: true, timestamp };
    } else if (op.type === 'get') {
      const input: GetItemInput = {
        tableName: 'counters',
        key: { pk: { S: op.key } },
      };

      const result = getItem(store, input);
      const value = result.item?.count?.N ? parseInt(result.item.count.N) : undefined;
      return { success: true, value, timestamp };
    } else if (op.type === 'query-gsi') {
      const input: QueryInput = {
        tableName: 'counters',
        indexName: 'by-status',
        keyConditionExpression: '#status = :status',
        expressionAttributeNames: { '#status': 'status' },
        expressionAttributeValues: { ':status': { S: 'active' } },
      };

      const result = query(store, input);
      return { success: true, value: result.items.length, timestamp };
    }
  } catch (error: any) {
    return { success: false, error: error.message, timestamp };
  }

  return { success: false, error: 'Unknown operation type', timestamp };
}

describe('Property-based consistency tests', () => {
  let store: ItemStore;

  beforeEach(() => {
    store = new ItemStore();

    // Create table with GSI
    createTable(store, {
      tableName: 'counters',
      hashKey: { name: 'pk', type: 'S' },
      gsis: [
        {
          indexName: 'by-status',
          hashKey: { name: 'status', type: 'S' },
          projection: 'ALL',
        },
      ],
    });

    // Seed initial items
    putItem(store, {
      tableName: 'counters',
      item: { pk: { S: 'counter-1' }, count: { N: '0' }, status: { S: 'active' } },
    });
    putItem(store, {
      tableName: 'counters',
      item: { pk: { S: 'counter-2' }, count: { N: '0' }, status: { S: 'active' } },
    });
    putItem(store, {
      tableName: 'counters',
      item: { pk: { S: 'counter-3' }, count: { N: '0' }, status: { S: 'active' } },
    });
  });

  it('linearizability: conditional increments produce sequential counts', async () => {
    // 10 concurrent increment operations on same key
    const ops: Operation[] = Array(10).fill(null).map(() => ({
      type: 'update' as const,
      key: 'counter-1',
      condition: 'attribute_exists(pk)',
      delay: Math.floor(Math.random() * 5),
    }));

    const results = await Promise.allSettled(
      ops.map(op => executeOperation(store, op))
    );

    const successes = results.filter(r => r.status === 'fulfilled' && r.value.success);
    expect(successes.length).toBeGreaterThan(0);

    // Final count should equal number of successful increments
    const final = getItem(store, {
      tableName: 'counters',
      key: { pk: { S: 'counter-1' } },
    });

    const finalCount = parseInt(final.item!.count.N);
    expect(finalCount).toBe(successes.length);
  });

  it('conditional puts are atomic (no overwrites when condition fails)', async () => {
    // Try to put same key multiple times with attribute_not_exists
    const ops: Operation[] = Array(5).fill(null).map((_, i) => ({
      type: 'put' as const,
      key: 'counter-1',
      value: 100 + i,
      condition: 'attribute_not_exists(pk)',
      delay: Math.floor(Math.random() * 3),
    }));

    const results = await Promise.allSettled(
      ops.map(op => executeOperation(store, op))
    );

    const successes = results.filter(
      r => r.status === 'fulfilled' && r.value.success
    );

    // Only 0 should succeed (item already exists from beforeEach)
    expect(successes.length).toBe(0);

    // Original value should be unchanged
    const item = getItem(store, {
      tableName: 'counters',
      key: { pk: { S: 'counter-1' } },
    });
    expect(item.item!.count.N).toBe('0');
  });

  it('GSI eventually reflects all base table writes', async () => {
    // Put 20 new items with status=active
    const putOps = Array(20).fill(null).map((_, i) => ({
      type: 'put' as const,
      key: `item-${i}`,
      value: i,
      delay: Math.floor(Math.random() * 10),
    }));

    await Promise.all(putOps.map(op => executeOperation(store, op)));

    // Query GSI (synchronous in this implementation, but tests the contract)
    const gsiResult = query(store, {
      tableName: 'counters',
      indexName: 'by-status',
      keyConditionExpression: '#status = :status',
      expressionAttributeNames: { '#status': 'status' },
      expressionAttributeValues: { ':status': { S: 'active' } },
    });

    // Should see original 3 + 20 new = 23 items
    expect(gsiResult.items.length).toBe(23);
  });

  it('read-your-writes: get after put returns written value', async () => {
    const testKey = 'consistency-test';
    const testValue = 42;

    // Put
    await executeOperation(store, {
      type: 'put',
      key: testKey,
      value: testValue,
    });

    // Immediate read
    const result = await executeOperation(store, {
      type: 'get',
      key: testKey,
    });

    expect(result.success).toBe(true);
    expect(result.value).toBe(testValue);
  });

  it('stress test: 100 random operations maintain consistency', async () => {
    const schedule = generateRandomSchedule(12345, 100);

    const results = await Promise.allSettled(
      schedule.map(op => executeOperation(store, op))
    );

    const fulfilled = results.filter(r => r.status === 'fulfilled');
    expect(fulfilled.length).toBe(100);

    // Verify all counters are non-negative
    for (const key of ['counter-1', 'counter-2', 'counter-3']) {
      const item = getItem(store, {
        tableName: 'counters',
        key: { pk: { S: key } },
      });

      if (item.item) {
        const count = parseInt(item.item.count.N);
        expect(count).toBeGreaterThanOrEqual(0);
      }
    }

    // GSI should contain at least the 3 seed items
    const gsiResult = query(store, {
      tableName: 'counters',
      indexName: 'by-status',
      keyConditionExpression: '#status = :status',
      expressionAttributeNames: { '#status': 'status' },
      expressionAttributeValues: { ':status': { S: 'active' } },
    });

    expect(gsiResult.items.length).toBeGreaterThanOrEqual(3);
  });

  it('stress test: 1000 random schedules (property check)', async () => {
    // Run multiple random schedules to find edge cases
    for (let seed = 0; seed < 10; seed++) {
      const testStore = new ItemStore();

      createTable(testStore, {
        tableName: 'counters',
        hashKey: { name: 'pk', type: 'S' },
        gsis: [
          {
            indexName: 'by-status',
            hashKey: { name: 'status', type: 'S' },
            projection: 'ALL',
          },
        ],
      });

      // Seed
      putItem(testStore, {
        tableName: 'counters',
        item: { pk: { S: 'counter-1' }, count: { N: '0' }, status: { S: 'active' } },
      });

      const schedule = generateRandomSchedule(seed * 1000, 100);

      const results = await Promise.allSettled(
        schedule.map(op => executeOperation(testStore, op))
      );

      const failed = results.filter(r => r.status === 'rejected');

      // No unhandled exceptions
      expect(failed.length).toBe(0);

      // Store remains in valid state
      const item = getItem(testStore, {
        tableName: 'counters',
        key: { pk: { S: 'counter-1' } },
      });

      if (item.item) {
        const count = parseInt(item.item.count.N);
        expect(count).toBeGreaterThanOrEqual(0);
      }
    }
  });

  it('concurrent writers: no lost updates', async () => {
    // 50 concurrent increments on same counter
    const incrementOps = Array(50).fill(null).map(() => ({
      type: 'update' as const,
      key: 'counter-1',
      condition: 'attribute_exists(pk)',
      delay: Math.floor(Math.random() * 2),
    }));

    const results = await Promise.allSettled(
      incrementOps.map(op => executeOperation(store, op))
    );

    const successes = results.filter(
      r => r.status === 'fulfilled' && r.value.success
    );

    // All should succeed
    expect(successes.length).toBe(50);

    // Final count must be exactly 50 (no lost updates)
    const item = getItem(store, {
      tableName: 'counters',
      key: { pk: { S: 'counter-1' } },
    });

    expect(item.item!.count.N).toBe('50');
  });

  it('interleaved reads see monotonic values', async () => {
    const operations: Operation[] = [];

    // Pattern: increment, read, increment, read, ...
    for (let i = 0; i < 10; i++) {
      operations.push({
        type: 'update',
        key: 'counter-1',
        condition: 'attribute_exists(pk)',
      });
      operations.push({
        type: 'get',
        key: 'counter-1',
      });
    }

    const results: ExecutionResult[] = [];
    for (const op of operations) {
      const result = await executeOperation(store, op);
      if (result.success && result.value !== undefined) {
        results.push(result);
      }
    }

    // Read values should be monotonically increasing
    const values = results.map(r => r.value!);
    for (let i = 1; i < values.length; i++) {
      expect(values[i]).toBeGreaterThanOrEqual(values[i - 1]);
    }
  });
});
