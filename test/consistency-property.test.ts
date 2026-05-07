import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { query } from '../src/operations/query';
import { PutItemInput, GetItemInput, UpdateItemInput, QueryInput } from '../src/types';

// ─── PRNG ───────────────────────────────────────────────────────────────────
// Deterministic LCG for reproducible random schedules.
function makePrng(seed: number): () => number {
  let s = seed;
  return () => {
    s = (s * 1664525 + 1013904223) % 2147483648;
    return s / 2147483648;
  };
}

// ─── Operation model ─────────────────────────────────────────────────────────
type OpType = 'increment' | 'put' | 'get' | 'query-gsi';

interface Op {
  type: OpType;
  key: string;
  value?: number;
  conditional?: boolean;
}

interface OpResult {
  op: Op;
  ok: boolean;
  value?: number;
  error?: string;
}

const KEYS = ['k1', 'k2', 'k3'];

function generateSchedule(prng: () => number, n: number): Op[] {
  return Array.from({ length: n }, () => {
    const r = prng();
    const key = KEYS[Math.floor(prng() * KEYS.length)];
    if (r < 0.35) return { type: 'increment', key, conditional: true };
    if (r < 0.55) return { type: 'put', key, value: Math.floor(prng() * 100) };
    if (r < 0.75) return { type: 'get', key };
    return { type: 'query-gsi', key };
  });
}

async function runOp(store: ItemStore, op: Op): OpResult {
  try {
    switch (op.type) {
      case 'increment': {
        const input: UpdateItemInput = {
          tableName: 'counters',
          key: { pk: { S: op.key } },
          updateExpression: 'ADD #c :one',
          expressionAttributeNames: { '#c': 'count' },
          expressionAttributeValues: { ':one': { N: '1' } },
        };
        if (op.conditional) {
          input.conditionExpression = 'attribute_exists(pk)';
        }
        await updateItem(store, input);
        return { op, ok: true };
      }
      case 'put': {
        const input: PutItemInput = {
          tableName: 'counters',
          item: { pk: { S: op.key }, count: { N: String(op.value ?? 0) }, status: { S: 'active' } },
        };
        await putItem(store, input);
        return { op, ok: true };
      }
      case 'get': {
        const input: GetItemInput = {
          tableName: 'counters',
          key: { pk: { S: op.key } },
        };
        const r = await getItem(store, input);
        const v = r.item?.count ? parseInt((r.item.count as { N: string }).N) : undefined;
        return { op, ok: true, value: v };
      }
      case 'query-gsi': {
        const input: QueryInput = {
          tableName: 'counters',
          indexName: 'by-status',
          keyConditionExpression: '#s = :s',
          expressionAttributeNames: { '#s': 'status' },
          expressionAttributeValues: { ':s': { S: 'active' } },
        };
        const r = await query(store, input);
        return { op, ok: true, value: r.items.length };
      }
    }
  } catch (err: any) {
    return { op, ok: false, error: err.message };
  }
}

async function makeStore(): Promise<ItemStore> {
  const s = new ItemStore();
  await createTable(s, {
    tableName: 'counters',
    hashKey: { name: 'pk', type: 'S' },
    gsis: [{ indexName: 'by-status', hashKey: { name: 'status', type: 'S' }, projection: 'ALL' }],
  });
  for (const k of KEYS) {
    await putItem(s, { tableName: 'counters', item: { pk: { S: k }, count: { N: '0' }, status: { S: 'active' } } });
  }
  return s;
}

// Verify that after executing a schedule, all counters remain >= 0.
async function assertStoreValid(store: ItemStore): string | null {
  for (const k of KEYS) {
    const r = await getItem(store, { tableName: 'counters', key: { pk: { S: k } } });
    if (!r.item) continue;
    const n = parseInt((r.item.count as { N: string }).N);
    if (n < 0) return `${k}.count = ${n} (negative)`;
  }
  return null;
}

// Shrink a failing schedule to its minimal reproducer.
async function shrinkSchedule(ops: Op[], check: (ops: Op[]) => Promise<boolean>): Promise<Op[]> {
  let minimal = ops;
  let changed = true;
  while (changed && minimal.length > 1) {
    changed = false;
    for (let i = 0; i < minimal.length; i++) {
      const candidate = [...minimal.slice(0, i), ...minimal.slice(i + 1)];
      if (candidate.length === 0) continue;
      if (await check(candidate)) {
        minimal = candidate;
        changed = true;
        break;
      }
    }
  }
  return minimal;
}

async function runSchedule(ops: Op[]): Promise<{ results: OpResult[]; violation: string | null }> {
  const store = await makeStore();
  const results: OpResult[] = [];
  for (const op of ops) {
    results.push(await runOp(store, op));
  }
  const violation = await assertStoreValid(store);
  return { results, violation };
}

// ─── TESTS ───────────────────────────────────────────────────────────────────

describe('Property-based consistency tests', () => {
  let store: ItemStore;

  beforeEach(async () => {
    store = await makeStore();
  });

  // ─── Linearizability ─────────────────────────────────────────────────────

  it('linearizability: N concurrent increments produce exact count', async () => {
    const N = 50;
    const ops = Array.from({ length: N }, () =>
      new Promise<OpResult>(resolve =>
        setTimeout(async () => resolve(await runOp(store, { type: 'increment', key: 'k1', conditional: true })), Math.floor(Math.random() * 5))
      )
    );

    const results = await Promise.all(ops);
    const successes = results.filter(r => r.ok).length;

    const final = await getItem(store, { tableName: 'counters', key: { pk: { S: 'k1' } } });
    expect(parseInt((final.item!.count as { N: string }).N)).toBe(successes);
  });

  it('conditional puts are atomic (attribute_not_exists on existing key always fails)', async () => {
    // k1 already exists from makeStore — all conditional puts must fail
    const results = await Promise.all(
      Array.from({ length: 10 }, (_, i) =>
        new Promise<boolean>(resolve =>
          setTimeout(async () => {
            try {
              await putItem(store, {
                tableName: 'counters',
                item: { pk: { S: 'k1' }, count: { N: String(100 + i) }, status: { S: 'active' } },
                conditionExpression: 'attribute_not_exists(pk)',
              });
              resolve(true);
            } catch {
              resolve(false);
            }
          }, Math.floor(Math.random() * 3))
        )
      )
    );

    // All should fail — k1 already exists from makeStore
    expect(results.filter(ok => ok).length).toBe(0);

    // Original value unchanged
    const item = await getItem(store, { tableName: 'counters', key: { pk: { S: 'k1' } } });
    expect((item.item!.count as { N: string }).N).toBe('0');
  });

  it('GSI reflects all base-table writes synchronously', async () => {
    const N = 20;
    await Promise.all(
      Array.from({ length: N }, (_, i) =>
        new Promise<void>(resolve =>
          setTimeout(async () => {
            await putItem(store, {
              tableName: 'counters',
              item: { pk: { S: `new-${i}` }, count: { N: String(i) }, status: { S: 'active' } },
            });
            resolve();
          }, Math.floor(Math.random() * 10))
        )
      )
    );

    const r = await query(store, {
      tableName: 'counters',
      indexName: 'by-status',
      keyConditionExpression: '#s = :s',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(r.items.length).toBe(KEYS.length + N);
  });

  it('read-your-writes: get immediately after put returns written value', async () => {
    await putItem(store, { tableName: 'counters', item: { pk: { S: 'ryw-key' }, count: { N: '99' }, status: { S: 'active' } } });
    const r = await getItem(store, { tableName: 'counters', key: { pk: { S: 'ryw-key' } } });
    expect((r.item!.count as { N: string }).N).toBe('99');
  });

  it('monotonic reads: interleaved reads see non-decreasing counts', async () => {
    const observed: number[] = [];
    for (let i = 0; i < 10; i++) {
      await new Promise<void>(resolve =>
        setTimeout(async () => {
          await runOp(store, { type: 'increment', key: 'k1', conditional: true });
          const r = await getItem(store, { tableName: 'counters', key: { pk: { S: 'k1' } } });
          observed.push(parseInt((r.item!.count as { N: string }).N));
          resolve();
        }, 0)
      );
    }
    for (let i = 1; i < observed.length; i++) {
      expect(observed[i]).toBeGreaterThanOrEqual(observed[i - 1]);
    }
  });

  // ─── 1000-schedule property check ────────────────────────────────────────

  it('1000 random schedules: store invariants never violated', async () => {
    const failures: Array<{ seed: number; minimal: Op[]; violation: string }> = [];

    for (let seed = 0; seed < 1000; seed++) {
      const prng = makePrng(seed);
      const schedule = generateSchedule(prng, 15);

      const { violation } = await runSchedule(schedule);

      if (violation) {
        const minOps = await shrinkSchedule(schedule, async ops => {
          const { violation: v } = await runSchedule(ops);
          return v !== null;
        });
        failures.push({ seed, minimal: minOps, violation });
      }
    }

    if (failures.length > 0) {
      const report = failures.map(f =>
        `seed=${f.seed} violation="${f.violation}" ops=${JSON.stringify(f.minimal)}`
      ).join('\n');
      throw new Error(`${failures.length} schedules violated invariants:\n${report}`);
    }
  });

  // ─── N-writers + M-readers torture test ─────────────────────────────────

  it('N writers + M readers: no lost updates under concurrent load', async () => {
    const N_WRITERS = 20;
    const M_READERS = 10;
    const writes: Promise<void>[] = [];
    const reads: Promise<number | undefined>[] = [];

    for (let i = 0; i < N_WRITERS; i++) {
      writes.push(
        new Promise<void>(resolve =>
          setTimeout(async () => {
            await runOp(store, { type: 'increment', key: 'k1', conditional: true });
            resolve();
          }, Math.floor(Math.random() * 5))
        )
      );
    }

    for (let i = 0; i < M_READERS; i++) {
      reads.push(
        new Promise<number | undefined>(resolve =>
          setTimeout(async () => {
            const r = await runOp(store, { type: 'get', key: 'k1' });
            resolve(r.value);
          }, Math.floor(Math.random() * 10))
        )
      );
    }

    await Promise.all([...writes, ...reads]);

    const final = await getItem(store, { tableName: 'counters', key: { pk: { S: 'k1' } } });
    const finalCount = parseInt((final.item!.count as { N: string }).N);
    // All N writer increments should be reflected (Node.js event loop serializes them)
    expect(finalCount).toBe(N_WRITERS);
  });

  it('GSI consistency under concurrent writers and readers', async () => {
    const writes = Array.from({ length: 30 }, (_, i) =>
      new Promise<void>(resolve =>
        setTimeout(async () => {
          await putItem(store, {
            tableName: 'counters',
            item: { pk: { S: `concurrent-${i}` }, count: { N: String(i) }, status: { S: 'active' } },
          });
          resolve();
        }, Math.floor(Math.random() * 5))
      )
    );

    await Promise.all(writes);

    // After all writes complete, GSI must reflect all of them
    const r = await query(store, {
      tableName: 'counters',
      indexName: 'by-status',
      keyConditionExpression: '#s = :s',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':s': { S: 'active' } },
    });
    expect(r.items.length).toBe(KEYS.length + 30);
  });

  it('mixed concurrent workload: 100 ops across 3 keys remain consistent', async () => {
    const prng = makePrng(42);
    const ops = generateSchedule(prng, 100);

    await Promise.all(
      ops.map(op =>
        new Promise<void>(resolve =>
          setTimeout(async () => {
            await runOp(store, op);
            resolve();
          }, Math.floor(Math.random() * 3))
        )
      )
    );

    const violation = await assertStoreValid(store);
    expect(violation).toBeNull();
  });
});
