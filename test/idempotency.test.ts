import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import {
  transactWriteItems,
  transactWriteItemsAsync,
} from '../src/operations/transact';
import {
  IdempotencyCache,
  DEFAULT_IDEMPOTENCY_MAX_ENTRIES,
} from '../src/operations/idempotency';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'counters', hashKey: { name: 'id', type: 'S' } });
  await putItem(store, {
    tableName: 'counters',
    item: { id: { S: 'c1' }, n: { N: '0' } },
  });
});

async function readCounter(id: string): Promise<number> {
  const item = (await getItem(store, { tableName: 'counters', key: { id: { S: id } } })).item;
  if (!item) throw new Error(`counter ${id} missing`);
  return Number((item['n'] as { N: string }).N);
}

function incrementCounterTxn(id: string, by: number) {
  return {
    Update: {
      tableName: 'counters',
      key: { id: { S: id } },
      updateExpression: 'SET n = n + :v',
      expressionAttributeValues: { ':v': { N: String(by) } },
    },
  } as const;
}

describe('TransactWriteItems idempotency (sync)', () => {
  it('same ClientRequestToken replayed → counter incremented exactly once', async () => {
    const cache = new IdempotencyCache();
    const token = 'tok-1';

    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 5)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 5)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 5)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });

    expect(await readCounter('c1')).toBe(5);
  });

  it('different tokens → independent applies', async () => {
    const cache = new IdempotencyCache();
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 3)],
      clientRequestToken: 'a',
      idempotencyCache: cache,
    });
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 4)],
      clientRequestToken: 'b',
      idempotencyCache: cache,
    });
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 5)],
      clientRequestToken: 'c',
      idempotencyCache: cache,
    });
    expect(await readCounter('c1')).toBe(12);
  });

  it('omitted ClientRequestToken disables dedup (unchanged legacy behaviour)', async () => {
    await transactWriteItems(store, { transactItems: [incrementCounterTxn('c1', 1)] });
    await transactWriteItems(store, { transactItems: [incrementCounterTxn('c1', 1)] });
    await transactWriteItems(store, { transactItems: [incrementCounterTxn('c1', 1)] });
    expect(await readCounter('c1')).toBe(3);
  });

  it('token expires after window → next call applies fresh', async () => {
    let now = 1_000_000;
    const cache = new IdempotencyCache({ windowMs: 1000, now: () => now });
    const token = 'expiring';

    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 7)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });
    expect(await readCounter('c1')).toBe(7);

    // Same token within window → no-op replay.
    now += 500;
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 7)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });
    expect(await readCounter('c1')).toBe(7);

    // Window elapsed → fresh apply.
    now += 1500;
    await transactWriteItems(store, {
      transactItems: [incrementCounterTxn('c1', 7)],
      clientRequestToken: token,
      idempotencyCache: cache,
    });
    expect(await readCounter('c1')).toBe(14);
  });

  it('cached error is replayed (failed transactions are also idempotent)', async () => {
    const cache = new IdempotencyCache();
    await putItem(store, { tableName: 'counters', item: { id: { S: 'guard' }, n: { N: '0' } } });

    const failingInput = {
      transactItems: [
        {
          ConditionCheck: {
            tableName: 'counters',
            key: { id: { S: 'guard' } },
            conditionExpression: 'n > :hi',
            expressionAttributeValues: { ':hi': { N: '999' } },
          },
        },
      ],
      clientRequestToken: 'fail-tok',
      idempotencyCache: cache,
    };

    await expect(async () => await transactWriteItems(store, failingInput)).rejects.toThrow();
    // Replay should re-throw the same outcome without re-evaluating.
    await expect(async () => await transactWriteItems(store, failingInput)).rejects.toThrow();
  });
});

describe('TransactWriteItems idempotency (async + concurrent coalescing)', () => {
  it('concurrent retries with same token → exactly one apply', async () => {
    const cache = new IdempotencyCache();
    let executions = 0;

    // Wrap the async path with a counter by routing through a custom store
    // proxy: count put calls to verify single-apply.
    const originalPut = store.put.bind(store);
    store.put = (table, item) => {
      executions++;
      return originalPut(table, item);
    };

    const token = 'concurrent-tok';
    const inputFactory = () => ({
      transactItems: [
        {
          Put: {
            tableName: 'counters',
            item: { id: { S: 'c1' }, n: { N: '99' } },
          },
        },
      ],
      clientRequestToken: token,
      idempotencyCache: cache,
    });

    const promises = await Promise.all([
      transactWriteItemsAsync(store, inputFactory()),
      transactWriteItemsAsync(store, inputFactory()),
      transactWriteItemsAsync(store, inputFactory()),
      transactWriteItemsAsync(store, inputFactory()),
      transactWriteItemsAsync(store, inputFactory()),
    ]);

    expect(promises).toHaveLength(5);
    expect(executions).toBe(1);
    expect(await readCounter('c1')).toBe(99);
  });

  it('concurrent calls with different tokens → all apply independently', async () => {
    const cache = new IdempotencyCache();
    let executions = 0;
    const originalUpdate = store.put.bind(store);
    store.put = (table, item) => {
      executions++;
      return originalUpdate(table, item);
    };

    await Promise.all([
      transactWriteItemsAsync(store, {
        transactItems: [incrementCounterTxn('c1', 1)],
        clientRequestToken: 'x1',
        idempotencyCache: cache,
      }),
      transactWriteItemsAsync(store, {
        transactItems: [incrementCounterTxn('c1', 2)],
        clientRequestToken: 'x2',
        idempotencyCache: cache,
      }),
      transactWriteItemsAsync(store, {
        transactItems: [incrementCounterTxn('c1', 4)],
        clientRequestToken: 'x3',
        idempotencyCache: cache,
      }),
    ]);

    expect(executions).toBe(3);
    expect(await readCounter('c1')).toBe(7);
  });

  it('async replay after completion returns cached result without re-apply', async () => {
    const cache = new IdempotencyCache();
    let executions = 0;
    const originalPut = store.put.bind(store);
    store.put = (table, item) => {
      executions++;
      return originalPut(table, item);
    };

    const input = {
      transactItems: [
        {
          Put: {
            tableName: 'counters',
            item: { id: { S: 'c1' }, n: { N: '42' } },
          },
        },
      ],
      clientRequestToken: 'replay-tok',
      idempotencyCache: cache,
    };

    await transactWriteItemsAsync(store, input);
    await transactWriteItemsAsync(store, input);
    await transactWriteItemsAsync(store, input);
    expect(executions).toBe(1);
    expect(await readCounter('c1')).toBe(42);
  });
});

describe('IdempotencyCache LRU eviction', () => {
  it('respects maxEntries cap by evicting oldest entry', () => {
    const cache = new IdempotencyCache({ maxEntries: 3 });
    cache.runSync('a', () => 'A');
    cache.runSync('b', () => 'B');
    cache.runSync('c', () => 'C');
    expect(cache.size()).toBe(3);

    cache.runSync('d', () => 'D'); // evicts 'a'
    expect(cache.size()).toBe(3);
    expect(cache.getCompleted('a')).toEqual({ hit: false });
    expect(cache.getCompleted('b')).toEqual({ hit: true, result: 'B' });
    expect(cache.getCompleted('c')).toEqual({ hit: true, result: 'C' });
    expect(cache.getCompleted('d')).toEqual({ hit: true, result: 'D' });
  });

  it('LRU touch on read keeps hot entries alive', () => {
    const cache = new IdempotencyCache({ maxEntries: 3 });
    cache.runSync('a', () => 'A');
    cache.runSync('b', () => 'B');
    cache.runSync('c', () => 'C');

    // Touch 'a' to make it most-recent.
    expect(cache.getCompleted('a')).toEqual({ hit: true, result: 'A' });

    cache.runSync('d', () => 'D'); // should evict 'b' now (oldest after touch)
    expect(cache.getCompleted('a')).toEqual({ hit: true, result: 'A' });
    expect(cache.getCompleted('b')).toEqual({ hit: false });
    expect(cache.getCompleted('c')).toEqual({ hit: true, result: 'C' });
    expect(cache.getCompleted('d')).toEqual({ hit: true, result: 'D' });
  });

  it('writes 10001 tokens, oldest is evicted', () => {
    const cache = new IdempotencyCache({ maxEntries: DEFAULT_IDEMPOTENCY_MAX_ENTRIES });
    for (let i = 0; i < DEFAULT_IDEMPOTENCY_MAX_ENTRIES; i++) {
      cache.runSync(`tok-${i}`, () => i);
    }
    expect(cache.size()).toBe(DEFAULT_IDEMPOTENCY_MAX_ENTRIES);

    // One more pushes us over the cap → oldest (tok-0) is evicted.
    // NOTE: we don't read tok-0 first; reading would refresh LRU and protect it.
    cache.runSync(`tok-${DEFAULT_IDEMPOTENCY_MAX_ENTRIES}`, () => DEFAULT_IDEMPOTENCY_MAX_ENTRIES);
    expect(cache.size()).toBe(DEFAULT_IDEMPOTENCY_MAX_ENTRIES);
    expect(cache.getCompleted('tok-0')).toEqual({ hit: false });
    // tok-1 should still be present (it's now the oldest).
    expect(cache.getCompleted('tok-1')).toEqual({ hit: true, result: 1 });
    expect(cache.getCompleted(`tok-${DEFAULT_IDEMPOTENCY_MAX_ENTRIES}`)).toEqual({
      hit: true,
      result: DEFAULT_IDEMPOTENCY_MAX_ENTRIES,
    });
  });

  it('expired entries are pruned proactively on insert', () => {
    let now = 0;
    const cache = new IdempotencyCache({ windowMs: 100, maxEntries: 1000, now: () => now });
    cache.runSync('old1', () => 1);
    cache.runSync('old2', () => 2);
    expect(cache.size()).toBe(2);

    now = 500; // both 'old' entries expire
    cache.runSync('fresh', () => 3);
    // Pruning happens on insert; only 'fresh' remains.
    expect(cache.size()).toBe(1);
    expect(cache.getCompleted('old1')).toEqual({ hit: false });
    expect(cache.getCompleted('old2')).toEqual({ hit: false });
    expect(cache.getCompleted('fresh')).toEqual({ hit: true, result: 3 });
  });
});

describe('IdempotencyCache async coalescing internals', () => {
  it('two concurrent run() calls share the same Promise', async () => {
    const cache = new IdempotencyCache();
    let calls = 0;
    let resolveFn: ((v: string) => void) | undefined;
    const blocker = new Promise<string>((resolve) => {
      resolveFn = resolve;
    });

    const p1 = cache.run('coalesce', async () => {
      calls++;
      return blocker;
    });
    const p2 = cache.run('coalesce', async () => {
      calls++;
      return 'should-not-run';
    });

    expect(calls).toBe(1);
    resolveFn!('ok');
    const [r1, r2] = await Promise.all([p1, p2]);
    expect(r1).toBe('ok');
    expect(r2).toBe('ok');
    expect(calls).toBe(1);
  });

  it('after in-flight resolves, completed cache satisfies subsequent calls', async () => {
    const cache = new IdempotencyCache();
    let calls = 0;
    const fn = async () => {
      calls++;
      return 'value';
    };
    await cache.run('done', fn);
    await cache.run('done', fn);
    await cache.run('done', fn);
    expect(calls).toBe(1);
  });
});
