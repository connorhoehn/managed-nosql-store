/**
 * TransactGetItems snapshot-isolation regression canary.
 *
 * The "snapshot" in TransactGetItems comes from a load-bearing invariant:
 * `ItemStore.get` is synchronous and `transactGetItems` contains no `await`
 * inside its read loop, so the Node.js event loop can't interleave a
 * concurrent writer between reads of item A and item B. The transaction
 * therefore sees a single, consistent point-in-time view of the store.
 *
 * This test pins that invariant. If someone makes `ItemStore.get` async
 * (or inserts an `await` mid-loop in `transactGetItems`), the writer can
 * land mid-transaction and we'll see torn reads — and this test will fail.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { transactGetItems, transactWriteItems } from '../src/operations/transact';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 't', hashKey: { name: 'pk', type: 'S' } });
  // Seed two items with the same generation tag.
  await putItem(store, { tableName: 't', item: { pk: { S: 'A' }, gen: { N: '0' } } });
  await putItem(store, { tableName: 't', item: { pk: { S: 'B' }, gen: { N: '0' } } });
});

describe('TransactGetItems snapshot isolation invariant', () => {
  it('reads of A and B in the same TransactGetItems observe the same generation', async () => {
    // Writer task: flip A and B together to a new generation every tick.
    let stop = false;
    const writer = (async () => {
      let g = 1;
      while (!stop) {
        transactWriteItems(store, {
          transactItems: [
            { Put: { tableName: 't', item: { pk: { S: 'A' }, gen: { N: String(g) } } } },
            { Put: { tableName: 't', item: { pk: { S: 'B' }, gen: { N: String(g) } } } },
          ],
        });
        g++;
        // Yield occasionally so the reader has chances to interleave (it can't,
        // but if the invariant ever breaks, the yield is what would expose it).
        if (g % 50 === 0) await new Promise(r => setImmediate(r));
      }
    })();

    // Reader: run TransactGetItems many times. Each call must see A.gen === B.gen.
    const torn: Array<{ a: string; b: string }> = [];
    for (let i = 0; i < 2000; i++) {
      const out = transactGetItems(store, {
        transactItems: [
          { tableName: 't', key: { pk: { S: 'A' } } },
          { tableName: 't', key: { pk: { S: 'B' } } },
        ],
      });
      const a = (out.responses[0].item?.gen as { N: string } | undefined)?.N ?? '?';
      const b = (out.responses[1].item?.gen as { N: string } | undefined)?.N ?? '?';
      if (a !== b) torn.push({ a, b });
      if (i % 100 === 0) await new Promise(r => setImmediate(r));
    }

    stop = true;
    await writer;
    expect(torn).toEqual([]);
  });

  it('canary: if ItemStore.get becomes async, snapshot isolation breaks', async () => {
    // Monkey-patch `get` to await a microtask before returning. This simulates
    // a future disk-backed / remote store. The transaction body should then
    // become interleavable and we expect torn reads.
    const realGet = store.get.bind(store);
    let monkeyHits = 0;
    (store as any).get = async function (...args: Parameters<typeof realGet>) {
      monkeyHits++;
      // Yield to the macrotask queue — this is what a disk-backed store
      // would do (e.g. `fs.readFile`). Microtask-only yields like
      // `Promise.resolve()` wouldn't expose the interleave, because the
      // writer's `setImmediate` is a macrotask and microtasks all drain
      // before the next macrotask.
      await new Promise(r => setImmediate(r));
      return realGet(...args);
    };

    // Simulate the future-broken transactGetItems: must `await` each get.
    async function asyncTransactGetItems(): Promise<{ a: string; b: string }> {
      const items = [
        { tableName: 't', key: { pk: { S: 'A' } } },
        { tableName: 't', key: { pk: { S: 'B' } } },
      ];
      const results: Array<{ N?: string }> = [];
      for (const req of items) {
        const item = await (store as any).get(req.tableName, req.key);
        results.push((item?.gen as { N: string }) ?? { N: '?' });
      }
      return { a: results[0].N ?? '?', b: results[1].N ?? '?' };
    }

    // Writer task: flip A and B together every iteration with a yield so the
    // async reader can land between the get(A) and get(B) awaits.
    let stop = false;
    const writer = (async () => {
      let g = 1;
      while (!stop) {
        transactWriteItems(store, {
          transactItems: [
            { Put: { tableName: 't', item: { pk: { S: 'A' }, gen: { N: String(g) } } } },
            { Put: { tableName: 't', item: { pk: { S: 'B' }, gen: { N: String(g) } } } },
          ],
        });
        g++;
        await new Promise(r => setImmediate(r));
      }
    })();

    let torn = 0;
    for (let i = 0; i < 200; i++) {
      const { a, b } = await asyncTransactGetItems();
      if (a !== b) torn++;
    }

    stop = true;
    await writer;

    // If `get` becomes async we MUST observe at least one torn read — that
    // proves the canary catches a real regression. If this assertion ever
    // starts failing because torn === 0, the test no longer proves anything
    // and should be tightened.
    expect(monkeyHits).toBeGreaterThan(0);
    expect(torn).toBeGreaterThan(0);
  });
});
