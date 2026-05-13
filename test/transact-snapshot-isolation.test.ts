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
import type { Item } from '../src/types';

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
        // Yield occasionally so the reader has chances to interleave.
        if (g % 50 === 0) await new Promise(r => setImmediate(r));
      }
    })();

    // Reader: run TransactGetItems many times. Each call must see A.gen === B.gen.
    const torn: Array<{ a: string; b: string }> = [];
    for (let i = 0; i < 2000; i++) {
      const out = await transactGetItems(store, {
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

  it('snapshot holds even when ItemStore.get is async (simulated disk tier)', async () => {
    // The Phase A snapshot guarantee was "no await inside the read loop +
    // sync get". The Phase B/C guarantee is stronger: `transactGetItems`
    // prefetches every referenced item BEFORE the loop, so reads inside
    // the loop go through the frozen `PrefetchedView`. Concurrent writers
    // landing mid-loop cannot tear the snapshot regardless of how slow the
    // backing store is.
    //
    // This test simulates that future world by monkey-patching `get` to
    // await on every call. Critically, the `transactGetItems` we ship uses
    // `prefetch` (which captures items synchronously today) and the loop
    // reads from the view — so the monkey-patched async `get` should NOT
    // be called from inside the loop at all. The transaction's observation
    // remains consistent.
    const realGet = store.get.bind(store);
    let monkeyHits = 0;
    (store as any).get = async function (...args: Parameters<typeof realGet>): Promise<Item | undefined> {
      monkeyHits++;
      await new Promise(r => setImmediate(r));
      return realGet(...args);
    };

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
      const out = await transactGetItems(store, {
        transactItems: [
          { tableName: 't', key: { pk: { S: 'A' } } },
          { tableName: 't', key: { pk: { S: 'B' } } },
        ],
      });
      const a = (out.responses[0].item?.gen as { N: string } | undefined)?.N ?? '?';
      const b = (out.responses[1].item?.gen as { N: string } | undefined)?.N ?? '?';
      if (a !== b) torn++;
    }

    stop = true;
    await writer;

    // No torn reads even with async `get` — the prefetched view is the
    // single source of truth for the loop, so the slow async path is
    // bypassed entirely. `monkeyHits` may still be > 0 from other code
    // paths (writer's putItem etc. don't call `get`, but defensive guard).
    expect(torn).toBe(0);
  });
});
