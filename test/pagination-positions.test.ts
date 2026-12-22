/**
 * Query and Scan resume after a position: keys that tie in an index, items
 * deleted between pages, parallel segments.
 */
import { describe, it, expect } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { query, type QueryInput } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import type { Item, Key } from '../src/types';

const S = (name: string) => ({ name, type: 'S' as const });

function makeStore(): ItemStore {
  const store = new ItemStore();
  store.createTable({
    tableName: 't',
    hashKey: S('pk'),
    sortKey: S('sk'),
    gsis: [
      { indexName: 'byGroup', hashKey: S('grp'), projection: { type: 'KEYS_ONLY' } },
      { indexName: 'byStatus', hashKey: S('grp'), sortKey: S('status'), projection: { type: 'ALL' } },
    ],
    lsis: [{ indexName: 'byDate', sortKey: S('date'), projection: { type: 'ALL' } }],
  } as any);
  return store;
}

const row = (i: number): Item => ({
  pk: { S: 'p' }, sk: { S: `s${i}` }, grp: { S: 'g' }, status: { S: 'open' }, date: { S: 'today' },
});

async function pages(store: ItemStore, input: Omit<QueryInput, 'tableName'>, between?: (page: Item[]) => void): Promise<string[]> {
  const seen: string[] = [];
  let start: Key | undefined;
  for (let n = 0; n < 50; n++) {
    const out = await query(store, { tableName: 't', ...input, exclusiveStartKey: start });
    seen.push(...out.items.map(i => (i.sk as { S: string }).S));
    if (!out.lastEvaluatedKey) return seen;
    between?.(out.items);
    start = out.lastEvaluatedKey;
  }
  throw new Error('pagination does not end');
}

const byIndex = (indexName: string, scanIndexForward = true) => ({
  indexName, scanIndexForward, limit: 2,
  keyConditionExpression: indexName === 'byDate' ? 'pk = :h' : 'grp = :h',
  expressionAttributeValues: { ':h': { S: indexName === 'byDate' ? 'p' : 'g' } },
});

describe('paging through an index', () => {
  const all = ['s0', 's1', 's2', 's3', 's4'];
  for (const indexName of ['byGroup', 'byStatus', 'byDate']) {
    for (const forward of [true, false]) {
      it(`returns every tied item once: ${indexName}, ${forward ? 'forward' : 'backward'}`, async () => {
        const store = makeStore();
        for (let i = 0; i < 5; i++) store.put('t', row(i));
        expect(await pages(store, byIndex(indexName, forward))).toEqual(forward ? all : [...all].reverse());
      });
    }

    it(`continues when the items of a page are deleted: ${indexName}`, async () => {
      const store = makeStore();
      for (let i = 0; i < 5; i++) store.put('t', row(i));
      const seen = await pages(store, byIndex(indexName), page => {
        for (const i of page) store.delete('t', { pk: i.pk, sk: i.sk });
      });
      expect(seen).toEqual(all);
    });
  }

  it('accepts an LSI key without the index sort value, as earlier versions made it', async () => {
    const store = makeStore();
    for (let i = 0; i < 5; i++) store.put('t', row(i));
    const out = await query(store, {
      tableName: 't', ...byIndex('byDate'), exclusiveStartKey: { pk: { S: 'p' }, sk: { S: 's1' } },
    });
    expect(out.items.map(i => i.sk)).toEqual([{ S: 's2' }, { S: 's3' }]);
  });
});

describe('start key as a position', () => {
  it('Query continues after a deleted item', async () => {
    const store = makeStore();
    for (let i = 0; i < 10; i++) store.put('t', row(i));
    const input = { tableName: 't', keyConditionExpression: 'pk = :p', expressionAttributeValues: { ':p': { S: 'p' } } };
    const first = await query(store, { ...input, limit: 5 });
    store.delete('t', { pk: { S: 'p' }, sk: { S: 's4' } });
    const rest = await query(store, { ...input, exclusiveStartKey: first.lastEvaluatedKey });
    expect(rest.items.map(i => i.sk)).toEqual([5, 6, 7, 8, 9].map(i => ({ S: `s${i}` })));
  });

  it('Scan continues after a deleted item, whatever the order of the key attributes', async () => {
    const store = makeStore();
    for (let i = 0; i < 10; i++) store.put('t', row(i));
    const first = await scan(store, { tableName: 't', limit: 5 });
    for (const i of first.items) store.delete('t', { pk: i.pk, sk: i.sk });
    const { pk, sk } = first.lastEvaluatedKey!;
    const rest = await scan(store, { tableName: 't', exclusiveStartKey: { sk, pk } });
    expect(rest.items.map(i => i.sk)).toEqual([5, 6, 7, 8, 9].map(i => ({ S: `s${i}` })));
  });

  it('rejects a start key without the table key', async () => {
    const store = makeStore();
    await expect(scan(store, { tableName: 't', exclusiveStartKey: { pk: { S: 'p' } } }))
      .rejects.toThrow('starting key is invalid');
  });
});

describe('parallel scan', () => {
  it('returns each surviving item once while items are deleted between pages', async () => {
    const store = makeStore();
    for (let i = 100; i < 200; i++) store.put('t', row(i));
    const seen: string[] = [];
    const starts: Array<Key | undefined> = [undefined, undefined];
    const done = [false, false];
    let deleted = 100;
    const gone: string[] = [];
    while (!done[0] || !done[1]) {
      for (const segment of [0, 1]) {
        if (done[segment]) continue;
        const out = await scan(store, {
          tableName: 't', segment, totalSegments: 2, limit: 10, exclusiveStartKey: starts[segment],
        });
        seen.push(...out.items.map(i => (i.sk as { S: string }).S));
        starts[segment] = out.lastEvaluatedKey;
        done[segment] = !out.lastEvaluatedKey;
        const sk = `s${deleted++}`;
        gone.push(sk);
        store.delete('t', { pk: { S: 'p' }, sk: { S: sk } });
      }
    }
    expect(new Set(seen).size).toBe(seen.length);
    const surviving = Array.from({ length: 100 }, (_, i) => `s${100 + i}`).filter(k => !gone.includes(k));
    expect(surviving.filter(k => !seen.includes(k))).toEqual([]);
  });

  it('spreads items over the segments', async () => {
    const store = makeStore();
    for (let i = 0; i < 1000; i++) store.put('t', row(i));
    for (const totalSegments of [2, 4, 7]) {
      for (let segment = 0; segment < totalSegments; segment++) {
        const { count } = await scan(store, { tableName: 't', segment, totalSegments });
        expect(count).toBeGreaterThan(1000 / totalSegments / 2);
      }
    }
  });
});
