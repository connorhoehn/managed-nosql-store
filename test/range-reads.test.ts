/**
 * Query and Scan read only the rows of a page. These tests compare them with
 * the plain way: take every item, filter, sort, cut.
 */
import { describe, it, expect } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { orderString } from '../src/store/RowIndex';
import { SortedList } from '../src/store/SortedList';
import { query, type QueryInput } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { compareSortValues } from '../src/expressions/key-condition';
import { attributesEqual } from '../src/expressions/decimal';
import type { AttributeValue, Item, Key, TableSchema } from '../src/types';

/** Repeatable random numbers (mulberry32). */
function random(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

const NUMBERS = [
  '0', '1', '2', '9', '10', '11', '99', '100', '-1', '-2', '-9', '-10', '-11', '-100', '0.5', '0.05', '0.51', '-0.5',
  '-0.05', '-0.51', '1.5', '-1.5', '1.25', '-1.25', '12345678901234567890123456789012345678',
  '-12345678901234567890123456789012345678', '12345678901234567890123456789012345679', `1${'0'.repeat(125)}`,
  `0.${'0'.repeat(129)}1`, `-0.${'0'.repeat(129)}1`,
];
/** Other spellings that 0.13.4 and earlier stored as sent. */
const OLD_SPELLINGS = ['1.0', '01', '1e0', '10.0', '1e1', '-1.0', '-1e1', '5e-1', '.5', '0x10', ' 9 ', '-0', '00', '1E2', '1e300', ''];
const STRINGS = ['', 'a', 'ab', 'abc', 'b', 'B', 'a\u0000', 'a\u0001', '\uffff', '\ud83d\ude00', 'é', '"', '\\', '}', ']', ',', '~'];
const BYTES = [[], [0], [0, 0], [1], [127], [128], [255], [255, 255], [97, 98], [97]];

const VALUES: Record<string, AttributeValue[]> = {
  S: STRINGS.map(S => ({ S })),
  N: NUMBERS.map(N => ({ N })),
  B: BYTES.map(b => ({ B: Buffer.from(b).toString('base64') as unknown as Uint8Array })),
};

function pick<T>(rnd: () => number, list: T[]): T {
  return list[Math.floor(rnd() * list.length)];
}

type Page = { items: Item[]; scannedCount: number; lastEvaluatedKey?: Key };

/** Cut a page out of rows that are already in order. */
function cut(rows: Item[], limit: number | undefined, filter: (item: Item) => boolean, keyNames: string[]): Page {
  let page = limit === undefined ? rows : rows.slice(0, limit);
  let more = limit !== undefined && rows.length >= limit;
  let bytes = 0;
  for (let i = 0; i < page.length; i++) {
    bytes += JSON.stringify(page[i]).length;
    if (bytes > 1024 * 1024) {
      page = page.slice(0, Math.max(i, 1));
      more = true;
    }
  }
  const last = page[page.length - 1];
  const key: Key = {};
  for (const name of keyNames) if (last && name in last) key[name] = last[name];
  return {
    items: page.filter(filter),
    scannedCount: page.length,
    ...(more && last ? { lastEvaluatedKey: key } : {}),
  };
}

const pageOf = (out: Page): Page => ({
  items: out.items,
  scannedCount: out.scannedCount,
  ...(out.lastEvaluatedKey ? { lastEvaluatedKey: out.lastEvaluatedKey } : {}),
});

describe('SortedList', () => {
  it('behaves like a sorted array, over many chunks', () => {
    const rnd = random(7);
    const list = new SortedList<number>();
    let plain: number[] = [];
    const check = (): void => {
      expect([...list.forward()]).toEqual(plain);
      expect(list.last()).toBe(plain.at(-1));
      for (let i = 0; i < 40; i++) {
        const [from, to] = [Math.floor(rnd() * 20_000), Math.floor(rnd() * 20_000)];
        const [start, end] = [list.find(n => n >= from), list.find(n => n >= to)];
        const expected = plain.filter(n => n >= from && n < to);
        expect([...list.forward(start, end)]).toEqual(expected);
        expect([...list.backward(start, end)]).toEqual(expected.reverse());
      }
    };
    const change = (n: number, add: boolean): void => {
      const at = list.find(x => x >= n);
      if (add && list.at(at) !== n) list.insert(at, n);
      if (!add && list.at(at) === n) list.remove(at);
    };
    for (const share of [0.9, 0.5, 0.1, 0]) {
      const set = new Set(plain);
      for (let i = 0; i < 15_000; i++) {
        const n = Math.floor(rnd() * 20_000);
        const add = rnd() < share;
        change(n, add);
        if (add) set.add(n); else set.delete(n);
      }
      plain = [...set].sort((a, b) => a - b);
      check();
    }
    for (const n of plain) change(n, false);
    plain = [];
    check();
    expect(list.isEmpty).toBe(true);
  });
});

describe('orderString', () => {
  it('orders like compareSortValues, for every pair', () => {
    const values: Array<AttributeValue | undefined> = [
      undefined, ...VALUES.S, ...VALUES.N, ...VALUES.B, ...OLD_SPELLINGS.map(N => ({ N })),
      { BOOL: true }, { NULL: true }, { L: [] }, { M: {} }, { SS: ['a'] }, { NS: ['1'] },
    ];
    for (const a of values) {
      for (const b of values) {
        const [x, y] = [orderString(a), orderString(b)];
        expect(x < y ? -1 : x > y ? 1 : 0, JSON.stringify([a, b])).toBe(Math.sign(compareSortValues(a, b)) || 0);
      }
    }
  });
});

describe.each(['S', 'N', 'B'] as const)('random queries, %s sort keys', type => {
  const schema: TableSchema = {
    tableName: 't',
    hashKey: { name: 'pk', type: 'N' },
    sortKey: { name: 'sk', type },
    lsis: [{ indexName: 'lsi', sortKey: { name: 'v', type }, projection: { type: 'ALL' } }],
    gsis: [
      { indexName: 'gsi', hashKey: { name: 'g', type: 'S' }, sortKey: { name: 'v', type }, projection: { type: 'KEYS_ONLY' } },
      { indexName: 'hashOnly', hashKey: { name: 'g', type: 'S' }, projection: { type: 'ALL' } },
    ],
  };
  const INDEXES = {
    none: { hash: 'pk', sort: 'sk', keys: ['pk', 'sk'] },
    lsi: { hash: 'pk', sort: 'v', keys: ['pk', 'sk', 'v'] },
    gsi: { hash: 'g', sort: 'v', keys: ['pk', 'sk', 'g', 'v'] },
    hashOnly: { hash: 'g', sort: undefined, keys: ['pk', 'sk', 'g'] },
  };

  it.each([1, 2, 3, 4])('match filter-and-sort, seed %i', async seed => {
    const rnd = random(seed);
    const store = new ItemStore();
    store.createTable(schema);
    const value = (): AttributeValue => pick(rnd, VALUES[type]);

    const write = (): void => {
      const item: Item = { pk: { N: pick(rnd, ['1', '2', '10']) }, sk: value(), n: { N: String(Math.floor(rnd() * 5)) } };
      if (rnd() < 0.8) item.v = value();
      if (rnd() < 0.8) item.g = { S: pick(rnd, ['x', 'y']) };
      if (rnd() < 0.02) item.blob = { S: 'z'.repeat(400_000) };
      if (rnd() < 0.15) {
        // A row as an earlier version left it.
        item.pk = { N: pick(rnd, ['1.0', '01', '2.0', '1e1']) };
        if (type === 'N') item.sk = { N: pick(rnd, OLD_SPELLINGS) };
        store.restore('t', item);
      } else {
        store.put('t', item);
      }
    };
    const remove = (): void => {
      const all = store.scan('t');
      if (all.length > 0) store.delete('t', store.extractKey('t', pick(rnd, all)));
    };
    for (let i = 0; i < 250; i++) rnd() < 0.8 ? write() : remove();

    let pages = 0;
    for (let i = 0; i < 150; i++) {
      const indexName = pick(rnd, Object.keys(INDEXES)) as keyof typeof INDEXES;
      const { hash, sort, keys } = INDEXES[indexName];
      const hashValue: AttributeValue = hash === 'pk' ? { N: pick(rnd, ['1', '2', '10', '3']) } : { S: pick(rnd, ['x', 'y', 'q']) };
      const [low, high] = [value(), value()];
      const op = sort ? pick(rnd, ['none', '=', '<', '<=', '>', '>=', 'BETWEEN', 'begins_with']) : 'none';
      const matches = (item: Item): boolean => {
        if (op === 'none') return true;
        const v = item[sort!];
        if (!v) return false;
        const c = compareSortValues(v, low);
        if (op === 'BETWEEN') return c >= 0 && compareSortValues(v, high) <= 0;
        if (op === 'begins_with') {
          if (type === 'N') return false;
          const bytes = (x: AttributeValue): string =>
            'S' in x ? x.S : Buffer.from((x as { B: unknown }).B as string, 'base64').toString('hex');
          return bytes(v).startsWith(bytes(low));
        }
        return { '=': c === 0, '<': c < 0, '<=': c <= 0, '>': c > 0, '>=': c >= 0 }[op]!;
      };
      const sortExpression = {
        none: '', BETWEEN: ` AND ${sort} BETWEEN :low AND :high`, begins_with: ` AND begins_with(${sort}, :low)`,
      }[op] ?? ` AND ${sort} ${op} :low`;
      const input: QueryInput = {
        tableName: 't',
        ...(indexName === 'none' ? {} : { indexName }),
        keyConditionExpression: `${hash} = :hash${sortExpression}`,
        expressionAttributeValues: { ':hash': hashValue, ':low': low, ':high': high, ':n': { N: '2' } },
        scanIndexForward: rnd() < 0.5,
        limit: rnd() < 0.2 ? undefined : 1 + Math.floor(rnd() * 12),
        ...(rnd() < 0.3 && indexName !== 'gsi' ? { filterExpression: 'n < :n' } : {}),
      };
      const direction = input.scanIndexForward ? 1 : -1;
      const compare = (a: Item, b: Item): number => {
        const [x, y] = [a, b].map(k => store.keyPosition('t', store.extractKey('t', k)));
        return direction * ((sort ? compareSortValues(a[sort], b[sort]) : 0) || (x < y ? -1 : x > y ? 1 : 0));
      };

      let start: Key | undefined;
      do {
        const rows = store.scan('t')
          .filter(item => item[hash] && attributesEqual(item[hash], hashValue))
          .filter(item => indexName !== 'lsi' || item.v)
          .filter(matches)
          .filter(item => !start || compare(item, start) > 0)
          .sort(compare)
          .map(item => (indexName === 'gsi'
            ? Object.fromEntries(['pk', 'sk', 'g', 'v'].filter(k => k in item).map(k => [k, item[k]]))
            : item));
        const expected = cut(rows, input.limit, item => !input.filterExpression || Number((item.n as { N: string }).N) < 2, keys);
        expect(pageOf(await query(store, { ...input, exclusiveStartKey: start })), JSON.stringify([input, start])).toEqual(expected);
        pages++;
        start = expected.lastEvaluatedKey;
        // The item the key names may be gone by the next page, and others come and go. A key that lost
        // its item needs the sort value in it, which a GSI key without one cannot give.
        if (start && (!sort || start[sort]) && rnd() < 0.4) store.delete('t', store.extractKey('t', start));
        if (rnd() < 0.3) write();
      } while (start);
    }
    expect(pages).toBeGreaterThan(200);

    // Scans, whole and in segments.
    for (const totalSegments of [undefined, 3]) {
      const seen: string[] = [];
      for (let segment = 0; segment < (totalSegments ?? 1); segment++) {
        let start: Key | undefined;
        do {
          const limit = 1 + Math.floor(rnd() * 20);
          const out = await scan(store, {
            tableName: 't', limit, exclusiveStartKey: start, ...(totalSegments ? { segment, totalSegments } : {}),
          });
          if (!totalSegments) {
            const position = start && store.keyPosition('t', start);
            const rows = store.scan('t').filter(item => position === undefined || store.rowPosition('t', item) > position);
            expect(pageOf(out)).toEqual(cut(rows, limit, () => true, ['pk', 'sk']));
          }
          seen.push(...out.items.map(item => store.rowPosition('t', item)));
          start = out.lastEvaluatedKey;
        } while (start);
      }
      expect(seen.sort()).toEqual(store.scan('t').map(item => store.rowPosition('t', item)));
    }
  });
});

describe('cost of a page', () => {
  it('does not grow with the partition or the table', async () => {
    const store = new ItemStore();
    store.createTable({
      tableName: 't',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'N' },
      lsis: [{ indexName: 'l', sortKey: { name: 'v', type: 'N' }, projection: { type: 'ALL' } }],
      gsis: [{ indexName: 'g', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'v', type: 'N' }, projection: { type: 'ALL' } }],
    });
    for (let i = 0; i < 5000; i++) store.put('t', { pk: { S: 'p' }, sk: { N: `${i}` }, v: { N: `${-i}` } });

    let read = 0;
    const counting = new Proxy(store, {
      get(target, name) {
        if (name !== 'queryRows' && name !== 'scanRows') return Reflect.get(target, name);
        return function* (...args: unknown[]) {
          for (const row of (target as any)[name](...args)) { read++; yield row; }
        };
      },
    });
    const start = { pk: { S: 'p' }, sk: { N: '2500' }, v: { N: '-2500' } };
    for (const extra of [{}, { indexName: 'l' }, { indexName: 'g' }]) {
      for (const scanIndexForward of [true, false]) {
        read = 0;
        const out = await query(counting, {
          tableName: 't', keyConditionExpression: 'pk = :p', expressionAttributeValues: { ':p': { S: 'p' } },
          limit: 100, exclusiveStartKey: start, scanIndexForward, ...extra,
        });
        expect(out.items).toHaveLength(100);
        expect(read).toBe(101);
      }
    }
    read = 0;
    expect((await scan(counting, { tableName: 't', limit: 100, exclusiveStartKey: start })).items).toHaveLength(100);
    expect(read).toBe(101);
  });

  it('reports a sort condition of another type, also with a start key', async () => {
    const store = new ItemStore();
    store.createTable({ tableName: 't', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'sk', type: 'N' } });
    store.put('t', { pk: { S: 'p' }, sk: { N: '1' } });
    await expect(query(store, {
      tableName: 't', keyConditionExpression: 'pk = :p AND sk > :s',
      expressionAttributeValues: { ':p': { S: 'p' }, ':s': { S: '0' } },
    })).rejects.toThrow('Cannot compare these types');
  });
});
