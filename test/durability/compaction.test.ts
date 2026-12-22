/**
 * DurableItemStore compaction. The crash tests build the directory a crash
 * would leave at each point of the switch, open it, write to it, and open it
 * again: the second start catches damage the first one failed to repair.
 */
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { spawn } from 'child_process';
import { createHash } from 'crypto';
import { cp, mkdir, mkdtemp, readFile, readdir, rm, stat, truncate, writeFile } from 'fs/promises';
import { tmpdir } from 'os';
import { join, resolve } from 'path';
import { DurableItemStore, type DurableItemStoreOptions } from '../../src/store/DurableItemStore';

const LOG_1 = 'mutations.wal';
const LOG_2 = 'mutations-000002.wal';
const SNAPSHOT = 'snapshot.jsonl';
const TMP = 'snapshot.jsonl.tmp';

let root: string;
let open: DurableItemStore[] = [];

const start = async (dir: string, options?: DurableItemStoreOptions): Promise<DurableItemStore> => {
  const store = new DurableItemStore(dir, options);
  open.push(store);
  await store.start();
  return store;
};
const item = (pk: string, grp: string) => ({ pk: { S: pk }, grp: { S: grp } });
const createTable = (store: DurableItemStore): Promise<void> => store.createTable({
  tableName: 't',
  hashKey: { name: 'pk', type: 'S' },
  gsis: [{ indexName: 'g', hashKey: { name: 'grp', type: 'S' }, projection: { type: 'ALL' } }],
});
const contents = async (store: DurableItemStore): Promise<unknown> => ({
  items: await store.scan('t'),
  x: (await store.queryGSI('t', 'g', { S: 'x' })).items,
  y: (await store.queryGSI('t', 'g', { S: 'y' })).items,
});
/** a and b in index x, c moved to y, d deleted. */
const EXPECTED = {
  items: [item('a', 'x'), item('b\u2028ü', 'x'), item('c', 'y')],
  x: [item('a', 'x'), item('b\u2028ü', 'x')],
  y: [item('c', 'y')],
};
const fill = async (store: DurableItemStore): Promise<void> => {
  await createTable(store);
  for (const pk of ['a', 'b\u2028ü', 'c', 'd']) await store.put('t', item(pk, 'x'));
  await store.put('t', item('c', 'y'));
  await store.delete('t', { pk: { S: 'd' } });
};

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), 'mns-compaction-'));
});
afterEach(async () => {
  for (const store of open) await store.stop();
  open = [];
  await rm(root, { recursive: true, force: true });
});

describe('DurableItemStore compaction', () => {
  it('replaces the log by a snapshot and loses nothing', async () => {
    let store = await start(root);
    await fill(store);
    await store.compact();
    expect((await readdir(root)).sort()).toEqual([LOG_2, SNAPSHOT]);
    expect((await stat(join(root, LOG_2))).size).toBe(0);
    expect(await contents(store)).toEqual(EXPECTED);
    await store.stop();

    store = await start(root);
    expect(await contents(store)).toEqual(EXPECTED);
    await store.put('t', item('e', 'y'));
    await store.compact();
    await store.stop();
    expect((await readdir(root)).sort()).toEqual(['mutations-000003.wal', SNAPSHOT]);
    expect(await (await start(root)).scan('t')).toHaveLength(4);
  });

  it('runs by itself, so disk use follows the data held', async () => {
    const store = await start(root, { compactAtRecords: 50, syncOnCommit: false });
    await createTable(store);
    await Promise.all(Array.from({ length: 2000 }, (_, i) => store.put('t', item(`k${i % 5}`, `v${i}`))));
    for (let i = 2000; i < 2200; i++) await store.put('t', item(`k${i % 5}`, `v${i}`));
    await store.stop();
    let bytes = 0;
    for (const file of await readdir(root)) bytes += (await stat(join(root, file))).size;
    expect(bytes).toBeLessThan(40_000); // 2200 records are about 700 KB
    expect(await (await start(root)).scan('t')).toEqual([0, 1, 2, 3, 4].map(i => item(`k${i}`, `v${2195 + i}`)));
  });

  it('runs at the byte limit too', async () => {
    const store = await start(root, { compactAtBytes: 10_000 });
    await createTable(store);
    for (let i = 0; i < 5; i++) await store.put('t', { ...item('a', 'x'), blob: { S: 'z'.repeat(5000) } });
    await store.stop();
    expect(await readdir(root)).toContain(SNAPSHOT);
  });

  it('keeps writes made while it runs, in the snapshot or in the log', async () => {
    const store = await start(root);
    await createTable(store);
    const writes = [];
    for (let i = 0; i < 100; i++) {
      writes.push(store.put('t', item(`k${i}`, 'x')));
      if (i % 25 === 10) writes.push(store.compact());
      if (i % 10 === 0) await new Promise(r => setImmediate(r));
    }
    await Promise.all(writes);
    await store.stop();
    expect(await (await start(root)).scan('t')).toHaveLength(100);
  });

  it('keeps the current log when the snapshot cannot be written', async () => {
    let store = await start(root);
    await fill(store);
    await mkdir(join(root, TMP)); // a directory in the way
    await expect(store.compact()).rejects.toThrow('EISDIR');
    await store.put('t', item('e', 'y'));
    await store.stop();
    await rm(join(root, TMP), { recursive: true });
    store = await start(root);
    expect(await store.scan('t')).toHaveLength(4);
  });

  it('opens a log too long for the WAL writer', async () => {
    let log = '';
    let lsn = 0;
    const add = (metadata: Record<string, unknown>): void => {
      const data = { entityId: 't', version: 1, timestamp: 0, operation: 'UPDATE', metadata, v: 1 };
      const checksum = createHash('sha256').update(JSON.stringify(data)).digest('hex');
      log += JSON.stringify({ logSequenceNumber: ++lsn, timestamp: 0, checksum, data, v: 1 }) + '\n';
    };
    add({ op: 'CREATE_TABLE', tableName: 't', schema: { tableName: 't', hashKey: { name: 'pk', type: 'S' } } });
    for (let i = 0; i < 200_000; i++) {
      add({ op: 'PUT', tableName: 't', key: `[{"S":"k${i % 10}"}]`, item: { pk: { S: `k${i % 10}` }, n: { N: `${i}` } } });
    }
    await writeFile(join(root, LOG_1), log);
    const store = await start(root, { compactAtRecords: 1e9, compactAtBytes: 1e12 });
    expect(await store.get('t', { pk: { S: 'k9' } })).toEqual({ pk: { S: 'k9' }, n: { N: '199999' } });
    expect(await readdir(root)).not.toContain(LOG_1);
  }, 30_000);
});

describe('DurableItemStore after a crash', () => {
  /** Directory contents before and after one compaction. */
  let before: string;
  let after: string;
  let work: string;
  beforeEach(async () => {
    [before, after, work] = ['before', 'after', 'work'].map(name => join(root, name));
    const store = await start(before);
    await fill(store);
    await store.stop();
    await cp(before, after, { recursive: true });
    const compacted = await start(after);
    await compacted.compact();
    await compacted.stop();
  });

  /** Open `work`, compare, write, compact or not, open again, compare. */
  const survives = async (expected: unknown = EXPECTED): Promise<void> => {
    let store = await start(work);
    expect(await contents(store)).toEqual(expected);
    expect((await readdir(work)).filter(f => f.startsWith('mutations'))).toHaveLength(1);
    expect(await readdir(work)).not.toContain(TMP);
    await store.put('t', item('new', 'z'));
    await store.stop();
    store = await start(work);
    expect(await store.get('t', { pk: { S: 'new' } })).toEqual(item('new', 'z'));
    await store.delete('t', { pk: { S: 'new' } });
    expect(await contents(store)).toEqual(expected);
    await store.compact();
    await store.stop();
    store = await start(work);
    expect(await contents(store)).toEqual(expected);
    await store.stop();
  };

  it('before the switch: a partly or fully written temporary snapshot and an empty new log', async () => {
    const snapshot = await readFile(join(after, SNAPSHOT));
    for (const length of [0, 1, Math.floor(snapshot.length / 2), snapshot.length - 1, snapshot.length]) {
      await rm(work, { recursive: true, force: true });
      await cp(before, work, { recursive: true });
      await writeFile(join(work, TMP), snapshot.subarray(0, length));
      await writeFile(join(work, LOG_2), '');
      await survives();
    }
  });

  it('before a later switch: the previous snapshot still names the log', async () => {
    const store = await start(after);
    await store.put('t', item('a', 'y'));
    await store.put('t', item('a', 'x'));
    await store.stop();
    await cp(after, work, { recursive: true });
    await writeFile(join(work, TMP), 'half a snap');
    await writeFile(join(work, 'mutations-000003.wal'), '');
    await survives();
  });

  it('after the switch: the old log is still there and must not be replayed', async () => {
    // Make the old log disagree with the snapshot, as it would after more writes.
    const store = await start(after);
    await store.put('t', item('e', 'y'));
    await store.stop();
    await cp(after, work, { recursive: true });
    await cp(join(before, LOG_1), join(work, LOG_1));
    await cp(join(before, LOG_1), join(work, `${LOG_1}.0001`));
    await survives({
      ...EXPECTED,
      items: [...EXPECTED.items, item('e', 'y')],
      y: [item('c', 'y'), item('e', 'y')],
    });
  });

  it('after the switch: the empty new log did not reach the disk', async () => {
    await cp(after, work, { recursive: true });
    await rm(join(work, LOG_2));
    await survives();
  });

  it('a torn last record, cut at every byte, with and without a snapshot', async () => {
    for (const [from, log] of [[before, LOG_1], [after, LOG_2]]) {
      const intact = (await stat(join(from, log))).size;
      const writer = await start(from);
      await writer.put('t', item('t\u00fcrn', 'x'));
      await writer.stop();
      const full = (await stat(join(from, log))).size;
      for (let size = intact; size < full - 1; size += size > full - 5 ? 1 : 29) {
        await rm(work, { recursive: true, force: true });
        await cp(from, work, { recursive: true });
        await truncate(join(work, log), size);
        await survives();
      }
      // Only the newline is missing: the record is whole, so it counts.
      await rm(work, { recursive: true, force: true });
      await cp(from, work, { recursive: true });
      await truncate(join(work, log), full - 1);
      let store = await start(work);
      await store.put('t', item('new', 'z'));
      await store.stop();
      store = await start(work);
      expect(await store.get('t', { pk: { S: 't\u00fcrn' } })).toBeDefined();
      expect(await store.get('t', { pk: { S: 'new' } })).toBeDefined();
    }
  }, 60_000);

  it('refuses a damaged snapshot instead of starting with missing data', async () => {
    const snapshot = await readFile(join(after, SNAPSHOT), 'utf8');
    const lines = snapshot.split('\n');
    for (const damaged of [
      '',
      snapshot.slice(0, 200),
      snapshot.replace('"a"', '"q"'),
      [...lines.slice(0, 2), ...lines.slice(3)].join('\n'),
      lines.slice(0, -2).join('\n') + '\n',
    ]) {
      await rm(work, { recursive: true, force: true });
      await cp(after, work, { recursive: true });
      await writeFile(join(work, SNAPSHOT), damaged);
      await expect(new DurableItemStore(work).start()).rejects.toThrow('is damaged');
    }
  });

  it('a failed append that left half a record does not swallow the next write', async () => {
    let store = await start(before);
    const wal = (store as any).walWriter;
    const spy = vi.spyOn(wal, 'append').mockImplementationOnce(async () => {
      await writeFile(join(before, LOG_1), '{"logSequ', { flag: 'a' });
      throw new Error('disk full');
    });
    const results = await Promise.allSettled([
      store.put('t', item('lost', 'z')),
      store.put('t', item('beside', 'z')),
    ]);
    expect(results[0].status).toBe('rejected');
    await store.put('t', item('next', 'z'));
    spy.mockRestore();
    await store.stop();
    store = await start(before);
    expect(await store.get('t', { pk: { S: 'lost' } })).toBeUndefined();
    expect(await store.get('t', { pk: { S: 'next' } })).toEqual(item('next', 'z'));
    // Acknowledged means kept, rejected means not there.
    expect((await store.get('t', { pk: { S: 'beside' } })) !== undefined).toBe(results[1].status === 'fulfilled');
  });
});

describe('DurableItemStore killed while compacting', () => {
  const repo = resolve(__dirname, '../..');
  const writer = join(__dirname, 'fixtures/compacting-writer.ts');

  /** Kill the writer after `ms` of writing; returns the last acknowledged number. */
  const runAndKill = (dir: string, first: number, ms: number): Promise<number> => new Promise((done, fail) => {
    const child = spawn(process.execPath, ['--import', 'tsx', writer, dir, String(first)], { cwd: repo });
    let last = first - 1;
    let stderr = '';
    let buffered = '';
    child.stderr.on('data', d => { stderr += d; });
    child.stdout.on('data', d => {
      if (last < first) setTimeout(() => child.kill('SIGKILL'), ms);
      const lines = (buffered + d).split('\n');
      buffered = lines.pop()!;
      if (lines.length > 0) last = Number(lines[lines.length - 1]);
    });
    child.on('exit', (_, signal) => (signal === 'SIGKILL' ? done(last) : fail(new Error(stderr))));
  });

  it('keeps every acknowledged write over many kills', async () => {
    let next = 0;
    for (let round = 0; round < 8; round++) {
      const last = await runAndKill(root, next, 20 + round * 13);
      const store = await start(root);
      for (let n = Math.max(0, last - 9); n <= last; n++) {
        const row = await store.get('t', { pk: { S: `k${n % 10}` } });
        expect(Number((row?.n as { N: string }).N), `write ${n}`).toBeGreaterThanOrEqual(n);
      }
      await store.stop();
      next = last + 2; // one more write may have been logged but not acknowledged
    }
    expect((await readdir(root)).sort().at(-1)).toBe(SNAPSHOT);
  }, 60_000);
});
