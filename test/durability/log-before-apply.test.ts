/** DurableItemStore: a write that could not be logged must not be readable. */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mkdtemp, rm } from 'fs/promises';
import { tmpdir } from 'os';
import { join } from 'path';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import type { TableSchema } from '../../src/types';

const schema: TableSchema = {
  tableName: 't',
  hashKey: { name: 'pk', type: 'S' },
  gsis: [{ indexName: 'g', hashKey: { name: 'grp', type: 'S' }, projection: { type: 'ALL' } }],
};
const item = (v: string) => ({ pk: { S: 'a' }, grp: { S: v } });

describe('DurableItemStore logs before it applies', () => {
  let dir: string;
  let store: DurableItemStore;
  const failNextAppend = (): void => {
    const wal = (store as any).walWriter;
    const append = wal.append.bind(wal);
    wal.append = async () => { wal.append = append; throw new Error('disk full'); };
  };

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'log-before-apply-'));
    store = new DurableItemStore(dir);
    await store.start();
    await store.createTable(schema);
  });
  afterEach(async () => {
    await store.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it('hides a failed put and keeps the item of a failed delete', async () => {
    failNextAppend();
    await expect(store.put('t', item('x'))).rejects.toThrow('disk full');
    expect(await store.get('t', { pk: { S: 'a' } })).toBeUndefined();
    expect((await store.queryGSI('t', 'g', { S: 'x' })).items).toEqual([]);

    await store.put('t', item('x'));
    failNextAppend();
    await expect(store.delete('t', { pk: { S: 'a' } })).rejects.toThrow('disk full');
    expect(await store.get('t', { pk: { S: 'a' } })).toEqual(item('x'));
  });

  it('does not create a table that was not logged', async () => {
    failNextAppend();
    await expect(store.createTable({ ...schema, tableName: 'u' })).rejects.toThrow('disk full');
    expect(store.listTables()).toEqual(['t']);
  });

  it('writes nothing for an item without the index key', async () => {
    await expect(store.put('t', { pk: { S: 'a' } })).rejects.toThrow('Missing hash key');
    expect(await store.get('t', { pk: { S: 'a' } })).toBeUndefined();
  });

  it('leaves one index entry after concurrent puts of one item, and the same item after a restart', async () => {
    await Promise.all(Array.from({ length: 10 }, (_, i) => store.put('t', item(`x${i}`))));
    let entries = 0;
    for (let i = 0; i < 10; i++) entries += (await store.queryGSI('t', 'g', { S: `x${i}` })).items.length;
    expect(entries).toBe(1);
    const last = await store.get('t', { pk: { S: 'a' } });
    expect(last).toEqual(item('x9'));

    await store.stop();
    store = new DurableItemStore(dir);
    await store.start();
    expect(await store.get('t', { pk: { S: 'a' } })).toEqual(last);
  });
});
