/** DurableItemStore: secondary indexes and their changes come back after a restart. */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mkdtemp, rm } from 'fs/promises';
import { tmpdir } from 'os';
import { join } from 'path';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import type { GSISchema, TableSchema } from '../../src/types';

const byGroup: GSISchema = { indexName: 'byGroup', hashKey: { name: 'grp', type: 'S' }, projection: { type: 'ALL' } };
const byOwner: GSISchema = {
  indexName: 'byOwner',
  hashKey: { name: 'owner', type: 'S' },
  projection: { type: 'KEYS_ONLY' },
};
const schema = (): TableSchema => ({ tableName: 't', hashKey: { name: 'pk', type: 'S' }, gsis: [{ ...byGroup }] });
const item = (pk: string, grp: string, owner?: string) => ({
  pk: { S: pk },
  grp: { S: grp },
  ...(owner ? { owner: { S: owner } } : {}),
});

describe('DurableItemStore index recovery', () => {
  let dir: string;
  let store: DurableItemStore;

  const restart = async (): Promise<void> => {
    await store.stop();
    store = new DurableItemStore(dir);
    await store.start();
  };
  const query = async (index: string, value: string) => (await store.queryGSI('t', index, { S: value })).items;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'index-recovery-'));
    store = new DurableItemStore(dir);
    await store.start();
    await store.createTable(schema());
  });
  afterEach(async () => {
    await store.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it('fills an index again: added, moved and deleted items', async () => {
    await store.put('t', item('a', 'x'));
    await store.put('t', item('b', 'x'));
    await store.put('t', item('c', 'x'));
    await store.put('t', item('b', 'y'));
    await store.delete('t', { pk: { S: 'c' } });

    await restart();
    expect(await query('byGroup', 'x')).toEqual([item('a', 'x')]);
    expect(await query('byGroup', 'y')).toEqual([item('b', 'y')]);
  });

  it('keeps an index that was added later, with the items written before it', async () => {
    await store.put('t', item('a', 'x', 'ann'));
    await store.put('t', item('b', 'x')); // no owner: not in the index
    await store.updateTable('t', { addGSIs: [{ ...byOwner }] });
    await store.put('t', item('c', 'x', 'ann'));
    const before = await query('byOwner', 'ann');
    expect(before).toHaveLength(2);

    await restart();
    expect(store.getSchema('t').gsis?.map(g => g.indexName)).toEqual(['byGroup', 'byOwner']);
    expect(await query('byOwner', 'ann')).toEqual(before);
  });

  it('does not bring back an index that was removed', async () => {
    await store.put('t', item('a', 'x'));
    await store.updateTable('t', { removeGSIs: ['byGroup'] });
    await store.put('t', { pk: { S: 'b' } });

    await restart();
    expect(store.getSchema('t').gsis).toEqual([]);
    await expect(query('byGroup', 'x')).rejects.toThrow('GSI not found');
    expect(await store.scan('t')).toHaveLength(2);
  });

  it('starts empty when a table is deleted and created again', async () => {
    await store.put('t', item('a', 'x'));
    await store.deleteTable('t');
    await store.createTable(schema());
    await store.put('t', item('b', 'x'));

    await restart();
    expect(await query('byGroup', 'x')).toEqual([item('b', 'x')]);
  });
});
