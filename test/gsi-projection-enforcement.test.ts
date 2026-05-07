/**
 * GSI / LSI projection enforcement tests (parity gap #4 from
 * `docs/parity-assessment-2026-05-06.md`).
 *
 * DynamoDB contract: a query against a secondary index can only return
 * attributes that are physically projected onto that index. The projection
 * type (`KEYS_ONLY`, `INCLUDE`, `ALL`) determines what's copied. Non-
 * projected attributes are NOT reachable through the index — you cannot get
 * base-table attributes "for free" via a GSI Query.
 *
 * For GSI we enforce this at WRITE time in `ItemStore.put` via
 * `projectForGSI` (mirroring real DDB). For LSI we enforce it at READ time
 * in `query.ts` because LSIs share the base table's physical storage. This
 * file is a regression suite covering all three projection types on both
 * GSI and LSI.
 *
 * The shadow-vnl divergence (`shadow-vnl.jsonl:1`) showed our prior
 * read-path leaking `aiSummary` and `version` from an `INCLUDE`-projected
 * GSI. The "leak" cases below pin that contract.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { query } from '../src/operations/query';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

describe('GSI projection enforcement', () => {
  describe('Projection.Type = ALL', () => {
    beforeEach(async () => {
      await createTable(store, {
        tableName: 'tbl-all',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'gsi1',
          hashKey: { name: 'gsiHk', type: 'S' },
          sortKey: { name: 'gsiSk', type: 'S' },
          projection: 'ALL',
        }],
      });
      await putItem(store, {
        tableName: 'tbl-all',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' },
          gsiHk: { S: 'g1' }, gsiSk: { S: 'gs1' },
          name: { S: 'Alice' }, age: { N: '30' },
          aiSummary: { S: 'autogen summary' }, version: { N: '7' },
        },
      });
    });

    it('returns ALL attributes including base-only fields', async () => {
      const out = await query(store, {
        tableName: 'tbl-all',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
      });
      expect(out.items).toHaveLength(1);
      const got = out.items[0];
      expect(got.pk).toEqual({ S: 'p1' });
      expect(got.sk).toEqual({ S: 's1' });
      expect(got.gsiHk).toEqual({ S: 'g1' });
      expect(got.gsiSk).toEqual({ S: 'gs1' });
      expect(got.name).toEqual({ S: 'Alice' });
      expect(got.age).toEqual({ N: '30' });
      expect(got.aiSummary).toEqual({ S: 'autogen summary' });
      expect(got.version).toEqual({ N: '7' });
    });
  });

  describe('Projection.Type = KEYS_ONLY', () => {
    beforeEach(async () => {
      await createTable(store, {
        tableName: 'tbl-keys',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'gsi1',
          hashKey: { name: 'gsiHk', type: 'S' },
          sortKey: { name: 'gsiSk', type: 'S' },
          projection: 'KEYS_ONLY',
        }],
      });
      await putItem(store, {
        tableName: 'tbl-keys',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' },
          gsiHk: { S: 'g1' }, gsiSk: { S: 'gs1' },
          name: { S: 'Alice' }, age: { N: '30' },
          aiSummary: { S: 'autogen summary' }, version: { N: '7' },
        },
      });
    });

    it('returns ONLY base-table keys + GSI keys', async () => {
      const out = await query(store, {
        tableName: 'tbl-keys',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
      });
      expect(out.items).toHaveLength(1);
      const got = out.items[0];
      // Allowed:
      expect(got.pk).toEqual({ S: 'p1' });
      expect(got.sk).toEqual({ S: 's1' });
      expect(got.gsiHk).toEqual({ S: 'g1' });
      expect(got.gsiSk).toEqual({ S: 'gs1' });
      // Disallowed: any non-key attribute, even ones a buggy implementation
      // might leak through "for free":
      expect(got.name).toBeUndefined();
      expect(got.age).toBeUndefined();
      expect(got.aiSummary).toBeUndefined();
      expect(got.version).toBeUndefined();
      // Hard regression: response is exactly the four keys, no extras.
      expect(Object.keys(got).sort()).toEqual(['gsiHk', 'gsiSk', 'pk', 'sk']);
    });
  });

  describe('Projection.Type = INCLUDE', () => {
    beforeEach(async () => {
      await createTable(store, {
        tableName: 'tbl-include',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'gsi1',
          hashKey: { name: 'gsiHk', type: 'S' },
          sortKey: { name: 'gsiSk', type: 'S' },
          projection: { INCLUDE: ['name'] },
        }],
      });
      await putItem(store, {
        tableName: 'tbl-include',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' },
          gsiHk: { S: 'g1' }, gsiSk: { S: 'gs1' },
          name: { S: 'Alice' }, age: { N: '30' },
          aiSummary: { S: 'autogen summary' }, version: { N: '7' },
        },
      });
    });

    it('shadow-vnl regression: returns ONLY pk, sk, gsiHk, gsiSk, name', async () => {
      const out = await query(store, {
        tableName: 'tbl-include',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
      });
      expect(out.items).toHaveLength(1);
      const got = out.items[0];
      // Allowed:
      expect(got.pk).toEqual({ S: 'p1' });
      expect(got.sk).toEqual({ S: 's1' });
      expect(got.gsiHk).toEqual({ S: 'g1' });
      expect(got.gsiSk).toEqual({ S: 'gs1' });
      expect(got.name).toEqual({ S: 'Alice' });
      // Disallowed: not in NonKeyAttributes
      expect(got.age).toBeUndefined();
      // The exact regression from `shadow-vnl.jsonl:1`:
      expect(got.aiSummary).toBeUndefined();
      expect(got.version).toBeUndefined();
      // Hard regression: response set is exactly five attributes.
      expect(Object.keys(got).sort()).toEqual(
        ['gsiHk', 'gsiSk', 'name', 'pk', 'sk']
      );
    });

    it('UpdateItem on a non-projected attribute does not leak it through GSI', async () => {
      // Adding/changing `aiSummary` (not in INCLUDE list) must not surface it
      // when the item is read back through the GSI — this is the exact
      // shadow-vnl pattern.
      await updateItem(store, {
        tableName: 'tbl-include',
        key: { pk: { S: 'p1' }, sk: { S: 's1' } },
        updateExpression: 'SET aiSummary = :s, version = :v',
        expressionAttributeValues: {
          ':s': { S: 'updated summary' },
          ':v': { N: '8' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-include',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
      });
      const got = out.items[0];
      expect(got.aiSummary).toBeUndefined();
      expect(got.version).toBeUndefined();
      expect(got.name).toEqual({ S: 'Alice' });
    });

    it('ProjectionExpression on Query further filters within the projected set', async () => {
      const out = await query(store, {
        tableName: 'tbl-include',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
        projectionExpression: 'pk, #n',
        expressionAttributeNames: { '#n': 'name' },
      });
      const got = out.items[0];
      expect(Object.keys(got).sort()).toEqual(['name', 'pk']);
    });

    it('ProjectionExpression for a non-projected attribute returns nothing for it', async () => {
      // `aiSummary` is NOT in INCLUDE; even if the client asks for it via
      // ProjectionExpression, it cannot be returned from the index.
      const out = await query(store, {
        tableName: 'tbl-include',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
        projectionExpression: 'pk, aiSummary',
      });
      const got = out.items[0];
      expect(got.aiSummary).toBeUndefined();
      expect(got.pk).toEqual({ S: 'p1' });
      // Only `pk` survives — `aiSummary` was filtered out by the index
      // projection BEFORE the ProjectionExpression even saw it.
      expect(Object.keys(got)).toEqual(['pk']);
    });
  });

  describe('GSI without sort key', () => {
    it('KEYS_ONLY: returns only base-table keys + GSI hash key', async () => {
      await createTable(store, {
        tableName: 'tbl-no-sk',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [{
          indexName: 'gsi1',
          hashKey: { name: 'gsiHk', type: 'S' }, // no sortKey
          projection: 'KEYS_ONLY',
        }],
      });
      await putItem(store, {
        tableName: 'tbl-no-sk',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' },
          gsiHk: { S: 'g1' },
          extra: { S: 'should not surface' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-no-sk',
        indexName: 'gsi1',
        keyConditionExpression: 'gsiHk = :h',
        expressionAttributeValues: { ':h': { S: 'g1' } },
      });
      const got = out.items[0];
      expect(got.extra).toBeUndefined();
      expect(Object.keys(got).sort()).toEqual(['gsiHk', 'pk', 'sk']);
    });
  });
});

describe('LSI projection enforcement', () => {
  describe('Projection.Type = ALL', () => {
    it('returns ALL attributes', async () => {
      await createTable(store, {
        tableName: 'tbl-lsi-all',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: [{
          indexName: 'lsi1',
          sortKey: { name: 'altSk', type: 'S' },
          projection: 'ALL',
        }],
      });
      await putItem(store, {
        tableName: 'tbl-lsi-all',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' }, altSk: { S: 'a1' },
          name: { S: 'Alice' }, aiSummary: { S: 'x' }, version: { N: '1' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-lsi-all',
        indexName: 'lsi1',
        keyConditionExpression: 'pk = :h',
        expressionAttributeValues: { ':h': { S: 'p1' } },
      });
      const got = out.items[0];
      expect(got.name).toEqual({ S: 'Alice' });
      expect(got.aiSummary).toEqual({ S: 'x' });
      expect(got.version).toEqual({ N: '1' });
    });
  });

  describe('Projection.Type = KEYS_ONLY', () => {
    it('returns ONLY base-table keys + LSI sort key', async () => {
      await createTable(store, {
        tableName: 'tbl-lsi-keys',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: [{
          indexName: 'lsi1',
          sortKey: { name: 'altSk', type: 'S' },
          projection: 'KEYS_ONLY',
        }],
      });
      await putItem(store, {
        tableName: 'tbl-lsi-keys',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' }, altSk: { S: 'a1' },
          name: { S: 'Alice' }, aiSummary: { S: 'x' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-lsi-keys',
        indexName: 'lsi1',
        keyConditionExpression: 'pk = :h',
        expressionAttributeValues: { ':h': { S: 'p1' } },
      });
      const got = out.items[0];
      expect(got.name).toBeUndefined();
      expect(got.aiSummary).toBeUndefined();
      expect(Object.keys(got).sort()).toEqual(['altSk', 'pk', 'sk']);
    });
  });

  describe('Projection.Type = INCLUDE', () => {
    it('returns keys + listed NonKeyAttributes only', async () => {
      await createTable(store, {
        tableName: 'tbl-lsi-include',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: [{
          indexName: 'lsi1',
          sortKey: { name: 'altSk', type: 'S' },
          projection: { INCLUDE: ['name'] },
        }],
      });
      await putItem(store, {
        tableName: 'tbl-lsi-include',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' }, altSk: { S: 'a1' },
          name: { S: 'Alice' }, age: { N: '30' },
          aiSummary: { S: 'x' }, version: { N: '1' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-lsi-include',
        indexName: 'lsi1',
        keyConditionExpression: 'pk = :h',
        expressionAttributeValues: { ':h': { S: 'p1' } },
      });
      const got = out.items[0];
      expect(got.name).toEqual({ S: 'Alice' });
      expect(got.age).toBeUndefined();
      expect(got.aiSummary).toBeUndefined();
      expect(got.version).toBeUndefined();
      expect(Object.keys(got).sort()).toEqual(
        ['altSk', 'name', 'pk', 'sk']
      );
    });

    it('ProjectionExpression on LSI Query further filters within the projected set', async () => {
      await createTable(store, {
        tableName: 'tbl-lsi-include-pe',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: [{
          indexName: 'lsi1',
          sortKey: { name: 'altSk', type: 'S' },
          projection: { INCLUDE: ['name', 'age'] },
        }],
      });
      await putItem(store, {
        tableName: 'tbl-lsi-include-pe',
        item: {
          pk: { S: 'p1' }, sk: { S: 's1' }, altSk: { S: 'a1' },
          name: { S: 'Alice' }, age: { N: '30' }, aiSummary: { S: 'x' },
        },
      });
      const out = await query(store, {
        tableName: 'tbl-lsi-include-pe',
        indexName: 'lsi1',
        keyConditionExpression: 'pk = :h',
        expressionAttributeValues: { ':h': { S: 'p1' } },
        projectionExpression: '#n, aiSummary',
        expressionAttributeNames: { '#n': 'name' },
      });
      const got = out.items[0];
      // `name` survives (in INCLUDE + in PE); `aiSummary` does NOT (not in INCLUDE)
      expect(got.name).toEqual({ S: 'Alice' });
      expect(got.aiSummary).toBeUndefined();
      expect(got.age).toBeUndefined(); // in INCLUDE but not in PE
      expect(Object.keys(got)).toEqual(['name']);
    });
  });
});
