import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  createTable(store, {
    tableName: 'docs',
    hashKey: { name: 'id', type: 'S' },
  });
  putItem(store, {
    tableName: 'docs',
    item: {
      id: { S: 'doc1' },
      title: { S: 'Hello' },
      metadata: {
        M: {
          author: { S: 'Alice' },
          tags: { L: [{ S: 'foo' }, { S: 'bar' }, { S: 'baz' }] },
          nested: {
            M: {
              deep: { S: 'value' },
              count: { N: '42' },
            },
          },
        },
      },
      items: {
        L: [
          { M: { name: { S: 'first' }, score: { N: '10' } } },
          { M: { name: { S: 'second' }, score: { N: '20' } } },
          { M: { name: { S: 'third' }, score: { N: '30' } } },
        ],
      },
    },
  });
});

describe('Nested ProjectionExpression', () => {
  describe('GetItem', () => {
    it('projects top-level attributes', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'title',
      });
      expect(out.item).toHaveProperty('title');
      expect(out.item!['title']).toEqual({ S: 'Hello' });
      expect(out.item).not.toHaveProperty('metadata');
    });

    it('projects nested map attributes (a.b)', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'metadata.author',
      });
      expect(out.item!['metadata']).toEqual({ M: { author: { S: 'Alice' } } });
    });

    it('projects deeply nested map attributes (a.b.c)', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'metadata.nested.deep',
      });
      expect(out.item!['metadata']).toEqual({
        M: { nested: { M: { deep: { S: 'value' } } } },
      });
    });

    it('projects list index (a[0])', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'items[0]',
      });
      expect(out.item!['items']).toEqual({
        L: [{ M: { name: { S: 'first' }, score: { N: '10' } } }],
      });
    });

    it('projects list index with nested map (a[1].name)', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'items[1].name',
      });
      expect(out.item!['items']).toEqual({
        L: [{ NULL: true }, { M: { name: { S: 'second' } } }],
      });
    });

    it('projects map nested list (metadata.tags[0])', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'metadata.tags[0]',
      });
      expect(out.item!['metadata']).toEqual({
        M: { tags: { L: [{ S: 'foo' }] } },
      });
    });

    it('returns empty for non-existent nested path', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'metadata.nonexistent',
      });
      // The top-level attribute exists but the nested path does not
      expect(out.item).not.toHaveProperty('metadata');
    });

    it('returns empty for out-of-bounds list index', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'items[99]',
      });
      expect(out.item).not.toHaveProperty('items');
    });

    it('handles multiple nested projections', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: 'metadata.author, items[0].name, title',
      });
      expect(out.item!['title']).toEqual({ S: 'Hello' });
      expect(out.item!['metadata']).toEqual({ M: { author: { S: 'Alice' } } });
      expect(out.item!['items']).toEqual({
        L: [{ M: { name: { S: 'first' } } }],
      });
    });

    it('supports ExpressionAttributeNames in nested paths', async () => {
      const out = await getItem(store, {
        tableName: 'docs',
        key: { id: { S: 'doc1' } },
        projectionExpression: '#m.author',
        expressionAttributeNames: { '#m': 'metadata' },
      });
      expect(out.item!['metadata']).toEqual({ M: { author: { S: 'Alice' } } });
    });
  });

  describe('Query', () => {
    it('applies nested projection in query results', async () => {
      const out = await query(store, {
        tableName: 'docs',
        keyConditionExpression: 'id = :id',
        projectionExpression: 'metadata.author',
        expressionAttributeValues: { ':id': { S: 'doc1' } },
      });
      expect(out.items.length).toBe(1);
      expect(out.items[0]['metadata']).toEqual({ M: { author: { S: 'Alice' } } });
    });
  });

  describe('Scan', () => {
    it('applies nested projection in scan results', async () => {
      const out = await scan(store, {
        tableName: 'docs',
        projectionExpression: 'items[2].score',
      });
      expect(out.items.length).toBe(1);
      expect(out.items[0]['items']).toEqual({
        L: [{ NULL: true }, { NULL: true }, { M: { score: { N: '30' } } }],
      });
    });
  });
});
