/**
 * LSI wire-protocol + query path parity.
 *
 * Locks down:
 *   - CreateTable accepts LocalSecondaryIndexes from the AWS-SDK wire shape.
 *   - Validation rules (max 5; HASH must match base; RANGE must differ).
 *   - Sparse-LSI semantics (item without LSI sort key isn't indexed).
 *   - Query with IndexName=<lsiName> uses the dedicated LSI store and returns
 *     items projected per the LSI's projection spec.
 *   - ConsistentRead=true on LSI is honored (unlike GSI).
 *   - UpdateTable rejects LocalSecondaryIndexUpdates with a typed error.
 *   - DescribeTable surfaces IndexSizeBytes / ItemCount on LSIs.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';
import { deleteItem } from '../src/operations/delete-item';
import { dispatch } from '../src/server/handlers';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

interface WireError { __type: string; message: string }
interface WireResult { status: number; body: Record<string, unknown> }

async function call(target: string, body: Record<string, unknown>): Promise<WireResult> {
  const r = await dispatch(store, target, body);
  return r as WireResult;
}

describe('LSI: CreateTable validation (internal layer)', () => {
  it('accepts up to 5 LSIs', async () => {
    await createTable(store, {
      tableName: 'orders',
      hashKey: { name: 'customerId', type: 'S' },
      sortKey: { name: 'orderId', type: 'S' },
      lsis: [
        { indexName: 'byStatus', sortKey: { name: 'status', type: 'S' } },
        { indexName: 'byTotal', sortKey: { name: 'total', type: 'N' } },
        { indexName: 'byPlacedAt', sortKey: { name: 'placedAt', type: 'N' } },
        { indexName: 'byShippedAt', sortKey: { name: 'shippedAt', type: 'N' } },
        { indexName: 'bySku', sortKey: { name: 'sku', type: 'S' } },
      ],
    });
    const schema = store.describeTable('orders');
    expect(schema.lsis?.length).toBe(5);
  });

  it('rejects 6 LSIs at the createTable layer', () => {
    // createTable is synchronous — validation throws on the same tick.
    expect(() =>
      createTable(store, {
        tableName: 'orders',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: Array.from({ length: 6 }, (_, i) => ({
          indexName: `lsi${i}`,
          sortKey: { name: `sort${i}`, type: 'S' as const },
        })),
      }),
    ).toThrow(/Too many local secondary indexes/);
  });
});

describe('LSI: wire-protocol parsing via CreateTable handler', () => {
  it('handler parses LocalSecondaryIndexes', async () => {
    const out = await call('CreateTable', {
      TableName: 'orders',
      AttributeDefinitions: [
        { AttributeName: 'customerId', AttributeType: 'S' },
        { AttributeName: 'orderId', AttributeType: 'S' },
        { AttributeName: 'status', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'customerId', KeyType: 'HASH' },
        { AttributeName: 'orderId', KeyType: 'RANGE' },
      ],
      LocalSecondaryIndexes: [
        {
          IndexName: 'byStatus',
          KeySchema: [
            { AttributeName: 'customerId', KeyType: 'HASH' },
            { AttributeName: 'status', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        },
      ],
    });
    expect(out.status).toBe(200);
    const schema = store.describeTable('orders');
    expect(schema.lsis?.length).toBe(1);
    expect(schema.lsis?.[0].indexName).toBe('byStatus');
    expect(schema.lsis?.[0].sortKey.name).toBe('status');
  });

  it('handler rejects LSI HASH that differs from base HASH', async () => {
    const out = await call('CreateTable', {
      TableName: 'orders',
      AttributeDefinitions: [
        { AttributeName: 'customerId', AttributeType: 'S' },
        { AttributeName: 'orderId', AttributeType: 'S' },
        { AttributeName: 'status', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'customerId', KeyType: 'HASH' },
        { AttributeName: 'orderId', KeyType: 'RANGE' },
      ],
      LocalSecondaryIndexes: [
        {
          IndexName: 'badHash',
          KeySchema: [
            { AttributeName: 'orderId', KeyType: 'HASH' },
            { AttributeName: 'status', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        },
      ],
    });
    expect(out.status).toBe(400);
    const body = out.body as unknown as WireError;
    expect(body.__type).toBe('ValidationException');
    expect(body.message).toMatch(/HASH key must match base table HASH key/);
  });

  it('handler rejects LSI RANGE that equals base RANGE', async () => {
    const out = await call('CreateTable', {
      TableName: 'orders',
      AttributeDefinitions: [
        { AttributeName: 'customerId', AttributeType: 'S' },
        { AttributeName: 'orderId', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'customerId', KeyType: 'HASH' },
        { AttributeName: 'orderId', KeyType: 'RANGE' },
      ],
      LocalSecondaryIndexes: [
        {
          IndexName: 'dupRange',
          KeySchema: [
            { AttributeName: 'customerId', KeyType: 'HASH' },
            { AttributeName: 'orderId', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        },
      ],
    });
    expect(out.status).toBe(400);
    expect((out.body as unknown as WireError).message).toMatch(/must differ from base table RANGE key/);
  });

  it('handler rejects LSIs on a table with no RANGE key', async () => {
    const out = await call('CreateTable', {
      TableName: 'noRange',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'lsiRange', AttributeType: 'S' },
      ],
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      LocalSecondaryIndexes: [
        {
          IndexName: 'lsi1',
          KeySchema: [
            { AttributeName: 'pk', KeyType: 'HASH' },
            { AttributeName: 'lsiRange', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        },
      ],
    });
    expect(out.status).toBe(400);
    expect((out.body as unknown as WireError).message).toMatch(/can only be defined on tables that have a RANGE key/);
  });

  it('handler rejects more than 5 LSIs', async () => {
    const out = await call('CreateTable', {
      TableName: 'tbl',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
        ...Array.from({ length: 6 }, (_, i) => ({ AttributeName: `lsisk${i}`, AttributeType: 'S' })),
      ],
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      LocalSecondaryIndexes: Array.from({ length: 6 }, (_, i) => ({
        IndexName: `lsi${i}`,
        KeySchema: [
          { AttributeName: 'pk', KeyType: 'HASH' },
          { AttributeName: `lsisk${i}`, KeyType: 'RANGE' },
        ],
        Projection: { ProjectionType: 'ALL' },
      })),
    });
    expect(out.status).toBe(400);
    expect((out.body as unknown as WireError).message).toMatch(/Too many local secondary indexes/);
  });
});

describe('LSI: query path', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'orders',
      hashKey: { name: 'customerId', type: 'S' },
      sortKey: { name: 'orderId', type: 'S' },
      lsis: [
        { indexName: 'byStatus', sortKey: { name: 'status', type: 'S' }, projection: 'ALL' },
        { indexName: 'byPlacedAt', sortKey: { name: 'placedAt', type: 'N' }, projection: { INCLUDE: ['total'] } },
        { indexName: 'keysOnly', sortKey: { name: 'shippedAt', type: 'N' }, projection: 'KEYS_ONLY' },
      ],
    });
  });

  it('returns items ordered by LSI sort key', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o3' }, status: { S: 'pending' }, total: { N: '50' } },
    });
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'shipped' }, total: { N: '20' } },
    });
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o2' }, status: { S: 'cancelled' }, total: { N: '99' } },
    });

    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'c1' } },
      indexName: 'byStatus',
    });
    expect(result.items.map(i => i.status?.S)).toEqual(['cancelled', 'pending', 'shipped']);
  });

  it('sparse-LSI: items without the LSI sort key are NOT returned', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'pending' } },
    });
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o2' } },
    });

    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'c1' } },
      indexName: 'byStatus',
    });
    expect(result.items.length).toBe(1);
    expect(result.items[0].orderId?.S).toBe('o1');
  });

  it('honors KeyConditionExpression with begins_with on LSI sort key', async () => {
    await putItem(store, { tableName: 'orders', item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'shipped-fast' } } });
    await putItem(store, { tableName: 'orders', item: { customerId: { S: 'c1' }, orderId: { S: 'o2' }, status: { S: 'shipped-slow' } } });
    await putItem(store, { tableName: 'orders', item: { customerId: { S: 'c1' }, orderId: { S: 'o3' }, status: { S: 'cancelled' } } });

    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c AND begins_with(#s, :p)',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':c': { S: 'c1' }, ':p': { S: 'shipped' } },
      indexName: 'byStatus',
    });
    expect(result.items.length).toBe(2);
    expect(result.items.every(i => i.status?.S?.startsWith('shipped'))).toBe(true);
  });

  it('honors INCLUDE projection (returns base keys, LSI sort, listed attrs only)', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: {
        customerId: { S: 'c1' },
        orderId: { S: 'o1' },
        placedAt: { N: '1700' },
        total: { N: '50' },
        notes: { S: 'should-not-appear' },
      },
    });

    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'c1' } },
      indexName: 'byPlacedAt',
    });
    expect(result.items.length).toBe(1);
    const it = result.items[0];
    expect(it.customerId).toBeDefined();
    expect(it.orderId).toBeDefined();
    expect(it.placedAt).toBeDefined();
    expect(it.total).toBeDefined();
    expect(it.notes).toBeUndefined();
  });

  it('honors KEYS_ONLY projection', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: {
        customerId: { S: 'c1' },
        orderId: { S: 'o1' },
        shippedAt: { N: '1700' },
        total: { N: '50' },
        notes: { S: 'gone' },
      },
    });

    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'c1' } },
      indexName: 'keysOnly',
    });
    expect(result.items.length).toBe(1);
    const it = result.items[0];
    expect(it.customerId).toBeDefined();
    expect(it.orderId).toBeDefined();
    expect(it.shippedAt).toBeDefined();
    expect(it.total).toBeUndefined();
    expect(it.notes).toBeUndefined();
  });

  it('ConsistentRead=true is honored on LSI (unlike GSI)', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 's1' } },
    });
    const result = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c',
      expressionAttributeValues: { ':c': { S: 'c1' } },
      indexName: 'byStatus',
      consistentRead: true,
    });
    expect(result.items.length).toBe(1);
  });

  it('updates to LSI sort key reindex correctly', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'pending' } },
    });
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'shipped' } },
    });

    const r1 = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c AND #s = :s',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':c': { S: 'c1' }, ':s': { S: 'pending' } },
      indexName: 'byStatus',
    });
    expect(r1.items.length).toBe(0);

    const r2 = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :c AND #s = :s',
      expressionAttributeNames: { '#s': 'status' },
      expressionAttributeValues: { ':c': { S: 'c1' }, ':s': { S: 'shipped' } },
      indexName: 'byStatus',
    });
    expect(r2.items.length).toBe(1);
  });

  it('deletes clean up LSI entries', async () => {
    await putItem(store, {
      tableName: 'orders',
      item: { customerId: { S: 'c1' }, orderId: { S: 'o1' }, status: { S: 'pending' } },
    });
    expect(store.getLSIItemCount('orders', 'byStatus')).toBe(1);
    await deleteItem(store, {
      tableName: 'orders',
      key: { customerId: { S: 'c1' }, orderId: { S: 'o1' } },
    });
    expect(store.getLSIItemCount('orders', 'byStatus')).toBe(0);
  });
});

describe('LSI: UpdateTable rejection + DescribeTable round-trip', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'tbl',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      lsis: [{ indexName: 'lsi1', sortKey: { name: 'other', type: 'S' }, projection: 'ALL' }],
    });
  });

  it('UpdateTable rejects LocalSecondaryIndexUpdates', async () => {
    const out = await call('UpdateTable', {
      TableName: 'tbl',
      LocalSecondaryIndexUpdates: [{ Create: { IndexName: 'lsi2' } }],
    });
    expect(out.status).toBe(400);
    expect((out.body as unknown as WireError).message).toMatch(/UpdateTable does not support modifying LSIs/);
  });

  it('DescribeTable surfaces LSI ItemCount and IndexSizeBytes', async () => {
    await putItem(store, {
      tableName: 'tbl',
      item: { pk: { S: 'p1' }, sk: { S: 's1' }, other: { S: 'o1' } },
    });
    await putItem(store, {
      tableName: 'tbl',
      item: { pk: { S: 'p1' }, sk: { S: 's2' }, other: { S: 'o2' } },
    });
    const out = await call('DescribeTable', { TableName: 'tbl' });
    expect(out.status).toBe(200);
    const table = (out.body as { Table: { LocalSecondaryIndexes: Array<{ IndexName: string; ItemCount: number; IndexSizeBytes: number }> } }).Table;
    expect(table.LocalSecondaryIndexes).toBeDefined();
    expect(table.LocalSecondaryIndexes.length).toBe(1);
    expect(table.LocalSecondaryIndexes[0].IndexName).toBe('lsi1');
    expect(table.LocalSecondaryIndexes[0].ItemCount).toBe(2);
    expect(table.LocalSecondaryIndexes[0].IndexSizeBytes).toBeGreaterThan(0);
  });
});
