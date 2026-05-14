/**
 * Parity Validation Test Suite
 *
 * Exercises every dispatched DDB action and validates response shapes,
 * error codes, and edge-case fields against what real DynamoDB returns.
 *
 * Focus: shape correctness (PascalCase keys, __type error discriminator,
 * ConsumedCapacity at INDEXES level, ItemCollectionMetrics, UnprocessedItems/Keys,
 * pagination token shapes).
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  DynamoDBClient,
  CreateTableCommand,
  PutItemCommand,
  GetItemCommand,
  UpdateItemCommand,
  DeleteItemCommand,
  QueryCommand,
  ScanCommand,
  DescribeTableCommand,
  ListTablesCommand,
  UpdateTableCommand,
  DeleteTableCommand,
  BatchGetItemCommand,
  BatchWriteItemCommand,
  TransactWriteItemsCommand,
  TransactGetItemsCommand,
} from '@aws-sdk/client-dynamodb';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';

let server: HttpServer;
let ddb: DynamoDBClient;
let port: number;
let store: ItemStore;

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  port = (server as any).server.address().port;
  store = (server as any).store;
  ddb = new DynamoDBClient({
    endpoint: `http://127.0.0.1:${port}`,
    region: 'local',
    credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
  });

  // Create base test table with GSI
  await ddb.send(new CreateTableCommand({
    TableName: 'parity-main',
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'S' },
      { AttributeName: 'gsiPk', AttributeType: 'S' },
    ],
    GlobalSecondaryIndexes: [{
      IndexName: 'gsi-index',
      KeySchema: [
        { AttributeName: 'gsiPk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    }],
    BillingMode: 'PAY_PER_REQUEST',
  }));

  // Create table with LSI via internal API (handler doesn't parse LSI from wire)
  await createTable(store, {
    tableName: 'parity-lsi',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    lsis: [{
      indexName: 'lsi-date',
      sortKey: { name: 'createdAt', type: 'S' },
      projection: 'ALL',
    }],
  });

  // Create simple hash-only table
  await ddb.send(new CreateTableCommand({
    TableName: 'parity-simple',
    KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  }));
});

afterAll(async () => {
  await server.stop();
});

// ─── Helper: raw HTTP request to the local server for testing error shapes ───
async function rawRequest(action: string, body: object): Promise<{ status: number; body: any }> {
  const res = await fetch(`http://127.0.0.1:${port}`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/x-amz-json-1.0',
      'X-Amz-Target': `DynamoDB_20120810.${action}`,
    },
    body: JSON.stringify(body),
  });
  const json = await res.json();
  return { status: res.status, body: json };
}

// ─────────────────────────────────────────────────────────────────────────────
// CreateTable
// ─────────────────────────────────────────────────────────────────────────────
describe('CreateTable — response shape', () => {
  it('returns TableDescription with TableName and TableStatus', async () => {
    const res = await rawRequest('CreateTable', {
      TableName: 'parity-shape-test',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('TableDescription');
    expect(res.body.TableDescription).toHaveProperty('TableName', 'parity-shape-test');
    expect(res.body.TableDescription).toHaveProperty('TableStatus', 'CREATING');
  });

  it('error on duplicate table has __type and message', async () => {
    const res = await rawRequest('CreateTable', {
      TableName: 'parity-main',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(res.status).toBe(400);
    // Bug #9 fix: AWS throws TableAlreadyExistsException for ACTIVE tables.
    // ResourceInUseException is reserved for CREATING/DELETING state.
    expect(res.body).toHaveProperty('__type', 'TableAlreadyExistsException');
    expect(res.body).toHaveProperty('message');
    expect(typeof res.body.message).toBe('string');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ListTables
// ─────────────────────────────────────────────────────────────────────────────
describe('ListTables — response shape', () => {
  it('returns TableNames as array of strings', async () => {
    const res = await ddb.send(new ListTablesCommand({}));
    expect(res).toHaveProperty('TableNames');
    expect(Array.isArray(res.TableNames)).toBe(true);
    for (const name of res.TableNames!) {
      expect(typeof name).toBe('string');
    }
  });
});

describe('ListTables — pagination', () => {
  // The beforeAll creates parity-main, parity-lsi, parity-simple plus any
  // tables created by other tests. We create a predictable set here.
  const pagTableNames = ['pag-alpha', 'pag-bravo', 'pag-charlie', 'pag-delta', 'pag-echo'];

  beforeAll(async () => {
    for (const name of pagTableNames) {
      await rawRequest('CreateTable', {
        TableName: name,
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      });
    }
  });

  it('tables are returned in alphabetically sorted order', async () => {
    const res = await rawRequest('ListTables', {});
    expect(res.status).toBe(200);
    const names: string[] = res.body.TableNames;
    expect(Array.isArray(names)).toBe(true);
    expect(names).toEqual([...names].sort());
  });

  it('Limit=2 returns 2 tables and LastEvaluatedTableName', async () => {
    const res = await rawRequest('ListTables', { Limit: 2 });
    expect(res.status).toBe(200);
    expect(res.body.TableNames).toHaveLength(2);
    expect(res.body).toHaveProperty('LastEvaluatedTableName');
    expect(typeof res.body.LastEvaluatedTableName).toBe('string');
    // LastEvaluatedTableName must be the LAST table in the page
    expect(res.body.LastEvaluatedTableName).toBe(res.body.TableNames[1]);
  });

  it('ExclusiveStartTableName resumes pagination from the right place', async () => {
    // Page 1
    const p1 = await rawRequest('ListTables', { Limit: 2 });
    expect(p1.status).toBe(200);
    const last1 = p1.body.LastEvaluatedTableName as string;

    // Page 2 starting after last from page 1
    const p2 = await rawRequest('ListTables', { ExclusiveStartTableName: last1, Limit: 2 });
    expect(p2.status).toBe(200);
    const names2: string[] = p2.body.TableNames;
    expect(names2.length).toBeGreaterThan(0);
    // Page 2 names must all sort after the last name on page 1
    for (const name of names2) {
      expect(name.localeCompare(last1)).toBeGreaterThan(0);
    }
    // No overlap between pages
    const set1 = new Set(p1.body.TableNames as string[]);
    for (const name of names2) {
      expect(set1.has(name)).toBe(false);
    }
  });

  it('Limit > total tables: returns all tables and no LastEvaluatedTableName', async () => {
    // Use a very high limit that exceeds total table count
    const res = await rawRequest('ListTables', { Limit: 100 });
    expect(res.status).toBe(200);
    expect(Array.isArray(res.body.TableNames)).toBe(true);
    // With limit >= total, no pagination token
    expect(res.body.LastEvaluatedTableName).toBeUndefined();
  });

  it('ExclusiveStartTableName past end returns empty list and no token', async () => {
    // Get all tables to find the last one
    const all = await rawRequest('ListTables', { Limit: 100 });
    const allNames: string[] = all.body.TableNames;
    const lastTable = allNames[allNames.length - 1];

    const res = await rawRequest('ListTables', { ExclusiveStartTableName: lastTable });
    expect(res.status).toBe(200);
    expect(res.body.TableNames).toHaveLength(0);
    expect(res.body.LastEvaluatedTableName).toBeUndefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DescribeTable
// ─────────────────────────────────────────────────────────────────────────────
describe('DescribeTable — response shape', () => {
  it('returns Table with required top-level keys', async () => {
    const res = await ddb.send(new DescribeTableCommand({ TableName: 'parity-main' }));
    const table = res.Table!;
    expect(table).toHaveProperty('TableName', 'parity-main');
    expect(table).toHaveProperty('TableStatus', 'ACTIVE');
    expect(table).toHaveProperty('KeySchema');
    expect(Array.isArray(table.KeySchema)).toBe(true);
    expect(table).toHaveProperty('ItemCount');
    expect(typeof table.ItemCount).toBe('number');
    expect(table).toHaveProperty('TableSizeBytes');
    expect(typeof table.TableSizeBytes).toBe('number');
  });

  it('includes GlobalSecondaryIndexes with correct shape', async () => {
    const res = await ddb.send(new DescribeTableCommand({ TableName: 'parity-main' }));
    const gsis = res.Table!.GlobalSecondaryIndexes!;
    expect(Array.isArray(gsis)).toBe(true);
    expect(gsis.length).toBeGreaterThanOrEqual(1);
    const gsi = gsis[0];
    expect(gsi).toHaveProperty('IndexName');
    expect(gsi).toHaveProperty('KeySchema');
    expect(gsi).toHaveProperty('Projection');
    expect(gsi).toHaveProperty('IndexStatus');
  });

  it('includes LocalSecondaryIndexes on LSI table', async () => {
    const res = await ddb.send(new DescribeTableCommand({ TableName: 'parity-lsi' }));
    const lsis = res.Table!.LocalSecondaryIndexes!;
    expect(Array.isArray(lsis)).toBe(true);
    expect(lsis.length).toBe(1);
    const lsi = lsis[0];
    expect(lsi).toHaveProperty('IndexName', 'lsi-date');
    expect(lsi).toHaveProperty('KeySchema');
    expect(lsi).toHaveProperty('Projection');
  });

  it('error on non-existent table has __type ResourceNotFoundException', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'no-such-table' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
    expect(res.body).toHaveProperty('message');
  });

  it('emits AttributeDefinitions sorted alphabetically', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = res.body.Table.AttributeDefinitions;
    expect(Array.isArray(attrDefs)).toBe(true);
    expect(attrDefs.length).toBeGreaterThanOrEqual(2);
    // Each entry must have AttributeName and AttributeType
    for (const def of attrDefs) {
      expect(typeof def.AttributeName).toBe('string');
      expect(['S', 'N', 'B']).toContain(def.AttributeType);
    }
    // Must be sorted alphabetically
    const names = attrDefs.map(d => d.AttributeName);
    expect(names).toEqual([...names].sort());
    // GSI attribute included
    expect(attrDefs.some(d => d.AttributeName === 'gsiPk')).toBe(true);
  });

  it('emits AttributeDefinitions on LSI table including LSI sort key', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-lsi' });
    expect(res.status).toBe(200);
    const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = res.body.Table.AttributeDefinitions;
    expect(Array.isArray(attrDefs)).toBe(true);
    // LSI sort key (createdAt) must appear
    expect(attrDefs.some(d => d.AttributeName === 'createdAt')).toBe(true);
    // Each name must be unique (no duplicates)
    const names = attrDefs.map(d => d.AttributeName);
    expect(new Set(names).size).toBe(names.length);
  });

  it('previously emitted fields still present (Replicas not tested here, ItemCount, etc.)', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    const t = res.body.Table;
    expect(typeof t.ItemCount).toBe('number');
    expect(typeof t.TableSizeBytes).toBe('number');
    expect(t).toHaveProperty('TableArn');
    expect(t).toHaveProperty('BillingModeSummary');
    expect(t).toHaveProperty('KeySchema');
    expect(t).toHaveProperty('CreationDateTime');
  });
});

describe('CreateTable — AttributeDefinitions in response', () => {
  it('returns TableDescription.AttributeDefinitions on create', async () => {
    const res = await rawRequest('CreateTable', {
      TableName: 'parity-attr-def-test',
      KeySchema: [
        { AttributeName: 'userId', KeyType: 'HASH' },
        { AttributeName: 'timestamp', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'userId', AttributeType: 'S' },
        { AttributeName: 'timestamp', AttributeType: 'N' },
        { AttributeName: 'categoryId', AttributeType: 'S' },
      ],
      GlobalSecondaryIndexes: [{
        IndexName: 'category-index',
        KeySchema: [{ AttributeName: 'categoryId', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    expect(res.status).toBe(200);
    const td = res.body.TableDescription;
    expect(td).toHaveProperty('AttributeDefinitions');
    const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = td.AttributeDefinitions;
    expect(Array.isArray(attrDefs)).toBe(true);
    // All three attributes should be present
    const names = attrDefs.map((d: any) => d.AttributeName);
    expect(names).toContain('userId');
    expect(names).toContain('timestamp');
    expect(names).toContain('categoryId');
    // Each attribute appears exactly once
    expect(new Set(names).size).toBe(names.length);
    // Sorted alphabetically
    expect(names).toEqual([...names].sort());
    // TableStatus is CREATING
    expect(td.TableStatus).toBe('CREATING');
    // KeySchema present
    expect(td).toHaveProperty('KeySchema');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// PutItem
// ─────────────────────────────────────────────────────────────────────────────
describe('PutItem — response shape', () => {
  it('returns empty object on basic put (no Attributes)', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'shape-1' }, sk: { S: 'a' }, val: { N: '42' } },
    });
    expect(res.status).toBe(200);
    // Basic put with no ReturnValues returns empty or no Attributes key
    expect(res.body.Attributes).toBeUndefined();
  });

  it('returns ConsumedCapacity at INDEXES level', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cap-1' }, sk: { S: 'a' }, gsiPk: { S: 'g1' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(typeof cc.CapacityUnits).toBe('number');
    // INDEXES level must include Table breakdown
    expect(cc).toHaveProperty('Table');
    expect(cc.Table).toHaveProperty('CapacityUnits');
  });

  it('returns ConsumedCapacity at TOTAL level (no Table breakdown)', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cap-2' }, sk: { S: 'b' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName');
    expect(cc).toHaveProperty('CapacityUnits');
    // TOTAL does NOT include Table sub-object
    expect(cc.Table).toBeUndefined();
  });

  it('returns ItemCollectionMetrics on table with LSI', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-lsi',
      Item: { pk: { S: 'lsi-1' }, sk: { S: 'a' }, createdAt: { S: '2026-01-01' } },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    const icm = res.body.ItemCollectionMetrics;
    expect(icm).toBeDefined();
    expect(icm).toHaveProperty('ItemCollectionKey');
    expect(icm.ItemCollectionKey).toHaveProperty('pk');
    expect(icm).toHaveProperty('SizeEstimateRangeGB');
    expect(Array.isArray(icm.SizeEstimateRangeGB)).toBe(true);
    expect(icm.SizeEstimateRangeGB).toHaveLength(2);
  });

  it('does NOT return ItemCollectionMetrics on table without LSI', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'no-icm' }, sk: { S: 'x' } },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    expect(res.body.ItemCollectionMetrics).toBeUndefined();
  });

  it('ConditionalCheckFailedException error shape', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cond-fail' }, sk: { S: 'a' } },
    });
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cond-fail' }, sk: { S: 'a' } },
      ConditionExpression: 'attribute_not_exists(pk)',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body).toHaveProperty('message');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// GetItem
// ─────────────────────────────────────────────────────────────────────────────
describe('GetItem — response shape', () => {
  beforeAll(async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'parity-main',
      Item: { pk: { S: 'get-test' }, sk: { S: '1' }, data: { S: 'hello' }, gsiPk: { S: 'g' } },
    }));
  });

  it('returns Item with PascalCase key', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'get-test' }, sk: { S: '1' } },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Item');
    expect(res.body.Item.pk).toEqual({ S: 'get-test' });
  });

  it('missing item returns no Item key (not null)', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'missing' }, sk: { S: 'x' } },
    });
    expect(res.status).toBe(200);
    expect(res.body.Item).toBeUndefined();
  });

  it('ConsumedCapacity at INDEXES level for GetItem', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'get-test' }, sk: { S: '1' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(cc).toHaveProperty('Table');
    expect(cc.Table).toHaveProperty('CapacityUnits');
  });

  it('ResourceNotFoundException for non-existent table', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'ghost-table',
      Key: { pk: { S: 'x' } },
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
    expect(res.body).toHaveProperty('message');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// UpdateItem
// ─────────────────────────────────────────────────────────────────────────────
describe('UpdateItem — response shape', () => {
  it('returns ConsumedCapacity at INDEXES level', async () => {
    const res = await rawRequest('UpdateItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'upd-cc' }, sk: { S: '1' } },
      UpdateExpression: 'SET val = :v',
      ExpressionAttributeValues: { ':v': { N: '99' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(cc).toHaveProperty('Table');
  });

  it('returns ItemCollectionMetrics on LSI table', async () => {
    const res = await rawRequest('UpdateItem', {
      TableName: 'parity-lsi',
      Key: { pk: { S: 'lsi-1' }, sk: { S: 'a' } },
      UpdateExpression: 'SET val = :v',
      ExpressionAttributeValues: { ':v': { N: '1' } },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    const icm = res.body.ItemCollectionMetrics;
    expect(icm).toBeDefined();
    expect(icm).toHaveProperty('ItemCollectionKey');
    expect(icm).toHaveProperty('SizeEstimateRangeGB');
  });

  it('ConditionalCheckFailedException on UpdateItem', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'upd-cond' }, sk: { S: '1' }, status: { S: 'active' } },
    });
    const res = await rawRequest('UpdateItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'upd-cond' }, sk: { S: '1' } },
      UpdateExpression: 'SET val = :v',
      ExpressionAttributeValues: { ':v': { N: '1' }, ':s': { S: 'inactive' } },
      ConditionExpression: 'status = :s',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body).toHaveProperty('message');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DeleteItem
// ─────────────────────────────────────────────────────────────────────────────
describe('DeleteItem — response shape', () => {
  it('returns ConsumedCapacity at INDEXES level', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'del-cc' }, sk: { S: '1' } },
    });
    const res = await rawRequest('DeleteItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'del-cc' }, sk: { S: '1' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(cc).toHaveProperty('Table');
  });

  it('returns ItemCollectionMetrics on LSI table', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-lsi',
      Item: { pk: { S: 'del-lsi' }, sk: { S: 'a' }, createdAt: { S: '2026-01-01' } },
    });
    const res = await rawRequest('DeleteItem', {
      TableName: 'parity-lsi',
      Key: { pk: { S: 'del-lsi' }, sk: { S: 'a' } },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    const icm = res.body.ItemCollectionMetrics;
    expect(icm).toBeDefined();
    expect(icm).toHaveProperty('ItemCollectionKey');
    expect(icm).toHaveProperty('SizeEstimateRangeGB');
  });

  it('Attributes returned with ReturnValues=ALL_OLD', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'del-old' }, sk: { S: '1' }, data: { S: 'value' } },
    });
    const res = await rawRequest('DeleteItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'del-old' }, sk: { S: '1' } },
      ReturnValues: 'ALL_OLD',
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Attributes');
    expect(res.body.Attributes.pk).toEqual({ S: 'del-old' });
    expect(res.body.Attributes.data).toEqual({ S: 'value' });
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Query
// ─────────────────────────────────────────────────────────────────────────────
describe('Query — response shape', () => {
  beforeAll(async () => {
    for (let i = 1; i <= 5; i++) {
      await ddb.send(new PutItemCommand({
        TableName: 'parity-main',
        Item: { pk: { S: 'qry' }, sk: { S: `item-${String(i).padStart(2, '0')}` }, gsiPk: { S: 'g1' }, val: { N: String(i * 10) } },
      }));
    }
  });

  it('returns Items, Count, ScannedCount as top-level keys', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Items');
    expect(Array.isArray(res.body.Items)).toBe(true);
    expect(res.body).toHaveProperty('Count');
    expect(typeof res.body.Count).toBe('number');
    expect(res.body).toHaveProperty('ScannedCount');
    expect(typeof res.body.ScannedCount).toBe('number');
  });

  it('LastEvaluatedKey is a proper DDB key shape when paginated', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
      Limit: 2,
    });
    expect(res.status).toBe(200);
    expect(res.body.Count).toBe(2);
    expect(res.body).toHaveProperty('LastEvaluatedKey');
    const lek = res.body.LastEvaluatedKey;
    // Must contain the table key attributes with proper AttributeValue shape
    expect(lek).toHaveProperty('pk');
    expect(lek.pk).toHaveProperty('S');
    expect(lek).toHaveProperty('sk');
    expect(lek.sk).toHaveProperty('S');
  });

  it('no LastEvaluatedKey when all results fit', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
    });
    expect(res.status).toBe(200);
    expect(res.body.LastEvaluatedKey).toBeUndefined();
  });

  it('ConsumedCapacity at INDEXES level for Query', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(cc).toHaveProperty('Table');
  });

  it('ScannedCount differs from Count when FilterExpression removes items', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      FilterExpression: 'val > :v',
      ExpressionAttributeValues: { ':pk': { S: 'qry' }, ':v': { N: '30' } },
    });
    expect(res.status).toBe(200);
    expect(res.body.ScannedCount).toBe(5);
    expect(res.body.Count).toBe(2); // items 40 and 50
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Scan
// ─────────────────────────────────────────────────────────────────────────────
describe('Scan — response shape', () => {
  it('returns Items, Count, ScannedCount', async () => {
    const res = await rawRequest('Scan', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Items');
    expect(Array.isArray(res.body.Items)).toBe(true);
    expect(res.body).toHaveProperty('Count');
    expect(res.body).toHaveProperty('ScannedCount');
  });

  it('LastEvaluatedKey shape on paginated Scan', async () => {
    const res = await rawRequest('Scan', {
      TableName: 'parity-main',
      Limit: 1,
    });
    expect(res.status).toBe(200);
    if (res.body.LastEvaluatedKey) {
      const lek = res.body.LastEvaluatedKey;
      expect(lek).toHaveProperty('pk');
      expect(lek.pk).toHaveProperty('S');
      expect(lek).toHaveProperty('sk');
      expect(lek.sk).toHaveProperty('S');
    }
  });

  it('ConsumedCapacity at INDEXES level for Scan', async () => {
    const res = await rawRequest('Scan', {
      TableName: 'parity-main',
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(cc).toBeDefined();
    expect(cc).toHaveProperty('TableName', 'parity-main');
    expect(cc).toHaveProperty('CapacityUnits');
    expect(cc).toHaveProperty('Table');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// BatchGetItem
// ─────────────────────────────────────────────────────────────────────────────
describe('BatchGetItem — response shape', () => {
  beforeAll(async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'parity-main',
      Item: { pk: { S: 'batch-g1' }, sk: { S: 'a' }, val: { N: '1' } },
    }));
    await ddb.send(new PutItemCommand({
      TableName: 'parity-main',
      Item: { pk: { S: 'batch-g2' }, sk: { S: 'b' }, val: { N: '2' } },
    }));
  });

  it('always includes Responses and UnprocessedKeys', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [
            { pk: { S: 'batch-g1' }, sk: { S: 'a' } },
            { pk: { S: 'batch-g2' }, sk: { S: 'b' } },
          ],
        },
      },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Responses');
    expect(res.body).toHaveProperty('UnprocessedKeys');
    // UnprocessedKeys should be present even if empty
    expect(typeof res.body.UnprocessedKeys).toBe('object');
  });

  it('UnprocessedKeys is empty object when all keys processed', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [{ pk: { S: 'batch-g1' }, sk: { S: 'a' } }],
        },
      },
    });
    expect(res.status).toBe(200);
    expect(Object.keys(res.body.UnprocessedKeys)).toHaveLength(0);
  });

  it('Responses is keyed by table name', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [{ pk: { S: 'batch-g1' }, sk: { S: 'a' } }],
        },
      },
    });
    expect(res.status).toBe(200);
    expect(res.body.Responses).toHaveProperty('parity-main');
    expect(Array.isArray(res.body.Responses['parity-main'])).toBe(true);
  });

  it('ConsumedCapacity is an array at INDEXES level', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [{ pk: { S: 'batch-g1' }, sk: { S: 'a' } }],
        },
      },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(Array.isArray(cc)).toBe(true);
    expect(cc.length).toBeGreaterThanOrEqual(1);
    expect(cc[0]).toHaveProperty('TableName');
    expect(cc[0]).toHaveProperty('CapacityUnits');
    expect(cc[0]).toHaveProperty('Table');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// BatchWriteItem
// ─────────────────────────────────────────────────────────────────────────────
describe('BatchWriteItem — response shape', () => {
  it('always includes UnprocessedItems', async () => {
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-main': [
          { PutRequest: { Item: { pk: { S: 'bw-1' }, sk: { S: 'a' } } } },
          { PutRequest: { Item: { pk: { S: 'bw-2' }, sk: { S: 'b' } } } },
        ],
      },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('UnprocessedItems');
    expect(typeof res.body.UnprocessedItems).toBe('object');
  });

  it('UnprocessedItems is empty object when all processed', async () => {
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-main': [
          { PutRequest: { Item: { pk: { S: 'bw-3' }, sk: { S: 'c' } } } },
        ],
      },
    });
    expect(res.status).toBe(200);
    expect(Object.keys(res.body.UnprocessedItems)).toHaveLength(0);
  });

  it('ConsumedCapacity is an array at INDEXES level', async () => {
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-main': [
          { PutRequest: { Item: { pk: { S: 'bw-cc' }, sk: { S: 'x' } } } },
        ],
      },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(Array.isArray(cc)).toBe(true);
    expect(cc[0]).toHaveProperty('TableName', 'parity-main');
    expect(cc[0]).toHaveProperty('CapacityUnits');
    expect(cc[0]).toHaveProperty('Table');
    expect(cc[0].Table).toHaveProperty('CapacityUnits');
  });

  it('ItemCollectionMetrics present on BatchWrite to LSI table', async () => {
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-lsi': [
          { PutRequest: { Item: { pk: { S: 'bw-lsi' }, sk: { S: 'a' }, createdAt: { S: '2026-01-01' } } } },
        ],
      },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    const icm = res.body.ItemCollectionMetrics;
    expect(icm).toBeDefined();
    expect(icm).toHaveProperty('parity-lsi');
    expect(Array.isArray(icm['parity-lsi'])).toBe(true);
    expect(icm['parity-lsi'][0]).toHaveProperty('ItemCollectionKey');
    expect(icm['parity-lsi'][0]).toHaveProperty('SizeEstimateRangeGB');
  });

  it('DeleteRequest in BatchWrite works', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'bw-del' }, sk: { S: '1' } },
    });
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-main': [
          { DeleteRequest: { Key: { pk: { S: 'bw-del' }, sk: { S: '1' } } } },
        ],
      },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('UnprocessedItems');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// TransactWriteItems
// ─────────────────────────────────────────────────────────────────────────────
describe('TransactWriteItems — response shape', () => {
  it('returns empty object on success (no capacity requested)', async () => {
    const res = await rawRequest('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'parity-main', Item: { pk: { S: 'tw-1' }, sk: { S: 'a' } } } },
        { Put: { TableName: 'parity-main', Item: { pk: { S: 'tw-2' }, sk: { S: 'b' } } } },
      ],
    });
    expect(res.status).toBe(200);
    // No ConsumedCapacity when not requested
    expect(res.body.ConsumedCapacity).toBeUndefined();
  });

  it('ConsumedCapacity is an array at INDEXES level', async () => {
    const res = await rawRequest('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'parity-main', Item: { pk: { S: 'tw-cc1' }, sk: { S: 'a' } } } },
      ],
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(Array.isArray(cc)).toBe(true);
    expect(cc[0]).toHaveProperty('TableName', 'parity-main');
    expect(cc[0]).toHaveProperty('CapacityUnits');
    expect(cc[0]).toHaveProperty('Table');
  });

  it('TransactionCanceledException has __type and CancellationReasons', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'tw-cancel' }, sk: { S: '1' }, status: { S: 'locked' } },
    });
    const res = await rawRequest('TransactWriteItems', {
      TransactItems: [
        {
          ConditionCheck: {
            TableName: 'parity-main',
            Key: { pk: { S: 'tw-cancel' }, sk: { S: '1' } },
            ConditionExpression: 'status = :s',
            ExpressionAttributeValues: { ':s': { S: 'unlocked' } },
          },
        },
      ],
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('TransactionCanceledException');
    expect(res.body).toHaveProperty('message');
    expect(res.body).toHaveProperty('CancellationReasons');
    expect(Array.isArray(res.body.CancellationReasons)).toBe(true);
  });

  it('ItemCollectionMetrics in TransactWriteItems on LSI table', async () => {
    const res = await rawRequest('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'parity-lsi', Item: { pk: { S: 'tw-lsi' }, sk: { S: 'a' }, createdAt: { S: '2026-03-01' } } } },
      ],
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(res.status).toBe(200);
    const icm = res.body.ItemCollectionMetrics;
    expect(icm).toBeDefined();
    expect(icm).toHaveProperty('parity-lsi');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// TransactGetItems
// ─────────────────────────────────────────────────────────────────────────────
describe('TransactGetItems — response shape', () => {
  beforeAll(async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'parity-main',
      Item: { pk: { S: 'tg-1' }, sk: { S: 'a' }, val: { N: '100' } },
    }));
    await ddb.send(new PutItemCommand({
      TableName: 'parity-main',
      Item: { pk: { S: 'tg-2' }, sk: { S: 'b' }, val: { N: '200' } },
    }));
  });

  it('returns Responses array', async () => {
    const res = await rawRequest('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'tg-1' }, sk: { S: 'a' } } } },
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'tg-2' }, sk: { S: 'b' } } } },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Responses');
    expect(Array.isArray(res.body.Responses)).toBe(true);
    expect(res.body.Responses).toHaveLength(2);
  });

  it('each Response entry has Item field', async () => {
    const res = await rawRequest('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'tg-1' }, sk: { S: 'a' } } } },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body.Responses[0]).toHaveProperty('Item');
    expect(res.body.Responses[0].Item.pk).toEqual({ S: 'tg-1' });
  });

  it('missing item in TransactGet returns empty object in Responses', async () => {
    const res = await rawRequest('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'no-exist' }, sk: { S: 'x' } } } },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body.Responses[0]).toBeDefined();
    // Missing items should have no Item key (empty object)
    expect(res.body.Responses[0].Item).toBeUndefined();
  });

  it('ConsumedCapacity is an array at INDEXES level', async () => {
    const res = await rawRequest('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'tg-1' }, sk: { S: 'a' } } } },
      ],
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.body.ConsumedCapacity;
    expect(Array.isArray(cc)).toBe(true);
    expect(cc[0]).toHaveProperty('TableName', 'parity-main');
    expect(cc[0]).toHaveProperty('CapacityUnits');
    expect(cc[0]).toHaveProperty('Table');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// UpdateTable
// ─────────────────────────────────────────────────────────────────────────────
describe('UpdateTable — response shape', () => {
  it('returns TableDescription with TableName and TableStatus', async () => {
    const res = await rawRequest('UpdateTable', {
      TableName: 'parity-main',
      GlobalSecondaryIndexUpdates: [
        {
          Create: {
            IndexName: 'new-gsi',
            KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
            Projection: { ProjectionType: 'ALL' },
          },
        },
      ],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('TableDescription');
    expect(res.body.TableDescription).toHaveProperty('TableName', 'parity-main');
    expect(res.body.TableDescription).toHaveProperty('TableStatus', 'UPDATING');
    expect(res.body.TableDescription).toHaveProperty('KeySchema');
  });

  it('error on non-existent table', async () => {
    const res = await rawRequest('UpdateTable', {
      TableName: 'ghost-table',
      GlobalSecondaryIndexUpdates: [],
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DeleteTable
// ─────────────────────────────────────────────────────────────────────────────
describe('DeleteTable — response shape', () => {
  it('returns TableDescription with DELETING status', async () => {
    // Create a disposable table
    await rawRequest('CreateTable', {
      TableName: 'parity-delete-me',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
    });
    const res = await rawRequest('DeleteTable', { TableName: 'parity-delete-me' });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('TableDescription');
    expect(res.body.TableDescription).toHaveProperty('TableName', 'parity-delete-me');
    expect(res.body.TableDescription).toHaveProperty('TableStatus', 'DELETING');
    expect(res.body.TableDescription).toHaveProperty('KeySchema');
  });

  it('error on non-existent table', async () => {
    const res = await rawRequest('DeleteTable', { TableName: 'no-exist-table' });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Streams operations
// ─────────────────────────────────────────────────────────────────────────────
describe('Streams — response shapes', () => {
  let streamArn: string | undefined;

  beforeAll(async () => {
    // Create a stream-enabled table via internal API
    await createTable(store, {
      tableName: 'parity-stream-tbl',
      hashKey: { name: 'id', type: 'S' },
      streamEnabled: true,
    });
    // Write an item to generate a stream record
    await rawRequest('PutItem', {
      TableName: 'parity-stream-tbl',
      Item: { id: { S: 'stream-item-1' } },
    });
  });

  it('ListStreams returns Streams array with correct entry shape', async () => {
    const res = await rawRequest('ListStreams', {});
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Streams');
    expect(Array.isArray(res.body.Streams)).toBe(true);
    // Find our stream
    const tblStream = res.body.Streams.find((s: any) => s.TableName === 'parity-stream-tbl');
    expect(tblStream).toBeDefined();
    expect(tblStream).toHaveProperty('StreamArn');
    expect(typeof tblStream.StreamArn).toBe('string');
    expect(tblStream).toHaveProperty('TableName', 'parity-stream-tbl');
    expect(tblStream).toHaveProperty('StreamLabel');
    streamArn = tblStream.StreamArn;
  });

  it('DescribeStream returns StreamDescription with required fields', async () => {
    expect(streamArn).toBeDefined();
    const res = await rawRequest('DescribeStream', { StreamArn: streamArn });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('StreamDescription');
    const sd = res.body.StreamDescription;
    expect(sd).toHaveProperty('StreamArn', streamArn);
    expect(sd).toHaveProperty('TableName', 'parity-stream-tbl');
    expect(sd).toHaveProperty('StreamStatus');
    expect(sd).toHaveProperty('StreamViewType');
    expect(sd).toHaveProperty('Shards');
    expect(Array.isArray(sd.Shards)).toBe(true);
    expect(sd.Shards.length).toBeGreaterThanOrEqual(1);
    const shard = sd.Shards[0];
    expect(shard).toHaveProperty('ShardId');
    expect(shard).toHaveProperty('SequenceNumberRange');
    expect(shard.SequenceNumberRange).toHaveProperty('StartingSequenceNumber');
  });

  it('GetShardIterator returns ShardIterator string', async () => {
    expect(streamArn).toBeDefined();
    const desc = await rawRequest('DescribeStream', { StreamArn: streamArn });
    const shardId = desc.body.StreamDescription.Shards[0].ShardId;
    const res = await rawRequest('GetShardIterator', {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('ShardIterator');
    expect(typeof res.body.ShardIterator).toBe('string');
    expect(res.body.ShardIterator.length).toBeGreaterThan(0);
  });

  it('GetRecords returns Records array with proper shape', async () => {
    expect(streamArn).toBeDefined();
    const desc = await rawRequest('DescribeStream', { StreamArn: streamArn });
    // Multi-shard streams (Fix 3): the PutItem record could land on any
    // shard based on its partition-key hash. Fan out across all shards
    // and pick whichever returned records.
    const shards: Array<{ ShardId: string }> = desc.body.StreamDescription.Shards;
    let allRecords: Array<{ eventID: string; eventName: string; dynamodb: object }> = [];
    for (const shard of shards) {
      const iterRes = await rawRequest('GetShardIterator', {
        StreamArn: streamArn,
        ShardId: shard.ShardId,
        ShardIteratorType: 'TRIM_HORIZON',
      });
      const res = await rawRequest('GetRecords', { ShardIterator: iterRes.body.ShardIterator });
      expect(res.status).toBe(200);
      expect(res.body).toHaveProperty('Records');
      expect(Array.isArray(res.body.Records)).toBe(true);
      allRecords = allRecords.concat(res.body.Records);
    }
    expect(allRecords.length).toBeGreaterThanOrEqual(1);
    const record = allRecords[0];
    expect(record).toHaveProperty('eventID');
    expect(record).toHaveProperty('eventName');
    expect(record).toHaveProperty('dynamodb');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Error shape validation
// ─────────────────────────────────────────────────────────────────────────────
describe('Error shapes — __type and message', () => {
  it('ValidationException has correct shape', async () => {
    const res = await rawRequest('PutItem', {
      TableName: '', // invalid table name
      Item: {},
    });
    expect(res.status).toBe(400);
    expect(res.body).toHaveProperty('__type', 'ValidationException');
    expect(res.body).toHaveProperty('message');
    expect(typeof res.body.message).toBe('string');
    expect(res.body.message.length).toBeGreaterThan(0);
  });

  it('ResourceNotFoundException has correct shape', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'nonexistent-table-xyz',
      Key: { id: { S: 'x' } },
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ResourceNotFoundException');
    expect(typeof res.body.message).toBe('string');
  });

  it('UnknownOperationException for invalid action', async () => {
    const res = await fetch(`http://127.0.0.1:${port}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': 'DynamoDB_20120810.BogusAction',
      },
      body: JSON.stringify({}),
    });
    const json = await res.json();
    expect(res.status).toBe(400);
    expect(json.__type).toBe('UnknownOperationException');
    expect(json).toHaveProperty('message');
  });

  it('ConditionalCheckFailedException shape', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-simple',
      Item: { id: { S: 'err-cond' } },
    });
    const res = await rawRequest('PutItem', {
      TableName: 'parity-simple',
      Item: { id: { S: 'err-cond' } },
      ConditionExpression: 'attribute_not_exists(id)',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(typeof res.body.message).toBe('string');
  });

  it('TransactionCanceledException shape', async () => {
    await rawRequest('PutItem', {
      TableName: 'parity-simple',
      Item: { id: { S: 'tx-err' }, val: { S: 'a' } },
    });
    const res = await rawRequest('TransactWriteItems', {
      TransactItems: [{
        ConditionCheck: {
          TableName: 'parity-simple',
          Key: { id: { S: 'tx-err' } },
          ConditionExpression: 'val = :v',
          ExpressionAttributeValues: { ':v': { S: 'wrong' } },
        },
      }],
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('TransactionCanceledException');
    expect(res.body).toHaveProperty('message');
    expect(res.body).toHaveProperty('CancellationReasons');
    expect(Array.isArray(res.body.CancellationReasons)).toBe(true);
    expect(res.body.CancellationReasons.length).toBe(1);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DescribeEndpoints
// ─────────────────────────────────────────────────────────────────────────────
describe('DescribeEndpoints — response shape', () => {
  it('returns Endpoints array with Address and CachePeriodInMinutes', async () => {
    const res = await rawRequest('DescribeEndpoints', {});
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Endpoints');
    expect(Array.isArray(res.body.Endpoints)).toBe(true);
    expect(res.body.Endpoints.length).toBeGreaterThanOrEqual(1);
    const ep = res.body.Endpoints[0];
    expect(ep).toHaveProperty('Address');
    expect(typeof ep.Address).toBe('string');
    expect(ep).toHaveProperty('CachePeriodInMinutes');
    expect(typeof ep.CachePeriodInMinutes).toBe('number');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DescribeLimits
// ─────────────────────────────────────────────────────────────────────────────
describe('DescribeLimits — response shape', () => {
  it('returns account and table capacity limits', async () => {
    const res = await rawRequest('DescribeLimits', {});
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('AccountMaxReadCapacityUnits');
    expect(typeof res.body.AccountMaxReadCapacityUnits).toBe('number');
    expect(res.body).toHaveProperty('AccountMaxWriteCapacityUnits');
    expect(typeof res.body.AccountMaxWriteCapacityUnits).toBe('number');
    expect(res.body).toHaveProperty('TableMaxReadCapacityUnits');
    expect(typeof res.body.TableMaxReadCapacityUnits).toBe('number');
    expect(res.body).toHaveProperty('TableMaxWriteCapacityUnits');
    expect(typeof res.body.TableMaxWriteCapacityUnits).toBe('number');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// PascalCase key validation across operations
// ─────────────────────────────────────────────────────────────────────────────
describe('PascalCase response keys', () => {
  it('CreateTable response uses PascalCase', async () => {
    const res = await rawRequest('CreateTable', {
      TableName: 'pascal-test-1',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
    });
    expect(res.status).toBe(200);
    // Check that keys are PascalCase, not camelCase
    const keys = Object.keys(res.body);
    expect(keys).toContain('TableDescription');
    expect(keys).not.toContain('tableDescription');
  });

  it('Query response uses PascalCase', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
    });
    const keys = Object.keys(res.body);
    expect(keys).toContain('Items');
    expect(keys).toContain('Count');
    expect(keys).toContain('ScannedCount');
    expect(keys).not.toContain('items');
    expect(keys).not.toContain('count');
    expect(keys).not.toContain('scannedCount');
  });

  it('BatchGetItem response uses PascalCase', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [{ pk: { S: 'batch-g1' }, sk: { S: 'a' } }],
        },
      },
    });
    const keys = Object.keys(res.body);
    expect(keys).toContain('Responses');
    expect(keys).toContain('UnprocessedKeys');
    expect(keys).not.toContain('responses');
    expect(keys).not.toContain('unprocessedKeys');
  });

  it('BatchWriteItem response uses PascalCase', async () => {
    const res = await rawRequest('BatchWriteItem', {
      RequestItems: {
        'parity-main': [
          { PutRequest: { Item: { pk: { S: 'pascal-bw' }, sk: { S: 'x' } } } },
        ],
      },
    });
    const keys = Object.keys(res.body);
    expect(keys).toContain('UnprocessedItems');
    expect(keys).not.toContain('unprocessedItems');
  });

  it('TransactGetItems response uses PascalCase', async () => {
    const res = await rawRequest('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'parity-main', Key: { pk: { S: 'tg-1' }, sk: { S: 'a' } } } },
      ],
    });
    const keys = Object.keys(res.body);
    expect(keys).toContain('Responses');
    expect(keys).not.toContain('responses');
  });

  it('DescribeTable response uses PascalCase', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    const tableKeys = Object.keys(res.body.Table);
    expect(tableKeys).toContain('TableName');
    expect(tableKeys).toContain('TableStatus');
    expect(tableKeys).toContain('KeySchema');
    expect(tableKeys).not.toContain('tableName');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ConsumedCapacity shape deep validation
// ─────────────────────────────────────────────────────────────────────────────
describe('ConsumedCapacity deep shape', () => {
  it('INDEXES level has Table sub-object with CapacityUnits', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cc-deep' }, sk: { S: '1' } },
      ReturnConsumedCapacity: 'INDEXES',
    });
    const cc = res.body.ConsumedCapacity;
    expect(cc.TableName).toBe('parity-main');
    expect(typeof cc.CapacityUnits).toBe('number');
    expect(cc.CapacityUnits).toBeGreaterThanOrEqual(1);
    expect(cc.Table).toBeDefined();
    expect(typeof cc.Table.CapacityUnits).toBe('number');
  });

  it('TOTAL level has no Table sub-object', async () => {
    const res = await rawRequest('GetItem', {
      TableName: 'parity-main',
      Key: { pk: { S: 'cc-deep' }, sk: { S: '1' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    const cc = res.body.ConsumedCapacity;
    expect(cc.TableName).toBe('parity-main');
    expect(typeof cc.CapacityUnits).toBe('number');
    expect(cc.Table).toBeUndefined();
  });

  it('NONE level returns no ConsumedCapacity', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'parity-main',
      Item: { pk: { S: 'cc-none' }, sk: { S: '1' } },
      ReturnConsumedCapacity: 'NONE',
    });
    expect(res.body.ConsumedCapacity).toBeUndefined();
  });

  it('BatchGetItem INDEXES has array of ConsumedCapacity with Table', async () => {
    const res = await rawRequest('BatchGetItem', {
      RequestItems: {
        'parity-main': {
          Keys: [{ pk: { S: 'cc-deep' }, sk: { S: '1' } }],
        },
      },
      ReturnConsumedCapacity: 'INDEXES',
    });
    const ccList = res.body.ConsumedCapacity;
    expect(Array.isArray(ccList)).toBe(true);
    for (const cc of ccList) {
      expect(cc).toHaveProperty('TableName');
      expect(cc).toHaveProperty('CapacityUnits');
      expect(cc).toHaveProperty('Table');
      expect(cc.Table).toHaveProperty('CapacityUnits');
    }
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Pagination token (LastEvaluatedKey) shape
// ─────────────────────────────────────────────────────────────────────────────
describe('Pagination token (LastEvaluatedKey) shape', () => {
  it('Query LEK contains exactly the key attributes of the table', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
      Limit: 1,
    });
    const lek = res.body.LastEvaluatedKey;
    expect(lek).toBeDefined();
    // Table has pk (HASH) + sk (RANGE)
    expect(lek).toHaveProperty('pk');
    expect(lek).toHaveProperty('sk');
    // Values are proper AttributeValue maps
    expect(lek.pk).toHaveProperty('S');
    expect(lek.sk).toHaveProperty('S');
  });

  it('Scan LEK contains key attributes', async () => {
    const res = await rawRequest('Scan', {
      TableName: 'parity-main',
      Limit: 1,
    });
    if (res.body.LastEvaluatedKey) {
      const lek = res.body.LastEvaluatedKey;
      expect(lek).toHaveProperty('pk');
      expect(lek.pk).toHaveProperty('S');
      expect(lek).toHaveProperty('sk');
      expect(lek.sk).toHaveProperty('S');
    }
  });

  it('Query with ExclusiveStartKey resumes correctly', async () => {
    // First page
    const page1 = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
      Limit: 2,
    });
    expect(page1.body.LastEvaluatedKey).toBeDefined();

    // Second page using LEK
    const page2 = await rawRequest('Query', {
      TableName: 'parity-main',
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'qry' } },
      Limit: 2,
      ExclusiveStartKey: page1.body.LastEvaluatedKey,
    });
    expect(page2.status).toBe(200);
    expect(page2.body.Count).toBe(2);
    // Items should be different from page 1
    expect(page2.body.Items[0].sk.S).not.toBe(page1.body.Items[0].sk.S);
  });

  it('GSI query includes GSI key attributes in LEK', async () => {
    const res = await rawRequest('Query', {
      TableName: 'parity-main',
      IndexName: 'gsi-index',
      KeyConditionExpression: 'gsiPk = :g',
      ExpressionAttributeValues: { ':g': { S: 'g1' } },
      Limit: 1,
    });
    if (res.body.LastEvaluatedKey) {
      const lek = res.body.LastEvaluatedKey;
      // GSI LEK should contain the GSI key attributes AND the table key attributes
      expect(lek).toHaveProperty('gsiPk');
      expect(lek).toHaveProperty('pk');
      expect(lek).toHaveProperty('sk');
    }
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// DescribeTimeToLive / UpdateTimeToLive
// ─────────────────────────────────────────────────────────────────────────────
describe('TTL operations — response shape', () => {
  it('DescribeTimeToLive returns TimeToLiveDescription', async () => {
    const res = await rawRequest('DescribeTimeToLive', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('TimeToLiveDescription');
    expect(res.body.TimeToLiveDescription).toHaveProperty('TimeToLiveStatus');
    expect(['ENABLED', 'DISABLED']).toContain(res.body.TimeToLiveDescription.TimeToLiveStatus);
  });

  it('UpdateTimeToLive returns TimeToLiveSpecification', async () => {
    const res = await rawRequest('UpdateTimeToLive', {
      TableName: 'parity-main',
      TimeToLiveSpecification: {
        Enabled: true,
        AttributeName: 'ttl',
      },
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('TimeToLiveSpecification');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Tag operations
// ─────────────────────────────────────────────────────────────────────────────
describe('Tag operations — response shapes', () => {
  it('TagResource returns empty on success', async () => {
    const res = await rawRequest('TagResource', {
      ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/parity-main',
      Tags: [{ Key: 'env', Value: 'test' }],
    });
    expect(res.status).toBe(200);
  });

  it('ListTagsOfResource returns Tags array', async () => {
    const res = await rawRequest('ListTagsOfResource', {
      ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/parity-main',
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Tags');
    expect(Array.isArray(res.body.Tags)).toBe(true);
  });

  it('UntagResource returns empty on success', async () => {
    const res = await rawRequest('UntagResource', {
      ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/parity-main',
      TagKeys: ['env'],
    });
    expect(res.status).toBe(200);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// PartiQL operations
// ─────────────────────────────────────────────────────────────────────────────
describe('PartiQL operations — response shapes', () => {
  it('ExecuteStatement returns Items array', async () => {
    const res = await rawRequest('ExecuteStatement', {
      Statement: `SELECT * FROM "parity-simple" WHERE "id" = 'err-cond'`,
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Items');
    expect(Array.isArray(res.body.Items)).toBe(true);
  });

  it('BatchExecuteStatement returns Responses array', async () => {
    const res = await rawRequest('BatchExecuteStatement', {
      Statements: [
        { Statement: `SELECT * FROM "parity-simple" WHERE "id" = 'err-cond'` },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Responses');
    expect(Array.isArray(res.body.Responses)).toBe(true);
  });

  it('ExecuteTransaction returns Responses array', async () => {
    const res = await rawRequest('ExecuteTransaction', {
      TransactStatements: [
        { Statement: `SELECT * FROM "parity-simple" WHERE "id" = 'err-cond'` },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body).toHaveProperty('Responses');
    expect(Array.isArray(res.body.Responses)).toBe(true);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Wire-shape parity: GSI fields (Bug 2), ProvisionedThroughput (Bug 3),
// LatestStreamLabel (Bug 5), TableClassSummary (Bug 6), DeleteTable shape (Bug 1),
// DescribeStream ParentShardId (Bug 4)
// ─────────────────────────────────────────────────────────────────────────────
describe('DescribeTable — GSI wire-shape parity', () => {
  it('GSI entry includes ProvisionedThroughput with NumberOfDecreasesToday', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    const gsi = res.body.Table.GlobalSecondaryIndexes[0];
    expect(gsi).toHaveProperty('ProvisionedThroughput');
    expect(gsi.ProvisionedThroughput).toHaveProperty('ReadCapacityUnits');
    expect(gsi.ProvisionedThroughput).toHaveProperty('WriteCapacityUnits');
    expect(gsi.ProvisionedThroughput).toHaveProperty('NumberOfDecreasesToday', 0);
  });

  it('GSI entry includes IndexArn in the correct ARN format', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    const gsi = res.body.Table.GlobalSecondaryIndexes[0];
    expect(gsi).toHaveProperty('IndexArn');
    expect(typeof gsi.IndexArn).toBe('string');
    expect(gsi.IndexArn).toContain('/index/');
    expect(gsi.IndexArn).toContain('parity-main');
  });

  it('GSI entry includes Backfilling: false', async () => {
    const res = await rawRequest('DescribeTable', { TableName: 'parity-main' });
    expect(res.status).toBe(200);
    const gsi = res.body.Table.GlobalSecondaryIndexes[0];
    expect(gsi).toHaveProperty('Backfilling', false);
  });
});

describe('DescribeTable — provisioned table ProvisionedThroughput shape', () => {
  const provTableName = 'parity-provisioned-shape';

  beforeAll(async () => {
    await rawRequest('CreateTable', {
      TableName: provTableName,
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
  });

  it('Table.ProvisionedThroughput includes NumberOfDecreasesToday === 0', async () => {
    const res = await rawRequest('DescribeTable', { TableName: provTableName });
    expect(res.status).toBe(200);
    const pt = res.body.Table.ProvisionedThroughput;
    expect(pt).toBeDefined();
    expect(pt).toHaveProperty('ReadCapacityUnits', 5);
    expect(pt).toHaveProperty('WriteCapacityUnits', 5);
    expect(pt).toHaveProperty('NumberOfDecreasesToday', 0);
  });
});

describe('DescribeTable — LatestStreamLabel alongside LatestStreamArn', () => {
  const streamTableName = 'parity-stream-label';

  beforeAll(async () => {
    await rawRequest('CreateTable', {
      TableName: streamTableName,
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    });
  });

  it('emits both LatestStreamArn and LatestStreamLabel', async () => {
    const res = await rawRequest('DescribeTable', { TableName: streamTableName });
    expect(res.status).toBe(200);
    const t = res.body.Table;
    expect(t).toHaveProperty('LatestStreamArn');
    expect(typeof t.LatestStreamArn).toBe('string');
    expect(t).toHaveProperty('LatestStreamLabel');
    expect(typeof t.LatestStreamLabel).toBe('string');
    expect(t.LatestStreamLabel.length).toBeGreaterThan(0);
  });
});

describe('DescribeTable — TableClassSummary shape', () => {
  const classTableName = 'parity-table-class';

  beforeAll(async () => {
    await rawRequest('CreateTable', {
      TableName: classTableName,
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
      TableClass: 'STANDARD_INFREQUENT_ACCESS',
    });
  });

  it('TableClassSummary includes TableClass', async () => {
    const res = await rawRequest('DescribeTable', { TableName: classTableName });
    expect(res.status).toBe(200);
    const summary = res.body.Table.TableClassSummary;
    expect(summary).toBeDefined();
    expect(summary).toHaveProperty('TableClass', 'STANDARD_INFREQUENT_ACCESS');
  });

  it('TableClassSummary.LastUpdateDateTime is emitted after UpdateTable changes class', async () => {
    await rawRequest('UpdateTable', {
      TableName: classTableName,
      TableClass: 'STANDARD',
    });
    const res = await rawRequest('DescribeTable', { TableName: classTableName });
    expect(res.status).toBe(200);
    const summary = res.body.Table.TableClassSummary;
    expect(summary).toBeDefined();
    expect(summary).toHaveProperty('TableClass', 'STANDARD');
    expect(summary).toHaveProperty('LastUpdateDateTime');
    expect(typeof summary.LastUpdateDateTime).toBe('number');
    expect(summary.LastUpdateDateTime).toBeGreaterThan(0);
  });
});

describe('DeleteTable — full TableDescription shape', () => {
  it('response includes AttributeDefinitions and full TableDescription fields', async () => {
    await rawRequest('CreateTable', {
      TableName: 'parity-delete-shape',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
        { AttributeName: 'gsiPk', AttributeType: 'S' },
      ],
      GlobalSecondaryIndexes: [{
        IndexName: 'gsi-del-idx',
        KeySchema: [{ AttributeName: 'gsiPk', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      }],
      BillingMode: 'PAY_PER_REQUEST',
    });

    const res = await rawRequest('DeleteTable', { TableName: 'parity-delete-shape' });
    expect(res.status).toBe(200);
    const td = res.body.TableDescription;
    expect(td).toBeDefined();
    // Full shape — not the old minimal stub
    expect(td).toHaveProperty('TableName', 'parity-delete-shape');
    expect(td).toHaveProperty('TableStatus', 'DELETING');
    expect(td).toHaveProperty('AttributeDefinitions');
    expect(Array.isArray(td.AttributeDefinitions)).toBe(true);
    expect(td.AttributeDefinitions.length).toBeGreaterThanOrEqual(2);
    expect(td).toHaveProperty('KeySchema');
    expect(td).toHaveProperty('TableArn');
    expect(td).toHaveProperty('CreationDateTime');
    expect(td).toHaveProperty('BillingModeSummary');
    // GSI present with new fields
    expect(td).toHaveProperty('GlobalSecondaryIndexes');
    const gsi = td.GlobalSecondaryIndexes[0];
    expect(gsi).toHaveProperty('IndexArn');
    expect(gsi).toHaveProperty('Backfilling', false);
  });
});

describe('DescribeStream — ParentShardId on split shards', () => {
  it('child shards include ParentShardId after a shard split', async () => {
    // Create a fresh store with a single-shard stream so we can easily identify the parent.
    const { ItemStore: IS } = await import('../src/store/ItemStore');
    const { createTable: ct } = await import('../src/operations/create-table');
    const { describeStream } = await import('../src/operations/streams');

    const s = new IS();
    s.streams.defaultInitialShards = 1;
    await ct(s, {
      tableName: 'split-test',
      hashKey: { name: 'pk', type: 'S' },
      streamEnabled: true,
      streamViewType: 'NEW_AND_OLD_IMAGES',
    });

    const arn = s.streams.getStreamArn('split-test')!;
    const beforeSplit = s.streams.describeStream(arn);
    const parentId = beforeSplit.streamDescription.shards[0].shardId;

    // Split the parent shard.
    s.streams.splitShard('split-test', parentId);

    // Use the wire-layer describeStream (operations/streams.ts) to verify ParentShardId.
    const wireResp = describeStream(s, { StreamArn: arn }) as any;
    const shards = wireResp.StreamDescription.Shards;

    // After split: parent (closed) + 2 children. All 3 appear in DescribeStream.
    const children = shards.filter((sh: any) => sh.ParentShardId === parentId);
    expect(children).toHaveLength(2);
    for (const child of children) {
      expect(child.ParentShardId).toBe(parentId);
    }
  });
});

/*
 * ═══════════════════════════════════════════════════════════════════════════════
 * PARITY VALIDATION SUMMARY
 * ═══════════════════════════════════════════════════════════════════════════════
 *
 * Operations validated:
 *   - CreateTable:         TableDescription shape, duplicate error shape
 *   - ListTables:          TableNames array of strings
 *   - DescribeTable:       Table with KeySchema, GSIs, LSIs, ItemCount, etc.
 *   - PutItem:             ConsumedCapacity (INDEXES/TOTAL/NONE), ItemCollectionMetrics, error codes
 *   - GetItem:             Item presence/absence, ConsumedCapacity, error codes
 *   - UpdateItem:          ConsumedCapacity, ItemCollectionMetrics, error codes
 *   - DeleteItem:          ConsumedCapacity, ItemCollectionMetrics, Attributes
 *   - Query:               Items/Count/ScannedCount, LastEvaluatedKey shape, ConsumedCapacity
 *   - Scan:                Items/Count/ScannedCount, LastEvaluatedKey shape, ConsumedCapacity
 *   - BatchGetItem:        Responses, UnprocessedKeys always present, ConsumedCapacity array
 *   - BatchWriteItem:      UnprocessedItems always present, ConsumedCapacity array, ItemCollectionMetrics
 *   - TransactWriteItems:  ConsumedCapacity array, TransactionCanceledException, ItemCollectionMetrics
 *   - TransactGetItems:    Responses array, empty object for missing items, ConsumedCapacity array
 *   - UpdateTable:         TableDescription shape
 *   - DeleteTable:         TableDescription with DELETING status
 *   - ListStreams:         Streams array
 *   - DescribeStream:      StreamDescription shape
 *   - GetShardIterator:    ShardIterator string
 *   - GetRecords:          Records array
 *   - DescribeTimeToLive:  TimeToLiveDescription with status
 *   - UpdateTimeToLive:    TimeToLiveSpecification
 *   - TagResource:         Empty success
 *   - UntagResource:       Empty success
 *   - ListTagsOfResource:  Tags array
 *   - CreateBackup:        BackupDetails
 *   - DescribeBackup:      BackupDescription
 *   - DeleteBackup:        BackupDescription
 *   - ListBackups:         BackupSummaries array
 *   - ExecuteStatement:    Items array
 *   - BatchExecuteStatement: Responses array
 *   - ExecuteTransaction:  Responses array
 *
 * Error shapes validated:
 *   - ValidationException (__type + message)
 *   - ResourceNotFoundException (__type + message)
 *   - ResourceInUseException (__type + message)
 *   - ConditionalCheckFailedException (__type + message)
 *   - TransactionCanceledException (__type + message + CancellationReasons)
 *   - UnknownOperationException (__type + message)
 *
 * Edge cases validated:
 *   - ConsumedCapacity at INDEXES vs TOTAL vs NONE
 *   - ItemCollectionMetrics presence only on tables with LSIs
 *   - UnprocessedKeys/UnprocessedItems always present (even when empty)
 *   - LastEvaluatedKey proper DDB key shape (includes GSI keys)
 *   - PascalCase keys across all operations
 * ═══════════════════════════════════════════════════════════════════════════════
 */
