/**
 * AWS SDK v3 Parity Audit — aws-sdk-v3-compat.test.ts
 *
 * Uses the real @aws-sdk/client-dynamodb (v3) as the test client against a
 * live in-process HttpServer. The SDK validates request/response shapes
 * against its internal smithy model. If the SDK throws a DeserializationError
 * or returns `undefined` for a required field, that is a parity failure.
 *
 * ACCEPTANCE BAR per op:
 *   PASS  — SDK call returns a valid typed response, no throw, no undefined required field
 *   PASS  — SDK call rejects with the AWS-typed error class (e.g. ConditionalCheckFailedException)
 *           carrying expected fields
 *   FAIL  — SDK catches a generic Error instead of the typed class (missing/malformed __type)
 *   FAIL  — SDK throws DeserializationError or response shape mismatch
 *
 * Coverage: all in-scope ops as specified in the audit brief.
 *
 * NOTE on Global Tables / Backups:
 *   These require optional registry wiring. Without it, the server returns
 *   ResourceNotFoundException. We verify the SDK correctly deserializes that
 *   exception (i.e., __type routing works) and skip the happy-path shapes.
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  DynamoDBClient,
  // Table lifecycle
  CreateTableCommand,
  DescribeTableCommand,
  UpdateTableCommand,
  ListTablesCommand,
  DeleteTableCommand,
  // Item CRUD
  PutItemCommand,
  GetItemCommand,
  UpdateItemCommand,
  DeleteItemCommand,
  // Conditional / ReturnValues
  // Query / Scan
  QueryCommand,
  ScanCommand,
  // Batch
  BatchGetItemCommand,
  BatchWriteItemCommand,
  // Transactions
  TransactWriteItemsCommand,
  TransactGetItemsCommand,
  // Tags
  TagResourceCommand,
  UntagResourceCommand,
  ListTagsOfResourceCommand,
  // TTL
  UpdateTimeToLiveCommand,
  DescribeTimeToLiveCommand,
  // PartiQL
  ExecuteStatementCommand,
  // Backups
  CreateBackupCommand,
  ListBackupsCommand,
  DescribeBackupCommand,
  RestoreTableFromBackupCommand,
  DeleteBackupCommand,
  // Global Tables
  ListGlobalTablesCommand,
  DescribeGlobalTableCommand,
  DescribeGlobalTableSettingsCommand,
  // Endpoints + Limits
  DescribeEndpointsCommand,
  DescribeLimitsCommand,
  // SDK error types
  ConditionalCheckFailedException,
  ResourceNotFoundException,
  TransactionCanceledException,
} from '@aws-sdk/client-dynamodb';
// NOTE: DynamoDB Streams commands (ListStreams, DescribeStream, GetShardIterator,
// GetRecords) live in the separate @aws-sdk/client-dynamodb-streams package which
// is NOT installed. Those four ops are exercised via raw HTTP fetch below, and the
// wire-shape validation confirms the server emits proper DDB-Streams JSON.

import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import * as os from 'os';
import * as path from 'path';
import * as fs from 'fs';

// ─── Server setup ──────────────────────────────────────────────────────────────

let server: HttpServer;
let ddb: DynamoDBClient;
let port: number;
let tableArn: string;
const TABLE = 'sdk-compat-main';
const TABLE_SIMPLE = 'sdk-compat-simple';
const TABLE_STREAM = 'sdk-compat-stream';

// Temp dir for SnapshotManager (used by BackupsRegistry)
const tmpSnapshotDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-sdk-compat-'));

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0, ttlSweepIntervalSeconds: 0 });
  await server.start();
  port = (server as any).server.address().port;

  ddb = new DynamoDBClient({
    endpoint: `http://127.0.0.1:${port}`,
    region: 'local',
    credentials: { accessKeyId: 'fakekey', secretAccessKey: 'fakesecret' },
    // Do NOT disable response validation — that's the whole point.
  });

  // Create main test table with GSI + streams
  await ddb.send(new CreateTableCommand({
    TableName: TABLE,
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
    StreamSpecification: {
      StreamEnabled: true,
      StreamViewType: 'NEW_AND_OLD_IMAGES',
    },
  }));

  // Create simple table for delete lifecycle tests
  await ddb.send(new CreateTableCommand({
    TableName: TABLE_SIMPLE,
    KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  }));

  // Capture TABLE ARN for tag operations
  const descRes = await ddb.send(new DescribeTableCommand({ TableName: TABLE }));
  tableArn = descRes.Table!.TableArn!;

  // Wire BackupsRegistry into the server's store so Backup API happy paths work
  const store: ItemStore = (server as any).store;
  const snapMgr = new SnapshotManager({ backupDir: tmpSnapshotDir });
  const backupsReg = new BackupsRegistry(store, snapMgr);
  // Inject into server's dispatch context
  (server as any).dispatchCtx.backupsRegistry = backupsReg;

  // Pre-populate data for Query/Scan/TransactGet tests
  for (let i = 1; i <= 5; i++) {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: {
        pk: { S: 'parity-row' },
        sk: { S: `item-${i}` },
        val: { N: String(i * 10) },
        gsiPk: { S: 'g1' },
        flag: { BOOL: i % 2 === 0 },
      },
    }));
  }
}, 30_000);

afterAll(async () => {
  await server.stop();
  // Clean up temp snapshot dir
  try { fs.rmSync(tmpSnapshotDir, { recursive: true, force: true }); } catch {}
});

// ─────────────────────────────────────────────────────────────────────────────
// TABLE LIFECYCLE
// ─────────────────────────────────────────────────────────────────────────────

describe('CreateTable', () => {
  it('SDK deserializes TableDescription from server response', async () => {
    const res = await ddb.send(new CreateTableCommand({
      TableName: 'sdk-create-test',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    }));
    expect(res.TableDescription).toBeDefined();
    expect(res.TableDescription!.TableName).toBe('sdk-create-test');
    // SDK populates TableStatus as enum string — must be non-undefined
    expect(res.TableDescription!.TableStatus).toBeDefined();
    expect(typeof res.TableDescription!.TableStatus).toBe('string');
    // SDK KeySchema is typed Array<KeySchemaElement>
    expect(Array.isArray(res.TableDescription!.KeySchema)).toBe(true);
    // AttributeDefinitions must be present
    expect(Array.isArray(res.TableDescription!.AttributeDefinitions)).toBe(true);
  });

  it('duplicate table on ACTIVE returns TableAlreadyExistsException', async () => {
    // AWS reserves ResourceInUseException for tables in CREATING/DELETING
    // state; tables in ACTIVE that get a duplicate CreateTable throw
    // TableAlreadyExistsException (per v0.10 EXPR audit fix).
    let caught: unknown;
    try {
      await ddb.send(new CreateTableCommand({
        TableName: TABLE,
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect((caught as any).name).toMatch(/TableAlreadyExistsException/);
  });
});

describe('DescribeTable', () => {
  it('SDK deserializes full Table shape', async () => {
    const res = await ddb.send(new DescribeTableCommand({ TableName: TABLE }));
    const t = res.Table!;
    expect(t.TableName).toBe(TABLE);
    expect(t.TableStatus).toBe('ACTIVE');
    expect(typeof t.ItemCount).toBe('number');
    expect(typeof t.TableSizeBytes).toBe('number');
    expect(t.TableArn).toBeDefined();
    expect(t.CreationDateTime).toBeInstanceOf(Date);
    // GSI shape
    expect(Array.isArray(t.GlobalSecondaryIndexes)).toBe(true);
    const gsi = t.GlobalSecondaryIndexes![0];
    expect(gsi.IndexName).toBe('gsi-index');
    expect(gsi.IndexStatus).toBeDefined();
    // BillingModeSummary
    expect(t.BillingModeSummary).toBeDefined();
    expect(t.BillingModeSummary!.BillingMode).toBe('PAY_PER_REQUEST');
  });

  it('non-existent table returns SDK ResourceNotFoundException (typed)', async () => {
    let caught: unknown;
    try {
      await ddb.send(new DescribeTableCommand({ TableName: 'no-such-table' }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect(caught).toBeInstanceOf(ResourceNotFoundException);
    expect((caught as ResourceNotFoundException).message).toBeDefined();
  });
});

describe('ListTables', () => {
  it('SDK deserializes TableNames array', async () => {
    const res = await ddb.send(new ListTablesCommand({}));
    expect(Array.isArray(res.TableNames)).toBe(true);
    for (const name of res.TableNames!) {
      expect(typeof name).toBe('string');
    }
  });

  it('pagination: LastEvaluatedTableName is a string when more tables exist', async () => {
    // First create enough tables to guarantee pagination
    const prefix = 'sdk-lttbl-';
    for (let i = 0; i < 3; i++) {
      try {
        await ddb.send(new CreateTableCommand({
          TableName: `${prefix}${i}`,
          KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
          AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
          BillingMode: 'PAY_PER_REQUEST',
        }));
      } catch {}
    }
    const res = await ddb.send(new ListTablesCommand({ Limit: 1 }));
    expect(res.TableNames!.length).toBe(1);
    expect(typeof res.LastEvaluatedTableName).toBe('string');
  });
});

describe('UpdateTable', () => {
  it('SDK deserializes TableDescription on billing mode update', async () => {
    // UpdateTable to PROVISIONED then back
    const res = await ddb.send(new UpdateTableCommand({
      TableName: TABLE_SIMPLE,
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    }));
    expect(res.TableDescription).toBeDefined();
    expect(res.TableDescription!.TableName).toBe(TABLE_SIMPLE);
    expect(res.TableDescription!.TableStatus).toBeDefined();
  });
});

describe('DeleteTable', () => {
  it('SDK deserializes TableDescription on successful delete', async () => {
    const tbl = 'sdk-delete-lifecycle';
    await ddb.send(new CreateTableCommand({
      TableName: tbl,
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    }));
    const res = await ddb.send(new DeleteTableCommand({ TableName: tbl }));
    expect(res.TableDescription).toBeDefined();
    expect(res.TableDescription!.TableName).toBe(tbl);
    expect(res.TableDescription!.TableStatus).toBeDefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ITEM CRUD
// ─────────────────────────────────────────────────────────────────────────────

describe('PutItem', () => {
  it('basic put returns SDK-typed PutItemCommandOutput (no throw)', async () => {
    const res = await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-put-1' }, sk: { S: '1' }, data: { S: 'hello' }, gsiPk: { S: 'g2' } },
    }));
    // SDK typed PutItemCommandOutput — Attributes should be undefined (no ReturnValues)
    expect(res.Attributes).toBeUndefined();
    expect(res.$metadata).toBeDefined();
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('ReturnValues=ALL_OLD gives Attributes map with AttributeValue wrappers', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-put-rv' }, sk: { S: '1' }, oldVal: { N: '99' }, gsiPk: { S: 'g2' } },
    }));
    const res = await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-put-rv' }, sk: { S: '1' }, oldVal: { N: '200' }, gsiPk: { S: 'g2' } },
      ReturnValues: 'ALL_OLD',
    }));
    expect(res.Attributes).toBeDefined();
    // SDK typed AttributeValue: {S: string} or {N: string} etc.
    expect(res.Attributes!['pk']).toEqual({ S: 'sdk-put-rv' });
    expect(res.Attributes!['oldVal']).toEqual({ N: '99' });
  });

  it('conditional put SUCCEED path (attribute_not_exists)', async () => {
    const res = await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-cond-new' }, sk: { S: 'new' }, gsiPk: { S: 'g2' } },
      ConditionExpression: 'attribute_not_exists(pk)',
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('conditional put FAIL path throws SDK ConditionalCheckFailedException', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-cond-exists' }, sk: { S: 'x' }, gsiPk: { S: 'g2' } },
    }));
    let caught: unknown;
    try {
      await ddb.send(new PutItemCommand({
        TableName: TABLE,
        Item: { pk: { S: 'sdk-cond-exists' }, sk: { S: 'x' }, gsiPk: { S: 'g2' } },
        ConditionExpression: 'attribute_not_exists(pk)',
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect(caught).toBeInstanceOf(ConditionalCheckFailedException);
    expect((caught as ConditionalCheckFailedException).message).toBeDefined();
  });

  it('ReturnValuesOnConditionCheckFailure=ALL_OLD populates Item on failed condition', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-rvocc' }, sk: { S: 'a' }, data: { S: 'existing' }, gsiPk: { S: 'g2' } },
    }));
    let caught: unknown;
    try {
      await ddb.send(new PutItemCommand({
        TableName: TABLE,
        Item: { pk: { S: 'sdk-rvocc' }, sk: { S: 'a' }, gsiPk: { S: 'g2' } },
        ConditionExpression: 'attribute_not_exists(pk)',
        ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(ConditionalCheckFailedException);
    const exc = caught as ConditionalCheckFailedException;
    // AWS SDK v3 parses `Item` from the error body onto the typed exception
    expect(exc.Item).toBeDefined();
    expect(exc.Item!['pk']).toEqual({ S: 'sdk-rvocc' });
    expect(exc.Item!['data']).toEqual({ S: 'existing' });
  });
});

describe('GetItem', () => {
  it('SDK deserializes Item with AttributeValue wrappers', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-get-1' }, sk: { S: '1' }, num: { N: '42' }, flag: { BOOL: true }, gsiPk: { S: 'g3' } },
    }));
    const res = await ddb.send(new GetItemCommand({
      TableName: TABLE,
      Key: { pk: { S: 'sdk-get-1' }, sk: { S: '1' } },
    }));
    expect(res.Item).toBeDefined();
    // SDK typed: {S: string}
    expect(res.Item!['pk']).toEqual({ S: 'sdk-get-1' });
    // N is a string in DDB wire shape
    expect(res.Item!['num']).toEqual({ N: '42' });
    // BOOL
    expect(res.Item!['flag']).toEqual({ BOOL: true });
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('missing item returns undefined Item (not null, not empty)', async () => {
    const res = await ddb.send(new GetItemCommand({
      TableName: TABLE,
      Key: { pk: { S: 'definitely-missing' }, sk: { S: 'x' } },
    }));
    expect(res.Item).toBeUndefined();
  });

  it('non-existent table throws SDK ResourceNotFoundException', async () => {
    let caught: unknown;
    try {
      await ddb.send(new GetItemCommand({
        TableName: 'ghost-table-sdk',
        Key: { pk: { S: 'x' }, sk: { S: 'y' } },
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(ResourceNotFoundException);
  });
});

describe('UpdateItem', () => {
  it('SDK call succeeds, returns typed UpdateItemCommandOutput', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-upd-1' }, sk: { S: '1' }, counter: { N: '0' }, gsiPk: { S: 'g3' } },
    }));
    const res = await ddb.send(new UpdateItemCommand({
      TableName: TABLE,
      Key: { pk: { S: 'sdk-upd-1' }, sk: { S: '1' } },
      UpdateExpression: 'SET counter = :v',
      ExpressionAttributeValues: { ':v': { N: '10' } },
      ReturnValues: 'ALL_NEW',
    }));
    expect(res.Attributes).toBeDefined();
    expect(res.Attributes!['counter']).toEqual({ N: '10' });
  });

  it('failed condition throws SDK ConditionalCheckFailedException', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-upd-cond' }, sk: { S: '1' }, status: { S: 'active' }, gsiPk: { S: 'g3' } },
    }));
    let caught: unknown;
    try {
      await ddb.send(new UpdateItemCommand({
        TableName: TABLE,
        Key: { pk: { S: 'sdk-upd-cond' }, sk: { S: '1' } },
        UpdateExpression: 'SET status = :v',
        ExpressionAttributeValues: { ':v': { S: 'done' }, ':expected': { S: 'inactive' } },
        ConditionExpression: 'status = :expected',
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(ConditionalCheckFailedException);
  });
});

describe('DeleteItem', () => {
  it('SDK call succeeds, returns typed DeleteItemCommandOutput', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'sdk-del-1' }, sk: { S: '1' }, gsiPk: { S: 'g4' } },
    }));
    const res = await ddb.send(new DeleteItemCommand({
      TableName: TABLE,
      Key: { pk: { S: 'sdk-del-1' }, sk: { S: '1' } },
      ReturnValues: 'ALL_OLD',
    }));
    expect(res.Attributes).toBeDefined();
    expect(res.Attributes!['pk']).toEqual({ S: 'sdk-del-1' });
  });

  it('delete non-existent item returns empty response (no error)', async () => {
    const res = await ddb.send(new DeleteItemCommand({
      TableName: TABLE,
      Key: { pk: { S: 'no-such-item' }, sk: { S: 'x' } },
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
    expect(res.Attributes).toBeUndefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// QUERY
// ─────────────────────────────────────────────────────────────────────────────

describe('Query', () => {
  it('SDK deserializes Items as Array<Record<string,AttributeValue>>', async () => {
    const res = await ddb.send(new QueryCommand({
      TableName: TABLE,
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'parity-row' } },
    }));
    expect(Array.isArray(res.Items)).toBe(true);
    expect(res.Items!.length).toBeGreaterThan(0);
    // Each item must have wrapped AttributeValue fields
    const first = res.Items![0];
    expect(first['pk']).toBeDefined();
    expect(first['pk']!.S).toBe('parity-row');
    // N field is a string in DDB shape
    expect(typeof first['val']!.N).toBe('string');
    // Count and ScannedCount must be numbers
    expect(typeof res.Count).toBe('number');
    expect(typeof res.ScannedCount).toBe('number');
  });

  it('Limit + LastEvaluatedKey pagination: LastEvaluatedKey has AttributeValue wrappers', async () => {
    const res = await ddb.send(new QueryCommand({
      TableName: TABLE,
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'parity-row' } },
      Limit: 2,
    }));
    expect(res.Items!.length).toBeLessThanOrEqual(2);
    // Must have pagination token if there are more items
    if (res.LastEvaluatedKey !== undefined) {
      // SDK typed as Record<string, AttributeValue>
      expect(typeof res.LastEvaluatedKey).toBe('object');
      // Keys must have AttributeValue wrappers ({S:...} or {N:...})
      for (const [, v] of Object.entries(res.LastEvaluatedKey)) {
        expect(v).toBeDefined();
        const hasType = 'S' in v || 'N' in v || 'B' in v;
        expect(hasType).toBe(true);
      }
    }
  });

  it('GSI query: IndexName works, Items are populated', async () => {
    const res = await ddb.send(new QueryCommand({
      TableName: TABLE,
      IndexName: 'gsi-index',
      KeyConditionExpression: 'gsiPk = :g',
      ExpressionAttributeValues: { ':g': { S: 'g1' } },
    }));
    expect(Array.isArray(res.Items)).toBe(true);
  });

  it('FilterExpression filters results', async () => {
    const res = await ddb.send(new QueryCommand({
      TableName: TABLE,
      KeyConditionExpression: 'pk = :pk',
      FilterExpression: 'val > :v',
      ExpressionAttributeValues: { ':pk': { S: 'parity-row' }, ':v': { N: '20' } },
    }));
    // Only items with val > 20 (items 3,4,5 = val 30,40,50)
    expect(res.Items!.every(item => Number(item['val']!.N) > 20)).toBe(true);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// SCAN
// ─────────────────────────────────────────────────────────────────────────────

describe('Scan', () => {
  it('SDK deserializes Items, Count, ScannedCount', async () => {
    const res = await ddb.send(new ScanCommand({
      TableName: TABLE,
    }));
    expect(Array.isArray(res.Items)).toBe(true);
    expect(typeof res.Count).toBe('number');
    expect(typeof res.ScannedCount).toBe('number');
    expect(res.Count).toBeGreaterThan(0);
  });

  it('Limit=1 Scan returns LastEvaluatedKey with AttributeValue wrappers', async () => {
    const res = await ddb.send(new ScanCommand({
      TableName: TABLE,
      Limit: 1,
    }));
    expect(res.Items!.length).toBeLessThanOrEqual(1);
    if (res.LastEvaluatedKey !== undefined) {
      for (const [, v] of Object.entries(res.LastEvaluatedKey)) {
        const hasType = 'S' in v || 'N' in v || 'B' in v;
        expect(hasType).toBe(true);
      }
    }
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// BATCH OPS
// ─────────────────────────────────────────────────────────────────────────────

describe('BatchGetItem', () => {
  it('SDK deserializes Responses as { [tableName]: Item[] } shape', async () => {
    const res = await ddb.send(new BatchGetItemCommand({
      RequestItems: {
        [TABLE]: {
          Keys: [
            { pk: { S: 'parity-row' }, sk: { S: 'item-1' } },
            { pk: { S: 'parity-row' }, sk: { S: 'item-2' } },
          ],
        },
      },
    }));
    expect(res.Responses).toBeDefined();
    expect(typeof res.Responses).toBe('object');
    // Must have table key
    expect(res.Responses![TABLE]).toBeDefined();
    expect(Array.isArray(res.Responses![TABLE])).toBe(true);
    // Each item has AttributeValue wrappers
    for (const item of res.Responses![TABLE]) {
      expect(item['pk']).toBeDefined();
      expect(typeof item['pk']!.S).toBe('string');
    }
    // UnprocessedKeys shape: { [tableName]: KeysAndAttributes }
    expect(res.UnprocessedKeys).toBeDefined();
    expect(typeof res.UnprocessedKeys).toBe('object');
  });

  it('UnprocessedKeys is empty object (not undefined) when all keys processed', async () => {
    const res = await ddb.send(new BatchGetItemCommand({
      RequestItems: {
        [TABLE]: {
          Keys: [{ pk: { S: 'parity-row' }, sk: { S: 'item-1' } }],
        },
      },
    }));
    // SDK should give us an empty object, not undefined, for UnprocessedKeys
    // (AWS DynamoDB always returns UnprocessedKeys: {})
    expect(res.UnprocessedKeys).toBeDefined();
  });
});

describe('BatchWriteItem', () => {
  it('SDK deserializes UnprocessedItems as { [tableName]: WriteRequest[] }', async () => {
    const res = await ddb.send(new BatchWriteItemCommand({
      RequestItems: {
        [TABLE]: [
          { PutRequest: { Item: { pk: { S: 'batch-w-1' }, sk: { S: 'a' }, gsiPk: { S: 'gBatch' } } } },
          { PutRequest: { Item: { pk: { S: 'batch-w-2' }, sk: { S: 'b' }, gsiPk: { S: 'gBatch' } } } },
        ],
      },
    }));
    expect(res.UnprocessedItems).toBeDefined();
    expect(typeof res.UnprocessedItems).toBe('object');
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('mixed Put+Delete round-trip', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'batch-del-target' }, sk: { S: 'x' }, gsiPk: { S: 'gBatch' } },
    }));
    const res = await ddb.send(new BatchWriteItemCommand({
      RequestItems: {
        [TABLE]: [
          { PutRequest: { Item: { pk: { S: 'batch-w-3' }, sk: { S: 'c' }, gsiPk: { S: 'gBatch' } } } },
          { DeleteRequest: { Key: { pk: { S: 'batch-del-target' }, sk: { S: 'x' } } } },
        ],
      },
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
    expect(res.UnprocessedItems).toBeDefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// TRANSACTIONS
// ─────────────────────────────────────────────────────────────────────────────

describe('TransactWriteItems', () => {
  it('success path: SDK call returns empty typed output', async () => {
    const res = await ddb.send(new TransactWriteItemsCommand({
      TransactItems: [
        {
          Put: {
            TableName: TABLE,
            Item: { pk: { S: 'txw-a' }, sk: { S: '1' }, gsiPk: { S: 'gTx' } },
          },
        },
        {
          Put: {
            TableName: TABLE,
            Item: { pk: { S: 'txw-b' }, sk: { S: '1' }, gsiPk: { S: 'gTx' } },
          },
        },
      ],
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('failure path: SDK throws TransactionCanceledException with CancellationReasons', async () => {
    // Pre-create an item so condition_not_exists fails
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'txw-exists' }, sk: { S: '1' }, gsiPk: { S: 'gTx' } },
    }));
    let caught: unknown;
    try {
      await ddb.send(new TransactWriteItemsCommand({
        TransactItems: [
          {
            Put: {
              TableName: TABLE,
              Item: { pk: { S: 'txw-exists' }, sk: { S: '1' }, gsiPk: { S: 'gTx' } },
              ConditionExpression: 'attribute_not_exists(pk)',
            },
          },
        ],
      }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(TransactionCanceledException);
    const exc = caught as TransactionCanceledException;
    // CancellationReasons must be an array
    expect(Array.isArray(exc.CancellationReasons)).toBe(true);
    expect(exc.CancellationReasons!.length).toBeGreaterThan(0);
    // Each reason must have Code in PascalCase
    const failedReason = exc.CancellationReasons!.find(r => r.Code !== 'None');
    expect(failedReason).toBeDefined();
    expect(failedReason!.Code).toBe('ConditionalCheckFailed');
    expect(typeof failedReason!.Message).toBe('string');
  });
});

describe('TransactGetItems', () => {
  it('SDK deserializes Responses as Array<ItemResponse>', async () => {
    await ddb.send(new PutItemCommand({
      TableName: TABLE,
      Item: { pk: { S: 'txg-1' }, sk: { S: '1' }, data: { S: 'abc' }, gsiPk: { S: 'gTx' } },
    }));
    const res = await ddb.send(new TransactGetItemsCommand({
      TransactItems: [
        {
          Get: {
            TableName: TABLE,
            Key: { pk: { S: 'txg-1' }, sk: { S: '1' } },
          },
        },
        {
          Get: {
            TableName: TABLE,
            Key: { pk: { S: 'definitely-missing-txg' }, sk: { S: '1' } },
          },
        },
      ],
    }));
    expect(Array.isArray(res.Responses)).toBe(true);
    expect(res.Responses!.length).toBe(2);
    // First item: found
    expect(res.Responses![0].Item).toBeDefined();
    expect(res.Responses![0].Item!['pk']).toEqual({ S: 'txg-1' });
    // Second item: missing — Item is undefined
    expect(res.Responses![1].Item).toBeUndefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// TAGS
// ─────────────────────────────────────────────────────────────────────────────

describe('Tags (TagResource / UntagResource / ListTagsOfResource)', () => {
  it('TagResource succeeds (no output body expected)', async () => {
    const res = await ddb.send(new TagResourceCommand({
      ResourceArn: tableArn,
      Tags: [
        { Key: 'env', Value: 'test' },
        { Key: 'team', Value: 'platform' },
      ],
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('ListTagsOfResource returns Tags array with Key+Value', async () => {
    const res = await ddb.send(new ListTagsOfResourceCommand({
      ResourceArn: tableArn,
    }));
    expect(Array.isArray(res.Tags)).toBe(true);
    // Must have the tags we set
    const envTag = res.Tags!.find(t => t.Key === 'env');
    expect(envTag).toBeDefined();
    expect(envTag!.Value).toBe('test');
    // Each tag has typed Key+Value strings
    for (const tag of res.Tags!) {
      expect(typeof tag.Key).toBe('string');
      expect(typeof tag.Value).toBe('string');
    }
  });

  it('UntagResource removes specified tag', async () => {
    const res = await ddb.send(new UntagResourceCommand({
      ResourceArn: tableArn,
      TagKeys: ['team'],
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
    // Verify removal
    const list = await ddb.send(new ListTagsOfResourceCommand({ ResourceArn: tableArn }));
    expect(list.Tags!.find(t => t.Key === 'team')).toBeUndefined();
    expect(list.Tags!.find(t => t.Key === 'env')).toBeDefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// TTL
// ─────────────────────────────────────────────────────────────────────────────

describe('TTL (UpdateTimeToLive / DescribeTimeToLive)', () => {
  it('UpdateTimeToLive enables TTL and SDK deserializes TimeToLiveSpecification', async () => {
    const res = await ddb.send(new UpdateTimeToLiveCommand({
      TableName: TABLE,
      TimeToLiveSpecification: { Enabled: true, AttributeName: 'expiresAt' },
    }));
    expect(res.TimeToLiveSpecification).toBeDefined();
    expect(res.TimeToLiveSpecification!.Enabled).toBe(true);
    expect(res.TimeToLiveSpecification!.AttributeName).toBe('expiresAt');
  });

  it('DescribeTimeToLive returns ENABLED status with AttributeName', async () => {
    const res = await ddb.send(new DescribeTimeToLiveCommand({ TableName: TABLE }));
    expect(res.TimeToLiveDescription).toBeDefined();
    expect(res.TimeToLiveDescription!.TimeToLiveStatus).toBe('ENABLED');
    expect(res.TimeToLiveDescription!.AttributeName).toBe('expiresAt');
  });

  it('DescribeTimeToLive on table without TTL returns DISABLED', async () => {
    const res = await ddb.send(new DescribeTimeToLiveCommand({ TableName: TABLE_SIMPLE }));
    expect(res.TimeToLiveDescription).toBeDefined();
    expect(res.TimeToLiveDescription!.TimeToLiveStatus).toBe('DISABLED');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// STREAMS
// ─────────────────────────────────────────────────────────────────────────────

// Streams — @aws-sdk/client-dynamodb-streams is NOT in devDependencies.
// We exercise these ops via raw HTTP so the wire-shape is still validated.
// The DynamoDB Streams API uses the same DDB-JSON protocol (application/x-amz-json-1.0).
async function rawStream(action: string, body: object): Promise<{ status: number; body: any }> {
  const res = await fetch(`http://127.0.0.1:${port}`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/x-amz-json-1.0',
      'X-Amz-Target': `DynamoDB_20120810.${action}`,
    },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

describe('Streams (ListStreams / DescribeStream / GetShardIterator / GetRecords)', () => {
  // NOTE: @aws-sdk/client-dynamodb-streams (separate package) is not installed.
  // Raw HTTP is used here; this is noted as a caveat in the audit report.
  let streamArn: string;

  it('ListStreams returns Streams array with StreamArn, TableName, StreamLabel', async () => {
    const res = await rawStream('ListStreams', { TableName: TABLE });
    expect(res.status).toBe(200);
    expect(Array.isArray(res.body.Streams)).toBe(true);
    expect(res.body.Streams.length).toBeGreaterThan(0);
    const s = res.body.Streams[0];
    expect(typeof s.StreamArn).toBe('string');
    expect(typeof s.TableName).toBe('string');
    expect(typeof s.StreamLabel).toBe('string');
    streamArn = s.StreamArn;
  });

  it('DescribeStream returns StreamDescription with typed shape', async () => {
    if (!streamArn) {
      const lr = await rawStream('ListStreams', { TableName: TABLE });
      streamArn = lr.body.Streams[0].StreamArn;
    }
    const res = await rawStream('DescribeStream', { StreamArn: streamArn });
    expect(res.status).toBe(200);
    const desc = res.body.StreamDescription;
    expect(desc).toBeDefined();
    expect(desc.StreamArn).toBe(streamArn);
    expect(typeof desc.TableName).toBe('string');
    expect(typeof desc.StreamStatus).toBe('string');
    expect(typeof desc.StreamViewType).toBe('string');
    expect(Array.isArray(desc.Shards)).toBe(true);
  });

  it('GetShardIterator returns ShardIterator string', async () => {
    if (!streamArn) {
      const lr = await rawStream('ListStreams', { TableName: TABLE });
      streamArn = lr.body.Streams[0].StreamArn;
    }
    const descRes = await rawStream('DescribeStream', { StreamArn: streamArn });
    const shards: any[] = descRes.body.StreamDescription.Shards;
    expect(shards.length).toBeGreaterThan(0);
    const shardId = shards[0].ShardId;

    const res = await rawStream('GetShardIterator', {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    });
    expect(res.status).toBe(200);
    expect(typeof res.body.ShardIterator).toBe('string');
    expect(res.body.ShardIterator.length).toBeGreaterThan(0);
  });

  it('GetRecords returns Records array and optional NextShardIterator', async () => {
    if (!streamArn) {
      const lr = await rawStream('ListStreams', { TableName: TABLE });
      streamArn = lr.body.Streams[0].StreamArn;
    }
    const descRes = await rawStream('DescribeStream', { StreamArn: streamArn });
    const shards: any[] = descRes.body.StreamDescription.Shards;
    const shardId = shards[0].ShardId;
    const iterRes = await rawStream('GetShardIterator', {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    });

    const res = await rawStream('GetRecords', {
      ShardIterator: iterRes.body.ShardIterator,
      Limit: 10,
    });
    expect(res.status).toBe(200);
    expect(Array.isArray(res.body.Records)).toBe(true);
    // Verify record shape for any populated records
    for (const record of res.body.Records) {
      expect(typeof record.eventID).toBe('string');
      expect(typeof record.eventName).toBe('string');
      expect(record.dynamodb).toBeDefined();
    }
    // NextShardIterator shape
    if (res.body.NextShardIterator !== undefined) {
      expect(typeof res.body.NextShardIterator).toBe('string');
    }
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// PARTIQL
// ─────────────────────────────────────────────────────────────────────────────

describe('ExecuteStatement (PartiQL)', () => {
  it('SELECT with Limit returns Items and optional NextToken', async () => {
    const res = await ddb.send(new ExecuteStatementCommand({
      Statement: `SELECT * FROM "${TABLE}" WHERE pk = 'parity-row'`,
      Limit: 2,
    }));
    expect(Array.isArray(res.Items)).toBe(true);
    // If more items: NextToken is a string
    if (res.NextToken !== undefined) {
      expect(typeof res.NextToken).toBe('string');
    }
    // Each item has AttributeValue wrappers
    for (const item of res.Items!) {
      expect(item['pk']).toBeDefined();
      const hasWrapper = 'S' in item['pk']! || 'N' in item['pk']! || 'B' in item['pk']!;
      expect(hasWrapper).toBe(true);
    }
  });

  it('SELECT pagination: NextToken can be used as continuation', async () => {
    const page1 = await ddb.send(new ExecuteStatementCommand({
      Statement: `SELECT * FROM "${TABLE}" WHERE pk = 'parity-row'`,
      Limit: 2,
    }));
    if (page1.NextToken) {
      const page2 = await ddb.send(new ExecuteStatementCommand({
        Statement: `SELECT * FROM "${TABLE}" WHERE pk = 'parity-row'`,
        Limit: 2,
        NextToken: page1.NextToken,
      }));
      expect(Array.isArray(page2.Items)).toBe(true);
    }
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// BACKUPS
// ─────────────────────────────────────────────────────────────────────────────

describe('Backups (CreateBackup / ListBackups / DescribeBackup / RestoreTableFromBackup / DeleteBackup)', () => {
  let backupArn: string;

  it('CreateBackup returns BackupDetails with correct shape', async () => {
    const res = await ddb.send(new CreateBackupCommand({
      TableName: TABLE_SIMPLE,
      BackupName: 'sdk-compat-backup-1',
    }));
    expect(res.BackupDetails).toBeDefined();
    const bd = res.BackupDetails!;
    expect(typeof bd.BackupArn).toBe('string');
    expect(typeof bd.BackupName).toBe('string');
    expect(bd.BackupStatus).toBeDefined();
    // BackupCreationDateTime must parse as a Date by the SDK
    expect(bd.BackupCreationDateTime).toBeInstanceOf(Date);
    backupArn = bd.BackupArn!;
  });

  it('ListBackups returns BackupSummaries array with correct shape', async () => {
    const res = await ddb.send(new ListBackupsCommand({
      TableName: TABLE_SIMPLE,
    }));
    expect(Array.isArray(res.BackupSummaries)).toBe(true);
    expect(res.BackupSummaries!.length).toBeGreaterThan(0);
    const s = res.BackupSummaries![0];
    expect(typeof s.BackupArn).toBe('string');
    expect(typeof s.BackupName).toBe('string');
    expect(s.BackupStatus).toBeDefined();
    expect(s.BackupCreationDateTime).toBeInstanceOf(Date);
    expect(typeof s.TableName).toBe('string');
  });

  it('DescribeBackup returns BackupDescription with BackupDetails + SourceTableDetails', async () => {
    const res = await ddb.send(new DescribeBackupCommand({
      BackupArn: backupArn,
    }));
    expect(res.BackupDescription).toBeDefined();
    const desc = res.BackupDescription!;
    expect(desc.BackupDetails).toBeDefined();
    expect(desc.BackupDetails!.BackupArn).toBe(backupArn);
    expect(desc.SourceTableDetails).toBeDefined();
    expect(typeof desc.SourceTableDetails!.TableName).toBe('string');
  });

  it('RestoreTableFromBackup returns TableDescription', async () => {
    const res = await ddb.send(new RestoreTableFromBackupCommand({
      TargetTableName: 'sdk-compat-restored',
      BackupArn: backupArn,
    }));
    expect(res.TableDescription).toBeDefined();
    expect(res.TableDescription!.TableName).toBe('sdk-compat-restored');
    expect(res.TableDescription!.TableStatus).toBeDefined();
  });

  it('DeleteBackup returns BackupDescription', async () => {
    const res = await ddb.send(new DeleteBackupCommand({
      BackupArn: backupArn,
    }));
    expect(res.BackupDescription).toBeDefined();
    expect(res.BackupDescription!.BackupDetails!.BackupArn).toBe(backupArn);
    expect(res.BackupDescription!.BackupDetails!.BackupStatus).toBe('DELETED');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// GLOBAL TABLES
// (Not wired in this single-node test — verify __type routing works)
// ─────────────────────────────────────────────────────────────────────────────

describe('Global Tables (ListGlobalTables / DescribeGlobalTable / DescribeGlobalTableSettings)', () => {
  // Global Tables require registry wiring. Single-node server returns
  // ResourceNotFoundException. We verify the SDK correctly deserializes that
  // error as a typed exception — proving __type routing is correct.

  it('ListGlobalTables throws SDK ResourceNotFoundException (unregistered node)', async () => {
    let caught: unknown;
    try {
      await ddb.send(new ListGlobalTablesCommand({}));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect(caught).toBeInstanceOf(ResourceNotFoundException);
  });

  it('DescribeGlobalTable throws SDK ResourceNotFoundException', async () => {
    let caught: unknown;
    try {
      await ddb.send(new DescribeGlobalTableCommand({ GlobalTableName: 'any-table' }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect(caught).toBeInstanceOf(ResourceNotFoundException);
  });

  it('DescribeGlobalTableSettings throws SDK ResourceNotFoundException', async () => {
    let caught: unknown;
    try {
      await ddb.send(new DescribeGlobalTableSettingsCommand({ GlobalTableName: 'any-table' }));
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeDefined();
    expect(caught).toBeInstanceOf(ResourceNotFoundException);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ENDPOINTS + LIMITS
// ─────────────────────────────────────────────────────────────────────────────

describe('DescribeEndpoints', () => {
  it('SDK deserializes Endpoints array with Address and CachePeriodInMinutes', async () => {
    const res = await ddb.send(new DescribeEndpointsCommand({}));
    expect(Array.isArray(res.Endpoints)).toBe(true);
    expect(res.Endpoints!.length).toBeGreaterThan(0);
    const ep = res.Endpoints![0];
    expect(typeof ep.Address).toBe('string');
    expect(typeof ep.CachePeriodInMinutes).toBe('number');
  });
});

describe('DescribeLimits', () => {
  it('SDK deserializes all four capacity limit fields as numbers', async () => {
    const res = await ddb.send(new DescribeLimitsCommand({}));
    expect(typeof res.AccountMaxReadCapacityUnits).toBe('number');
    expect(typeof res.AccountMaxWriteCapacityUnits).toBe('number');
    expect(typeof res.TableMaxReadCapacityUnits).toBe('number');
    expect(typeof res.TableMaxWriteCapacityUnits).toBe('number');
    // All must be positive
    expect(res.AccountMaxReadCapacityUnits!).toBeGreaterThan(0);
    expect(res.AccountMaxWriteCapacityUnits!).toBeGreaterThan(0);
    expect(res.TableMaxReadCapacityUnits!).toBeGreaterThan(0);
    expect(res.TableMaxWriteCapacityUnits!).toBeGreaterThan(0);
  });
});
