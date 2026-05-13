/**
 * Maps X-Amz-Target values to our internal operations.
 * DDB wire format uses the same AttributeValue shape as our internal types,
 * so we mostly pass request body fields through after renaming.
 */
import { ItemStore } from '../store/ItemStore';
import { createTable } from '../operations/create-table';
import { putItem } from '../operations/put-item';
import { getItem } from '../operations/get-item';
import { updateItem } from '../operations/update-item';
import { deleteItem } from '../operations/delete-item';
import { query } from '../operations/query';
import { scan } from '../operations/scan';
import { batchGetItem, batchWriteItem, WriteRequest, WriteCapacityChecker } from '../operations/batch';
import { transactWriteItems, transactGetItems } from '../operations/transact';
import { deleteTable } from '../operations/delete-table';
import { updateTable, GSIUpdate } from '../operations/update-table';
import { listStreams, describeStream, getShardIterator, getRecords, updateTimeToLive } from '../operations/streams';
import { tagResource, untagResource, listTagsOfResource } from '../operations/tags';
import {
  createBackup,
  describeBackup,
  deleteBackup,
  listBackups,
  restoreTableFromBackup,
  restoreTableToPointInTime,
} from '../operations/backup';
import { Item, Key } from '../types';
import { ConditionalCheckFailedException, ResourceNotFoundException, ResourceInUseException, ValidationException, TransactionCanceledException, ProvisionedThroughputExceededException, ItemCollectionSizeLimitExceededException, TableAlreadyExistsException, TableNotFoundException, PointInTimeRecoveryUnavailableException } from '../errors';
import {
  validateTableName,
  validateKeySchema,
  validateLimit,
  validateItemShape,
  validateExpressionLength,
  validateExpressionAttributeNames,
  validateExpressionAttributeValues,
} from './validation';
import { CapacityManager, calculateItemSizeBytes } from '../capacity';
import {
  ReturnConsumedCapacity,
  ConsumedCapacity,
  buildReadCapacity,
  buildWriteCapacity,
  buildWriteCapacityWithGSIs,
} from '../operations/capacity';
import { executeStatement, batchExecuteStatement, executeTransaction } from '../operations/partiql';
import { GlobalTableManager, GlobalTablesError } from '../cluster/GlobalTables';
import { CrossPartitionTransactionCoordinator } from '../cluster/CrossPartitionTransaction';
import { ContinuousBackupsManager } from 'distributed-core';

// ─── Operation Timeout ─────────────────────────────────────────────────────────

export class OperationTimeoutError extends Error {
  constructor(public readonly timeoutMs: number) {
    super('Request timed out');
    this.name = 'OperationTimeoutError';
  }
}

/**
 * Race a promise against a timeout. If the timeout fires first,
 * an OperationTimeoutError is thrown.
 */
export function withOperationTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new OperationTimeoutError(timeoutMs));
    }, timeoutMs);
    promise.then(
      (val) => { clearTimeout(timer); resolve(val); },
      (err) => { clearTimeout(timer); reject(err); },
    );
  });
}

const DEFAULT_TIMEOUT_MS = 30_000;
const TRANSACTION_TIMEOUT_MS = 10_000;

const TRANSACTION_OPERATIONS = new Set(['TransactWriteItems', 'TransactGetItems']);

function mapError(err: unknown): { status: number; body: object } {
  if (err instanceof ItemCollectionSizeLimitExceededException) {
    return { status: 400, body: { __type: 'ItemCollectionSizeLimitExceededException', message: (err as Error).message } };
  }
  if (err instanceof ProvisionedThroughputExceededException) {
    return { status: 400, body: { __type: 'ProvisionedThroughputExceededException', message: (err as Error).message } };
  }
  if (err instanceof ConditionalCheckFailedException) {
    return { status: 400, body: { __type: 'ConditionalCheckFailedException', message: (err as Error).message } };
  }
  if (err instanceof TransactionCanceledException) {
    return { status: 400, body: { __type: 'TransactionCanceledException', message: (err as Error).message, CancellationReasons: (err as TransactionCanceledException).cancellationReasons } };
  }
  if (err instanceof ResourceNotFoundException) {
    return { status: 400, body: { __type: 'ResourceNotFoundException', message: (err as Error).message } };
  }
  if (err instanceof ResourceInUseException) {
    return { status: 400, body: { __type: 'ResourceInUseException', message: (err as Error).message } };
  }
  if (err instanceof TableAlreadyExistsException) {
    return { status: 400, body: { __type: 'TableAlreadyExistsException', message: (err as Error).message } };
  }
  if (err instanceof TableNotFoundException) {
    return { status: 400, body: { __type: 'TableNotFoundException', message: (err as Error).message } };
  }
  if (err instanceof PointInTimeRecoveryUnavailableException) {
    return { status: 400, body: { __type: 'PointInTimeRecoveryUnavailableException', message: (err as Error).message } };
  }
  if (err instanceof ValidationException) {
    return { status: 400, body: { __type: 'ValidationException', message: (err as Error).message } };
  }
  if (err instanceof GlobalTablesError) {
    return { status: 400, body: { __type: (err as GlobalTablesError).code, message: (err as Error).message } };
  }
  // L-1: log the real error server-side; return a generic message to the
  // client. `String(err)` previously leaked internal class names / stack
  // fragments for any unmapped throw, which is mild info disclosure.
  process.stderr.write(
    `[InternalServerError] ${err instanceof Error ? err.stack ?? err.message : String(err)}\n`
  );
  return { status: 500, body: { __type: 'InternalServerError', message: 'Internal server error' } };
}

export interface DispatchContext {
  capacityManager?: CapacityManager;
  globalTableManager?: GlobalTableManager;
  crossPartitionCoordinator?: CrossPartitionTransactionCoordinator;
  continuousBackupsManager?: ContinuousBackupsManager;
}

type Handler = (store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager, ctx?: DispatchContext) => Promise<object>;

/**
 * Extract a partition key string from an Item or Key for capacity tracking.
 * Returns a string representation of the hash key value.
 */
function extractPartitionKeyString(store: ItemStore, tableName: string, keyOrItem: Item | Key): string {
  try {
    const schema = store.getSchema(tableName);
    const pkVal = keyOrItem[schema.hashKey.name];
    if (!pkVal) return '__unknown__';
    return JSON.stringify(pkVal);
  } catch {
    return '__unknown__';
  }
}

/**
 * Build an ItemCollectionMetrics response for write operations on tables with LSIs.
 */
function buildItemCollectionMetrics(
  store: ItemStore,
  tableName: string,
  keyOrItem: Item | Key,
  returnItemCollectionMetrics?: string,
): object | undefined {
  if (!returnItemCollectionMetrics || returnItemCollectionMetrics === 'NONE') return undefined;
  try {
    const schema = store.getSchema(tableName);
    if (!schema.lsis || schema.lsis.length === 0) return undefined;
    const pkVal = keyOrItem[schema.hashKey.name];
    if (!pkVal) return undefined;
    return {
      ItemCollectionKey: { [schema.hashKey.name]: pkVal },
      SizeEstimateRangeGB: [0.0, 1.0],
    };
  } catch {
    return undefined;
  }
}

async function handleCreateTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const { TableName, KeySchema, GlobalSecondaryIndexes } = body as any;
  validateTableName(TableName);
  validateKeySchema(KeySchema, 'KeySchema');
  if (GlobalSecondaryIndexes !== undefined) {
    if (!Array.isArray(GlobalSecondaryIndexes)) {
      throw new ValidationException('GlobalSecondaryIndexes must be an array');
    }
    for (const g of GlobalSecondaryIndexes) {
      if (!g || typeof g !== 'object' || typeof g.IndexName !== 'string') {
        throw new ValidationException('GlobalSecondaryIndexes entry missing IndexName');
      }
      validateKeySchema(g.KeySchema, `GlobalSecondaryIndexes["${g.IndexName}"].KeySchema`);
    }
  }
  const keySchema: Array<{ AttributeName: string; KeyType: string }> = KeySchema;
  const hashKey = keySchema.find((k: any) => k.KeyType === 'HASH')!;
  const rangeKey = keySchema.find((k: any) => k.KeyType === 'RANGE');
  const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = (body as any).AttributeDefinitions ?? [];
  const attrType = (name: string) => attrDefs.find(a => a.AttributeName === name)?.AttributeType ?? 'S';

  const streamSpec = (body as any).StreamSpecification;
  await createTable(store, {
    tableName: TableName,
    hashKey: { name: hashKey.AttributeName, type: attrType(hashKey.AttributeName) as any },
    sortKey: rangeKey ? { name: rangeKey.AttributeName, type: attrType(rangeKey.AttributeName) as any } : undefined,
    gsis: GlobalSecondaryIndexes?.map((g: any) => {
      const gsiHash = g.KeySchema.find((k: any) => k.KeyType === 'HASH');
      const gsiRange = g.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      const proj = g.Projection?.ProjectionType ?? 'ALL';
      return {
        indexName: g.IndexName,
        hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
        sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
        projection: proj === 'INCLUDE' ? { INCLUDE: g.Projection?.NonKeyAttributes ?? [] } : proj,
      };
    }),
    streamEnabled: streamSpec?.StreamEnabled ?? false,
    streamViewType: streamSpec?.StreamViewType,
  });
  return { TableDescription: { TableName, TableStatus: 'CREATING' } };
}

async function handlePutItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateItemShape(b.Item, 'Item');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);

  const item = b.Item as Item;
  const tableName: string = b.TableName;
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;

  // Consume write capacity before executing the operation
  if (capacityManager) {
    const pk = extractPartitionKeyString(store, tableName, item);
    const sizeBytes = calculateItemSizeBytes(item);
    capacityManager.consumeWrite(tableName, pk, sizeBytes);
  }

  const out = await putItem(store, {
    tableName,
    item,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });

  const resp: Record<string, unknown> = {};
  if (out.attributes) resp['Attributes'] = out.attributes;

  const schema = store.getSchema(tableName);
  const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, tableName, item, schema);
  if (cc) resp['ConsumedCapacity'] = cc;

  const icm = buildItemCollectionMetrics(store, tableName, item, b.ReturnItemCollectionMetrics);
  if (icm) resp['ItemCollectionMetrics'] = icm;

  return resp;
}

async function handleGetItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);

  const tableName: string = b.TableName;
  const key = b.Key as Key;
  const consistentRead: boolean = b.ConsistentRead ?? true;
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;

  // Consume read capacity BEFORE executing the read to enforce throttling.
  // We use the stored item size for accurate RCU calculation (same as DynamoDB
  // which charges based on stored item, not projected result).
  if (capacityManager) {
    const pk = extractPartitionKeyString(store, tableName, key);
    const storedItem = store.get(tableName, key);
    const sizeBytes = calculateItemSizeBytes(storedItem);
    capacityManager.consumeRead(tableName, pk, sizeBytes, consistentRead);
  }

  const out = await getItem(store, {
    tableName,
    key,
    consistentRead: b.ConsistentRead,
    projectionExpression: b.ProjectionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
  });

  const resp: Record<string, unknown> = {};
  if (out.item) resp['Item'] = out.item;

  const items = out.item ? [out.item] : [];
  const cc = buildReadCapacity(returnConsumedCapacity, tableName, items, consistentRead);
  if (cc) resp['ConsumedCapacity'] = cc;

  return resp;
}

async function handleUpdateItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.UpdateExpression, 'UpdateExpression');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);

  const tableName: string = b.TableName;
  const key = b.Key as Key;
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;

  // For UpdateItem, we consume capacity BEFORE the write to enforce throttling.
  // We use the existing item size as a conservative estimate (DynamoDB charges
  // the larger of old/new item size, but we must reject before mutating).
  if (capacityManager) {
    const pk = extractPartitionKeyString(store, tableName, key);
    const existingItem = store.get(tableName, key);
    const sizeBytes = calculateItemSizeBytes(existingItem);
    capacityManager.consumeWrite(tableName, pk, sizeBytes);
  }

  const out = await updateItem(store, {
    tableName,
    key,
    updateExpression: b.UpdateExpression,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });

  // Read the updated item from the store to calculate actual WCU for reporting
  const updatedItem = store.get(tableName, key);
  const sizeBytes = calculateItemSizeBytes(updatedItem);

  const resp: Record<string, unknown> = {};
  if (out.attributes) resp['Attributes'] = out.attributes;

  const schema = store.getSchema(tableName);
  const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, tableName, updatedItem ?? key, schema);
  if (cc) resp['ConsumedCapacity'] = cc;

  const icm = buildItemCollectionMetrics(store, tableName, key, b.ReturnItemCollectionMetrics);
  if (icm) resp['ItemCollectionMetrics'] = icm;

  return resp;
}

async function handleDeleteItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);

  const tableName: string = b.TableName;
  const key = b.Key as Key;
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;

  // For deletes, DynamoDB charges based on the size of the old item (or minimum 1 WCU)
  // We need to look at the item before deletion to know size for capacity
  const existingItem = store.get(tableName, key);
  const sizeBytes = calculateItemSizeBytes(existingItem);

  if (capacityManager) {
    const pk = extractPartitionKeyString(store, tableName, key);
    capacityManager.consumeWrite(tableName, pk, sizeBytes);
  }

  const out = await deleteItem(store, {
    tableName,
    key,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });

  const resp: Record<string, unknown> = {};
  if (out.attributes) resp['Attributes'] = out.attributes;

  // Capacity is based on the deleted item (or 1 WCU minimum for non-existent items)
  const capacityItem = existingItem ?? key;
  const schema = store.getSchema(tableName);
  const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, tableName, capacityItem, schema);
  if (cc) resp['ConsumedCapacity'] = cc;

  const icm = buildItemCollectionMetrics(store, tableName, key, b.ReturnItemCollectionMetrics);
  if (icm) resp['ItemCollectionMetrics'] = icm;

  return resp;
}

async function handleQuery(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateLimit(b.Limit);
  validateExpressionLength(b.KeyConditionExpression, 'KeyConditionExpression');
  validateExpressionLength(b.FilterExpression, 'FilterExpression');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
  const out = await query(store, {
    tableName: b.TableName,
    keyConditionExpression: b.KeyConditionExpression,
    filterExpression: b.FilterExpression,
    indexName: b.IndexName,
    scanIndexForward: b.ScanIndexForward,
    limit: b.Limit,
    exclusiveStartKey: b.ExclusiveStartKey,
    projectionExpression: b.ProjectionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
    consistentRead: b.ConsistentRead,
    select: b.Select,
    returnConsumedCapacity: b.ReturnConsumedCapacity,
  });

  // Consume read capacity through the manager for throttling.
  // Uses consumeMultiRead which sums RCU and performs a single tryConsume
  // (throws ProvisionedThroughputExceededException if insufficient).
  if (capacityManager) {
    const pk = out.items.length > 0
      ? extractPartitionKeyString(store, b.TableName, out.items[0])
      : '__query__';
    capacityManager.consumeMultiRead(b.TableName, pk, out.items, !!b.ConsistentRead);
  }

  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  if (out.consumedCapacity) resp['ConsumedCapacity'] = out.consumedCapacity;
  return resp;
}

async function handleScan(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  validateLimit(b.Limit);
  validateExpressionLength(b.FilterExpression, 'FilterExpression');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
  const out = await scan(store, {
    tableName: b.TableName,
    filterExpression: b.FilterExpression,
    segment: b.Segment,
    totalSegments: b.TotalSegments,
    limit: b.Limit,
    exclusiveStartKey: b.ExclusiveStartKey,
    projectionExpression: b.ProjectionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
    consistentRead: b.ConsistentRead,
    indexName: b.IndexName,
    select: b.Select,
    returnConsumedCapacity: b.ReturnConsumedCapacity,
  });

  // Consume read capacity through the manager for throttling.
  // Uses consumeMultiRead which sums RCU and performs a single tryConsume.
  if (capacityManager) {
    const pk = out.items.length > 0
      ? extractPartitionKeyString(store, b.TableName, out.items[0])
      : '__scan__';
    capacityManager.consumeMultiRead(b.TableName, pk, out.items, !!b.ConsistentRead);
  }

  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  if (out.consumedCapacity) resp['ConsumedCapacity'] = out.consumedCapacity;
  return resp;
}

async function handleDescribeTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  validateTableName((body as any).TableName);
  const tableName = (body as any).TableName;
  const schema = await store.describeTable(tableName);
  const itemCount = store.getItemCount(tableName);
  const tableSizeBytes = store.getTableSizeBytes(tableName);

  const tableArn = `arn:aws:dynamodb:local:000000000000:table/${tableName}`;

  const table: Record<string, unknown> = {
    TableName: schema.tableName,
    TableId: schema.tableId,
    TableArn: tableArn,
    TableStatus: 'ACTIVE',
    KeySchema: buildKeySchema(schema),
    ItemCount: itemCount,
    TableSizeBytes: tableSizeBytes,
    CreationDateTime: schema.createdAt ?? 0,
    BillingModeSummary: {
      BillingMode: schema.billingMode ?? 'PAY_PER_REQUEST',
      ...(schema.billingMode !== 'PROVISIONED' ? { LastUpdateToPayPerRequestDateTime: schema.createdAt ?? 0 } : {}),
    },
  };

  if (schema.streamEnabled) {
    table['StreamSpecification'] = {
      StreamEnabled: true,
      StreamViewType: schema.streamViewType ?? 'NEW_AND_OLD_IMAGES',
    };
    const latestStreamArn = store.streams.getStreamArn(tableName);
    if (latestStreamArn) {
      table['LatestStreamArn'] = latestStreamArn;
    }
  }

  if (schema.gsis && schema.gsis.length > 0) {
    table['GlobalSecondaryIndexes'] = schema.gsis.map(g => ({
      IndexName: g.indexName,
      KeySchema: buildGSIKeySchema(g),
      Projection: { ProjectionType: g.projection.type, ...(g.projection.nonKeyAttributes ? { NonKeyAttributes: g.projection.nonKeyAttributes } : {}) },
      IndexStatus: 'ACTIVE',
      ItemCount: store.getGSIItemCount(tableName, g.indexName),
      IndexSizeBytes: store.getGSIIndexSizeBytes(tableName, g.indexName),
    }));
  }

  if (schema.lsis && schema.lsis.length > 0) {
    table['LocalSecondaryIndexes'] = schema.lsis.map(l => ({
      IndexName: l.indexName,
      KeySchema: [
        { AttributeName: schema.hashKey.name, KeyType: 'HASH' },
        { AttributeName: l.sortKey.name, KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: l.projection.type, ...(l.projection.nonKeyAttributes ? { NonKeyAttributes: l.projection.nonKeyAttributes } : {}) },
      IndexSizeBytes: 0,
      ItemCount: 0,
    }));
  }

  if (schema.provisionedThroughput) {
    table['ProvisionedThroughput'] = {
      ReadCapacityUnits: schema.provisionedThroughput.ReadCapacityUnits,
      WriteCapacityUnits: schema.provisionedThroughput.WriteCapacityUnits,
    };
  }

  return { Table: table };
}

function buildKeySchema(schema: { hashKey: { name: string }; sortKey?: { name: string } }): object[] {
  const ks: object[] = [{ AttributeName: schema.hashKey.name, KeyType: 'HASH' }];
  if (schema.sortKey) ks.push({ AttributeName: schema.sortKey.name, KeyType: 'RANGE' });
  return ks;
}

function buildGSIKeySchema(gsi: { hashKey: { name: string }; sortKey?: { name: string } }): object[] {
  const ks: object[] = [{ AttributeName: gsi.hashKey.name, KeyType: 'HASH' }];
  if (gsi.sortKey) ks.push({ AttributeName: gsi.sortKey.name, KeyType: 'RANGE' });
  return ks;
}

async function handleListTables(store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return { TableNames: await store.listTables() };
}

async function handleBatchGetItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  if (b.RequestItems === undefined || b.RequestItems === null || typeof b.RequestItems !== 'object' || Array.isArray(b.RequestItems)) {
    throw new ValidationException('RequestItems must be a non-empty object');
  }
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;
  const requestItems: Record<string, any> = {};
  for (const [tableName, spec] of Object.entries(b.RequestItems)) {
    validateTableName(tableName);
    const s = spec as any;
    if (s?.Keys !== undefined) {
      if (!Array.isArray(s.Keys)) throw new ValidationException(`RequestItems["${tableName}"].Keys must be an array`);
      s.Keys.forEach((k: unknown) => validateItemShape(k, 'Key'));
    }
    validateExpressionLength(s?.ProjectionExpression, 'ProjectionExpression');
    validateExpressionAttributeNames(s?.ExpressionAttributeNames);
    requestItems[tableName] = {
      keys: s.Keys ?? [],
      projectionExpression: s.ProjectionExpression,
      expressionAttributeNames: s.ExpressionAttributeNames,
      consistentRead: s.ConsistentRead,
    };
  }
  const out = await batchGetItem(store, { requestItems });

  // Consume capacity and build ConsumedCapacity per table
  const consumedCapacityList: ConsumedCapacity[] = [];
  for (const [tableName, items] of Object.entries(out.responses)) {
    const consistentRead: boolean = requestItems[tableName]?.consistentRead ?? true;
    if (capacityManager && items.length > 0) {
      const pk = extractPartitionKeyString(store, tableName, items[0]);
      for (const item of items) {
        const sizeBytes = calculateItemSizeBytes(item);
        capacityManager.consumeRead(tableName, pk, sizeBytes, consistentRead);
      }
    } else if (capacityManager) {
      // Even if no items returned, consume minimum for keys requested
      const keys = requestItems[tableName]?.keys ?? [];
      if (keys.length > 0) {
        const pk = extractPartitionKeyString(store, tableName, keys[0]);
        for (const _key of keys) {
          capacityManager.consumeRead(tableName, pk, 0, consistentRead);
        }
      }
    }

    if (returnConsumedCapacity && returnConsumedCapacity !== 'NONE') {
      const cc = buildReadCapacity(returnConsumedCapacity, tableName, items, requestItems[tableName]?.consistentRead ?? true);
      if (cc) consumedCapacityList.push(cc);
    }
  }

  const resp: Record<string, unknown> = { Responses: out.responses, UnprocessedKeys: out.unprocessedKeys };
  if (consumedCapacityList.length > 0) resp['ConsumedCapacity'] = consumedCapacityList;
  return resp;
}

async function handleBatchWriteItem(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  if (b.RequestItems === undefined || b.RequestItems === null || typeof b.RequestItems !== 'object' || Array.isArray(b.RequestItems)) {
    throw new ValidationException('RequestItems must be a non-empty object');
  }
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;
  const requestItems: Record<string, any[]> = {};
  const rawRequestItems: Record<string, any[]> = {};
  for (const [tableName, reqs] of Object.entries(b.RequestItems)) {
    validateTableName(tableName);
    if (!Array.isArray(reqs)) throw new ValidationException(`RequestItems["${tableName}"] must be an array of WriteRequests`);
    rawRequestItems[tableName] = reqs as any[];
    requestItems[tableName] = (reqs as any[]).map(r => {
      if (r?.PutRequest) {
        validateItemShape(r.PutRequest.Item, 'Item');
        return { PutRequest: { item: r.PutRequest.Item } };
      }
      if (r?.DeleteRequest) {
        validateItemShape(r.DeleteRequest.Key, 'Key');
        return { DeleteRequest: { key: r.DeleteRequest.Key } };
      }
      throw new ValidationException('Invalid WriteRequest: must contain PutRequest or DeleteRequest');
    });
  }

  // Build per-item capacity checker that consumes WCU individually.
  // If capacity is exhausted, the checker throws ProvisionedThroughputExceededException
  // and batchWriteItem will route that item + remaining items into unprocessedItems.
  let capacityChecker: WriteCapacityChecker | undefined;
  if (capacityManager) {
    capacityChecker = (tableName: string, request: WriteRequest) => {
      if ('PutRequest' in request) {
        const item = request.PutRequest.item as Item;
        const pk = extractPartitionKeyString(store, tableName, item);
        const sizeBytes = calculateItemSizeBytes(item);
        capacityManager.consumeWrite(tableName, pk, sizeBytes);
      } else {
        const key = (request as { DeleteRequest: { key: Key } }).DeleteRequest.key;
        const pk = extractPartitionKeyString(store, tableName, key);
        const existingItem = store.get(tableName, key);
        const sizeBytes = calculateItemSizeBytes(existingItem);
        capacityManager.consumeWrite(tableName, pk, sizeBytes);
      }
    };
  }

  const out = await batchWriteItem(store, { requestItems }, capacityChecker);

  // Convert internal unprocessedItems to DDB wire format
  const wireUnprocessedItems: Record<string, object[]> = {};
  for (const [tableName, reqs] of Object.entries(out.unprocessedItems)) {
    wireUnprocessedItems[tableName] = reqs.map(req => {
      if ('PutRequest' in req) {
        return { PutRequest: { Item: req.PutRequest.item } };
      } else {
        return { DeleteRequest: { Key: (req as { DeleteRequest: { key: Key } }).DeleteRequest.key } };
      }
    });
  }

  // Build ConsumedCapacity per table (only for items that were actually processed)
  const resp: Record<string, unknown> = { UnprocessedItems: wireUnprocessedItems };
  if (returnConsumedCapacity && returnConsumedCapacity !== 'NONE') {
    const consumedCapacityList: ConsumedCapacity[] = [];
    for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
      // Determine how many items were actually processed (not in unprocessed)
      const unprocessedCount = out.unprocessedItems[tableName]?.length ?? 0;
      const processedReqs = reqs.slice(0, reqs.length - unprocessedCount);
      let totalWcu = 0;
      for (const r of processedReqs) {
        if (r?.PutRequest) {
          const item = r.PutRequest.Item as Item;
          const sizeBytes = calculateItemSizeBytes(item);
          totalWcu += Math.max(1, Math.ceil(sizeBytes / 1024));
        } else if (r?.DeleteRequest) {
          // Delete costs at least 1 WCU
          totalWcu += 1;
        }
      }
      if (totalWcu > 0) {
        const cc: ConsumedCapacity = {
          TableName: tableName,
          CapacityUnits: totalWcu,
          WriteCapacityUnits: totalWcu,
        };
        if (returnConsumedCapacity === 'INDEXES') {
          cc.Table = { CapacityUnits: totalWcu, WriteCapacityUnits: totalWcu };
        }
        consumedCapacityList.push(cc);
      }
    }
    if (consumedCapacityList.length > 0) resp['ConsumedCapacity'] = consumedCapacityList;
  }

  // ItemCollectionMetrics for batch writes
  if (b.ReturnItemCollectionMetrics === 'SIZE') {
    const icmMap: Record<string, object[]> = {};
    for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
      const metrics: object[] = [];
      for (const r of reqs) {
        const keyOrItem = r?.PutRequest ? r.PutRequest.Item : r?.DeleteRequest?.Key;
        if (keyOrItem) {
          const icm = buildItemCollectionMetrics(store, tableName, keyOrItem, 'SIZE');
          if (icm) metrics.push(icm);
        }
      }
      if (metrics.length > 0) icmMap[tableName] = metrics;
    }
    if (Object.keys(icmMap).length > 0) resp['ItemCollectionMetrics'] = icmMap;
  }

  return resp;
}

async function handleTransactWriteItems(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (b.TransactItems !== undefined && !Array.isArray(b.TransactItems)) {
    throw new ValidationException('TransactItems must be an array');
  }
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;
  const rawTransactItems = b.TransactItems ?? [];
  const transactItems = rawTransactItems.map((t: any) => {
    if (t.ConditionCheck) {
      validateTableName(t.ConditionCheck.TableName);
      validateItemShape(t.ConditionCheck.Key, 'Key');
      validateExpressionLength(t.ConditionCheck.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.ConditionCheck.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.ConditionCheck.ExpressionAttributeValues);
      return { ConditionCheck: { tableName: t.ConditionCheck.TableName, key: t.ConditionCheck.Key, conditionExpression: t.ConditionCheck.ConditionExpression, expressionAttributeNames: t.ConditionCheck.ExpressionAttributeNames, expressionAttributeValues: t.ConditionCheck.ExpressionAttributeValues } };
    }
    if (t.Put) {
      validateTableName(t.Put.TableName);
      validateItemShape(t.Put.Item, 'Item');
      validateExpressionLength(t.Put.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Put.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Put.ExpressionAttributeValues);
      return { Put: { tableName: t.Put.TableName, item: t.Put.Item, conditionExpression: t.Put.ConditionExpression, expressionAttributeNames: t.Put.ExpressionAttributeNames, expressionAttributeValues: t.Put.ExpressionAttributeValues } };
    }
    if (t.Update) {
      validateTableName(t.Update.TableName);
      validateItemShape(t.Update.Key, 'Key');
      validateExpressionLength(t.Update.UpdateExpression, 'UpdateExpression');
      validateExpressionLength(t.Update.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Update.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Update.ExpressionAttributeValues);
      return { Update: { tableName: t.Update.TableName, key: t.Update.Key, updateExpression: t.Update.UpdateExpression, conditionExpression: t.Update.ConditionExpression, expressionAttributeNames: t.Update.ExpressionAttributeNames, expressionAttributeValues: t.Update.ExpressionAttributeValues } };
    }
    if (t.Delete) {
      validateTableName(t.Delete.TableName);
      validateItemShape(t.Delete.Key, 'Key');
      validateExpressionLength(t.Delete.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Delete.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Delete.ExpressionAttributeValues);
      return { Delete: { tableName: t.Delete.TableName, key: t.Delete.Key, conditionExpression: t.Delete.ConditionExpression, expressionAttributeNames: t.Delete.ExpressionAttributeNames, expressionAttributeValues: t.Delete.ExpressionAttributeValues } };
    }
    throw new ValidationException('Invalid TransactWriteItem');
  });

  // Consume write capacity for each write operation in the transaction
  if (capacityManager) {
    for (const t of rawTransactItems) {
      if (t.Put) {
        const item = t.Put.Item as Item;
        const pk = extractPartitionKeyString(store, t.Put.TableName, item);
        const sizeBytes = calculateItemSizeBytes(item);
        capacityManager.consumeWrite(t.Put.TableName, pk, sizeBytes);
      } else if (t.Update) {
        const key = t.Update.Key as Key;
        const pk = extractPartitionKeyString(store, t.Update.TableName, key);
        // Conservative: charge 1 WCU per update (actual size unknown until after execution)
        capacityManager.consumeWrite(t.Update.TableName, pk, 0);
      } else if (t.Delete) {
        const key = t.Delete.Key as Key;
        const pk = extractPartitionKeyString(store, t.Delete.TableName, key);
        const existingItem = store.get(t.Delete.TableName, key);
        const sizeBytes = calculateItemSizeBytes(existingItem);
        capacityManager.consumeWrite(t.Delete.TableName, pk, sizeBytes);
      }
      // ConditionCheck: read-only, costs 1 RCU
      else if (t.ConditionCheck) {
        const key = t.ConditionCheck.Key as Key;
        const pk = extractPartitionKeyString(store, t.ConditionCheck.TableName, key);
        const existingItem = store.get(t.ConditionCheck.TableName, key);
        const sizeBytes = calculateItemSizeBytes(existingItem);
        capacityManager.consumeRead(t.ConditionCheck.TableName, pk, sizeBytes, true);
      }
    }
  }

  // If a cross-partition coordinator is available and the transaction spans
  // multiple partitions, use the Calvin-style coordinator for deterministic
  // cross-partition application.
  const coordinator = ctx?.crossPartitionCoordinator;
  if (coordinator && coordinator.needsCrossPartition(transactItems)) {
    await coordinator.execute(transactItems);
  } else {
    await transactWriteItems(store, { transactItems, clientRequestToken: b.ClientRequestToken });
  }

  const resp: Record<string, unknown> = {};
  if (returnConsumedCapacity && returnConsumedCapacity !== 'NONE') {
    // TransactWriteItems returns a list of ConsumedCapacity, one per item in the transaction
    const consumedCapacityList: ConsumedCapacity[] = [];
    const tableWcu = new Map<string, number>();
    for (const t of rawTransactItems) {
      let tableName: string;
      let wcu = 1;
      if (t.Put) {
        tableName = t.Put.TableName;
        const sizeBytes = calculateItemSizeBytes(t.Put.Item as Item);
        wcu = Math.max(1, Math.ceil(sizeBytes / 1024));
      } else if (t.Update) {
        tableName = t.Update.TableName;
      } else if (t.Delete) {
        tableName = t.Delete.TableName;
      } else if (t.ConditionCheck) {
        tableName = t.ConditionCheck.TableName;
      } else {
        continue;
      }
      tableWcu.set(tableName, (tableWcu.get(tableName) ?? 0) + wcu);
    }
    for (const [tableName, totalWcu] of tableWcu) {
      const cc: ConsumedCapacity = {
        TableName: tableName,
        CapacityUnits: totalWcu,
        WriteCapacityUnits: totalWcu,
      };
      if (returnConsumedCapacity === 'INDEXES') {
        cc.Table = { CapacityUnits: totalWcu, WriteCapacityUnits: totalWcu };
      }
      consumedCapacityList.push(cc);
    }
    resp['ConsumedCapacity'] = consumedCapacityList;
  }

  // ItemCollectionMetrics for transact writes
  if (b.ReturnItemCollectionMetrics === 'SIZE') {
    const icmMap: Record<string, object[]> = {};
    for (const t of rawTransactItems) {
      if (t.Put) {
        const icm = buildItemCollectionMetrics(store, t.Put.TableName, t.Put.Item, 'SIZE');
        if (icm) {
          if (!icmMap[t.Put.TableName]) icmMap[t.Put.TableName] = [];
          icmMap[t.Put.TableName].push(icm);
        }
      } else if (t.Delete) {
        const icm = buildItemCollectionMetrics(store, t.Delete.TableName, t.Delete.Key, 'SIZE');
        if (icm) {
          if (!icmMap[t.Delete.TableName]) icmMap[t.Delete.TableName] = [];
          icmMap[t.Delete.TableName].push(icm);
        }
      }
    }
    if (Object.keys(icmMap).length > 0) resp['ItemCollectionMetrics'] = icmMap;
  }

  return resp;
}

async function handleTransactGetItems(store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  const b = body as any;
  if (b.TransactItems !== undefined && !Array.isArray(b.TransactItems)) {
    throw new ValidationException('TransactItems must be an array');
  }
  const returnConsumedCapacity: ReturnConsumedCapacity | undefined = b.ReturnConsumedCapacity;
  const rawTransactItems = b.TransactItems ?? [];
  const transactItems = rawTransactItems.map((t: any) => {
    if (!t?.Get) throw new ValidationException('TransactGetItem entry must contain a Get block');
    validateTableName(t.Get.TableName);
    validateItemShape(t.Get.Key, 'Key');
    validateExpressionLength(t.Get.ProjectionExpression, 'ProjectionExpression');
    validateExpressionAttributeNames(t.Get.ExpressionAttributeNames);
    return { tableName: t.Get.TableName, key: t.Get.Key, projectionExpression: t.Get.ProjectionExpression, expressionAttributeNames: t.Get.ExpressionAttributeNames };
  });
  const out = await transactGetItems(store, { transactItems });

  // Consume read capacity for each item read
  if (capacityManager) {
    for (let i = 0; i < out.responses.length; i++) {
      const t = rawTransactItems[i];
      const tableName = t.Get.TableName;
      const key = t.Get.Key as Key;
      const pk = extractPartitionKeyString(store, tableName, key);
      const item = out.responses[i].item;
      const sizeBytes = calculateItemSizeBytes(item);
      // TransactGetItems always uses strongly consistent reads
      capacityManager.consumeRead(tableName, pk, sizeBytes, true);
    }
  }

  const resp: Record<string, unknown> = {
    Responses: out.responses.map(r => (r.item ? { Item: r.item } : {})),
  };

  if (returnConsumedCapacity && returnConsumedCapacity !== 'NONE') {
    const tableRcu = new Map<string, number>();
    for (let i = 0; i < out.responses.length; i++) {
      const tableName = rawTransactItems[i].Get.TableName;
      const item = out.responses[i].item;
      const sizeBytes = calculateItemSizeBytes(item);
      // TransactGetItems always uses strongly consistent reads (2x cost)
      const rcu = Math.max(1, Math.ceil(sizeBytes / 4096));
      tableRcu.set(tableName, (tableRcu.get(tableName) ?? 0) + rcu);
    }
    const consumedCapacityList: ConsumedCapacity[] = [];
    for (const [tableName, totalRcu] of tableRcu) {
      const cc: ConsumedCapacity = {
        TableName: tableName,
        CapacityUnits: totalRcu,
        ReadCapacityUnits: totalRcu,
      };
      if (returnConsumedCapacity === 'INDEXES') {
        cc.Table = { CapacityUnits: totalRcu, ReadCapacityUnits: totalRcu };
      }
      consumedCapacityList.push(cc);
    }
    resp['ConsumedCapacity'] = consumedCapacityList;
  }

  return resp;
}

async function handleDeleteTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const { TableName } = body as { TableName: string };
  validateTableName(TableName);
  const schema = await store.describeTable(TableName);
  const out = await deleteTable(store, { tableName: TableName });
  return { TableDescription: { TableName: schema.tableName, TableStatus: out.tableDescription.tableStatus, KeySchema: buildKeySchema(schema), GlobalSecondaryIndexes: schema.gsis?.map(g => ({ IndexName: g.indexName, KeySchema: buildGSIKeySchema(g), Projection: g.projection, IndexStatus: 'DELETING' })) ?? [] } };
}

async function handleUpdateTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  if (b.GlobalSecondaryIndexUpdates !== undefined && !Array.isArray(b.GlobalSecondaryIndexUpdates)) {
    throw new ValidationException('GlobalSecondaryIndexUpdates must be an array');
  }
  for (const u of b.GlobalSecondaryIndexUpdates ?? []) {
    if (u?.Create) validateKeySchema(u.Create.KeySchema, `GlobalSecondaryIndexUpdates.Create["${u.Create.IndexName}"].KeySchema`);
  }
  const TableName: string = b.TableName;
  const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
  const attrType = (name: string) => attrDefs.find(a => a.AttributeName === name)?.AttributeType ?? 'S';

  const gsiUpdates: GSIUpdate[] = (b.GlobalSecondaryIndexUpdates ?? []).map((u: any) => {
    if (u.Create) {
      const gsiHash = u.Create.KeySchema.find((k: any) => k.KeyType === 'HASH');
      const gsiRange = u.Create.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      const proj = u.Create.Projection?.ProjectionType ?? 'ALL';
      return { Create: { indexName: u.Create.IndexName, hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any }, sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined, projection: proj === 'INCLUDE' ? { INCLUDE: u.Create.Projection?.NonKeyAttributes ?? [] } : proj } };
    }
    if (u.Delete) return { Delete: { indexName: u.Delete.IndexName } };
    if (u.Update) return { Update: { indexName: u.Update.IndexName } };
    throw new ValidationException('GlobalSecondaryIndexUpdate must specify Create, Update, or Delete');
  });

  const out = await updateTable(store, { tableName: TableName, gsiUpdates });
  const schema = out.tableDescription;
  return { TableDescription: { TableName: schema.tableName, TableStatus: 'UPDATING', KeySchema: buildKeySchema(schema), GlobalSecondaryIndexes: schema.gsis?.map(g => ({ IndexName: g.indexName, KeySchema: buildGSIKeySchema(g), Projection: g.projection, IndexStatus: 'ACTIVE' })) ?? [] } };
}

async function handleDescribeTimeToLive(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const { TableName } = body as { TableName: string };
  validateTableName(TableName);
  const attr = await store.getTtlAttribute(TableName);
  return { TimeToLiveDescription: attr ? { TimeToLiveStatus: 'ENABLED', AttributeName: attr } : { TimeToLiveStatus: 'DISABLED' } };
}

async function handleUpdateTimeToLive(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  validateTableName((body as any).TableName);
  return await updateTimeToLive(store, body);
}

async function handleListStreams(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await listStreams(store, body); }
async function handleDescribeStream(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await describeStream(store, body); }
async function handleGetShardIterator(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await getShardIterator(store, body); }
async function handleGetRecords(store: ItemStore, body: Record<string, unknown>): Promise<object> { validateLimit((body as any).Limit, 1000); return await getRecords(store, body); }
async function handleTagResource(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await tagResource(store, body); }
async function handleUntagResource(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await untagResource(store, body); }
async function handleListTagsOfResource(store: ItemStore, body: Record<string, unknown>): Promise<object> { return await listTagsOfResource(store, body); }

async function handleCreateBackup(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  if (typeof b.BackupName !== 'string' || b.BackupName.length === 0) throw new ValidationException('BackupName must be a non-empty string');
  return await createBackup(store, { TableName: b.TableName, BackupName: b.BackupName });
}

async function handleDescribeBackup(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) throw new ValidationException('BackupArn must be a non-empty string');
  return await describeBackup(store, { BackupArn: b.BackupArn });
}

async function handleDeleteBackup(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) throw new ValidationException('BackupArn must be a non-empty string');
  return await deleteBackup(store, { BackupArn: b.BackupArn });
}

async function handleListBackups(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (b.TableName !== undefined) validateTableName(b.TableName);
  validateLimit(b.Limit);
  if (b.BackupType !== undefined) {
    const allowed = new Set(['USER', 'SYSTEM', 'AWS_BACKUP', 'ALL']);
    if (typeof b.BackupType !== 'string' || !allowed.has(b.BackupType)) throw new ValidationException(`BackupType must be one of USER|SYSTEM|AWS_BACKUP|ALL; got ${b.BackupType}`);
  }
  if (b.ExclusiveStartBackupArn !== undefined && typeof b.ExclusiveStartBackupArn !== 'string') throw new ValidationException('ExclusiveStartBackupArn must be a string');
  return await listBackups(store, { TableName: b.TableName, BackupType: b.BackupType, Limit: b.Limit, ExclusiveStartBackupArn: b.ExclusiveStartBackupArn });
}

async function handleRestoreTableFromBackup(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  validateTableName(b.TargetTableName);
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) throw new ValidationException('BackupArn must be a non-empty string');
  return await restoreTableFromBackup(store, { TargetTableName: b.TargetTableName, BackupArn: b.BackupArn });
}

async function handleRestoreTableToPointInTime(store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  validateTableName(b.TargetTableName);
  validateTableName(b.SourceTableName);
  if (b.RestoreDateTime !== undefined && typeof b.RestoreDateTime !== 'number') throw new ValidationException('RestoreDateTime must be a number (epoch seconds)');
  if (b.UseLatestRestorableTime !== undefined && typeof b.UseLatestRestorableTime !== 'boolean') throw new ValidationException('UseLatestRestorableTime must be a boolean');
  if (b.RestoreDateTime === undefined && !b.UseLatestRestorableTime) throw new ValidationException('Either RestoreDateTime or UseLatestRestorableTime must be supplied');
  return await restoreTableToPointInTime(store, {
    TargetTableName: b.TargetTableName,
    SourceTableName: b.SourceTableName,
    RestoreDateTime: b.RestoreDateTime,
    UseLatestRestorableTime: b.UseLatestRestorableTime,
    BillingModeOverride: b.BillingModeOverride,
    GlobalSecondaryIndexOverride: b.GlobalSecondaryIndexOverride,
  }, ctx?.continuousBackupsManager);
}

async function handleExecuteStatement(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (typeof b.Statement !== 'string' || b.Statement.length === 0) {
    throw new ValidationException('Statement must be a non-empty string');
  }
  return executeStatement(store, {
    Statement: b.Statement,
    Parameters: b.Parameters,
    ConsistentRead: b.ConsistentRead,
    NextToken: b.NextToken,
    Limit: b.Limit,
  });
}

async function handleBatchExecuteStatement(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (!Array.isArray(b.Statements)) {
    throw new ValidationException('Statements must be an array');
  }
  return batchExecuteStatement(store, { Statements: b.Statements });
}

async function handleExecuteTransaction(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (!Array.isArray(b.TransactStatements)) {
    throw new ValidationException('TransactStatements must be an array');
  }
  return executeTransaction(store, {
    TransactStatements: b.TransactStatements,
    ClientRequestToken: b.ClientRequestToken,
  });
}

// ─── Global Tables Handlers ─────────────────────────────────────────────────

async function handleCreateGlobalTable(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (!ctx?.globalTableManager) {
    throw new ValidationException('Global Tables not configured on this server');
  }
  if (typeof b.GlobalTableName !== 'string' || b.GlobalTableName.length === 0) {
    throw new ValidationException('GlobalTableName must be a non-empty string');
  }
  if (!Array.isArray(b.ReplicationGroup) || b.ReplicationGroup.length === 0) {
    throw new ValidationException('ReplicationGroup must be a non-empty array');
  }
  const description = await ctx.globalTableManager.createGlobalTable({
    globalTableName: b.GlobalTableName,
    replicationGroup: b.ReplicationGroup.map((r: any) => ({ regionName: r.RegionName })),
  });
  return {
    GlobalTableDescription: {
      GlobalTableName: description.globalTableName,
      GlobalTableStatus: description.globalTableStatus,
      ReplicationGroup: description.replicationGroup.map(r => ({
        RegionName: r.regionName,
        ReplicaStatus: r.replicaStatus,
      })),
      CreationDateTime: description.creationDateTime / 1000,
    },
  };
}

async function handleUpdateGlobalTable(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (!ctx?.globalTableManager) {
    throw new ValidationException('Global Tables not configured on this server');
  }
  if (typeof b.GlobalTableName !== 'string' || b.GlobalTableName.length === 0) {
    throw new ValidationException('GlobalTableName must be a non-empty string');
  }
  if (!Array.isArray(b.ReplicaUpdates) || b.ReplicaUpdates.length === 0) {
    throw new ValidationException('ReplicaUpdates must be a non-empty array');
  }
  const replicaUpdates = b.ReplicaUpdates.map((u: any) => {
    if (u.Create) return { Create: { regionName: u.Create.RegionName } };
    if (u.Delete) return { Delete: { regionName: u.Delete.RegionName } };
    throw new ValidationException('ReplicaUpdate must contain Create or Delete');
  });
  const description = await ctx.globalTableManager.updateGlobalTable({
    globalTableName: b.GlobalTableName,
    replicaUpdates,
  });
  return {
    GlobalTableDescription: {
      GlobalTableName: description.globalTableName,
      GlobalTableStatus: description.globalTableStatus,
      ReplicationGroup: description.replicationGroup.map(r => ({
        RegionName: r.regionName,
        ReplicaStatus: r.replicaStatus,
      })),
      CreationDateTime: description.creationDateTime / 1000,
    },
  };
}

async function handleDescribeGlobalTable(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (!ctx?.globalTableManager) {
    throw new ValidationException('Global Tables not configured on this server');
  }
  if (typeof b.GlobalTableName !== 'string' || b.GlobalTableName.length === 0) {
    throw new ValidationException('GlobalTableName must be a non-empty string');
  }
  const description = ctx.globalTableManager.describeGlobalTable(b.GlobalTableName);
  return {
    GlobalTableDescription: {
      GlobalTableName: description.globalTableName,
      GlobalTableStatus: description.globalTableStatus,
      ReplicationGroup: description.replicationGroup.map(r => ({
        RegionName: r.regionName,
        ReplicaStatus: r.replicaStatus,
      })),
      CreationDateTime: description.creationDateTime / 1000,
    },
  };
}

async function handleListGlobalTables(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  if (!ctx?.globalTableManager) {
    throw new ValidationException('Global Tables not configured on this server');
  }
  const b = body as any;
  const tables = ctx.globalTableManager.listGlobalTables();
  let result = tables.map(t => ({
    GlobalTableName: t.globalTableName,
    ReplicationGroup: t.replicationGroup.map(r => ({ RegionName: r.regionName })),
  }));
  // Support optional RegionName filter and Limit
  if (b.RegionName) {
    result = result.filter(t => t.ReplicationGroup.some((r: any) => r.RegionName === b.RegionName));
  }
  if (b.Limit && typeof b.Limit === 'number') {
    result = result.slice(0, b.Limit);
  }
  return { GlobalTables: result };
}

// ─── Continuous Backups (PITR) Handlers ─────────────────────────────────────

async function handleDescribeContinuousBackups(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (!ctx?.continuousBackupsManager) {
    throw new ValidationException('Continuous Backups not configured on this server');
  }
  validateTableName(b.TableName);
  const status = ctx.continuousBackupsManager.getStatus(b.TableName);
  return {
    ContinuousBackupsDescription: {
      ContinuousBackupsStatus: status.enabled ? 'ENABLED' : 'DISABLED',
      PointInTimeRecoveryDescription: {
        PointInTimeRecoveryStatus: status.enabled ? 'ENABLED' : 'DISABLED',
        ...(status.earliestRestorableDateTime ? { EarliestRestorableDateTime: status.earliestRestorableDateTime / 1000 } : {}),
        ...(status.latestRestorableDateTime ? { LatestRestorableDateTime: status.latestRestorableDateTime / 1000 } : {}),
      },
    },
  };
}

async function handleUpdateContinuousBackups(_store: ItemStore, body: Record<string, unknown>, _capacityManager?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  if (!ctx?.continuousBackupsManager) {
    throw new ValidationException('Continuous Backups not configured on this server');
  }
  validateTableName(b.TableName);
  if (!b.PointInTimeRecoverySpecification || typeof b.PointInTimeRecoverySpecification !== 'object') {
    throw new ValidationException('PointInTimeRecoverySpecification is required');
  }
  if (typeof b.PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled !== 'boolean') {
    throw new ValidationException('PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled must be a boolean');
  }
  const enabled: boolean = b.PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled;
  ctx.continuousBackupsManager.setEnabled(b.TableName, enabled);
  const status = ctx.continuousBackupsManager.getStatus(b.TableName);
  return {
    ContinuousBackupsDescription: {
      ContinuousBackupsStatus: status.enabled ? 'ENABLED' : 'DISABLED',
      PointInTimeRecoveryDescription: {
        PointInTimeRecoveryStatus: status.enabled ? 'ENABLED' : 'DISABLED',
        ...(status.earliestRestorableDateTime ? { EarliestRestorableDateTime: status.earliestRestorableDateTime / 1000 } : {}),
        ...(status.latestRestorableDateTime ? { LatestRestorableDateTime: status.latestRestorableDateTime / 1000 } : {}),
      },
    },
  };
}

async function handleDescribeEndpoints(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    Endpoints: [
      { Address: 'localhost:8000', CachePeriodInMinutes: 1440 },
    ],
  };
}

async function handleDescribeLimits(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    AccountMaxReadCapacityUnits: 80000,
    AccountMaxWriteCapacityUnits: 80000,
    TableMaxReadCapacityUnits: 40000,
    TableMaxWriteCapacityUnits: 40000,
  };
}

async function handleDescribeContributorInsights(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  return {
    ContributorInsightsRuleList: [],
    ContributorInsightsStatus: 'DISABLED',
    TableName: tableName,
  };
}

async function handleUpdateContributorInsights(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  const action = (body.ContributorInsightsAction as string) || 'DISABLE';
  return {
    TableName: tableName,
    ContributorInsightsStatus: action === 'ENABLE' ? 'ENABLING' : 'DISABLING',
  };
}

async function handleListContributorInsights(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    ContributorInsightsSummaries: [],
  };
}

async function handleDescribeKinesisStreamingDestination(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  return {
    TableName: tableName,
    KinesisDataStreamDestinations: [],
  };
}

async function handleEnableKinesisStreamingDestination(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  const streamArn = (body.StreamArn as string) || '';
  return {
    TableName: tableName,
    StreamArn: streamArn,
    DestinationStatus: 'ENABLING',
  };
}

async function handleDisableKinesisStreamingDestination(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  const streamArn = (body.StreamArn as string) || '';
  return {
    TableName: tableName,
    StreamArn: streamArn,
    DestinationStatus: 'DISABLING',
  };
}

async function handleDescribeExport(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    ExportDescription: {
      ExportStatus: 'FAILED',
      FailureMessage: 'Export not supported',
    },
  };
}

async function handleListExports(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    ExportSummaries: [],
  };
}

async function handleListImports(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    ImportSummaryList: [],
  };
}

async function handleDescribeImport(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  return {
    ImportTableDescription: {
      ImportStatus: 'FAILED',
      FailureMessage: 'Import not supported',
    },
  };
}

const HANDLERS: Record<string, Handler> = {
  CreateTable: handleCreateTable,
  PutItem: handlePutItem,
  GetItem: handleGetItem,
  UpdateItem: handleUpdateItem,
  DeleteItem: handleDeleteItem,
  Query: handleQuery,
  Scan: handleScan,
  DescribeTable: handleDescribeTable,
  ListTables: handleListTables,
  DeleteTable: handleDeleteTable,
  UpdateTable: handleUpdateTable,
  BatchGetItem: handleBatchGetItem,
  BatchWriteItem: handleBatchWriteItem,
  TransactWriteItems: handleTransactWriteItems,
  TransactGetItems: handleTransactGetItems,
  UpdateTimeToLive: handleUpdateTimeToLive,
  DescribeTimeToLive: handleDescribeTimeToLive,
  ListStreams: handleListStreams,
  DescribeStream: handleDescribeStream,
  GetShardIterator: handleGetShardIterator,
  GetRecords: handleGetRecords,
  TagResource: handleTagResource,
  UntagResource: handleUntagResource,
  ListTagsOfResource: handleListTagsOfResource,
  CreateBackup: handleCreateBackup,
  DescribeBackup: handleDescribeBackup,
  DeleteBackup: handleDeleteBackup,
  ListBackups: handleListBackups,
  RestoreTableFromBackup: handleRestoreTableFromBackup,
  RestoreTableToPointInTime: handleRestoreTableToPointInTime,
  ExecuteStatement: handleExecuteStatement,
  BatchExecuteStatement: handleBatchExecuteStatement,
  ExecuteTransaction: handleExecuteTransaction,
  CreateGlobalTable: handleCreateGlobalTable,
  UpdateGlobalTable: handleUpdateGlobalTable,
  DescribeGlobalTable: handleDescribeGlobalTable,
  ListGlobalTables: handleListGlobalTables,
  DescribeContinuousBackups: handleDescribeContinuousBackups,
  UpdateContinuousBackups: handleUpdateContinuousBackups,
  DescribeEndpoints: handleDescribeEndpoints,
  DescribeLimits: handleDescribeLimits,
  DescribeContributorInsights: handleDescribeContributorInsights,
  UpdateContributorInsights: handleUpdateContributorInsights,
  ListContributorInsights: handleListContributorInsights,
  DescribeKinesisStreamingDestination: handleDescribeKinesisStreamingDestination,
  EnableKinesisStreamingDestination: handleEnableKinesisStreamingDestination,
  DisableKinesisStreamingDestination: handleDisableKinesisStreamingDestination,
  DescribeExport: handleDescribeExport,
  ListExports: handleListExports,
  ListImports: handleListImports,
  DescribeImport: handleDescribeImport,
};

export async function dispatch(store: ItemStore, target: string, body: Record<string, unknown>, capacityManagerOrCtx?: CapacityManager | DispatchContext): Promise<{ status: number; body: object }> {
  const opName = target.split('.').pop() ?? '';
  const handler = HANDLERS[opName];
  if (!handler) return { status: 400, body: { __type: 'UnknownOperationException', message: `Unknown operation: ${opName}` } };

  // Support both legacy (capacityManager) and new (DispatchContext) calling conventions
  let capacityManager: CapacityManager | undefined;
  let ctx: DispatchContext | undefined;
  if (capacityManagerOrCtx instanceof CapacityManager) {
    capacityManager = capacityManagerOrCtx;
    ctx = { capacityManager };
  } else if (capacityManagerOrCtx && typeof capacityManagerOrCtx === 'object') {
    ctx = capacityManagerOrCtx as DispatchContext;
    capacityManager = ctx.capacityManager;
  }

  const timeoutMs = TRANSACTION_OPERATIONS.has(opName)
    ? TRANSACTION_TIMEOUT_MS
    : DEFAULT_TIMEOUT_MS;

  try {
    const result = await withOperationTimeout(
      handler(store, body, capacityManager, ctx),
      timeoutMs,
    );
    return { status: 200, body: result };
  } catch (err) {
    if (err instanceof OperationTimeoutError) {
      return { status: 400, body: { __type: 'RequestTimeoutException', message: 'Request timed out' } };
    }
    return mapError(err);
  }
}
