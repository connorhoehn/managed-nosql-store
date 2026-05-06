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
import { scan as scanOp } from '../operations/scan';
import { batchGetItem, batchWriteItem } from '../operations/batch';
import { transactWriteItems, transactGetItems } from '../operations/transact';
import { listStreams, describeStream, getShardIterator, getRecords, updateTimeToLive } from '../operations/streams';
import { Item, Key } from '../types';
import { ConditionalCheckFailedException, ResourceNotFoundException, ResourceInUseException, ValidationException, TransactionCanceledException } from '../errors';

function mapError(err: unknown): { status: number; body: object } {
  if (err instanceof TransactionCanceledException) {
    return { status: 400, body: { __type: 'TransactionCanceledException', message: (err as Error).message, CancellationReasons: (err as any).reasons ?? [] } };
  }
  if (err instanceof ConditionalCheckFailedException) {
    return { status: 400, body: { __type: 'ConditionalCheckFailedException', message: (err as Error).message } };
  }
  if (err instanceof ResourceNotFoundException) {
    return { status: 400, body: { __type: 'ResourceNotFoundException', message: (err as Error).message } };
  }
  if (err instanceof ResourceInUseException) {
    return { status: 400, body: { __type: 'ResourceInUseException', message: (err as Error).message } };
  }
  if (err instanceof ValidationException) {
    return { status: 400, body: { __type: 'ValidationException', message: (err as Error).message } };
  }
  return { status: 500, body: { __type: 'InternalServerError', message: String(err) } };
}

type Handler = (store: ItemStore, body: Record<string, unknown>) => object;

function buildIndexProjection(g: any): 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] } {
  const proj = g.Projection?.ProjectionType ?? 'ALL';
  return proj === 'INCLUDE' ? { INCLUDE: g.Projection?.NonKeyAttributes ?? [] } : proj;
}

function handleCreateTable(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const { TableName, KeySchema, GlobalSecondaryIndexes, LocalSecondaryIndexes, StreamSpecification } = b;
  const keySchema: Array<{ AttributeName: string; KeyType: string }> = KeySchema;
  const hashKey = keySchema.find((k: any) => k.KeyType === 'HASH')!;
  const rangeKey = keySchema.find((k: any) => k.KeyType === 'RANGE');
  const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
  const attrType = (name: string) => attrDefs.find((a: any) => a.AttributeName === name)?.AttributeType ?? 'S';

  createTable(store, {
    tableName: TableName,
    hashKey: { name: hashKey.AttributeName, type: attrType(hashKey.AttributeName) as any },
    sortKey: rangeKey ? { name: rangeKey.AttributeName, type: attrType(rangeKey.AttributeName) as any } : undefined,
    gsis: GlobalSecondaryIndexes?.map((g: any) => {
      const gsiHash = g.KeySchema.find((k: any) => k.KeyType === 'HASH');
      const gsiRange = g.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      return {
        indexName: g.IndexName,
        hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
        sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
        projection: buildIndexProjection(g),
      };
    }),
    lsis: LocalSecondaryIndexes?.map((l: any) => {
      const lsiRange = l.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      return {
        indexName: l.IndexName,
        sortKey: { name: lsiRange.AttributeName, type: attrType(lsiRange.AttributeName) as any },
        projection: buildIndexProjection(l),
      };
    }),
    streamEnabled: StreamSpecification?.StreamEnabled ?? false,
  });
  const streamSpec = StreamSpecification?.StreamEnabled
    ? { StreamEnabled: true, StreamViewType: StreamSpecification.StreamViewType ?? 'NEW_AND_OLD_IMAGES' }
    : undefined;
  return { TableDescription: { TableName, TableStatus: 'ACTIVE', ...(streamSpec ? { StreamSpecification: streamSpec } : {}) } };
}

function handlePutItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = putItem(store, {
    tableName: b.TableName,
    item: b.Item as Item,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });
  return out.attributes ? { Attributes: out.attributes } : {};
}

function handleGetItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = getItem(store, {
    tableName: b.TableName,
    key: b.Key as Key,
    consistentRead: b.ConsistentRead,
    projectionExpression: b.ProjectionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
  });
  return out.item ? { Item: out.item } : {};
}

function handleUpdateItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = updateItem(store, {
    tableName: b.TableName,
    key: b.Key as Key,
    updateExpression: b.UpdateExpression,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });
  return out.attributes ? { Attributes: out.attributes } : {};
}

function handleDeleteItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = deleteItem(store, {
    tableName: b.TableName,
    key: b.Key as Key,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });
  return out.attributes ? { Attributes: out.attributes } : {};
}

function handleQuery(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = query(store, {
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
  });
  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  return resp;
}

function handleScan(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const out = scanOp(store, {
    tableName: b.TableName,
    filterExpression: b.FilterExpression,
    segment: b.Segment,
    totalSegments: b.TotalSegments,
    limit: b.Limit,
    exclusiveStartKey: b.ExclusiveStartKey,
    projectionExpression: b.ProjectionExpression,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });
  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  return resp;
}

function handleBatchGetItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const requestItems: Record<string, any> = b.RequestItems ?? {};
  const input = Object.fromEntries(
    Object.entries(requestItems).map(([table, req]: [string, any]) => [
      table,
      {
        keys: req.Keys,
        projectionExpression: req.ProjectionExpression,
        expressionAttributeNames: req.ExpressionAttributeNames,
      },
    ]),
  );
  const out = batchGetItem(store, { requestItems: input });
  return { Responses: out.responses, UnprocessedKeys: out.unprocessedKeys ?? {} };
}

function handleBatchWriteItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const requestItems: Record<string, any[]> = b.RequestItems ?? {};
  const input = Object.fromEntries(
    Object.entries(requestItems).map(([table, reqs]: [string, any]) => [
      table,
      reqs.map((r: any) => {
        if (r.PutRequest) return { type: 'put' as const, item: r.PutRequest.Item };
        return { type: 'delete' as const, key: r.DeleteRequest.Key };
      }),
    ]),
  );
  const out = batchWriteItem(store, { requestItems: input });
  return { UnprocessedItems: out.unprocessedItems ?? {} };
}

function handleTransactWrite(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const transactItems = (b.TransactItems ?? []).map((item: any) => {
    if (item.Put) return { Put: { tableName: item.Put.TableName, item: item.Put.Item, conditionExpression: item.Put.ConditionExpression, expressionAttributeNames: item.Put.ExpressionAttributeNames, expressionAttributeValues: item.Put.ExpressionAttributeValues } };
    if (item.Delete) return { Delete: { tableName: item.Delete.TableName, key: item.Delete.Key, conditionExpression: item.Delete.ConditionExpression, expressionAttributeNames: item.Delete.ExpressionAttributeNames, expressionAttributeValues: item.Delete.ExpressionAttributeValues } };
    if (item.Update) return { Update: { tableName: item.Update.TableName, key: item.Update.Key, updateExpression: item.Update.UpdateExpression, conditionExpression: item.Update.ConditionExpression, expressionAttributeNames: item.Update.ExpressionAttributeNames, expressionAttributeValues: item.Update.ExpressionAttributeValues } };
    if (item.ConditionCheck) return { ConditionCheck: { tableName: item.ConditionCheck.TableName, key: item.ConditionCheck.Key, conditionExpression: item.ConditionCheck.ConditionExpression, expressionAttributeNames: item.ConditionCheck.ExpressionAttributeNames, expressionAttributeValues: item.ConditionCheck.ExpressionAttributeValues } };
    throw new Error('Unknown transact item type');
  });
  transactWriteItems(store, { transactItems, clientRequestToken: b.ClientRequestToken });
  return {};
}

function handleTransactGet(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  const transactItems = (b.TransactItems ?? []).map((item: any) => ({
    tableName: item.Get.TableName,
    key: item.Get.Key,
    projectionExpression: item.Get.ProjectionExpression,
    expressionAttributeNames: item.Get.ExpressionAttributeNames,
  }));
  const out = transactGetItems(store, { transactItems });
  return { Responses: out.responses.map(r => ({ Item: r.item })) };
}

function handleDescribeTable(store: ItemStore, body: Record<string, unknown>): object {
  const schema = store.describeTable((body as any).TableName);
  return { Table: { TableName: schema.tableName, TableStatus: 'ACTIVE', KeySchema: buildKeySchema(schema), GlobalSecondaryIndexes: schema.gsis?.map(g => ({ IndexName: g.indexName, KeySchema: buildGSIKeySchema(g), Projection: g.projection, IndexStatus: 'ACTIVE' })) ?? [] } };
}

function buildKeySchema(schema: ReturnType<ItemStore['describeTable']>): object[] {
  const ks: object[] = [{ AttributeName: schema.hashKey.name, KeyType: 'HASH' }];
  if (schema.sortKey) ks.push({ AttributeName: schema.sortKey.name, KeyType: 'RANGE' });
  return ks;
}

function buildGSIKeySchema(gsi: NonNullable<ReturnType<ItemStore['describeTable']>['gsis']>[number]): object[] {
  const ks: object[] = [{ AttributeName: gsi.hashKey.name, KeyType: 'HASH' }];
  if (gsi.sortKey) ks.push({ AttributeName: gsi.sortKey.name, KeyType: 'RANGE' });
  return ks;
}

function handleListTables(store: ItemStore, _body: Record<string, unknown>): object {
  return { TableNames: store.listTables() };
}

const HANDLERS: Record<string, Handler> = {
  CreateTable: handleCreateTable,
  DeleteTable: (store, body) => { store.deleteTable((body as any).TableName); return { TableDescription: { TableName: (body as any).TableName, TableStatus: 'DELETING' } }; },
  DescribeTable: handleDescribeTable,
  ListTables: handleListTables,
  PutItem: handlePutItem,
  GetItem: handleGetItem,
  UpdateItem: handleUpdateItem,
  DeleteItem: handleDeleteItem,
  Query: handleQuery,
  Scan: handleScan,
  BatchGetItem: handleBatchGetItem,
  BatchWriteItem: handleBatchWriteItem,
  TransactWriteItems: handleTransactWrite,
  TransactGetItems: handleTransactGet,
  UpdateTimeToLive: (store, body) => updateTimeToLive(store, body),
  ListStreams: (store, body) => listStreams(store, body),
  DescribeStream: (store, body) => describeStream(store, body),
  GetShardIterator: (store, body) => getShardIterator(store, body),
  GetRecords: (store, body) => getRecords(store, body),
};

export function dispatch(store: ItemStore, target: string, body: Record<string, unknown>): { status: number; body: object } {
  // X-Amz-Target: DynamoDB_20120810.PutItem → extract operation name
  const opName = target.split('.').pop() ?? '';
  const handler = HANDLERS[opName];
  if (!handler) return { status: 400, body: { __type: 'UnknownOperationException', message: `Unknown operation: ${opName}` } };
  try {
    return { status: 200, body: handler(store, body) };
  } catch (err) {
    return mapError(err);
  }
}
