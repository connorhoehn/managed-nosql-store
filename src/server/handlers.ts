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
import { batchGetItem, batchWriteItem } from '../operations/batch';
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
import { ConditionalCheckFailedException, ResourceNotFoundException, ResourceInUseException, ValidationException, TransactionCanceledException } from '../errors';
import {
  validateTableName,
  validateKeySchema,
  validateLimit,
  validateItemShape,
  validateExpressionLength,
  validateExpressionAttributeNames,
  validateExpressionAttributeValues,
} from './validation';

function mapError(err: unknown): { status: number; body: object } {
  if (err instanceof ConditionalCheckFailedException) {
    return { status: 400, body: { __type: 'ConditionalCheckFailedException', message: (err as Error).message } };
  }
  if (err instanceof TransactionCanceledException) {
    return { status: 400, body: { __type: 'TransactionCanceledException', message: (err as Error).message, CancellationReasons: (err as any).reasons } };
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

function handleCreateTable(store: ItemStore, body: Record<string, unknown>): object {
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

  createTable(store, {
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
  });
  return { TableDescription: { TableName, TableStatus: 'ACTIVE' } };
}

function handlePutItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  validateTableName(b.TableName);
  validateItemShape(b.Item, 'Item');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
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
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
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
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.UpdateExpression, 'UpdateExpression');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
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
  validateTableName(b.TableName);
  validateItemShape(b.Key, 'Key');
  validateExpressionLength(b.ConditionExpression, 'ConditionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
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
  validateTableName(b.TableName);
  validateLimit(b.Limit);
  validateExpressionLength(b.KeyConditionExpression, 'KeyConditionExpression');
  validateExpressionLength(b.FilterExpression, 'FilterExpression');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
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
    consistentRead: b.ConsistentRead,
    select: b.Select,
    returnConsumedCapacity: b.ReturnConsumedCapacity,
  });
  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  if (out.consumedCapacity) resp['ConsumedCapacity'] = out.consumedCapacity;
  return resp;
}

function handleScan(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  validateTableName(b.TableName);
  validateLimit(b.Limit);
  validateExpressionLength(b.FilterExpression, 'FilterExpression');
  validateExpressionLength(b.ProjectionExpression, 'ProjectionExpression');
  validateExpressionAttributeNames(b.ExpressionAttributeNames);
  validateExpressionAttributeValues(b.ExpressionAttributeValues);
  const out = scan(store, {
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
  const resp: Record<string, unknown> = { Items: out.items, Count: out.count, ScannedCount: out.scannedCount };
  if (out.lastEvaluatedKey) resp['LastEvaluatedKey'] = out.lastEvaluatedKey;
  if (out.consumedCapacity) resp['ConsumedCapacity'] = out.consumedCapacity;
  return resp;
}

function handleDescribeTable(store: ItemStore, body: Record<string, unknown>): object {
  validateTableName((body as any).TableName);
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

function handleBatchGetItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (b.RequestItems === undefined || b.RequestItems === null || typeof b.RequestItems !== 'object' || Array.isArray(b.RequestItems)) {
    throw new ValidationException('RequestItems must be a non-empty object');
  }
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
    };
  }
  const out = batchGetItem(store, { requestItems });
  // DDB spec: BatchGetItem response ALWAYS includes Responses and UnprocessedKeys,
  // even when empty (`{}`). SDK consumers destructure these fields directly.
  const resp: Record<string, unknown> = {
    Responses: out.responses,
    UnprocessedKeys: out.unprocessedKeys,
  };
  return resp;
}

function handleBatchWriteItem(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (b.RequestItems === undefined || b.RequestItems === null || typeof b.RequestItems !== 'object' || Array.isArray(b.RequestItems)) {
    throw new ValidationException('RequestItems must be a non-empty object');
  }
  const requestItems: Record<string, any[]> = {};
  for (const [tableName, reqs] of Object.entries(b.RequestItems)) {
    validateTableName(tableName);
    if (!Array.isArray(reqs)) throw new ValidationException(`RequestItems["${tableName}"] must be an array of WriteRequests`);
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
  const out = batchWriteItem(store, { requestItems });
  // DDB spec: BatchWriteItem response ALWAYS includes UnprocessedItems, even when
  // empty (`{}`). SDK consumers destructure `{UnprocessedItems}` and break on undefined.
  const resp: Record<string, unknown> = {
    UnprocessedItems: out.unprocessedItems,
  };
  return resp;
}

function handleTransactWriteItems(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (b.TransactItems !== undefined && !Array.isArray(b.TransactItems)) {
    throw new ValidationException('TransactItems must be an array');
  }
  const transactItems = (b.TransactItems ?? []).map((t: any) => {
    if (t.ConditionCheck) {
      validateTableName(t.ConditionCheck.TableName);
      validateItemShape(t.ConditionCheck.Key, 'Key');
      validateExpressionLength(t.ConditionCheck.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.ConditionCheck.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.ConditionCheck.ExpressionAttributeValues);
      return {
        ConditionCheck: {
          tableName: t.ConditionCheck.TableName,
          key: t.ConditionCheck.Key,
          conditionExpression: t.ConditionCheck.ConditionExpression,
          expressionAttributeNames: t.ConditionCheck.ExpressionAttributeNames,
          expressionAttributeValues: t.ConditionCheck.ExpressionAttributeValues,
        },
      };
    }
    if (t.Put) {
      validateTableName(t.Put.TableName);
      validateItemShape(t.Put.Item, 'Item');
      validateExpressionLength(t.Put.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Put.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Put.ExpressionAttributeValues);
      return {
        Put: {
          tableName: t.Put.TableName,
          item: t.Put.Item,
          conditionExpression: t.Put.ConditionExpression,
          expressionAttributeNames: t.Put.ExpressionAttributeNames,
          expressionAttributeValues: t.Put.ExpressionAttributeValues,
        },
      };
    }
    if (t.Update) {
      validateTableName(t.Update.TableName);
      validateItemShape(t.Update.Key, 'Key');
      validateExpressionLength(t.Update.UpdateExpression, 'UpdateExpression');
      validateExpressionLength(t.Update.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Update.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Update.ExpressionAttributeValues);
      return {
        Update: {
          tableName: t.Update.TableName,
          key: t.Update.Key,
          updateExpression: t.Update.UpdateExpression,
          conditionExpression: t.Update.ConditionExpression,
          expressionAttributeNames: t.Update.ExpressionAttributeNames,
          expressionAttributeValues: t.Update.ExpressionAttributeValues,
        },
      };
    }
    if (t.Delete) {
      validateTableName(t.Delete.TableName);
      validateItemShape(t.Delete.Key, 'Key');
      validateExpressionLength(t.Delete.ConditionExpression, 'ConditionExpression');
      validateExpressionAttributeNames(t.Delete.ExpressionAttributeNames);
      validateExpressionAttributeValues(t.Delete.ExpressionAttributeValues);
      return {
        Delete: {
          tableName: t.Delete.TableName,
          key: t.Delete.Key,
          conditionExpression: t.Delete.ConditionExpression,
          expressionAttributeNames: t.Delete.ExpressionAttributeNames,
          expressionAttributeValues: t.Delete.ExpressionAttributeValues,
        },
      };
    }
    throw new ValidationException('Invalid TransactWriteItem');
  });
  transactWriteItems(store, { transactItems, clientRequestToken: b.ClientRequestToken });
  return {};
}

function handleTransactGetItems(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (b.TransactItems !== undefined && !Array.isArray(b.TransactItems)) {
    throw new ValidationException('TransactItems must be an array');
  }
  const transactItems = (b.TransactItems ?? []).map((t: any) => {
    if (!t?.Get) throw new ValidationException('TransactGetItem entry must contain a Get block');
    validateTableName(t.Get.TableName);
    validateItemShape(t.Get.Key, 'Key');
    validateExpressionLength(t.Get.ProjectionExpression, 'ProjectionExpression');
    validateExpressionAttributeNames(t.Get.ExpressionAttributeNames);
    return {
      tableName: t.Get.TableName,
      key: t.Get.Key,
      projectionExpression: t.Get.ProjectionExpression,
      expressionAttributeNames: t.Get.ExpressionAttributeNames,
    };
  });
  const out = transactGetItems(store, { transactItems });
  return { Responses: out.responses.map(r => (r.item ? { Item: r.item } : {})) };
}

function handleDeleteTable(store: ItemStore, body: Record<string, unknown>): object {
  const { TableName } = body as { TableName: string };
  validateTableName(TableName);
  const schema = store.describeTable(TableName);
  const out = deleteTable(store, { tableName: TableName });
  return {
    TableDescription: {
      TableName: schema.tableName,
      TableStatus: out.tableDescription.tableStatus,
      KeySchema: buildKeySchema(schema),
      GlobalSecondaryIndexes: schema.gsis?.map(g => ({
        IndexName: g.indexName,
        KeySchema: buildGSIKeySchema(g),
        Projection: g.projection,
        IndexStatus: 'DELETING',
      })) ?? [],
    },
  };
}

function handleUpdateTable(store: ItemStore, body: Record<string, unknown>): object {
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
      return {
        Create: {
          indexName: u.Create.IndexName,
          hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
          sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
          projection: proj === 'INCLUDE' ? { INCLUDE: u.Create.Projection?.NonKeyAttributes ?? [] } : proj,
        },
      };
    }
    if (u.Delete) {
      return { Delete: { indexName: u.Delete.IndexName } };
    }
    if (u.Update) {
      return { Update: { indexName: u.Update.IndexName } };
    }
    throw new ValidationException('GlobalSecondaryIndexUpdate must specify Create, Update, or Delete');
  });

  const out = updateTable(store, { tableName: TableName, gsiUpdates });
  const schema = out.tableDescription;
  return {
    TableDescription: {
      TableName: schema.tableName,
      TableStatus: schema.tableStatus,
      KeySchema: buildKeySchema(schema),
      GlobalSecondaryIndexes: schema.gsis?.map(g => ({
        IndexName: g.indexName,
        KeySchema: buildGSIKeySchema(g),
        Projection: g.projection,
        IndexStatus: 'ACTIVE',
      })) ?? [],
    },
  };
}

function handleDescribeTimeToLive(store: ItemStore, body: Record<string, unknown>): object {
  const { TableName } = body as { TableName: string };
  validateTableName(TableName);
  const attr = store.getTtlAttribute(TableName);
  return {
    TimeToLiveDescription: attr
      ? { TimeToLiveStatus: 'ENABLED', AttributeName: attr }
      : { TimeToLiveStatus: 'DISABLED' },
  };
}

function handleUpdateTimeToLive(store: ItemStore, body: Record<string, unknown>): object {
  validateTableName((body as any).TableName);
  return updateTimeToLive(store, body);
}

function handleListStreams(store: ItemStore, body: Record<string, unknown>): object {
  return listStreams(store, body);
}

function handleDescribeStream(store: ItemStore, body: Record<string, unknown>): object {
  return describeStream(store, body);
}

function handleGetShardIterator(store: ItemStore, body: Record<string, unknown>): object {
  return getShardIterator(store, body);
}

function handleGetRecords(store: ItemStore, body: Record<string, unknown>): object {
  // DDB Streams documents `Limit` as 1..1000 inclusive.
  validateLimit((body as any).Limit, 1000);
  return getRecords(store, body);
}

function handleTagResource(store: ItemStore, body: Record<string, unknown>): object {
  return tagResource(store, body);
}

function handleUntagResource(store: ItemStore, body: Record<string, unknown>): object {
  return untagResource(store, body);
}

function handleListTagsOfResource(store: ItemStore, body: Record<string, unknown>): object {
  return listTagsOfResource(store, body);
}

// ─── Backup / Restore handlers ──────────────────────────────────────────────
// All six operations live in `src/operations/backup.ts` and run synchronously
// against a per-store BackupRegistry. PITR replay uses
// `WalManager.restoreToTimeSync` so dispatch stays sync.

function handleCreateBackup(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  validateTableName(b.TableName);
  if (typeof b.BackupName !== 'string' || b.BackupName.length === 0) {
    throw new ValidationException('BackupName must be a non-empty string');
  }
  return createBackup(store, { TableName: b.TableName, BackupName: b.BackupName });
}

function handleDescribeBackup(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) {
    throw new ValidationException('BackupArn must be a non-empty string');
  }
  return describeBackup(store, { BackupArn: b.BackupArn });
}

function handleDeleteBackup(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) {
    throw new ValidationException('BackupArn must be a non-empty string');
  }
  return deleteBackup(store, { BackupArn: b.BackupArn });
}

function handleListBackups(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  if (b.TableName !== undefined) validateTableName(b.TableName);
  validateLimit(b.Limit);
  if (b.BackupType !== undefined) {
    const allowed = new Set(['USER', 'SYSTEM', 'AWS_BACKUP', 'ALL']);
    if (typeof b.BackupType !== 'string' || !allowed.has(b.BackupType)) {
      throw new ValidationException(`BackupType must be one of USER|SYSTEM|AWS_BACKUP|ALL; got ${b.BackupType}`);
    }
  }
  if (b.ExclusiveStartBackupArn !== undefined && typeof b.ExclusiveStartBackupArn !== 'string') {
    throw new ValidationException('ExclusiveStartBackupArn must be a string');
  }
  return listBackups(store, {
    TableName: b.TableName,
    BackupType: b.BackupType,
    Limit: b.Limit,
    ExclusiveStartBackupArn: b.ExclusiveStartBackupArn,
  });
}

function handleRestoreTableFromBackup(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  validateTableName(b.TargetTableName);
  if (typeof b.BackupArn !== 'string' || b.BackupArn.length === 0) {
    throw new ValidationException('BackupArn must be a non-empty string');
  }
  return restoreTableFromBackup(store, { TargetTableName: b.TargetTableName, BackupArn: b.BackupArn });
}

function handleRestoreTableToPointInTime(store: ItemStore, body: Record<string, unknown>): object {
  const b = body as any;
  validateTableName(b.TargetTableName);
  validateTableName(b.SourceTableName);
  if (b.RestoreDateTime !== undefined && typeof b.RestoreDateTime !== 'number') {
    throw new ValidationException('RestoreDateTime must be a number (epoch seconds)');
  }
  if (b.UseLatestRestorableTime !== undefined && typeof b.UseLatestRestorableTime !== 'boolean') {
    throw new ValidationException('UseLatestRestorableTime must be a boolean');
  }
  if (b.RestoreDateTime === undefined && !b.UseLatestRestorableTime) {
    throw new ValidationException('Either RestoreDateTime or UseLatestRestorableTime must be supplied');
  }
  return restoreTableToPointInTime(store, {
    TargetTableName: b.TargetTableName,
    SourceTableName: b.SourceTableName,
    RestoreDateTime: b.RestoreDateTime,
    UseLatestRestorableTime: b.UseLatestRestorableTime,
  });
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
  // Backup / restore (DDB Backup family — see src/operations/backup.ts).
  CreateBackup: handleCreateBackup,
  DescribeBackup: handleDescribeBackup,
  DeleteBackup: handleDeleteBackup,
  ListBackups: handleListBackups,
  RestoreTableFromBackup: handleRestoreTableFromBackup,
  RestoreTableToPointInTime: handleRestoreTableToPointInTime,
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
