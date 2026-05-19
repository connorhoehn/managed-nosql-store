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
import { Item, Key } from '../types';
import { ConditionalCheckFailedException, ResourceNotFoundException, ResourceInUseException, ValidationException, TransactionCanceledException, ProvisionedThroughputExceededException, ItemCollectionSizeLimitExceededException, TableAlreadyExistsException, TableNotFoundException, ColdStorageUnavailableException } from '../errors';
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
  scaleConsumedCapacity,
  TRANSACTION_MULTIPLIER,
} from '../operations/capacity';
import { executeStatement, batchExecuteStatement, executeTransaction } from '../operations/partiql';
import { CrossPartitionTransactionCoordinator } from '../cluster/CrossPartitionTransaction';
import { currentTraceId } from './trace';
import { SpanStatusCode } from '@opentelemetry/api';
import { withSpan } from 'distributed-core';
import { SEMATTRS_DB_SYSTEM, SEMATTRS_HTTP_STATUS_CODE, ATTR_DB_OPERATION_BATCH_SIZE } from '@opentelemetry/semantic-conventions';

// Tracer name used for all dispatch-level DDB spans. Surfaces this service
// in downstream filtering (Jaeger / Datadog `service` filter). The DC
// `withSpan` helper accepts `tracerName` for exactly this purpose;
// keeping the literal here so callers can grep for the service name.
const TRACER_NAME = 'managed-nosql-store';
import type { AuditLog } from '../audit/AuditLog';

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
    const body: Record<string, unknown> = { __type: 'ConditionalCheckFailedException', message: (err as Error).message };
    if (err.item !== undefined) body['Item'] = err.item;
    return { status: 400, body };
  }
  if (err instanceof TransactionCanceledException) {
    // AWS omits `Message` entirely for non-failed items (Code === 'None').
    // Emitting Message: "" diverges from the wire shape and can confuse SDK
    // consumers that check for presence rather than emptiness.
    const reasons = (err as TransactionCanceledException).cancellationReasons.map(r =>
      r.Code === 'None' ? { Code: r.Code, ...(r.Item !== undefined ? { Item: r.Item } : {}) } : r,
    );
    return { status: 400, body: { __type: 'TransactionCanceledException', message: (err as Error).message, CancellationReasons: reasons } };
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
  if (err instanceof ColdStorageUnavailableException) {
    // 503: transient infrastructure failure. AWS SDK retry middleware
    // treats 5xx as retryable, which is the right operator semantic here
    // (disk full, permission, corrupted SSTable that recovered later).
    return { status: 503, body: { __type: 'ColdStorageUnavailableException', message: (err as Error).message } };
  }
  if (err instanceof ValidationException) {
    return { status: 400, body: { __type: 'ValidationException', message: (err as Error).message } };
  }
  // L-1: log the real error server-side; return a generic message to the
  // client. `String(err)` previously leaked internal class names / stack
  // fragments for any unmapped throw, which is mild info disclosure.
  // Includes the request's trace id (when present) so operators can
  // correlate the stderr line with the upstream distributed trace.
  const traceId = currentTraceId();
  const traceTag = traceId ? `traceId=${traceId} ` : '';
  process.stderr.write(
    `[InternalServerError] ${traceTag}${err instanceof Error ? err.stack ?? err.message : String(err)}\n`
  );
  return { status: 500, body: { __type: 'InternalServerError', message: 'Internal server error' } };
}

export interface DispatchContext {
  capacityManager?: CapacityManager;
  crossPartitionCoordinator?: CrossPartitionTransactionCoordinator;
  /**
   * Optional Global Tables registry. Set by the server wire-up code when
   * the node is a member of a global-tables deployment. Handlers for the 6
   * Global Tables admin APIs short-circuit if this is undefined and return
   * a typed `ResourceNotFoundException` so SDK consumers can detect that
   * Global Tables aren't configured on this node.
   */
  globalTablesRegistry?: import('../global-tables/GlobalTablesRegistry').GlobalTablesRegistry;
  /**
   * Optional Backups + PITR registry. When set, the 8 Backups admin APIs
   * are enabled. Without it, those APIs short-circuit with a typed
   * `ResourceNotFoundException` so SDK consumers can detect that
   * backups aren't configured on this node.
   */
  backupsRegistry?: import('../backup/BackupsRegistry').BackupsRegistry;
  /**
   * Real local endpoint the server is bound to. Used by DescribeEndpoints
   * to return the actual host:port instead of hardcoded `localhost:8000`.
   * Set by HttpServer / RaftClusterServer after listen.
   */
  serverEndpoint?: { address: string; port: number };
  /**
   * Optional audit log. When set, the server dispatch layer records
   * caller-attributed write + admin events here. Handlers for batch ops
   * (BatchWriteItem, TransactWriteItems) may call it directly for per-item
   * fanout when the context is threaded through.
   */
  auditLog?: AuditLog;
}

type Handler = (store: ItemStore, body: Record<string, unknown>, capacityManager?: CapacityManager, ctx?: DispatchContext) => Promise<object>;

/**
 * Extract a partition key string from an Item or Key for capacity tracking.
 * Returns a string representation of the hash key value.
 */
export function extractPartitionKeyString(store: ItemStore, tableName: string, keyOrItem: Item | Key): string {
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
export function buildItemCollectionMetrics(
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

/**
 * Collect all unique (AttributeName, AttributeType) pairs from the table's
 * hash/sort keys plus every GSI and LSI key. Each name appears exactly once
 * even if referenced by multiple indexes. Sorted alphabetically by name for
 * deterministic output (matches AWS behaviour).
 */
function buildAttributeDefinitions(schema: import('../types').TableSchema): Array<{ AttributeName: string; AttributeType: string }> {
  const seen = new Map<string, string>();
  const add = (name: string, type: string) => {
    if (!seen.has(name)) seen.set(name, type);
  };
  add(schema.hashKey.name, schema.hashKey.type);
  if (schema.sortKey) add(schema.sortKey.name, schema.sortKey.type);
  for (const g of schema.gsis ?? []) {
    add(g.hashKey.name, g.hashKey.type);
    if (g.sortKey) add(g.sortKey.name, g.sortKey.type);
  }
  for (const l of schema.lsis ?? []) {
    add(l.sortKey.name, l.sortKey.type);
  }
  return Array.from(seen.entries())
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([AttributeName, AttributeType]) => ({ AttributeName, AttributeType }));
}

/**
 * Build the full AWS-shape TableDescription from a TableSchema plus live
 * store stats. Used by CreateTable, DescribeTable and UpdateTable so they
 * all emit the same canonical response shape.
 *
 * @param schema  – the TableSchema from the store
 * @param status  – 'ACTIVE' | 'CREATING' | 'UPDATING' | 'DELETING' (caller owns this)
 * @param itemCount     – live item count (0 for new tables)
 * @param tableSizeBytes – live table byte size (0 for new tables)
 * @param store   – optional; when provided GSI/LSI live stats are filled in
 * @param globalTablesRegistry – optional; when provided Replicas block is filled
 */
export function buildTableDescription(
  schema: import('../types').TableSchema,
  status: 'ACTIVE' | 'CREATING' | 'UPDATING' | 'DELETING',
  itemCount: number,
  tableSizeBytes: number,
  store?: ItemStore,
  globalTablesRegistry?: import('../global-tables/GlobalTablesRegistry').GlobalTablesRegistry,
): Record<string, unknown> {
  const tableName = schema.tableName;
  const tableArn = `arn:aws:dynamodb:local:000000000000:table/${tableName}`;

  const table: Record<string, unknown> = {
    TableName: tableName,
    TableStatus: status,
    KeySchema: buildKeySchema(schema),
    AttributeDefinitions: buildAttributeDefinitions(schema),
    ItemCount: itemCount,
    TableSizeBytes: tableSizeBytes,
    TableArn: tableArn,
    CreationDateTime: schema.createdAt ?? 0,
    BillingModeSummary: {
      BillingMode: schema.billingMode ?? 'PAY_PER_REQUEST',
      ...(schema.billingMode !== 'PROVISIONED' ? { LastUpdateToPayPerRequestDateTime: schema.createdAt ?? 0 } : {}),
    },
  };

  if (schema.tableId) table['TableId'] = schema.tableId;

  if (schema.provisionedThroughput) {
    table['ProvisionedThroughput'] = {
      ReadCapacityUnits: schema.provisionedThroughput.ReadCapacityUnits,
      WriteCapacityUnits: schema.provisionedThroughput.WriteCapacityUnits,
      NumberOfDecreasesToday: 0,
    };
  }

  // Always emit GlobalSecondaryIndexes (empty array when no GSIs) — matches
  // the response shape that UpdateTable and DeleteTable previously returned
  // and which tests depend on.
  table['GlobalSecondaryIndexes'] = (schema.gsis ?? []).map(g => ({
    IndexName: g.indexName,
    KeySchema: buildGSIKeySchema(g),
    Projection: {
      ProjectionType: g.projection.type,
      ...(g.projection.nonKeyAttributes ? { NonKeyAttributes: g.projection.nonKeyAttributes } : {}),
    },
    IndexStatus: status === 'CREATING' ? 'CREATING' : 'ACTIVE',
    ItemCount: store ? store.getGSIItemCount(tableName, g.indexName) : 0,
    IndexSizeBytes: store ? store.getGSIIndexSizeBytes(tableName, g.indexName) : 0,
    ProvisionedThroughput: {
      ReadCapacityUnits: schema.provisionedThroughput?.ReadCapacityUnits ?? 0,
      WriteCapacityUnits: schema.provisionedThroughput?.WriteCapacityUnits ?? 0,
      NumberOfDecreasesToday: 0,
    },
    IndexArn: `${tableArn}/index/${g.indexName}`,
    Backfilling: false,
  }));

  if (schema.lsis && schema.lsis.length > 0) {
    table['LocalSecondaryIndexes'] = schema.lsis.map(l => ({
      IndexName: l.indexName,
      KeySchema: [
        { AttributeName: schema.hashKey.name, KeyType: 'HASH' },
        { AttributeName: l.sortKey.name, KeyType: 'RANGE' },
      ],
      Projection: {
        ProjectionType: l.projection.type,
        ...(l.projection.nonKeyAttributes ? { NonKeyAttributes: l.projection.nonKeyAttributes } : {}),
      },
      IndexSizeBytes: store ? store.getLSIIndexSizeBytes(tableName, l.indexName) : 0,
      ItemCount: store ? store.getLSIItemCount(tableName, l.indexName) : 0,
    }));
  }

  if (schema.streamEnabled) {
    table['StreamSpecification'] = {
      StreamEnabled: true,
      StreamViewType: schema.streamViewType ?? 'NEW_AND_OLD_IMAGES',
    };
    if (store) {
      const latestStreamArn = store.streams.getStreamArn(tableName);
      if (latestStreamArn) {
        table['LatestStreamArn'] = latestStreamArn;
        const latestStreamLabel = store.streams.getStreamLabel(tableName);
        if (latestStreamLabel) table['LatestStreamLabel'] = latestStreamLabel;
      }
    }
  }

  if (schema.deletionProtectionEnabled === true) {
    table['DeletionProtectionEnabled'] = true;
  }
  if (schema.tableClass) {
    table['TableClassSummary'] = {
      TableClass: schema.tableClass,
      ...(schema.tableClassLastUpdatedAt !== undefined ? { LastUpdateDateTime: schema.tableClassLastUpdatedAt } : {}),
    };
  }
  if (schema.sseDescription) {
    const sse: Record<string, unknown> = { Status: schema.sseDescription.status };
    if (schema.sseDescription.sseType) sse['SSEType'] = schema.sseDescription.sseType;
    if (schema.sseDescription.kmsMasterKeyArn) sse['KMSMasterKeyArn'] = schema.sseDescription.kmsMasterKeyArn;
    table['SSEDescription'] = sse;
  }

  if (globalTablesRegistry) {
    const entry = globalTablesRegistry.tryDescribe(tableName);
    if (entry) {
      table['Replicas'] = Array.from(entry.replicas.values()).map(r => ({
        RegionName: r.regionId,
        ReplicaStatus: r.status,
        ReplicaStatusDescription: undefined,
        ReplicaStatusPercentProgress: r.status === 'ACTIVE' ? '100' : '50',
        ...(r.lastUnreachableAt ? { ReplicaInaccessibleDateTime: r.lastUnreachableAt / 1000 } : {}),
      }));
    }
  }

  return table;
}

async function handleCreateTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const { TableName, KeySchema, GlobalSecondaryIndexes, LocalSecondaryIndexes } = body as any;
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
  // LSI input validation. AWS DynamoDB rules:
  //   - max 5 LSIs per table
  //   - each LSI's KeySchema must declare a HASH that EXACTLY matches the
  //     base table's HASH key (LSIs share the partition with the base
  //     table — they're "local"); a different HASH is rejected
  //   - each LSI's RANGE key must be different from the base table's
  //     RANGE key (AWS only allows defining LSIs on a table that has its
  //     own RANGE key, since the base table's range provides the default
  //     sort order)
  //   - LSIs can only be created at CreateTable time; UpdateTable cannot
  //     add or remove LSIs (enforced in updateTable handler, not here)
  if (LocalSecondaryIndexes !== undefined) {
    if (!Array.isArray(LocalSecondaryIndexes)) {
      throw new ValidationException('LocalSecondaryIndexes must be an array');
    }
    if (LocalSecondaryIndexes.length > 5) {
      throw new ValidationException(`Too many local secondary indexes: ${LocalSecondaryIndexes.length}. Maximum allowed is 5.`);
    }
    const baseKeySchema: Array<{ AttributeName: string; KeyType: string }> = KeySchema;
    const baseHash = baseKeySchema.find(k => k.KeyType === 'HASH')!;
    const baseRange = baseKeySchema.find(k => k.KeyType === 'RANGE');
    if (!baseRange) {
      throw new ValidationException(
        'LocalSecondaryIndexes can only be defined on tables that have a RANGE key in their KeySchema',
      );
    }
    for (const l of LocalSecondaryIndexes) {
      if (!l || typeof l !== 'object' || typeof l.IndexName !== 'string') {
        throw new ValidationException('LocalSecondaryIndexes entry missing IndexName');
      }
      validateKeySchema(l.KeySchema, `LocalSecondaryIndexes["${l.IndexName}"].KeySchema`);
      const lsiHash = l.KeySchema.find((k: any) => k.KeyType === 'HASH');
      const lsiRange = l.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      if (!lsiHash || lsiHash.AttributeName !== baseHash.AttributeName) {
        throw new ValidationException(
          `LocalSecondaryIndex "${l.IndexName}" HASH key must match base table HASH key "${baseHash.AttributeName}"`,
        );
      }
      if (!lsiRange) {
        throw new ValidationException(
          `LocalSecondaryIndex "${l.IndexName}" must declare a RANGE key`,
        );
      }
      if (lsiRange.AttributeName === baseRange.AttributeName) {
        throw new ValidationException(
          `LocalSecondaryIndex "${l.IndexName}" RANGE key "${lsiRange.AttributeName}" must differ from base table RANGE key`,
        );
      }
    }
  }
  const keySchema: Array<{ AttributeName: string; KeyType: string }> = KeySchema;
  const hashKey = keySchema.find((k: any) => k.KeyType === 'HASH')!;
  const rangeKey = keySchema.find((k: any) => k.KeyType === 'RANGE');
  const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = (body as any).AttributeDefinitions ?? [];
  const attrType = (name: string) => attrDefs.find(a => a.AttributeName === name)?.AttributeType ?? 'S';

  const streamSpec = (body as any).StreamSpecification;
  const billingMode = (body as any).BillingMode;
  const provisionedThroughput = (body as any).ProvisionedThroughput;
  // Previously-ignored CreateTable inputs — now plumbed end-to-end:
  //   - Tags: applied through addTag() so ListTagsOfResource reports them.
  //   - DeletionProtectionEnabled: stored on the schema; checked in DeleteTable.
  //   - TableClass: stored + echoed in DescribeTable.
  //   - SSESpecification: projected to the SSEDescription shape and echoed
  //     (this store has no actual encryption layer — see types.ts comment).
  const tagsRaw = (body as any).Tags as Array<{ Key: string; Value: string }> | undefined;
  const deletionProtectionEnabled = (body as any).DeletionProtectionEnabled === true ? true : undefined;
  const tableClass = (body as any).TableClass as ('STANDARD' | 'STANDARD_INFREQUENT_ACCESS') | undefined;
  const sseSpecRaw = (body as any).SSESpecification as
    | { Enabled?: boolean; SSEType?: 'AES256' | 'KMS'; KMSMasterKeyId?: string }
    | undefined;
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
    lsis: LocalSecondaryIndexes?.map((l: any) => {
      const lsiRange = l.KeySchema.find((k: any) => k.KeyType === 'RANGE');
      const proj = l.Projection?.ProjectionType ?? 'ALL';
      return {
        indexName: l.IndexName,
        sortKey: { name: lsiRange.AttributeName, type: attrType(lsiRange.AttributeName) as any },
        projection: proj === 'INCLUDE' ? { INCLUDE: l.Projection?.NonKeyAttributes ?? [] } : proj,
      };
    }),
    streamEnabled: streamSpec?.StreamEnabled ?? false,
    streamViewType: streamSpec?.StreamViewType,
    billingMode,
    provisionedThroughput,
    tags: tagsRaw,
    deletionProtectionEnabled,
    tableClass,
    sseSpecification: sseSpecRaw
      ? { enabled: sseSpecRaw.Enabled, sseType: sseSpecRaw.SSEType, kmsMasterKeyId: sseSpecRaw.KMSMasterKeyId }
      : undefined,
  });
  const schema = store.getSchema(TableName);
  return { TableDescription: buildTableDescription(schema, 'CREATING', 0, 0, store) };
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
    returnValuesOnConditionCheckFailure: b.ReturnValuesOnConditionCheckFailure,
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

  // Capture pre-image for capacity accounting BEFORE the update mutates
  // the store. DDB charges UpdateItem WCU on max(pre, post) — we honor
  // that by computing capacity against whichever item has the larger
  // byte footprint (and therefore the larger GSI-projection cost).
  const preImage = store.get(tableName, key);

  if (capacityManager) {
    const pk = extractPartitionKeyString(store, tableName, key);
    capacityManager.consumeWrite(tableName, pk, calculateItemSizeBytes(preImage));
  }

  const out = await updateItem(store, {
    tableName,
    key,
    updateExpression: b.UpdateExpression,
    conditionExpression: b.ConditionExpression,
    returnValues: b.ReturnValues,
    returnValuesOnConditionCheckFailure: b.ReturnValuesOnConditionCheckFailure,
    expressionAttributeNames: b.ExpressionAttributeNames,
    expressionAttributeValues: b.ExpressionAttributeValues,
  });

  const updatedItem = store.get(tableName, key);

  const resp: Record<string, unknown> = {};
  if (out.attributes) resp['Attributes'] = out.attributes;

  const schema = store.getSchema(tableName);
  // Pick whichever image is larger so the GSI-projection cost is computed
  // against the heavier one. If GSI key membership differs between pre and
  // post, the heavier image carries the heavier projection — close to the
  // DDB rule of charging on the larger-side reorganization.
  const preBytes = calculateItemSizeBytes(preImage);
  const postBytes = calculateItemSizeBytes(updatedItem);
  const capacityImage = postBytes >= preBytes ? (updatedItem ?? key) : (preImage ?? key);
  const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, tableName, capacityImage, schema);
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
    returnValuesOnConditionCheckFailure: b.ReturnValuesOnConditionCheckFailure,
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

async function handleDescribeTable(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  validateTableName((body as any).TableName);
  const tableName = (body as any).TableName;
  const schema = await store.describeTable(tableName);
  const itemCount = store.getItemCount(tableName);
  const tableSizeBytes = store.getTableSizeBytes(tableName);
  const table = buildTableDescription(schema, 'ACTIVE', itemCount, tableSizeBytes, store, ctx?.globalTablesRegistry);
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

async function handleListTables(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  const exclusiveStartTableName: string | undefined = b.ExclusiveStartTableName;
  const rawLimit: unknown = b.Limit;
  // AWS DynamoDB caps Limit at 100; default is 100 when not specified.
  const limit = typeof rawLimit === 'number' ? Math.min(rawLimit, 100) : 100;

  // Fetch all tables, sort alphabetically (AWS sorts)
  const allTables = (await store.listTables()).sort((a, b) => a.localeCompare(b));

  // Apply ExclusiveStartTableName: skip up to and including the start key
  let startIdx = 0;
  if (exclusiveStartTableName) {
    const idx = allTables.indexOf(exclusiveStartTableName);
    startIdx = idx === -1 ? allTables.length : idx + 1;
  }

  const page = allTables.slice(startIdx, startIdx + limit);
  const resp: Record<string, unknown> = { TableNames: page };

  // Emit LastEvaluatedTableName when there are more tables after this page
  if (startIdx + limit < allTables.length) {
    resp['LastEvaluatedTableName'] = page[page.length - 1];
  }

  return resp;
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
    // Per-table ConsumedCapacity: each Put is charged at the full GSI-aware
    // WCU rate (the previous implementation only counted the base-table
    // write and silently omitted GSI propagation cost). Delete costs a
    // flat 1 WCU minimum at the table.
    const consumedCapacityList: ConsumedCapacity[] = [];
    for (const [tableName, reqs] of Object.entries(rawRequestItems)) {
      const unprocessedCount = out.unprocessedItems[tableName]?.length ?? 0;
      const processedReqs = reqs.slice(0, reqs.length - unprocessedCount);
      const schema = (() => {
        try { return store.getSchema(tableName); } catch { return undefined; }
      })();
      let total: ConsumedCapacity | undefined;
      const merge = (cc: ConsumedCapacity | undefined): void => {
        if (!cc) return;
        if (!total) { total = cc; return; }
        total.CapacityUnits = (total.CapacityUnits ?? 0) + (cc.CapacityUnits ?? 0);
        total.WriteCapacityUnits = (total.WriteCapacityUnits ?? 0) + (cc.WriteCapacityUnits ?? 0);
        if (total.Table && cc.Table) {
          total.Table.CapacityUnits += cc.Table.CapacityUnits;
          total.Table.WriteCapacityUnits = (total.Table.WriteCapacityUnits ?? 0) + (cc.Table.WriteCapacityUnits ?? 0);
        } else if (cc.Table) {
          total.Table = { ...cc.Table };
        }
        if (cc.GlobalSecondaryIndexes) {
          total.GlobalSecondaryIndexes = total.GlobalSecondaryIndexes ?? {};
          for (const [name, gsi] of Object.entries(cc.GlobalSecondaryIndexes)) {
            const prev = total.GlobalSecondaryIndexes[name];
            total.GlobalSecondaryIndexes[name] = prev
              ? {
                  CapacityUnits: prev.CapacityUnits + gsi.CapacityUnits,
                  WriteCapacityUnits: (prev.WriteCapacityUnits ?? 0) + (gsi.WriteCapacityUnits ?? 0),
                }
              : { ...gsi };
          }
        }
      };
      for (const r of processedReqs) {
        if (r?.PutRequest) {
          const item = r.PutRequest.Item as Item;
          merge(
            schema
              ? buildWriteCapacityWithGSIs(returnConsumedCapacity, tableName, item, schema)
              : buildWriteCapacity(returnConsumedCapacity, tableName, item),
          );
        } else if (r?.DeleteRequest) {
          // Delete costs at least 1 WCU against the table itself.
          const flat: ConsumedCapacity = {
            TableName: tableName,
            CapacityUnits: 1,
            WriteCapacityUnits: 1,
          };
          if (returnConsumedCapacity === 'INDEXES') {
            flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
          }
          merge(flat);
        }
      }
      if (total) consumedCapacityList.push(total);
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

  // Capture pre-images for Update entries BEFORE the transaction mutates
  // the store. DDB charges TWI Update WCU on max(pre, post) image — we need
  // both images (and their GSI projections) to mirror the single-op
  // UpdateItem capacity flow. Indexed by position in rawTransactItems so we
  // can pair with post-images after execution.
  const updatePreImages = new Map<number, Item | undefined>();
  for (let i = 0; i < rawTransactItems.length; i++) {
    const t = rawTransactItems[i];
    if (t.Update) {
      updatePreImages.set(i, store.get(t.Update.TableName, t.Update.Key as Key));
    }
  }

  // Consume write capacity for each write operation in the transaction
  if (capacityManager) {
    for (let i = 0; i < rawTransactItems.length; i++) {
      const t = rawTransactItems[i];
      if (t.Put) {
        const item = t.Put.Item as Item;
        const pk = extractPartitionKeyString(store, t.Put.TableName, item);
        const sizeBytes = calculateItemSizeBytes(item);
        capacityManager.consumeWrite(t.Put.TableName, pk, sizeBytes);
      } else if (t.Update) {
        const key = t.Update.Key as Key;
        const pk = extractPartitionKeyString(store, t.Update.TableName, key);
        // Charge against the pre-image bytes; the actual GSI-aware WCU is
        // recomputed against max(pre, post) below for the ConsumedCapacity
        // response. The pre-image is a reasonable lower bound for the
        // throttle gate.
        const preImage = updatePreImages.get(i);
        const sizeBytes = calculateItemSizeBytes(preImage);
        capacityManager.consumeWrite(t.Update.TableName, pk, sizeBytes);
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
    // TransactWriteItems returns a list of ConsumedCapacity, one per touched
    // table. Each Put / Update / Delete is charged at the full GSI-aware
    // WCU rate, then the whole bill is scaled by the 2× DDB transaction
    // multiplier. ConditionCheck adds a flat 2 WCU to the table (it costs
    // capacity even on success, per DDB).
    const perTableCC = new Map<string, ConsumedCapacity>();
    const addToTable = (cc: ConsumedCapacity): void => {
      const existing = perTableCC.get(cc.TableName);
      if (!existing) {
        perTableCC.set(cc.TableName, cc);
        return;
      }
      // Sum top-level + Table block + per-GSI breakdown.
      existing.CapacityUnits = (existing.CapacityUnits ?? 0) + (cc.CapacityUnits ?? 0);
      existing.WriteCapacityUnits = (existing.WriteCapacityUnits ?? 0) + (cc.WriteCapacityUnits ?? 0);
      if (existing.Table && cc.Table) {
        existing.Table.CapacityUnits += cc.Table.CapacityUnits;
        existing.Table.WriteCapacityUnits = (existing.Table.WriteCapacityUnits ?? 0) + (cc.Table.WriteCapacityUnits ?? 0);
      } else if (cc.Table) {
        existing.Table = { ...cc.Table };
      }
      if (cc.GlobalSecondaryIndexes) {
        existing.GlobalSecondaryIndexes = existing.GlobalSecondaryIndexes ?? {};
        for (const [name, gsi] of Object.entries(cc.GlobalSecondaryIndexes)) {
          const prev = existing.GlobalSecondaryIndexes[name];
          existing.GlobalSecondaryIndexes[name] = prev
            ? {
                CapacityUnits: prev.CapacityUnits + gsi.CapacityUnits,
                WriteCapacityUnits: (prev.WriteCapacityUnits ?? 0) + (gsi.WriteCapacityUnits ?? 0),
              }
            : { ...gsi };
        }
      }
    };
    for (let i = 0; i < rawTransactItems.length; i++) {
      const t = rawTransactItems[i];
      if (t.Put) {
        const schema = store.getSchema(t.Put.TableName);
        const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, t.Put.TableName, t.Put.Item as Item, schema);
        if (cc) addToTable(cc);
      } else if (t.Update) {
        // Mirror the single-op UpdateItem flow: charge WCU on whichever of
        // the pre- or post-image is larger so the GSI-projection cost is
        // computed against the heavier reorganization. Falls back to the key
        // when both images are absent (item didn't exist and update was a
        // no-op SET against a missing item — still 1 WCU minimum via
        // buildWriteCapacityWithGSIs).
        const schema = store.getSchema(t.Update.TableName);
        const preImage = updatePreImages.get(i);
        const postImage = store.get(t.Update.TableName, t.Update.Key as Key);
        const preBytes = calculateItemSizeBytes(preImage);
        const postBytes = calculateItemSizeBytes(postImage);
        const capacityImage = postBytes >= preBytes
          ? (postImage ?? preImage ?? (t.Update.Key as Item))
          : (preImage ?? (t.Update.Key as Item));
        const cc = buildWriteCapacityWithGSIs(returnConsumedCapacity, t.Update.TableName, capacityImage, schema);
        if (cc) addToTable(cc);
      } else if (t.Delete) {
        const flat: ConsumedCapacity = {
          TableName: t.Delete.TableName,
          CapacityUnits: 1,
          WriteCapacityUnits: 1,
        };
        if (returnConsumedCapacity === 'INDEXES') {
          flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
        }
        addToTable(flat);
      } else if (t.ConditionCheck) {
        const flat: ConsumedCapacity = {
          TableName: t.ConditionCheck.TableName,
          CapacityUnits: 1,
          WriteCapacityUnits: 1,
        };
        if (returnConsumedCapacity === 'INDEXES') {
          flat.Table = { CapacityUnits: 1, WriteCapacityUnits: 1 };
        }
        addToTable(flat);
      }
    }
    const consumedCapacityList: ConsumedCapacity[] = [];
    for (const cc of perTableCC.values()) {
      const scaled = scaleConsumedCapacity(cc, TRANSACTION_MULTIPLIER);
      if (scaled) consumedCapacityList.push(scaled);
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
    // Sum strongly-consistent RCU per table, then apply the 2× DDB
    // transaction multiplier. (Previously the comment claimed 2× but the
    // code only applied 1×.)
    const tableRcu = new Map<string, number>();
    for (let i = 0; i < out.responses.length; i++) {
      const tableName = rawTransactItems[i].Get.TableName;
      const item = out.responses[i].item;
      const sizeBytes = calculateItemSizeBytes(item);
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
      const scaled = scaleConsumedCapacity(cc, TRANSACTION_MULTIPLIER);
      if (scaled) consumedCapacityList.push(scaled);
    }
    resp['ConsumedCapacity'] = consumedCapacityList;
  }

  return resp;
}

async function handleDeleteTable(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const { TableName } = body as { TableName: string };
  validateTableName(TableName);
  const schema = await store.describeTable(TableName);
  // DeletionProtectionEnabled — AWS rejects DeleteTable with a typed
  // ResourceInUseException when this flag is on. Operators must first
  // UpdateTable to turn protection off, then call DeleteTable. Matching
  // AWS's exact error message helps SDK consumers debug the same way.
  if (schema.deletionProtectionEnabled === true) {
    throw new ResourceInUseException(
      `Table "${TableName}" cannot be deleted while DeletionProtection is enabled. ` +
      `Use UpdateTable to set DeletionProtectionEnabled=false first.`,
    );
  }
  // Capture live stats before the table is removed from the store.
  const itemCount = store.getItemCount(TableName);
  const tableSizeBytes = store.getTableSizeBytes(TableName);
  // Build a pre-deletion description with the store still intact (GSI/LSI stats).
  const preDeleteDesc = buildTableDescription(schema, 'DELETING', itemCount, tableSizeBytes, store);
  await deleteTable(store, { tableName: TableName });
  return { TableDescription: preDeleteDesc };
}

async function handleUpdateTable(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const b = body as any;
  validateTableName(b.TableName);
  if (b.GlobalSecondaryIndexUpdates !== undefined && !Array.isArray(b.GlobalSecondaryIndexUpdates)) {
    throw new ValidationException('GlobalSecondaryIndexUpdates must be an array');
  }
  // AWS DynamoDB does not allow LSIs to be added, modified, or removed via
  // UpdateTable — LSIs can only be defined at CreateTable time. Reject with
  // the AWS-canonical message so SDK consumers get the same parse path.
  if (b.LocalSecondaryIndexUpdates !== undefined) {
    throw new ValidationException(
      'LocalSecondaryIndexes can only be created when a table is created; UpdateTable does not support modifying LSIs',
    );
  }
  for (const u of b.GlobalSecondaryIndexUpdates ?? []) {
    if (u?.Create) validateKeySchema(u.Create.KeySchema, `GlobalSecondaryIndexUpdates.Create["${u.Create.IndexName}"].KeySchema`);
  }
  const TableName: string = b.TableName;
  const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
  const attrType = (name: string) => attrDefs.find(a => a.AttributeName === name)?.AttributeType ?? 'S';

  // Handle CDK/Terraform v2019 ReplicaUpdates (UpdateTable.ReplicaUpdates).
  // CDK defaults to this shape — every CDK user gets bitten if we ignore it.
  if (Array.isArray(b.ReplicaUpdates) && b.ReplicaUpdates.length > 0) {
    if (!ctx?.globalTablesRegistry) {
      throw new ValidationException('Global Tables not enabled on this server');
    }
    const registry = ctx.globalTablesRegistry;
    const { createGlobalTable: createGT } = await import('../operations/global-tables.js');
    for (const u of b.ReplicaUpdates as Array<Record<string, unknown>>) {
      if (u.Create && typeof u.Create === 'object') {
        const create = u.Create as { RegionName?: unknown };
        if (typeof create.RegionName !== 'string') {
          throw new ValidationException('ReplicaUpdates.Create missing RegionName');
        }
        // Auto-promote: if the table isn't a global table yet, create it first.
        if (!registry.tryDescribe(TableName)) {
          const localRegion = registry.getLocalRegionId();
          await createGT(registry, {
            GlobalTableName: TableName,
            ReplicationGroup: [{ RegionName: localRegion }],
          });
        }
        // Add the new replica (idempotent if it already exists due to prior promote).
        try {
          await registry.addReplica({ globalTableName: TableName, regionName: create.RegionName, endpoint: undefined });
        } catch (e: unknown) {
          // Swallow ResourceInUseException — replica already present after auto-promote.
          if (!(e instanceof ResourceInUseException)) throw e;
        }
      } else if (u.Delete && typeof u.Delete === 'object') {
        const del = u.Delete as { RegionName?: unknown };
        if (typeof del.RegionName !== 'string') {
          throw new ValidationException('ReplicaUpdates.Delete missing RegionName');
        }
        await registry.removeReplica({ globalTableName: TableName, regionName: del.RegionName });
      }
      // Update: no-op (settings ignored, same policy as legacy UpdateGlobalTable.Update)
    }
  }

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

  // Map StreamSpecification from the wire body into the UpdateTableInput type.
  const streamSpec = b.StreamSpecification && typeof b.StreamSpecification === 'object'
    ? (b.StreamSpecification as { StreamEnabled?: boolean; StreamViewType?: string })
    : undefined;

  const out = await updateTable(store, {
    tableName: TableName,
    gsiUpdates,
    billingMode: b.BillingMode,
    provisionedThroughput: b.ProvisionedThroughput,
    ...(streamSpec !== undefined ? {
      streamSpecification: {
        streamEnabled: !!streamSpec.StreamEnabled,
        ...(streamSpec.StreamViewType ? { streamViewType: streamSpec.StreamViewType as any } : {}),
      },
    } : {}),
  });

  // Apply previously-PARTIAL UpdateTable fields directly on the schema.
  // The store's existing updateTable helper only handles GSIs + billing;
  // these are small, sync edits.
  if (typeof b.DeletionProtectionEnabled === 'boolean') {
    store.setDeletionProtection(TableName, b.DeletionProtectionEnabled);
  }
  if (b.TableClass) {
    store.setTableClass(TableName, b.TableClass);
  }
  if (b.SSESpecification && typeof b.SSESpecification === 'object') {
    const sseRaw = b.SSESpecification as { Enabled?: boolean; SSEType?: 'AES256' | 'KMS'; KMSMasterKeyId?: string };
    store.setSSEDescription(TableName, { enabled: sseRaw.Enabled, sseType: sseRaw.SSEType, kmsMasterKeyId: sseRaw.KMSMasterKeyId });
  }

  const updatedSchema = store.getSchema(TableName);
  const itemCount = store.getItemCount(TableName);
  const tableSizeBytes = store.getTableSizeBytes(TableName);
  return { TableDescription: buildTableDescription(updatedSchema, 'UPDATING', itemCount, tableSizeBytes, store, ctx?.globalTablesRegistry) };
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
    ReturnConsumedCapacity: b.ReturnConsumedCapacity,
  });
}

async function handleBatchExecuteStatement(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (!Array.isArray(b.Statements)) {
    throw new ValidationException('Statements must be an array');
  }
  return batchExecuteStatement(store, {
    Statements: b.Statements,
    ReturnConsumedCapacity: b.ReturnConsumedCapacity,
  });
}

async function handleExecuteTransaction(store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const b = body as any;
  if (!Array.isArray(b.TransactStatements)) {
    throw new ValidationException('TransactStatements must be an array');
  }
  return executeTransaction(store, {
    TransactStatements: b.TransactStatements,
    ClientRequestToken: b.ClientRequestToken,
    ReturnConsumedCapacity: b.ReturnConsumedCapacity,
  });
}


async function handleDescribeEndpoints(_store: ItemStore, _body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  // Prefer the actual bound endpoint when available. Falls back to
  // localhost:8000 only when the context didn't propagate it (early
  // callers, tests that bypass HttpServer entirely).
  const ep = ctx?.serverEndpoint;
  const address = ep ? `${ep.address}:${ep.port}` : 'localhost:8000';
  return {
    Endpoints: [{ Address: address, CachePeriodInMinutes: 1440 }],
  };
}

async function handleDescribeLimits(_store: ItemStore, _body: Record<string, unknown>, capacityManager?: CapacityManager): Promise<object> {
  // AWS DescribeLimits returns the account+table provisioned-capacity
  // ceilings. Real DDB enforces region-level limits that vary by region;
  // for self-hosted we surface the highest per-table cap the configured
  // CapacityManager will actually accept. Falls back to AWS defaults
  // when no CapacityManager is wired (single-node test harness).
  const accountMax = capacityManager?.getAccountLimit() ?? 80000;
  const tableMax = capacityManager?.getTableLimit() ?? 40000;
  return {
    AccountMaxReadCapacityUnits: accountMax,
    AccountMaxWriteCapacityUnits: accountMax,
    TableMaxReadCapacityUnits: tableMax,
    TableMaxWriteCapacityUnits: tableMax,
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

// ─── Global Tables admin handlers ─────────────────────────────────────────
// Each handler delegates to GlobalTablesRegistry via ctx.globalTablesRegistry.
// When the registry isn't wired (e.g., single-region deployment), they
// short-circuit with a typed error so SDK consumers can detect the feature
// isn't enabled.

function requireGlobalTablesRegistry(ctx: DispatchContext | undefined): import('../global-tables/GlobalTablesRegistry').GlobalTablesRegistry {
  if (!ctx?.globalTablesRegistry) {
    throw new ResourceNotFoundException('Global Tables are not enabled on this node');
  }
  return ctx.globalTablesRegistry;
}

async function handleCreateGlobalTable(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { createGlobalTable } = await import('../operations/global-tables.js');
  return createGlobalTable(reg, body);
}

async function handleUpdateGlobalTable(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { updateGlobalTable } = await import('../operations/global-tables.js');
  return updateGlobalTable(reg, body);
}

async function handleDescribeGlobalTable(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { describeGlobalTable } = await import('../operations/global-tables.js');
  return describeGlobalTable(reg, body);
}

async function handleListGlobalTables(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { listGlobalTables } = await import('../operations/global-tables.js');
  return listGlobalTables(reg, body);
}

async function handleDescribeGlobalTableSettings(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { describeGlobalTableSettings } = await import('../operations/global-tables.js');
  return describeGlobalTableSettings(reg, body, store);
}

async function handleUpdateGlobalTableSettings(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireGlobalTablesRegistry(ctx);
  const { updateGlobalTableSettings } = await import('../operations/global-tables.js');
  return updateGlobalTableSettings(reg, body, store);
}

// ─── Backups + PITR admin handlers ────────────────────────────────────────

function requireBackupsRegistry(ctx: DispatchContext | undefined): import('../backup/BackupsRegistry').BackupsRegistry {
  if (!ctx?.backupsRegistry) {
    throw new ResourceNotFoundException('Backups are not enabled on this node');
  }
  return ctx.backupsRegistry;
}

async function handleCreateBackup(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { createBackup } = await import('../operations/backups.js');
  return createBackup(reg, body);
}

async function handleDeleteBackup(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { deleteBackup } = await import('../operations/backups.js');
  return deleteBackup(reg, body);
}

async function handleDescribeBackup(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { describeBackup } = await import('../operations/backups.js');
  return describeBackup(reg, body);
}

async function handleListBackups(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { listBackups } = await import('../operations/backups.js');
  return listBackups(reg, body);
}

async function handleRestoreTableFromBackup(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { restoreTableFromBackup } = await import('../operations/backups.js');
  return restoreTableFromBackup(reg, body);
}

async function handleDescribeContinuousBackups(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { describeContinuousBackups } = await import('../operations/backups.js');
  return describeContinuousBackups(reg, body);
}

async function handleUpdateContinuousBackups(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { updateContinuousBackups } = await import('../operations/backups.js');
  return updateContinuousBackups(reg, body);
}

async function handleRestoreTableToPointInTime(_store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const reg = requireBackupsRegistry(ctx);
  const { restoreTableToPointInTime } = await import('../operations/backups.js');
  return restoreTableToPointInTime(reg, body);
}

// ─── AutoScaling + Kinesis + S3 export/import stubs ─────────────────────────

/**
 * Build the shared AutoScalingDescription shape used by items 1 and 2.
 * Reads replica list from the global-tables registry when available; falls
 * back to [{RegionName: 'local'}] for non-global tables.
 */
function autoScalingDescription(
  tableName: string,
  registry: import('../global-tables/GlobalTablesRegistry').GlobalTablesRegistry | undefined,
): object {
  const entry = registry?.tryDescribe(tableName);
  const replicas = entry
    ? Array.from(entry.replicas.values()).map((r) => ({
        RegionName: r.regionId,
        ReplicaStatus: 'ACTIVE',
        ReplicaProvisionedReadCapacityAutoScalingSettings: { AutoScalingDisabled: true },
        ReplicaProvisionedWriteCapacityAutoScalingSettings: { AutoScalingDisabled: true },
      }))
    : [
        {
          RegionName: 'local',
          ReplicaStatus: 'ACTIVE',
          ReplicaProvisionedReadCapacityAutoScalingSettings: { AutoScalingDisabled: true },
          ReplicaProvisionedWriteCapacityAutoScalingSettings: { AutoScalingDisabled: true },
        },
      ];
  return {
    TableAutoScalingDescription: {
      TableName: tableName,
      TableStatus: 'ACTIVE',
      Replicas: replicas,
    },
  };
}

async function handleDescribeTableReplicaAutoScaling(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const tableName = (body as any).TableName as string;
  validateTableName(tableName);
  await store.describeTable(tableName); // throws ResourceNotFoundException if missing
  return autoScalingDescription(tableName, ctx?.globalTablesRegistry);
}

async function handleUpdateTableReplicaAutoScaling(store: ItemStore, body: Record<string, unknown>, _cap?: CapacityManager, ctx?: DispatchContext): Promise<object> {
  const tableName = (body as any).TableName as string;
  validateTableName(tableName);
  await store.describeTable(tableName); // throws ResourceNotFoundException if missing
  return autoScalingDescription(tableName, ctx?.globalTablesRegistry);
}

async function handleUpdateKinesisStreamingDestination(_store: ItemStore, body: Record<string, unknown>): Promise<object> {
  const tableName = (body.TableName as string) || '';
  const streamArn = (body.StreamArn as string) || 'arn:aws:kinesis:local:000000000000:stream/placeholder';
  const enableConfig = (body.EnableKinesisStreamingConfiguration as object | undefined) ?? {};
  return {
    TableName: tableName,
    StreamArn: streamArn,
    DestinationStatus: 'UPDATING',
    EnableKinesisStreamingConfiguration: enableConfig,
  };
}

async function handleExportTableToPointInTime(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  // S3 export is not supported. Throw a non-retryable ValidationException so
  // SDK callers get a clear signal instead of the noisy UnknownOperationException.
  throw new ValidationException('S3 export/import is not supported by this server');
}

async function handleImportTable(_store: ItemStore, _body: Record<string, unknown>): Promise<object> {
  throw new ValidationException('S3 export/import is not supported by this server');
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
  ExecuteStatement: handleExecuteStatement,
  BatchExecuteStatement: handleBatchExecuteStatement,
  ExecuteTransaction: handleExecuteTransaction,
  DescribeEndpoints: handleDescribeEndpoints,
  DescribeLimits: handleDescribeLimits,
  DescribeContributorInsights: handleDescribeContributorInsights,
  UpdateContributorInsights: handleUpdateContributorInsights,
  ListContributorInsights: handleListContributorInsights,
  DescribeKinesisStreamingDestination: handleDescribeKinesisStreamingDestination,
  EnableKinesisStreamingDestination: handleEnableKinesisStreamingDestination,
  DisableKinesisStreamingDestination: handleDisableKinesisStreamingDestination,
  UpdateKinesisStreamingDestination: handleUpdateKinesisStreamingDestination,
  DescribeExport: handleDescribeExport,
  ListExports: handleListExports,
  ListImports: handleListImports,
  DescribeImport: handleDescribeImport,
  ExportTableToPointInTime: handleExportTableToPointInTime,
  ImportTable: handleImportTable,
  DescribeTableReplicaAutoScaling: handleDescribeTableReplicaAutoScaling,
  UpdateTableReplicaAutoScaling: handleUpdateTableReplicaAutoScaling,
  CreateGlobalTable: handleCreateGlobalTable,
  UpdateGlobalTable: handleUpdateGlobalTable,
  DescribeGlobalTable: handleDescribeGlobalTable,
  ListGlobalTables: handleListGlobalTables,
  DescribeGlobalTableSettings: handleDescribeGlobalTableSettings,
  UpdateGlobalTableSettings: handleUpdateGlobalTableSettings,
  CreateBackup: handleCreateBackup,
  DeleteBackup: handleDeleteBackup,
  DescribeBackup: handleDescribeBackup,
  ListBackups: handleListBackups,
  RestoreTableFromBackup: handleRestoreTableFromBackup,
  DescribeContinuousBackups: handleDescribeContinuousBackups,
  UpdateContinuousBackups: handleUpdateContinuousBackups,
  RestoreTableToPointInTime: handleRestoreTableToPointInTime,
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

  // Compute batch-size attribute upfront so we can pass it as a static
  // attribute to withSpan (which sets attributes before invoking the fn).
  // body.TableName is present on most (but not all) DDB operations.
  const tableName = typeof body['TableName'] === 'string' ? body['TableName'] : '';
  let batchSize: number | undefined;
  if (opName === 'BatchGetItem') {
    const requestItems = body['RequestItems'];
    if (requestItems && typeof requestItems === 'object') {
      const n = Object.values(requestItems as Record<string, { Keys?: unknown[] }>)
        .reduce((sum, v) => sum + (Array.isArray(v?.Keys) ? v.Keys.length : 0), 0);
      if (n > 0) batchSize = n;
    }
  } else if (opName === 'BatchWriteItem') {
    const requestItems = body['RequestItems'];
    if (requestItems && typeof requestItems === 'object') {
      const n = Object.values(requestItems as Record<string, unknown[]>)
        .reduce((sum, v) => sum + (Array.isArray(v) ? v.length : 0), 0);
      if (n > 0) batchSize = n;
    }
  } else if ((opName === 'TransactWriteItems' || opName === 'TransactGetItems')) {
    const items = body['TransactItems'];
    if (Array.isArray(items)) batchSize = items.length;
  }

  // Start an OTEL span for this DynamoDB operation via DC's shared `withSpan`
  // helper. When tracing is disabled the tracer is a no-op and this block
  // adds negligible overhead — the no-op span is never exported.
  //
  // - `tracerName: TRACER_NAME` preserves downstream filtering by service name
  //   (Jaeger/Datadog `service` filter); without this DC defaults to
  //   'distributed-core', which would lose MNS attribution.
  // - `setOk: false` keeps DC from auto-setting OK status after the callback
  //   returns; we catch errors inside and return 4xx bodies (without
  //   throwing), so we set ERROR status ourselves and DC must not clobber it.
  //   The throw path is unaffected — DC always sets ERROR on throw.
  return withSpan(
    `dynamodb.${opName}`,
    {
      [SEMATTRS_DB_SYSTEM]: 'dynamodb',
      'dynamodb.operation': opName,
      ...(tableName ? { 'dynamodb.table_name': tableName, 'db.name': tableName } : {}),
      ...(batchSize !== undefined ? { [ATTR_DB_OPERATION_BATCH_SIZE]: batchSize } : {}),
    },
    async (span) => {
      try {
        const result = await withOperationTimeout(
          handler(store, body, capacityManager, ctx),
          timeoutMs,
        );
        span.setAttribute(SEMATTRS_HTTP_STATUS_CODE, 200);
        return { status: 200, body: result };
      } catch (err) {
        if (err instanceof OperationTimeoutError) {
          span.setAttribute(SEMATTRS_HTTP_STATUS_CODE, 400);
          span.setStatus({ code: SpanStatusCode.ERROR, message: 'Request timed out' });
          return { status: 400, body: { __type: 'RequestTimeoutException', message: 'Request timed out' } };
        }
        const mapped = mapError(err);
        span.setAttribute(SEMATTRS_HTTP_STATUS_CODE, mapped.status);
        if (mapped.status >= 400) {
          span.recordException(err instanceof Error ? err : new Error(String(err)));
          span.setStatus({ code: SpanStatusCode.ERROR });
        }
        return mapped;
      }
    },
    { tracerName: TRACER_NAME, setOk: false },
  );
}
