import { TableSchema, BillingMode, ProvisionedThroughput, TableClass, SSESpecification } from '../types';
import { ItemStore } from '../store/ItemStore';
import { ValidationException } from '../errors';

const MAX_GSIS = 20;
const MAX_LSIS = 5;

export interface CreateTableInput {
  tableName: string;
  hashKey: { name: string; type: 'S' | 'N' | 'B' };
  sortKey?: { name: string; type: 'S' | 'N' | 'B' };
  gsis?: Array<{
    indexName: string;
    hashKey: { name: string; type: 'S' | 'N' | 'B' };
    sortKey?: { name: string; type: 'S' | 'N' | 'B' };
    projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
  }>;
  lsis?: Array<{
    indexName: string;
    sortKey: { name: string; type: 'S' | 'N' | 'B' };
    projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
  }>;
  ttlAttribute?: string;
  streamEnabled?: boolean;
  streamViewType?: 'NEW_IMAGE' | 'OLD_IMAGE' | 'KEYS_ONLY' | 'NEW_AND_OLD_IMAGES';
  billingMode?: BillingMode;
  provisionedThroughput?: ProvisionedThroughput;
  /** Optional tags applied at table-creation time (in addition to any later TagResource). */
  tags?: Array<{ Key: string; Value: string }>;
  /** When true, DeleteTable is rejected (operator-enforced safeguard). */
  deletionProtectionEnabled?: boolean;
  /** Storage class hint (Standard vs Standard-IA). */
  tableClass?: TableClass;
  /** Server-side encryption settings (echoed in DescribeTable; no-op at storage layer). */
  sseSpecification?: SSESpecification;
}

export function createTable(store: ItemStore, input: CreateTableInput): void {
  if (input.gsis && input.gsis.length > MAX_GSIS) {
    throw new ValidationException(`Too many global secondary indexes: ${input.gsis.length}. Maximum allowed is ${MAX_GSIS}.`);
  }
  if (input.lsis && input.lsis.length > MAX_LSIS) {
    throw new ValidationException(`Too many local secondary indexes: ${input.lsis.length}. Maximum allowed is ${MAX_LSIS}.`);
  }
  // Validate billing mode / provisioned throughput consistency
  if (input.billingMode === 'PROVISIONED') {
    if (!input.provisionedThroughput) {
      throw new ValidationException(
        'One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must both be specified when BillingMode is PROVISIONED',
      );
    }
    if (input.provisionedThroughput.ReadCapacityUnits < 1 || input.provisionedThroughput.WriteCapacityUnits < 1) {
      throw new ValidationException(
        'One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must be at least 1',
      );
    }
  }
  const schema: TableSchema = {
    tableName: input.tableName,
    hashKey: input.hashKey,
    sortKey: input.sortKey,
    gsis: input.gsis?.map(g => ({
      indexName: g.indexName,
      hashKey: g.hashKey,
      sortKey: g.sortKey,
      projection: typeof g.projection === 'string'
        ? { type: g.projection ?? 'ALL' }
        : { type: 'INCLUDE', nonKeyAttributes: g.projection?.INCLUDE },
    })),
    lsis: input.lsis?.map(l => ({
      indexName: l.indexName,
      sortKey: l.sortKey,
      projection: typeof l.projection === 'string'
        ? { type: l.projection ?? 'ALL' }
        : { type: 'INCLUDE', nonKeyAttributes: l.projection?.INCLUDE },
    })),
    ttlAttribute: input.ttlAttribute,
    streamEnabled: input.streamEnabled,
    streamViewType: input.streamViewType,
    billingMode: input.billingMode,
    provisionedThroughput: input.provisionedThroughput,
    deletionProtectionEnabled: input.deletionProtectionEnabled,
    tableClass: input.tableClass,
    // SSE: project the request shape to the description shape. AWS reports
    // ENABLED when SSE is requested and ACTIVE-ish; we just echo.
    sseDescription: input.sseSpecification?.enabled
      ? {
          status: 'ENABLED',
          sseType: input.sseSpecification.sseType ?? 'AES256',
          ...(input.sseSpecification.kmsMasterKeyId
            ? { kmsMasterKeyArn: input.sseSpecification.kmsMasterKeyId }
            : {}),
        }
      : undefined,
  };
  store.createTable(schema);
  // Apply tags after table creation. Reuses the existing per-tag setter
  // (idempotent) so test fixtures and real CreateTable callers go through
  // the same path.
  if (input.tags && input.tags.length > 0) {
    for (const t of input.tags) {
      store.addTag(input.tableName, t.Key, t.Value);
    }
  }
}
