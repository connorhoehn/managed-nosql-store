import { ValidationException } from '../errors';
import { Item, TableSchema } from '../types';
import {
  CapacityManager,
  calculateItemSizeBytes,
  calculateReadRCU,
  calculateWriteWCU,
} from '../capacity';
import { projectForGSI } from '../store/ItemStore';

export type Select = 'ALL_ATTRIBUTES' | 'ALL_PROJECTED_ATTRIBUTES' | 'SPECIFIC_ATTRIBUTES' | 'COUNT';
export type ReturnConsumedCapacity = 'NONE' | 'TOTAL' | 'INDEXES';

export interface ConsumedCapacity {
  TableName: string;
  CapacityUnits?: number;
  ReadCapacityUnits?: number;
  WriteCapacityUnits?: number;
  Table?: { CapacityUnits: number; ReadCapacityUnits?: number; WriteCapacityUnits?: number };
  GlobalSecondaryIndexes?: Record<string, { CapacityUnits: number; ReadCapacityUnits?: number; WriteCapacityUnits?: number }>;
  LocalSecondaryIndexes?: Record<string, { CapacityUnits: number; ReadCapacityUnits?: number; WriteCapacityUnits?: number }>;
}

export function validateSelect(
  select: Select | undefined,
  projectionExpression: string | undefined,
  hasIndex: boolean,
): void {
  if (!select) return;
  const valid: Select[] = ['ALL_ATTRIBUTES', 'ALL_PROJECTED_ATTRIBUTES', 'SPECIFIC_ATTRIBUTES', 'COUNT'];
  if (!valid.includes(select)) {
    throw new ValidationException(`Invalid Select value: ${select}`);
  }
  if (select === 'COUNT' && projectionExpression) {
    throw new ValidationException('Cannot specify ProjectionExpression with Select=COUNT');
  }
  if (select === 'SPECIFIC_ATTRIBUTES' && !projectionExpression) {
    throw new ValidationException('Select=SPECIFIC_ATTRIBUTES requires a ProjectionExpression');
  }
  if (select === 'ALL_PROJECTED_ATTRIBUTES' && !hasIndex) {
    throw new ValidationException('Select=ALL_PROJECTED_ATTRIBUTES is only valid when an IndexName is specified');
  }
}

export function validateConsistentReadOnIndex(consistentRead: boolean | undefined, isGSI: boolean): void {
  if (consistentRead && isGSI) {
    throw new ValidationException('Consistent reads are not supported on global secondary indexes');
  }
}

/**
 * Build a real ConsumedCapacity based on actual item sizes.
 * When a CapacityManager is provided, consumption is tracked/enforced through it.
 * Falls back to size-based calculation when no manager is provided.
 */
export function buildReadCapacity(
  mode: ReturnConsumedCapacity | undefined,
  tableName: string,
  items: Item[],
  consistentRead: boolean,
  indexName?: string,
  isGSI?: boolean,
  capacityManager?: CapacityManager,
  partitionKey?: string,
): ConsumedCapacity | undefined {
  if (!mode || mode === 'NONE') return undefined;

  // Calculate real RCU based on item sizes
  let totalUnits = 0;
  if (items.length === 0) {
    // Empty result still costs minimum RCU
    totalUnits = consistentRead ? 1.0 : 0.5;
  } else {
    for (const item of items) {
      const sizeBytes = calculateItemSizeBytes(item);
      totalUnits += calculateReadRCU(sizeBytes, consistentRead);
    }
  }

  // If we have a capacity manager, record consumption through it
  if (capacityManager && partitionKey) {
    // Consumption already happened in the handler; totalUnits is just for reporting
  }

  const cc: ConsumedCapacity = {
    TableName: tableName,
    CapacityUnits: totalUnits,
    ReadCapacityUnits: totalUnits,
  };

  if (mode === 'INDEXES') {
    const tableUnits = indexName ? 0 : totalUnits;
    cc.Table = { CapacityUnits: tableUnits, ReadCapacityUnits: tableUnits };
    if (indexName) {
      const entry = { [indexName]: { CapacityUnits: totalUnits, ReadCapacityUnits: totalUnits } };
      if (isGSI) cc.GlobalSecondaryIndexes = entry;
      else cc.LocalSecondaryIndexes = entry;
    }
  }

  return cc;
}

/**
 * Build a real ConsumedCapacity for a write operation.
 */
export function buildWriteCapacity(
  mode: ReturnConsumedCapacity | undefined,
  tableName: string,
  item: Item,
  indexName?: string,
  isGSI?: boolean,
): ConsumedCapacity | undefined {
  if (!mode || mode === 'NONE') return undefined;

  const sizeBytes = calculateItemSizeBytes(item);
  const totalUnits = calculateWriteWCU(sizeBytes);

  const cc: ConsumedCapacity = {
    TableName: tableName,
    CapacityUnits: totalUnits,
    WriteCapacityUnits: totalUnits,
  };

  if (mode === 'INDEXES') {
    cc.Table = { CapacityUnits: totalUnits, WriteCapacityUnits: totalUnits };
    if (indexName) {
      const entry = { [indexName]: { CapacityUnits: totalUnits, WriteCapacityUnits: totalUnits } };
      if (isGSI) cc.GlobalSecondaryIndexes = entry;
      else cc.LocalSecondaryIndexes = entry;
    }
  }

  return cc;
}

/**
 * Build ConsumedCapacity for a write that also propagates to GSIs.
 * When mode is 'INDEXES', includes per-GSI WCU breakdown and adjusts top-level total.
 * For 'TOTAL' mode, the top-level CapacityUnits includes GSI costs but no breakdown.
 */
export function buildWriteCapacityWithGSIs(
  mode: ReturnConsumedCapacity | undefined,
  tableName: string,
  item: Item,
  schema: TableSchema,
): ConsumedCapacity | undefined {
  if (!mode || mode === 'NONE') return undefined;

  const gsis = schema.gsis ?? [];

  // If no GSIs, fall back to simple logic
  if (gsis.length === 0) {
    return buildWriteCapacity(mode, tableName, item);
  }

  const tableSizeBytes = calculateItemSizeBytes(item);
  const tableWCU = calculateWriteWCU(tableSizeBytes);

  // Calculate WCU for each GSI based on projected item size
  let gsiTotalWCU = 0;
  const gsiBreakdown: Record<string, { CapacityUnits: number; WriteCapacityUnits: number }> = {};

  for (const gsi of gsis) {
    // Only charge GSI WCU if the item has the GSI hash key (otherwise it won't be indexed)
    if (!item[gsi.hashKey.name]) continue;

    const projected = projectForGSI(schema, gsi, item);
    const projectedSize = calculateItemSizeBytes(projected);
    const gsiWCU = calculateWriteWCU(projectedSize);
    gsiTotalWCU += gsiWCU;
    gsiBreakdown[gsi.indexName] = { CapacityUnits: gsiWCU, WriteCapacityUnits: gsiWCU };
  }

  const totalUnits = tableWCU + gsiTotalWCU;

  const cc: ConsumedCapacity = {
    TableName: tableName,
    CapacityUnits: totalUnits,
    WriteCapacityUnits: totalUnits,
  };

  if (mode === 'INDEXES') {
    cc.Table = { CapacityUnits: tableWCU, WriteCapacityUnits: tableWCU };
    if (Object.keys(gsiBreakdown).length > 0) {
      cc.GlobalSecondaryIndexes = gsiBreakdown;
    }
  }

  return cc;
}

/**
 * Multiply every capacity field in a `ConsumedCapacity` by `factor`.
 *
 * Used to apply DynamoDB's 2× transactional multiplier: TransactWriteItems
 * and TransactGetItems consume twice the WCU/RCU of an equivalent non-
 * transactional operation (the extra cost reflects the second underlying
 * operation that DDB performs to manage the transaction).
 *
 * Returns a new `ConsumedCapacity` — the input is not mutated.
 */
export function scaleConsumedCapacity(
  cc: ConsumedCapacity | undefined,
  factor: number,
): ConsumedCapacity | undefined {
  if (!cc || factor === 1) return cc;
  const out: ConsumedCapacity = { TableName: cc.TableName };
  if (cc.CapacityUnits !== undefined) out.CapacityUnits = cc.CapacityUnits * factor;
  if (cc.ReadCapacityUnits !== undefined) out.ReadCapacityUnits = cc.ReadCapacityUnits * factor;
  if (cc.WriteCapacityUnits !== undefined) out.WriteCapacityUnits = cc.WriteCapacityUnits * factor;
  if (cc.Table) {
    out.Table = {
      CapacityUnits: cc.Table.CapacityUnits * factor,
      ...(cc.Table.ReadCapacityUnits !== undefined
        ? { ReadCapacityUnits: cc.Table.ReadCapacityUnits * factor }
        : {}),
      ...(cc.Table.WriteCapacityUnits !== undefined
        ? { WriteCapacityUnits: cc.Table.WriteCapacityUnits * factor }
        : {}),
    };
  }
  if (cc.GlobalSecondaryIndexes) {
    out.GlobalSecondaryIndexes = {};
    for (const [k, v] of Object.entries(cc.GlobalSecondaryIndexes)) {
      out.GlobalSecondaryIndexes[k] = {
        CapacityUnits: v.CapacityUnits * factor,
        ...(v.ReadCapacityUnits !== undefined ? { ReadCapacityUnits: v.ReadCapacityUnits * factor } : {}),
        ...(v.WriteCapacityUnits !== undefined ? { WriteCapacityUnits: v.WriteCapacityUnits * factor } : {}),
      };
    }
  }
  if (cc.LocalSecondaryIndexes) {
    out.LocalSecondaryIndexes = {};
    for (const [k, v] of Object.entries(cc.LocalSecondaryIndexes)) {
      out.LocalSecondaryIndexes[k] = {
        CapacityUnits: v.CapacityUnits * factor,
        ...(v.ReadCapacityUnits !== undefined ? { ReadCapacityUnits: v.ReadCapacityUnits * factor } : {}),
        ...(v.WriteCapacityUnits !== undefined ? { WriteCapacityUnits: v.WriteCapacityUnits * factor } : {}),
      };
    }
  }
  return out;
}

/**
 * DDB's transaction multiplier — TransactWriteItems and TransactGetItems
 * consume 2× the capacity of an equivalent non-transactional operation.
 */
export const TRANSACTION_MULTIPLIER = 2;

/**
 * Legacy synthesized read capacity (kept for backward compatibility with
 * callers that don't use CapacityManager yet, e.g. Query/Scan which pass
 * items through).
 *
 * @deprecated Use buildReadCapacity with real item sizes instead.
 */
export function synthReadCapacity(
  mode: ReturnConsumedCapacity | undefined,
  tableName: string,
  scannedItems: Item[],
  consistentRead: boolean,
  indexName?: string,
  isGSI?: boolean,
): ConsumedCapacity | undefined {
  return buildReadCapacity(mode, tableName, scannedItems, consistentRead, indexName, isGSI);
}
