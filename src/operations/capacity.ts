import { ValidationException } from '../errors';

export type Select = 'ALL_ATTRIBUTES' | 'ALL_PROJECTED_ATTRIBUTES' | 'SPECIFIC_ATTRIBUTES' | 'COUNT';
export type ReturnConsumedCapacity = 'NONE' | 'TOTAL' | 'INDEXES';

export interface ConsumedCapacity {
  TableName: string;
  CapacityUnits?: number;
  ReadCapacityUnits?: number;
  Table?: { CapacityUnits: number; ReadCapacityUnits: number };
  GlobalSecondaryIndexes?: Record<string, { CapacityUnits: number; ReadCapacityUnits: number }>;
  LocalSecondaryIndexes?: Record<string, { CapacityUnits: number; ReadCapacityUnits: number }>;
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
 * Synthesize a ConsumedCapacity for a read operation. We do not track real
 * RCUs (everything is in-memory), so the numbers mirror DDB's documented
 * accounting (0.5 units per 4KB read for eventually-consistent, 1.0 for
 * strongly-consistent) so SDK consumers that destructure ConsumedCapacity
 * don't break. This is NOT a capacity simulator.
 */
export function synthReadCapacity(
  mode: ReturnConsumedCapacity | undefined,
  tableName: string,
  scannedCount: number,
  consistentRead: boolean,
  indexName?: string,
  isGSI?: boolean,
): ConsumedCapacity | undefined {
  if (!mode || mode === 'NONE') return undefined;
  const units = scannedCount * (consistentRead ? 1.0 : 0.5);
  const cc: ConsumedCapacity = { TableName: tableName, CapacityUnits: units, ReadCapacityUnits: units };
  if (mode === 'INDEXES') {
    const tableUnits = indexName ? 0 : units;
    cc.Table = { CapacityUnits: tableUnits, ReadCapacityUnits: tableUnits };
    if (indexName) {
      const entry = { [indexName]: { CapacityUnits: units, ReadCapacityUnits: units } };
      if (isGSI) cc.GlobalSecondaryIndexes = entry;
      else cc.LocalSecondaryIndexes = entry;
    }
  }
  return cc;
}
