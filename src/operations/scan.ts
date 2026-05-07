import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ValidationException } from '../errors';
import {
  assertSafeExpressionName,
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import {
  Select,
  ReturnConsumedCapacity,
  ConsumedCapacity,
  validateSelect,
  validateConsistentReadOnIndex,
  synthReadCapacity,
} from './capacity';

export interface ScanInput {
  tableName: string;
  filterExpression?: string;
  /** Parallel scan: 0-based segment index (0 … totalSegments-1). */
  segment?: number;
  totalSegments?: number;
  limit?: number;
  exclusiveStartKey?: Key;
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
  /** Single-process store: always strongly consistent. Accepted + validated. */
  consistentRead?: boolean;
  /** Optional GSI/LSI to scan instead of base table. */
  indexName?: string;
  select?: Select;
  returnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface ScanOutput {
  items: Item[];
  count: number;
  scannedCount: number;
  lastEvaluatedKey?: Key;
  consumedCapacity?: ConsumedCapacity;
}

export function scan(store: ItemStore, input: ScanInput): ScanOutput {
  const {
    tableName,
    filterExpression,
    segment,
    totalSegments,
    limit,
    exclusiveStartKey,
  } = input;

  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  // Validate parallel scan params
  if ((segment !== undefined) !== (totalSegments !== undefined)) {
    throw new ValidationException('Segment and TotalSegments must both be specified for parallel scan');
  }
  if (totalSegments !== undefined && (totalSegments < 1 || totalSegments > 1000000)) {
    throw new ValidationException('TotalSegments must be between 1 and 1000000');
  }
  if (segment !== undefined && totalSegments !== undefined && (segment < 0 || segment >= totalSegments)) {
    throw new ValidationException(`Segment must be between 0 and ${totalSegments - 1}`);
  }

  let candidates = store.scan(tableName);

  // Parallel scan: divide items deterministically across segments
  if (totalSegments !== undefined && totalSegments > 1) {
    candidates = candidates.filter((_, idx) => idx % totalSegments === segment!);
  }

  // Resume from ExclusiveStartKey — skip items until we find the key then continue after it
  if (exclusiveStartKey) {
    const startStr = JSON.stringify(exclusiveStartKey);
    let found = false;
    candidates = candidates.filter(item => {
      if (found) return true;
      const itemKey = store.extractKey(tableName, item);
      if (JSON.stringify(itemKey) === startStr) { found = true; return false; }
      return false;
    });
  }

  // DynamoDB semantics: Limit applies to scanned items BEFORE FilterExpression
  // is applied. LastEvaluatedKey is set whenever the Limit was HIT — i.e., the
  // slice equals the limit — even if we don't yet know whether more items
  // exist. amazon/dynamodb-local emits LEK whenever the page filled to Limit,
  // regardless of whether additional candidates remain. The caller must
  // paginate via LEK; the next page may return zero items if the end of the
  // dataset was reached exactly. ScannedCount is bounded by Limit.
  const totalCandidates = candidates.length;
  let limited = false;
  if (limit !== undefined && totalCandidates > limit) {
    candidates = candidates.slice(0, limit);
    limited = true;
  }
  const scannedCount = candidates.length;

  let lastEvaluatedKey: Key | undefined;
  // Emit LEK whenever the slice equals the limit — matches DDB-local. This
  // includes the boundary case where Count == Limit exactly (totalCandidates
  // == limit, no truncation), since DDB cannot distinguish "ran out of items"
  // from "hit the limit" without scanning one more item.
  const hitLimit = limit !== undefined && limit > 0 && scannedCount === limit;
  if (limited || hitLimit) {
    const last = candidates[candidates.length - 1];
    if (last) lastEvaluatedKey = store.extractKey(tableName, last);
  }

  if (filterExpression) {
    candidates = candidates.filter(item => evaluateCondition(filterExpression, item, ctx));
  }

  if (input.projectionExpression) {
    candidates = candidates.map(item => projectItem(item, input.projectionExpression!, ctx));
  }

  // Select / ConsistentRead / ReturnConsumedCapacity
  const schema = store.getSchema(tableName);
  const isGSI = !!input.indexName && !!(schema.gsis ?? []).find(g => g.indexName === input.indexName);
  validateConsistentReadOnIndex(input.consistentRead, isGSI);
  validateSelect(input.select, input.projectionExpression, !!input.indexName);

  const items = input.select === 'COUNT' ? [] : candidates;
  const consumedCapacity = synthReadCapacity(
    input.returnConsumedCapacity,
    tableName,
    scannedCount,
    !!input.consistentRead,
    input.indexName,
    isGSI,
  );

  return {
    items,
    count: candidates.length,
    scannedCount,
    lastEvaluatedKey,
    ...(consumedCapacity ? { consumedCapacity } : {}),
  };
}

function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  // H-3: see get-item.ts.projectItem comment.
  const result: Item = Object.create(null);
  const paths = expr.split(',').map(p => p.trim());
  for (const path of paths) {
    let resolved: string;
    if (path.startsWith('#')) {
      const ean = ctx.expressionAttributeNames;
      resolved =
        ean && Object.prototype.hasOwnProperty.call(ean, path)
          ? (ean as Record<string, string>)[path]
          : path.slice(1);
    } else {
      resolved = path;
    }
    assertSafeExpressionName(resolved);
    if (Object.prototype.hasOwnProperty.call(item, resolved)) {
      result[resolved] = item[resolved];
    }
  }
  return result;
}
