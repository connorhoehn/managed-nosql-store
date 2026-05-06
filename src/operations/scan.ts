import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ValidationException } from '../errors';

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
}

export interface ScanOutput {
  items: Item[];
  count: number;
  scannedCount: number;
  lastEvaluatedKey?: Key;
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

  // DynamoDB semantics: Limit bounds items EXAMINED (pre-filter), not just returned.
  //   - No FilterExpression: ScannedCount == Count == min(matches, Limit)
  //   - With FilterExpression: ScannedCount = items examined (≤ Limit); Count = items kept (≤ ScannedCount)
  // Cap at `limit` BEFORE applying FilterExpression so ScannedCount never exceeds Limit.
  // Ref: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Scan.html
  // (mirrors amazon/dynamodb-local; previously ScannedCount could exceed Limit, e.g. 24 vs 20.)
  const totalAvailable = candidates.length;
  const examined = limit !== undefined ? candidates.slice(0, limit) : candidates;
  const scannedCount = examined.length;

  candidates = filterExpression
    ? examined.filter(item => evaluateCondition(filterExpression, item, ctx))
    : examined;

  let lastEvaluatedKey: Key | undefined;
  // LastEvaluatedKey is set when we stopped due to Limit and more items remain.
  if (limit !== undefined && totalAvailable > limit) {
    const last = examined[examined.length - 1];
    if (last) lastEvaluatedKey = store.extractKey(tableName, last);
  }

  if (input.projectionExpression) {
    candidates = candidates.map(item => projectItem(item, input.projectionExpression!, ctx));
  }

  return {
    items: candidates,
    count: candidates.length,
    scannedCount,
    lastEvaluatedKey,
  };
}

function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  const result: Item = {};
  const paths = expr.split(',').map(p => p.trim());
  for (const path of paths) {
    const resolved = path.startsWith('#')
      ? ctx.expressionAttributeNames?.[path] ?? path.slice(1)
      : path;
    if (resolved in item) result[resolved] = item[resolved];
  }
  return result;
}
