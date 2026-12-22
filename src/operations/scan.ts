import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ValidationException } from '../errors';
import {
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import { projectItem } from '../expressions/projection';
import {
  Select,
  ReturnConsumedCapacity,
  ConsumedCapacity,
  validateSelect,
  validateConsistentReadOnIndex,
  buildReadCapacity,
} from './capacity';

export interface ScanInput {
  tableName: string;
  filterExpression?: string;
  /** Parallel scan: 0-based segment index (0 ... totalSegments-1). */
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

/**
 * Scan operation.
 *
 * Async because tables with cold storage enabled need to merge hot + cold
 * tiers via `store.scanAllTiers`. Tables without a cold tier still go
 * through the fast sync `store.scan` path internally; the async signature
 * is just the unified entry point so callers don't have to feature-detect.
 */
export async function scan(store: ItemStore, input: ScanInput): Promise<ScanOutput> {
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

  // Cold-tier-aware: if the table has a cold store, merge hot + cold;
  // otherwise the fast sync path. Either way the rest of this function
  // operates on a materialized `Item[]`.
  let candidates = store.hasColdStorage?.(tableName)
    ? await store.scanAllTiers(tableName)
    : store.scan(tableName);

  // Rows are ordered by key string. The cold tier is appended after the hot
  // rows, so restore the order there: a page resumes by position.
  let positioned = candidates.map(item => ({ item, row: store.rowPosition(tableName, item) }));
  if (store.hasColdStorage?.(tableName)) {
    positioned.sort((a, b) => (a.row < b.row ? -1 : a.row > b.row ? 1 : 0));
  }

  // Parallel scan: an item's segment depends on its key alone, so writes to
  // other items between two pages cannot move it to another segment.
  if (totalSegments !== undefined && totalSegments > 1) {
    positioned = positioned.filter(p => segmentOf(p.row, totalSegments) === segment);
  }

  // Resume after ExclusiveStartKey. It is a position: its item may be gone.
  if (exclusiveStartKey) {
    const { hashKey, sortKey } = store.getSchema(tableName);
    if (!exclusiveStartKey[hashKey.name] || (sortKey && !exclusiveStartKey[sortKey.name])) {
      throw new ValidationException('The provided starting key is invalid');
    }
    const start = store.keyPosition(tableName, exclusiveStartKey);
    positioned = positioned.filter(p => p.row > start);
  }
  candidates = positioned.map(p => p.item);

  // DynamoDB semantics: Limit applies to scanned items BEFORE FilterExpression
  const totalCandidates = candidates.length;
  let limited = false;
  if (limit !== undefined && totalCandidates > limit) {
    candidates = candidates.slice(0, limit);
    limited = true;
  }

  // DynamoDB 1MB response page limit: stop accumulating items once cumulative
  // size exceeds 1MB. This applies to the scanned items before filtering.
  const ONE_MB = 1024 * 1024;
  let cumulativeBytes = 0;
  let sizeLimited = false;
  for (let i = 0; i < candidates.length; i++) {
    cumulativeBytes += JSON.stringify(candidates[i]).length;
    if (cumulativeBytes > ONE_MB) {
      candidates = candidates.slice(0, i > 0 ? i : 1);
      sizeLimited = true;
      break;
    }
  }

  const scannedCount = candidates.length;

  let lastEvaluatedKey: Key | undefined;
  const hitLimit = limit !== undefined && limit > 0 && scannedCount === limit;
  if (limited || hitLimit || sizeLimited) {
    const last = candidates[candidates.length - 1];
    if (last) lastEvaluatedKey = store.extractKey(tableName, last);
  }

  // Pre-FilterExpression slice for capacity accounting. DDB charges RCU on
  // bytes scanned BEFORE the filter is applied.
  const preFilterCandidates = candidates.slice();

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
  const consumedCapacity = buildReadCapacity(
    input.returnConsumedCapacity,
    tableName,
    preFilterCandidates,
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

/** Stable segment of a row: FNV-1a over the key string, with a final mix. */
function segmentOf(row: string, totalSegments: number): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < row.length; i++) {
    h = Math.imul(h ^ row.charCodeAt(i), 0x01000193);
  }
  h = Math.imul(h ^ (h >>> 16), 0x85ebca6b);
  h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35);
  return ((h ^ (h >>> 16)) >>> 0) % totalSegments;
}
