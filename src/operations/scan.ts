import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ValidationException } from '../errors';
import {
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import { projectItem } from '../expressions/projection';
import { takePage } from './page';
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
 * tiers via `store.scanAllTiers`, which reads the whole table. Without a
 * cold tier rows are read in key order from the start key until the page is
 * full, so a page costs about its own size.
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

  // Resume after ExclusiveStartKey. It is a position: its item may be gone.
  let after: string | undefined;
  if (exclusiveStartKey) {
    const { hashKey, sortKey } = store.getSchema(tableName);
    if (!exclusiveStartKey[hashKey.name] || (sortKey && !exclusiveStartKey[sortKey.name])) {
      throw new ValidationException('The provided starting key is invalid');
    }
    after = store.keyPosition(tableName, exclusiveStartKey);
  }

  // Rows are ordered by key string.
  let rows: Iterable<{ item: Item; row: string }>;
  if (store.hasColdStorage?.(tableName)) {
    // The cold tier is appended after the hot rows, so restore the order.
    rows = (await store.scanAllTiers(tableName))
      .map(item => ({ item, row: store.rowPosition(tableName, item) }))
      .filter(r => after === undefined || r.row > after)
      .sort((a, b) => (a.row < b.row ? -1 : a.row > b.row ? 1 : 0));
  } else {
    rows = store.scanRows(tableName, after);
  }

  // DynamoDB semantics: the page is cut at Limit or 1 MB of examined items,
  // BEFORE FilterExpression is applied.
  const { items: page, isCut } = takePage(segmentRows(rows, segment, totalSegments), limit);
  let candidates = page;
  const scannedCount = page.length;

  let lastEvaluatedKey: Key | undefined;
  if (isCut && page.length > 0) lastEvaluatedKey = store.extractKey(tableName, page[page.length - 1]);

  // Pre-FilterExpression slice for capacity accounting. DDB charges RCU on
  // bytes scanned BEFORE the filter is applied.
  const preFilterCandidates = page;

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

/**
 * Items of one parallel-scan segment. The segment depends on the key alone, so
 * writes to other items between two pages cannot move an item to another one.
 */
function* segmentRows(
  rows: Iterable<{ item: Item; row: string }>,
  segment: number | undefined,
  totalSegments = 1,
): IterableIterator<Item> {
  for (const { item, row } of rows) {
    if (totalSegments === 1 || segmentOf(row, totalSegments) === segment) yield item;
  }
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
