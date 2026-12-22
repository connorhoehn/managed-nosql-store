import { AttributeValue, Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import { ValidationException } from '../errors';
import { evaluateCondition } from '../expressions/condition';
import { compareSortValues, parseKeyCondition } from '../expressions/key-condition';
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

export interface QueryInput {
  tableName: string;
  keyConditionExpression: string;
  filterExpression?: string;
  indexName?: string;
  scanIndexForward?: boolean;
  limit?: number;
  exclusiveStartKey?: Key;
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
  /** Strongly-consistent read on base/LSI; rejected on GSI. */
  consistentRead?: boolean;
  select?: Select;
  returnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface QueryOutput {
  items: Item[];
  count: number;
  scannedCount: number;
  lastEvaluatedKey?: Key;
  consumedCapacity?: ConsumedCapacity;
}

/**
 * Query operation.
 *
 * Async because tables with cold storage need the merged hot+cold path
 * via `queryByHashKeyAllTiers`. GSIs stay hot-only — cold-tiering them
 * is a v2 concern (the existing GSI keyspaces are sorted RAM stores and
 * making them cold-aware changes Query semantics).
 */
export async function query(store: ItemStore, input: QueryInput): Promise<QueryOutput> {
  const {
    tableName,
    keyConditionExpression,
    filterExpression,
    scanIndexForward = true,
    limit,
    exclusiveStartKey,
  } = input;

  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  const schema = store.getSchema(tableName);
  const { hashKeyName, hashKeyValue, sortKeyFilter } = parseKeyCondition(keyConditionExpression, ctx);

  let candidates: Item[];

  // Determine sort key based on index type (LSI, GSI, or base table)
  let sortKeyName = schema.sortKey?.name ?? '';
  let isLSI = false;
  let isGSI = false;

  if (input.indexName) {
    const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
    if (lsi) {
      sortKeyName = lsi.sortKey.name;
      isLSI = true;
    } else {
      const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
      if (gsi) {
        sortKeyName = gsi.sortKey?.name ?? '';
        isGSI = true;
      }
    }
  }

  if (isGSI) {
    // Use O(log n) GSI KVStore range scan. GSIs are hot-only — cold-tiering
    // them changes Query semantics and is a v2 concern.
    candidates = store.queryGSI(tableName, input.indexName!, hashKeyValue);
  } else if (isLSI) {
    // Use dedicated LSI KVStore range scan. LSI store retains projected
    // images in hot memory regardless of base-table eviction, so this
    // path never blocks on cold-tier faults (regression-protected by
    // test/lsi-query.test.ts).
    candidates = store.queryLSI(tableName, input.indexName!, hashKeyValue);
  } else if (store.hasColdStorage?.(tableName)) {
    // Base table on a cold-tier-enabled table: walk hot + cold for matches.
    candidates = await store.queryByHashKeyAllTiers(tableName, hashKeyName, hashKeyValue);
  } else {
    // Base table: fast sync path.
    candidates = store.queryByHashKey(tableName, hashKeyName, hashKeyValue);
  }

  if (sortKeyFilter) {
    candidates = candidates.filter(sortKeyFilter);
  }

  // Rows are ordered by (sort value, table key). The table key makes every
  // position unique: an index can hold many items with one sort value.
  const direction = scanIndexForward ? 1 : -1;
  const comparePositions = (a: Position, b: Position): number =>
    direction * (compareSortValues(a.sortValue, b.sortValue) || (a.row < b.row ? -1 : a.row > b.row ? 1 : 0));
  let positioned = candidates.map(item => ({
    item,
    sortValue: item[sortKeyName] as AttributeValue | undefined,
    row: store.rowPosition(tableName, item),
  }));
  if (exclusiveStartKey) {
    // The start key is a position, not an item: its item may be gone by now.
    const start = await startPosition(store, tableName, exclusiveStartKey, sortKeyName);
    positioned = positioned.filter(p => comparePositions(p, start) > 0);
  }
  candidates = positioned.sort(comparePositions).map(p => p.item);

  // DynamoDB semantics: Limit applies to the number of items examined
  // (scannedCount), BEFORE FilterExpression is applied.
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
    if (last) lastEvaluatedKey = buildLastEvaluatedKey(store, tableName, schema, last, input.indexName);
  }

  // Capture the pre-FilterExpression slice for capacity accounting. DDB
  // charges RCU on bytes scanned BEFORE the filter is applied — a Query
  // that scans 1 MB and returns 0 items still costs the full 1 MB read.
  const preFilterCandidates = candidates.slice();

  if (filterExpression) {
    candidates = candidates.filter(item => evaluateCondition(filterExpression, item, ctx));
  }

  // Apply index projection if querying an index.
  if (input.indexName) {
    if (isLSI) {
      const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
      if (lsi) {
        const projectionParam =
          lsi.projection.type === 'INCLUDE'
            ? { INCLUDE: lsi.projection.nonKeyAttributes ?? [] }
            : lsi.projection.type;
        candidates = candidates.map(item =>
          applyIndexProjection(item, projectionParam, schema, schema.hashKey.name, lsi.sortKey.name)
        );
      }
    } else if (isGSI) {
      const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
      if (gsi) {
        const projectionParam =
          gsi.projection.type === 'INCLUDE'
            ? { INCLUDE: gsi.projection.nonKeyAttributes ?? [] }
            : gsi.projection.type;
        candidates = candidates.map(item =>
          applyIndexProjection(item, projectionParam, schema, gsi.hashKey.name, gsi.sortKey?.name)
        );
      }
    }
  }

  if (input.projectionExpression) {
    candidates = candidates.map(item => projectItem(item, input.projectionExpression!, ctx));
  }

  // Select / ConsistentRead / ReturnConsumedCapacity
  validateConsistentReadOnIndex(input.consistentRead, isGSI);
  validateSelect(input.select, input.projectionExpression, !!input.indexName);

  const items = input.select === 'COUNT' ? [] : candidates;
  // Capacity charged on pre-filter scanned bytes (matches DDB).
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

/** Where an item stands in a Query's order. */
interface Position {
  sortValue: AttributeValue | undefined;
  /** Table key string. */
  row: string;
}

/** @param sortKeyName sort attribute of the table or index queried, '' if none. */
async function startPosition(store: ItemStore, tableName: string, key: Key, sortKeyName: string): Promise<Position> {
  const { hashKey, sortKey } = store.getSchema(tableName);
  if (!key[hashKey.name] || (sortKey && !key[sortKey.name])) {
    throw new ValidationException('The provided starting key is invalid');
  }
  let sortValue = key[sortKeyName] as AttributeValue | undefined;
  if (sortKeyName && !sortValue) {
    // Up to 0.13.4 the key of an LSI page held only the table key; an item
    // without the GSI's sort attribute has none to give. Ask the item.
    const item = await store.getAllTiers(tableName, key);
    if (!item) throw new ValidationException('The provided starting key is invalid');
    sortValue = item[sortKeyName];
  }
  return { sortValue, row: store.keyPosition(tableName, key) };
}

function buildLastEvaluatedKey(
  store: ItemStore,
  tableName: string,
  schema: TableSchema,
  item: Item,
  indexName?: string,
): Key {
  const key = store.extractKey(tableName, item);
  if (indexName) {
    const gsi = schema.gsis?.find(g => g.indexName === indexName);
    const lsi = schema.lsis?.find(l => l.indexName === indexName);
    for (const name of [gsi?.hashKey.name, gsi?.sortKey?.name, lsi?.sortKey.name]) {
      if (name !== undefined && name in item) key[name] = item[name];
    }
  }
  return key;
}

function applyIndexProjection(
  item: Item,
  projection: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] } | undefined,
  schema: TableSchema,
  indexHashKey: string,
  indexSortKey?: string,
): Item {
  if (!projection || projection === 'ALL') return item;

  const result: Item = {};
  // Always include base table keys
  result[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey) result[schema.sortKey.name] = item[schema.sortKey.name];

  // Include index keys
  if (indexHashKey in item) result[indexHashKey] = item[indexHashKey];
  if (indexSortKey && indexSortKey in item) result[indexSortKey] = item[indexSortKey];

  if (projection === 'KEYS_ONLY') {
    return result;
  }

  // INCLUDE projection
  if (typeof projection === 'object' && 'INCLUDE' in projection) {
    for (const attr of projection.INCLUDE) {
      if (attr in item) result[attr] = item[attr];
    }
  }

  return result;
}
