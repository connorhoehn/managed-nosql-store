import { AttributeValue, Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { parseKeyCondition, sortItems } from '../expressions/key-condition';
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

  if (sortKeyName) {
    candidates = sortItems(candidates, sortKeyName, scanIndexForward);
  }

  if (sortKeyFilter) {
    candidates = candidates.filter(sortKeyFilter);
  }

  if (exclusiveStartKey) {
    const startKeyStr = JSON.stringify(extractSortValue(exclusiveStartKey, sortKeyName));
    let found = false;
    candidates = candidates.filter(item => {
      if (found) return true;
      const sv = JSON.stringify(item[sortKeyName]);
      if (sv === startKeyStr) { found = true; return false; }
      return false;
    });
  }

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
    if (last) lastEvaluatedKey = buildLastEvaluatedKey(store, tableName, schema, last, isGSI ? input.indexName : undefined);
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

function extractSortValue(key: Key, sortKeyName: string): AttributeValue | undefined {
  return key[sortKeyName];
}

function buildLastEvaluatedKey(
  store: ItemStore,
  tableName: string,
  schema: TableSchema,
  item: Item,
  gsiIndexName?: string,
): Key {
  const key = store.extractKey(tableName, item);
  if (gsiIndexName) {
    const gsi = schema.gsis?.find(g => g.indexName === gsiIndexName);
    if (gsi) {
      if (gsi.hashKey.name in item) key[gsi.hashKey.name] = item[gsi.hashKey.name];
      if (gsi.sortKey && gsi.sortKey.name in item) key[gsi.sortKey.name] = item[gsi.sortKey.name];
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
