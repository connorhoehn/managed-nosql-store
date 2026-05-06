import { AttributeValue, Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { parseKeyCondition, sortItems } from '../expressions/key-condition';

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
}

export interface QueryOutput {
  items: Item[];
  count: number;
  scannedCount: number;
  lastEvaluatedKey?: Key;
}

export function query(store: ItemStore, input: QueryInput): QueryOutput {
  const {
    tableName,
    keyConditionExpression,
    filterExpression,
    scanIndexForward = true,
    limit,
    exclusiveStartKey,
  } = input;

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
    // Use O(log n) GSI KVStore range scan
    candidates = store.queryGSI(tableName, input.indexName!, hashKeyValue);
  } else {
    // Base table or LSI: use hash key scan on base table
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

  // DynamoDB semantics: Limit bounds items EXAMINED (pre-filter), not just returned.
  //   - No FilterExpression: ScannedCount == Count == min(matches, Limit)
  //   - With FilterExpression: ScannedCount = items examined (≤ Limit); Count = items kept (≤ ScannedCount)
  // Cap at `limit` BEFORE applying FilterExpression so ScannedCount never exceeds Limit.
  // Ref: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html
  // (mirrors amazon/dynamodb-local; previously ScannedCount could exceed Limit.)
  const totalAvailable = candidates.length;
  const examined = limit !== undefined ? candidates.slice(0, limit) : candidates;
  const scannedCount = examined.length;

  candidates = filterExpression
    ? examined.filter(item => evaluateCondition(filterExpression, item, ctx))
    : examined;

  let lastEvaluatedKey: Key | undefined;
  if (limit !== undefined && totalAvailable > limit) {
    const last = examined[examined.length - 1];
    if (last) lastEvaluatedKey = store.extractKey(tableName, last);
  }

  // Apply index projection if querying an index
  // Note: For GSI queries, projection is already applied in the GSI store,
  // but we still apply it here for consistency with the DynamoDB API contract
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
      // GSI projection is already applied in the GSI store via projectForGSI,
      // so we don't need to re-apply it here. The items from queryGSI already
      // have the correct projection.
    }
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

function extractSortValue(key: Key, sortKeyName: string): AttributeValue | undefined {
  return key[sortKeyName];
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
