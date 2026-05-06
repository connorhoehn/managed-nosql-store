import { AttributeValue, Item, Key, ExpressionContext, GSISchema, LSISchema, ProjectionType } from '../types';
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
  const { hashKeyName, hashKeyValue, sortKeyName: exprSortKeyName, sortKeyFilter } = parseKeyCondition(keyConditionExpression, ctx);

  let candidates = store.queryByHashKey(tableName, hashKeyName, hashKeyValue);

  // Determine sort key for ordering: prefer the key from the expression, then from the index schema, then base table
  let sortKeyName: string;
  if (input.indexName) {
    const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
    const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
    sortKeyName = exprSortKeyName ?? gsi?.sortKey?.name ?? lsi?.sortKey.name ?? '';
  } else {
    sortKeyName = exprSortKeyName ?? schema.sortKey?.name ?? '';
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

  const scannedCount = candidates.length;
  if (filterExpression) {
    candidates = candidates.filter(item => evaluateCondition(filterExpression, item, ctx));
  }

  // Apply index projection for GSI/LSI before user-specified ProjectionExpression
  if (input.indexName) {
    const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
    if (gsi) candidates = applyGsiProjection(candidates, gsi, schema.hashKey.name, schema.sortKey?.name);

    const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
    if (lsi) candidates = applyLsiProjection(candidates, lsi, schema.hashKey.name, schema.sortKey?.name);
  }

  let lastEvaluatedKey: Key | undefined;
  if (limit !== undefined && candidates.length > limit) {
    candidates = candidates.slice(0, limit);
    const last = candidates[candidates.length - 1];
    if (last) {
      const baseKey = store.extractKey(tableName, last);
      if (input.indexName && sortKeyName && !(sortKeyName in baseKey)) {
        // LSI/GSI sort key is not part of the base table primary key; include it in the cursor
        lastEvaluatedKey = { ...baseKey, [sortKeyName]: last[sortKeyName] };
      } else {
        lastEvaluatedKey = baseKey;
      }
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

function keepKeys(item: Item, keys: string[]): Item {
  const result: Item = {};
  for (const k of keys) {
    if (k && k in item) result[k] = item[k];
  }
  return result;
}

function applyGsiProjection(
  items: Item[],
  gsi: GSISchema,
  baseHashKeyName: string,
  baseSortKeyName?: string,
): Item[] {
  const projType: ProjectionType = typeof gsi.projection === 'string'
    ? (gsi.projection as ProjectionType)
    : gsi.projection.type;

  if (projType === 'ALL') return items;

  const keyAttrs = [baseHashKeyName, baseSortKeyName, gsi.hashKey.name, gsi.sortKey?.name].filter(Boolean) as string[];
  if (projType === 'KEYS_ONLY') return items.map(item => keepKeys(item, keyAttrs));

  const nonKeyAttrs: string[] = typeof gsi.projection === 'string' ? [] : (gsi.projection.nonKeyAttributes ?? []);
  return items.map(item => keepKeys(item, [...keyAttrs, ...nonKeyAttrs]));
}

function applyLsiProjection(
  items: Item[],
  lsi: LSISchema,
  baseHashKeyName: string,
  baseSortKeyName?: string,
): Item[] {
  const projType: ProjectionType = typeof lsi.projection === 'string'
    ? (lsi.projection as ProjectionType)
    : lsi.projection.type;

  if (projType === 'ALL') return items;

  const keyAttrs = [baseHashKeyName, baseSortKeyName, lsi.sortKey.name].filter(Boolean) as string[];
  if (projType === 'KEYS_ONLY') return items.map(item => keepKeys(item, keyAttrs));

  const nonKeyAttrs: string[] = typeof lsi.projection === 'string' ? [] : (lsi.projection.nonKeyAttributes ?? []);
  return items.map(item => keepKeys(item, [...keyAttrs, ...nonKeyAttrs]));
}
