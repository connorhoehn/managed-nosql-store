import { AttributeValue, Item, Key, ExpressionContext } from '../types';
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

  let candidates = store.queryByHashKey(tableName, hashKeyName, hashKeyValue);

  const sortKeyName = schema.sortKey?.name ?? '';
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

  let lastEvaluatedKey: Key | undefined;
  if (limit !== undefined && candidates.length > limit) {
    candidates = candidates.slice(0, limit);
    const last = candidates[candidates.length - 1];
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
