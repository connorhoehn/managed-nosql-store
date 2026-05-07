import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import {
  assertSafeExpressionName,
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';

export interface GetItemInput {
  tableName: string;
  key: Key;
  /** ConsistentRead — always satisfied locally (single-node); wired to leader routing in cluster mode. */
  consistentRead?: boolean;
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
}

export interface GetItemOutput {
  item?: Item;
}

export function getItem(store: ItemStore, input: GetItemInput): GetItemOutput {
  const { tableName, key, projectionExpression } = input;
  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
  };

  const item = store.get(tableName, key);
  if (!item) return { item: undefined };

  if (projectionExpression) {
    const projected = projectItem(item, projectionExpression, ctx);
    return { item: projected };
  }
  return { item: { ...item } };
}

function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  // H-3: null-prototype container so a slipped-through `__proto__` cannot
  // mutate `Object.prototype` even if validation were bypassed upstream.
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
