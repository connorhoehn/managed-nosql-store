import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';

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
