import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import {
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import { projectItem as projectItemShared } from '../expressions/projection';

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
    const projected = projectItemShared(item, projectionExpression, ctx);
    return { item: projected };
  }
  return { item: { ...item } };
}
