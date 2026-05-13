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

/**
 * GetItem operation.
 *
 * Async because tables with cold storage need `store.getAllTiers` to
 * fault evicted items in from disk. Hot-only tables stay on the fast
 * sync `store.get` path; the cold-aware path is feature-detected via
 * `hasColdStorage`.
 */
export async function getItem(store: ItemStore, input: GetItemInput): Promise<GetItemOutput> {
  const { tableName, key, projectionExpression } = input;
  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
  };

  // Optional-chain the cold-tier hook so `getItem` keeps working against
  // store implementations (DurableItemStore, test mocks) that don't
  // implement the cold-storage extension.
  const item = store.hasColdStorage?.(tableName)
    ? await store.getAllTiers(tableName, key)
    : store.get(tableName, key);
  if (!item) return { item: undefined };

  if (projectionExpression) {
    const projected = projectItemShared(item, projectionExpression, ctx);
    return { item: projected };
  }
  return { item: { ...item } };
}
