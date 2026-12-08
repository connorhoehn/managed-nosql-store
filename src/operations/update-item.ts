import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { applyUpdateExpression } from '../expressions/update';
import { ConditionalCheckFailedException, ValidationException } from '../errors';
import { validateExpressionAttributeNames } from '../expressions/attribute-name-validator';
import { checkItemCollectionSize } from './item-collection';

export interface UpdateItemInput {
  tableName: string;
  key: Key;
  updateExpression: string;
  conditionExpression?: string;
  returnValues?: 'NONE' | 'ALL_OLD' | 'ALL_NEW' | 'UPDATED_OLD' | 'UPDATED_NEW';
  returnValuesOnConditionCheckFailure?: 'NONE' | 'ALL_OLD';
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface UpdateItemOutput {
  attributes?: Item;
}

export function updateItem(store: ItemStore, input: UpdateItemInput): UpdateItemOutput {
  const { tableName, key, updateExpression, conditionExpression, returnValues = 'NONE', returnValuesOnConditionCheckFailure } = input;
  // H-3: validate the entire ExpressionAttributeNames map up-front so a
  // malicious entry rejects even if the updateExpression never references
  // its placeholder.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  const existing = store.get(tableName, key);
  const base: Item = existing ? { ...existing } : { ...key };

  if (conditionExpression) {
    // DynamoDB evaluates the condition against the item as it exists now. A
    // missing item has no attributes — not even its key — so
    // attribute_exists(<key>) fails and attribute_not_exists(<key>) passes.
    if (!evaluateCondition(conditionExpression, existing ?? {}, ctx)) {
      const preImage = returnValuesOnConditionCheckFailure === 'ALL_OLD' ? existing : undefined;
      throw new ConditionalCheckFailedException(preImage as Record<string, unknown> | undefined);
    }
  }

  const updated = applyUpdateExpression(updateExpression, base, ctx);

  // E1: Item size validation (400KB limit) after applying update
  const updatedSize = JSON.stringify(updated).length;
  if (updatedSize > 400 * 1024) {
    throw new ValidationException(
      `Item size has exceeded the maximum allowed size of 400 KB`
    );
  }

  // Ensure key attributes are preserved
  const schema = store.getSchema(tableName);
  updated[schema.hashKey.name] = key[schema.hashKey.name];
  if (schema.sortKey) updated[schema.sortKey.name] = key[schema.sortKey.name];

  store.put(tableName, updated);

  // Check item collection size limit for tables with LSIs
  checkItemCollectionSize(store, tableName, updated);

  switch (returnValues) {
    case 'ALL_OLD': return { attributes: existing };
    case 'ALL_NEW': return { attributes: { ...updated } };
    case 'UPDATED_OLD': return { attributes: diffKeys(existing, updated, base) };
    case 'UPDATED_NEW': return { attributes: diffKeys(undefined, updated, base) };
    default: return {};
  }
}

function diffKeys(old: Item | undefined, updated: Item, base: Item): Item {
  const result: Item = {};
  for (const k of Object.keys(updated)) {
    const wasChanged = JSON.stringify(base[k]) !== JSON.stringify(updated[k]);
    if (wasChanged) result[k] = old ? (old[k] ?? updated[k]) : updated[k];
  }
  return result;
}
