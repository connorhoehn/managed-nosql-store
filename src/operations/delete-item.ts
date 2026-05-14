import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ConditionalCheckFailedException } from '../errors';
import { validateExpressionAttributeNames } from '../expressions/attribute-name-validator';

export interface DeleteItemInput {
  tableName: string;
  key: Key;
  conditionExpression?: string;
  returnValues?: 'NONE' | 'ALL_OLD';
  returnValuesOnConditionCheckFailure?: 'NONE' | 'ALL_OLD';
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface DeleteItemOutput {
  attributes?: Item;
}

export function deleteItem(store: ItemStore, input: DeleteItemInput): DeleteItemOutput {
  const { tableName, key, conditionExpression, returnValues = 'NONE', returnValuesOnConditionCheckFailure } = input;
  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  if (conditionExpression) {
    const existing = store.get(tableName, key);
    const evalBase = existing ?? {} as Item;
    if (!evaluateCondition(conditionExpression, evalBase, ctx)) {
      const preImage = returnValuesOnConditionCheckFailure === 'ALL_OLD' ? (existing ?? undefined) : undefined;
      throw new ConditionalCheckFailedException(preImage as Record<string, unknown> | undefined);
    }
  }

  const old = store.delete(tableName, key);
  return { attributes: returnValues === 'ALL_OLD' ? old : undefined };
}
