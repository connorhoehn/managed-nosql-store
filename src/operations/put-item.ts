import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ConditionalCheckFailedException, ValidationException } from '../errors';
import {
  validateExpressionAttributeNames,
  validateItemAttributeNames,
} from '../expressions/attribute-name-validator';
import { checkItemCollectionSize } from './item-collection';

export interface PutItemInput {
  tableName: string;
  item: Item;
  conditionExpression?: string;
  returnValues?: 'NONE' | 'ALL_OLD';
  returnValuesOnConditionCheckFailure?: 'NONE' | 'ALL_OLD';
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface PutItemOutput {
  attributes?: Item;
}

export function putItem(store: ItemStore, input: PutItemInput): PutItemOutput {
  const { tableName, item, conditionExpression, returnValues = 'NONE', returnValuesOnConditionCheckFailure } = input;
  // H-3: reject prototype-pollution attribute names on the inbound item BEFORE
  // any condition evaluation or store mutation.
  validateItemAttributeNames(item as unknown as Record<string, unknown>);
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  // E1: Item size validation (400KB limit)
  const itemSize = JSON.stringify(item).length;
  if (itemSize > 400 * 1024) {
    throw new ValidationException(
      `Item size has exceeded the maximum allowed size of 400 KB`
    );
  }

  const schema = store.getSchema(tableName);
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];

  if (conditionExpression) {
    const existing = store.get(tableName, key) ?? {} as Item;
    if (!evaluateCondition(conditionExpression, existing, ctx)) {
      const preImage = returnValuesOnConditionCheckFailure === 'ALL_OLD'
        ? (store.get(tableName, key) ?? undefined)
        : undefined;
      throw new ConditionalCheckFailedException(preImage as Record<string, unknown> | undefined);
    }
  }

  const old = store.put(tableName, item);

  // Check item collection size limit for tables with LSIs
  checkItemCollectionSize(store, tableName, item);

  return { attributes: returnValues === 'ALL_OLD' ? old : undefined };
}
