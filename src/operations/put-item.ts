import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ConditionalCheckFailedException } from '../errors';

export interface PutItemInput {
  tableName: string;
  item: Item;
  conditionExpression?: string;
  returnValues?: 'NONE' | 'ALL_OLD';
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface PutItemOutput {
  attributes?: Item;
}

export function putItem(store: ItemStore, input: PutItemInput): PutItemOutput {
  const { tableName, item, conditionExpression, returnValues = 'NONE' } = input;
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  const schema = store.getSchema(tableName);
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];

  if (conditionExpression) {
    const existing = store.get(tableName, key) ?? {} as Item;
    if (!evaluateCondition(conditionExpression, existing, ctx)) {
      throw new ConditionalCheckFailedException();
    }
  }

  const old = store.put(tableName, item);

  return {
    attributes: returnValues === 'ALL_OLD' ? old : undefined,
  };
}
