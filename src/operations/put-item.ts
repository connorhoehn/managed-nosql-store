import { Item, Key, ExpressionContext } from '../types';
import { DurableItemStore } from '../store/DurableItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ConditionalCheckFailedException, ValidationException } from '../errors';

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

export async function putItem(store: DurableItemStore, input: PutItemInput): Promise<PutItemOutput> {
  const { tableName, item, conditionExpression, returnValues = 'NONE' } = input;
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
    const existing = await store.get(tableName, key) ?? {} as Item;
    if (!evaluateCondition(conditionExpression, existing, ctx)) {
      throw new ConditionalCheckFailedException();
    }
  }

  const old = await store.put(tableName, item);

  return {
    attributes: returnValues === 'ALL_OLD' ? old : undefined,
  };
}
