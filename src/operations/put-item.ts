import { Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { ConditionalCheckFailedException, ValidationException } from '../errors';
import {
  validateExpressionAttributeNames,
  validateItemAttributeNames,
} from '../expressions/attribute-name-validator';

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

/** Common store interface for putItem (supports both ItemStore and DurableItemStore) */
interface PutItemStore {
  getSchema(tableName: string): TableSchema;
  get(tableName: string, key: Key): Item | undefined | Promise<Item | undefined>;
  put(tableName: string, item: Item): Item | undefined | Promise<Item | undefined>;
}

export function putItem(store: ItemStore, input: PutItemInput): PutItemOutput;
export function putItem(store: PutItemStore, input: PutItemInput): PutItemOutput | Promise<PutItemOutput>;
export function putItem(store: PutItemStore, input: PutItemInput): PutItemOutput | Promise<PutItemOutput> {
  const { tableName, item, conditionExpression, returnValues = 'NONE' } = input;
  // H-3: reject prototype-pollution attribute names on the inbound item BEFORE
  // any condition evaluation or store mutation. This is the primary write
  // path that would otherwise let `Item: { "__proto__": { S: "evil" } }`
  // reach an `item['__proto__'] = …` sink in downstream code paths that
  // shallow-copy the item.
  validateItemAttributeNames(item as unknown as Record<string, unknown>);
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  function validateItemSize(): void {
    const itemSize = JSON.stringify(item).length;
    if (itemSize > 400 * 1024) {
      throw new ValidationException(
        `Item size has exceeded the maximum allowed size of 400 KB`
      );
    }
  }

  const schema = store.getSchema(tableName);
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];

  // Check if store methods return promises (DurableItemStore)
  const getResult = store.get(tableName, key);
  if (getResult && typeof (getResult as any).then === 'function') {
    // Async path for DurableItemStore
    return (async () => {
      validateItemSize();
      const existing = (await getResult) ?? {} as Item;
      if (conditionExpression) {
        if (!evaluateCondition(conditionExpression, existing, ctx)) {
          throw new ConditionalCheckFailedException();
        }
      }
      const old = await store.put(tableName, item);
      return { attributes: returnValues === 'ALL_OLD' ? old : undefined };
    })();
  }

  // Sync path for ItemStore - E1: Item size validation (400KB limit)
  validateItemSize();

  if (conditionExpression) {
    const existing = (getResult as Item | undefined) ?? {} as Item;
    if (!evaluateCondition(conditionExpression, existing, ctx)) {
      throw new ConditionalCheckFailedException();
    }
  }

  const old = store.put(tableName, item) as Item | undefined;
  return { attributes: returnValues === 'ALL_OLD' ? old : undefined };
}
