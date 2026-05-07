/**
 * Item collection size limit enforcement for tables with Local Secondary Indexes.
 *
 * DynamoDB enforces a 10 GB limit per partition key value (all items sharing the
 * same hash key) on tables with LSIs.
 */
import { Item, AttributeValue } from '../types';
import { ItemStore } from '../store/ItemStore';
import { ItemCollectionSizeLimitExceededException } from '../errors';

/** 10 GB in bytes */
const ITEM_COLLECTION_SIZE_LIMIT = 10 * 1024 * 1024 * 1024;

/**
 * Check whether writing an item would exceed the 10 GB item collection size limit.
 * Only applies to tables with Local Secondary Indexes.
 *
 * This check runs AFTER the write has been applied to the store, so it includes
 * the newly written item in the collection size calculation.
 */
export function checkItemCollectionSize(store: ItemStore, tableName: string, item: Item): void {
  const schema = store.getSchema(tableName);

  // Only enforce for tables with LSIs
  if (!schema.lsis || schema.lsis.length === 0) return;

  const hashKeyValue = item[schema.hashKey.name];
  if (!hashKeyValue) return;

  // Get all items with the same hash key
  const items = store.getItemsByHashKey(tableName, hashKeyValue);

  // Calculate total size
  let totalSize = 0;
  for (const collectionItem of items) {
    totalSize += JSON.stringify(collectionItem).length;
    // Early exit if we're already over the limit
    if (totalSize > ITEM_COLLECTION_SIZE_LIMIT) {
      throw new ItemCollectionSizeLimitExceededException();
    }
  }
}
