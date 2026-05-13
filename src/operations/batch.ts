import { Item, Key } from '../types';
import { ItemStore } from '../store/ItemStore';
import { getItem } from './get-item';
import { putItem } from './put-item';
import { deleteItem } from './delete-item';
import { ValidationException, ProvisionedThroughputExceededException } from '../errors';

// -- BatchGetItem --

export interface BatchGetRequestTable {
  keys: Key[];
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
}

export interface BatchGetItemInput {
  requestItems: Record<string, BatchGetRequestTable>;
}

export interface BatchGetItemOutput {
  responses: Record<string, Item[]>;
  /** Keys that could not be fetched due to capacity constraints (always empty in local mode). */
  unprocessedKeys: Record<string, BatchGetRequestTable>;
}

export async function batchGetItem(store: ItemStore, input: BatchGetItemInput): Promise<BatchGetItemOutput> {
  // E2: BatchGetItem max 100 keys validation
  let totalKeys = 0;
  for (const req of Object.values(input.requestItems)) {
    totalKeys += req.keys.length;
  }
  if (totalKeys > 100) {
    throw new ValidationException(
      `Too many items requested for the BatchGetItem call. Maximum: 100`
    );
  }

  const responses: Record<string, Item[]> = {};

  for (const [tableName, req] of Object.entries(input.requestItems)) {
    const items: Item[] = [];
    for (const key of req.keys) {
      const out = await getItem(store, {
        tableName,
        key,
        projectionExpression: req.projectionExpression,
        expressionAttributeNames: req.expressionAttributeNames,
      });
      if (out.item) items.push(out.item);
    }
    responses[tableName] = items;
  }

  return { responses, unprocessedKeys: {} };
}

// -- BatchWriteItem --

export interface PutRequest { item: Item }
export interface DeleteRequest { key: Key }
export type WriteRequest = { PutRequest: PutRequest } | { DeleteRequest: DeleteRequest };

export interface BatchWriteItemInput {
  /** Up to 25 write requests total across all tables. */
  requestItems: Record<string, WriteRequest[]>;
}

export interface BatchWriteItemOutput {
  /** Requests that were not processed due to capacity throttling. */
  unprocessedItems: Record<string, WriteRequest[]>;
}

/**
 * Optional per-item capacity checker. Called before each write is executed.
 * If it throws ProvisionedThroughputExceededException, the item (and all
 * remaining items for that table) are returned in unprocessedItems.
 */
export type WriteCapacityChecker = (tableName: string, request: WriteRequest) => void;

export function batchWriteItem(
  store: ItemStore,
  input: BatchWriteItemInput,
  capacityChecker?: WriteCapacityChecker,
): BatchWriteItemOutput {
  // E2: BatchWriteItem max 25 items validation
  let totalRequests = 0;
  for (const requests of Object.values(input.requestItems)) {
    totalRequests += requests.length;
  }
  if (totalRequests > 25) {
    throw new ValidationException(
      `Too many items requested for the BatchWriteItem call. Maximum: 25`
    );
  }

  const unprocessedItems: Record<string, WriteRequest[]> = {};

  for (const [tableName, requests] of Object.entries(input.requestItems)) {
    let throttled = false;

    for (let i = 0; i < requests.length; i++) {
      const req = requests[i];

      // Once throttled, all remaining items for this table go to unprocessed
      if (throttled) {
        if (!unprocessedItems[tableName]) unprocessedItems[tableName] = [];
        unprocessedItems[tableName].push(req);
        continue;
      }

      // Check capacity before executing the write
      if (capacityChecker) {
        try {
          capacityChecker(tableName, req);
        } catch (err) {
          if (err instanceof ProvisionedThroughputExceededException) {
            // This item and all remaining items go to unprocessed
            throttled = true;
            if (!unprocessedItems[tableName]) unprocessedItems[tableName] = [];
            unprocessedItems[tableName].push(req);
            continue;
          }
          // Non-throttle errors are genuine — re-throw
          throw err;
        }
      }

      // Execute the write
      if ('PutRequest' in req) {
        putItem(store, { tableName, item: req.PutRequest.item });
      } else {
        deleteItem(store, { tableName, key: req.DeleteRequest.key });
      }
    }
  }

  return { unprocessedItems };
}
