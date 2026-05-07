import { Item, Key, ExpressionContext } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { applyUpdateExpression } from '../expressions/update';
import { TransactionCanceledException, ConditionalCheckFailedException, ValidationException } from '../errors';
import { IdempotencyCache, getDefaultIdempotencyCache } from './idempotency';
import {
  assertSafeExpressionName,
  validateExpressionAttributeNames,
  validateItemAttributeNames,
} from '../expressions/attribute-name-validator';

// ── TransactWriteItems ────────────────────────────────────────────────────────

export interface ConditionCheckRequest {
  tableName: string;
  key: Key;
  conditionExpression: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface TransactPutRequest {
  tableName: string;
  item: Item;
  conditionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface TransactUpdateRequest {
  tableName: string;
  key: Key;
  updateExpression: string;
  conditionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export interface TransactDeleteRequest {
  tableName: string;
  key: Key;
  conditionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
}

export type TransactWriteRequest =
  | { ConditionCheck: ConditionCheckRequest }
  | { Put: TransactPutRequest }
  | { Update: TransactUpdateRequest }
  | { Delete: TransactDeleteRequest };

export interface TransactWriteItemsInput {
  /**
   * Up to 100 items.
   *
   * If `clientRequestToken` is provided and the same token has been seen within
   * the idempotency window (default 10 minutes — matches DDB), the cached
   * outcome of the first invocation is returned and the writes are NOT
   * re-applied. See `./idempotency.ts`.
   */
  transactItems: TransactWriteRequest[];
  clientRequestToken?: string;
  /** Test/DI hook: override the idempotency cache. Defaults to a process-wide singleton. */
  idempotencyCache?: IdempotencyCache;
}

export function transactWriteItems(store: ItemStore, input: TransactWriteItemsInput): void {
  if (input.clientRequestToken) {
    const cache = input.idempotencyCache ?? getDefaultIdempotencyCache();
    cache.runSync(input.clientRequestToken, () => {
      executeTransactWrite(store, input);
      return undefined;
    });
    return;
  }
  executeTransactWrite(store, input);
}

/**
 * Async variant of `transactWriteItems` that additionally coalesces concurrent
 * retries presenting the same `clientRequestToken`. Returns a Promise so that
 * overlapping invocations awaiting the same token observe a single underlying
 * apply (the in-flight Promise is shared).
 *
 * Synchronous callers should keep using `transactWriteItems`; the sync path
 * provides replay dedup but cannot coalesce truly-concurrent calls (impossible
 * in single-threaded JS without yielding). HTTP handlers handling retries
 * across the event loop should prefer this async form.
 */
export async function transactWriteItemsAsync(
  store: ItemStore,
  input: TransactWriteItemsInput
): Promise<void> {
  if (input.clientRequestToken) {
    const cache = input.idempotencyCache ?? getDefaultIdempotencyCache();
    await cache.run(input.clientRequestToken, async () => {
      executeTransactWrite(store, input);
      return undefined;
    });
    return;
  }
  executeTransactWrite(store, input);
}

function executeTransactWrite(store: ItemStore, input: TransactWriteItemsInput): void {
  const { transactItems } = input;

  // E3: TransactWriteItems max 100 items validation
  if (transactItems.length > 100) {
    throw new ValidationException(
      `Member must have length less than or equal to 100`
    );
  }

  // Phase 0 (H-3): up-front structural validation of every request — reject
  // prototype-pollution attribute names on Put items before any condition
  // evaluation can read or mutate state.
  for (const req of transactItems) {
    if ('Put' in req) {
      validateItemAttributeNames(req.Put.item as unknown as Record<string, unknown>);
    }
  }

  const cancellationReasons: Array<{ code: string; message: string }> = [];

  // Phase 1: evaluate all conditions, collect failures
  for (const req of transactItems) {
    try {
      if ('ConditionCheck' in req) {
        checkCondition(store, req.ConditionCheck);
      } else if ('Put' in req && req.Put.conditionExpression) {
        checkPutCondition(store, req.Put);
      } else if ('Update' in req && req.Update.conditionExpression) {
        checkUpdateCondition(store, req.Update);
      } else if ('Delete' in req && req.Delete.conditionExpression) {
        checkDeleteCondition(store, req.Delete);
      } else {
        cancellationReasons.push({ code: 'None', message: '' });
        continue;
      }
      cancellationReasons.push({ code: 'None', message: '' });
    } catch (e) {
      if (e instanceof ConditionalCheckFailedException) {
        cancellationReasons.push({ code: 'ConditionalCheckFailed', message: e.message });
      } else {
        throw e;
      }
    }
  }

  // If any condition failed, cancel the entire transaction
  if (cancellationReasons.some(r => r.code !== 'None')) {
    throw new TransactionCanceledException(cancellationReasons);
  }

  // Phase 2: apply all writes (all conditions passed)
  for (const req of transactItems) {
    if ('Put' in req) {
      const { tableName, item } = req.Put;
      // H-3 validation already happened in Phase 0 above.
      store.put(tableName, item);
    } else if ('Update' in req) {
      applyTransactUpdate(store, req.Update);
    } else if ('Delete' in req) {
      store.delete(req.Delete.tableName, req.Delete.key);
    }
    // ConditionCheck: no write
  }
}

function makeCtx(r: { expressionAttributeNames?: Record<string, string>; expressionAttributeValues?: Record<string, Item[string]> }): ExpressionContext {
  // H-3: validate the EAN map for every per-request context so a malicious
  // entry rejects even if the corresponding expression never references it.
  validateExpressionAttributeNames(r.expressionAttributeNames);
  return {
    expressionAttributeNames: r.expressionAttributeNames,
    expressionAttributeValues: r.expressionAttributeValues,
  };
}

function checkCondition(store: ItemStore, r: ConditionCheckRequest): void {
  const existing = store.get(r.tableName, r.key) ?? {} as Item;
  if (!evaluateCondition(r.conditionExpression, existing, makeCtx(r))) {
    throw new ConditionalCheckFailedException();
  }
}

function checkPutCondition(store: ItemStore, r: TransactPutRequest): void {
  const schema = store.getSchema(r.tableName);
  const key: Key = { [schema.hashKey.name]: r.item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = r.item[schema.sortKey.name];
  const existing = store.get(r.tableName, key) ?? {} as Item;
  if (!evaluateCondition(r.conditionExpression!, existing, makeCtx(r))) {
    throw new ConditionalCheckFailedException();
  }
}

function checkUpdateCondition(store: ItemStore, r: TransactUpdateRequest): void {
  const existing = store.get(r.tableName, r.key) ?? {} as Item;
  if (!evaluateCondition(r.conditionExpression!, existing, makeCtx(r))) {
    throw new ConditionalCheckFailedException();
  }
}

function checkDeleteCondition(store: ItemStore, r: TransactDeleteRequest): void {
  const existing = store.get(r.tableName, r.key) ?? {} as Item;
  if (!evaluateCondition(r.conditionExpression!, existing, makeCtx(r))) {
    throw new ConditionalCheckFailedException();
  }
}

function applyTransactUpdate(store: ItemStore, r: TransactUpdateRequest): void {
  const existing = store.get(r.tableName, r.key);
  const base: Item = existing ? { ...existing } : { ...r.key };
  const updated = applyUpdateExpression(r.updateExpression, base, makeCtx(r));
  const schema = store.getSchema(r.tableName);
  updated[schema.hashKey.name] = r.key[schema.hashKey.name];
  if (schema.sortKey) updated[schema.sortKey.name] = r.key[schema.sortKey.name];
  store.put(r.tableName, updated);
}

// ── TransactGetItems ──────────────────────────────────────────────────────────

export interface TransactGetRequest {
  tableName: string;
  key: Key;
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
}

export interface TransactGetItemsInput {
  /** Up to 100 items. */
  transactItems: TransactGetRequest[];
}

export interface TransactGetItemsOutput {
  /** Responses in the same order as transactItems. Missing items have item=undefined. */
  responses: Array<{ item?: Item }>;
}

export function transactGetItems(store: ItemStore, input: TransactGetItemsInput): TransactGetItemsOutput {
  // H-3: validate every request's EAN map up-front.
  for (const req of input.transactItems) {
    validateExpressionAttributeNames(req.expressionAttributeNames);
  }
  const responses = input.transactItems.map(req => {
    const item = store.get(req.tableName, req.key);
    if (!item) return { item: undefined };

    if (req.projectionExpression) {
      const ctx: ExpressionContext = { expressionAttributeNames: req.expressionAttributeNames };
      return { item: projectItem(item, req.projectionExpression, ctx) };
    }
    return { item: { ...item } };
  });

  return { responses };
}

function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  // H-3: see get-item.ts.projectItem comment.
  const result: Item = Object.create(null);
  const paths = expr.split(',').map(p => p.trim());
  for (const path of paths) {
    let resolved: string;
    if (path.startsWith('#')) {
      const ean = ctx.expressionAttributeNames;
      resolved =
        ean && Object.prototype.hasOwnProperty.call(ean, path)
          ? (ean as Record<string, string>)[path]
          : path.slice(1);
    } else {
      resolved = path;
    }
    assertSafeExpressionName(resolved);
    if (Object.prototype.hasOwnProperty.call(item, resolved)) {
      result[resolved] = item[resolved];
    }
  }
  return result;
}
