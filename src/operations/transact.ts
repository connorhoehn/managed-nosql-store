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

// -- TransactWriteItems --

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
  transactItems: TransactWriteRequest[];
  clientRequestToken?: string;
  /** Test/DI hook: override the idempotency cache. Defaults to a process-wide singleton. */
  idempotencyCache?: IdempotencyCache;
}

/**
 * L-2: ClientRequestToken format validation.
 *
 * DDB constrains the token to 1-36 printable ASCII characters
 * (`^[!-~]{1,36}$`). Rejecting malformed tokens here matches DDB's
 * ValidationException so clients catch wire-format mistakes early instead
 * of silently relying on idempotency that wouldn't apply across SDKs.
 */
const CLIENT_REQUEST_TOKEN_PATTERN = /^[!-~]{1,36}$/;

export function validateClientRequestToken(token: string): void {
  if (!CLIENT_REQUEST_TOKEN_PATTERN.test(token)) {
    throw new ValidationException(
      `ClientRequestToken must be 1-36 printable ASCII characters (got ${token.length}).`
    );
  }
}

/**
 * TransactWriteItems — atomic pre-flight, best-effort apply.
 *
 * Honest semantics (the README's older "all-or-nothing ACID" framing
 * overstated the contract — see ROADMAP.md "Honest TransactWriteItems
 * rollback semantics"):
 *
 *  1. **Phase 1 (pre-flight).** Every `ConditionExpression` on every
 *     `ConditionCheck` / `Put` / `Update` / `Delete` leg is evaluated
 *     against the current store snapshot. If *any* condition fails, the
 *     entire transaction is rolled back (no writes applied) via a
 *     `TransactionCanceledException` with per-item cancellation reasons.
 *     This is the true "all-or-nothing" guarantee.
 *
 *  2. **Phase 2 (apply).** Once every condition has passed, writes are
 *     applied synchronously in order against the in-memory store. There
 *     is **no journaled undo path**: a hypothetical mid-phase-2 throw
 *     would leave earlier writes in the transaction applied and later
 *     writes skipped.
 *
 * This is safe in practice today because phase-2 writes are synchronous
 * `Map` operations (`store.put` / `store.delete`) that do not throw
 * under normal operation. The journaled-undo follow-up — capture
 * pre-images, replay on failure — is tracked in ROADMAP.md and is the
 * route to true ACID rollback.
 */
export function transactWriteItems(store: ItemStore, input: TransactWriteItemsInput): void {
  if (input.clientRequestToken) {
    validateClientRequestToken(input.clientRequestToken);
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
 * Alias kept for backward compat with callers that explicitly used the async variant.
 */
export const transactWriteItemsAsync = transactWriteItems;

function getItemKey(req: TransactWriteRequest): { tableName: string; key: Key } | null {
  if ('ConditionCheck' in req) return { tableName: req.ConditionCheck.tableName, key: req.ConditionCheck.key };
  if ('Put' in req) return null; // Put keys are derived from schema, handled separately
  if ('Update' in req) return { tableName: req.Update.tableName, key: req.Update.key };
  if ('Delete' in req) return { tableName: req.Delete.tableName, key: req.Delete.key };
  return null;
}

function keyToString(tableName: string, key: Key): string {
  const sortedEntries = Object.entries(key).sort(([a], [b]) => a.localeCompare(b));
  return tableName + '::' + JSON.stringify(sortedEntries);
}

function computePayloadSize(transactItems: TransactWriteRequest[]): number {
  return Buffer.byteLength(JSON.stringify(transactItems), 'utf8');
}

function executeTransactWrite(store: ItemStore, input: TransactWriteItemsInput): void {
  const { transactItems } = input;

  // E3: TransactWriteItems max 100 items validation
  if (transactItems.length > 100) {
    throw new ValidationException(
      `Member must have length less than or equal to 100`
    );
  }

  // 4MB aggregate payload limit
  if (computePayloadSize(transactItems) > 4_194_304) {
    throw new ValidationException(
      'Member must have length less than or equal to 4194304'
    );
  }

  // Duplicate item check
  const seen = new Set<string>();
  for (const req of transactItems) {
    const info = getItemKey(req);
    if (info) {
      const k = keyToString(info.tableName, info.key);
      if (seen.has(k)) {
        throw new ValidationException(
          'Transaction request cannot include multiple operations on one item'
        );
      }
      seen.add(k);
    }
    if ('Put' in req) {
      // For Put, derive key from table schema
      const schema = store.getSchema(req.Put.tableName);
      const putKey: Key = { [schema.hashKey.name]: req.Put.item[schema.hashKey.name] };
      if (schema.sortKey) putKey[schema.sortKey.name] = req.Put.item[schema.sortKey.name];
      const k = keyToString(req.Put.tableName, putKey);
      if (seen.has(k)) {
        throw new ValidationException(
          'Transaction request cannot include multiple operations on one item'
        );
      }
      seen.add(k);
    }
  }

  // Phase 0 (H-3): up-front structural validation
  for (const req of transactItems) {
    if ('Put' in req) {
      validateItemAttributeNames(req.Put.item as unknown as Record<string, unknown>);
    }
  }

  const cancellationReasons: Array<{ Code: string; Message: string }> = [];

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
        cancellationReasons.push({ Code: 'None', Message: '' });
        continue;
      }
      cancellationReasons.push({ Code: 'None', Message: '' });
    } catch (e) {
      if (e instanceof ConditionalCheckFailedException) {
        cancellationReasons.push({ Code: 'ConditionalCheckFailed', Message: e.message });
      } else {
        throw e;
      }
    }
  }

  // If any condition failed, cancel the entire transaction
  if (cancellationReasons.some(r => r.Code !== 'None')) {
    throw new TransactionCanceledException(cancellationReasons);
  }

  // Phase 2: apply all writes (all conditions passed).
  //
  // No journaled undo here — see the JSDoc on `transactWriteItems` and
  // ROADMAP.md "Honest TransactWriteItems rollback semantics". Phase-2
  // writes are synchronous `Map` ops that don't throw, so a partial-apply
  // tear is not reachable under normal operation. If this loop ever grows
  // a call that *can* throw (async I/O, schema-derived validation, etc.),
  // either add an undo log or restore the pre-images explicitly.
  for (const req of transactItems) {
    if ('Put' in req) {
      const { tableName, item } = req.Put;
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

// -- TransactGetItems --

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

/**
 * Snapshot-isolation invariant (load-bearing).
 *
 * `transactGetItems` is `async` so it can `await prefetch(refs)` at the top
 * of the body — this captures every item the transaction will read into a
 * frozen `PrefetchedView` *before* the synchronous response-building loop
 * begins. Once the view is in hand, the loop is `await`-free and runs to
 * completion in one event-loop tick: no other HTTP handler can interleave
 * mid-transaction, and every response observes the store at the same
 * logical point in time.
 *
 * This is the design that lets us swap in a disk-backed tier later without
 * breaking the snapshot contract: `prefetch` can fault items in over async
 * I/O; the post-prefetch loop stays synchronous, so the snapshot reads
 * never tear regardless of how slow the backing store is.
 *
 * The regression test `test/transact-snapshot-isolation.test.ts` monkey-
 * patches `ItemStore.get` to be async and verifies that the transaction
 * still observes a consistent generation — proving the view-based read
 * path is honored even when raw `get` would tear.
 */
export async function transactGetItems(store: ItemStore, input: TransactGetItemsInput): Promise<TransactGetItemsOutput> {
  // Max 100 items validation
  if (input.transactItems.length > 100) {
    throw new ValidationException(
      'Member must have length less than or equal to 100'
    );
  }

  // 4MB aggregate payload limit
  if (Buffer.byteLength(JSON.stringify(input.transactItems), 'utf8') > 4_194_304) {
    throw new ValidationException(
      'Member must have length less than or equal to 4194304'
    );
  }

  // Duplicate item check
  const seen = new Set<string>();
  for (const req of input.transactItems) {
    const k = keyToString(req.tableName, req.key);
    if (seen.has(k)) {
      throw new ValidationException(
        'Transaction request cannot include multiple operations on one item'
      );
    }
    seen.add(k);
  }

  // H-3: validate every request's EAN map up-front.
  for (const req of input.transactItems) {
    validateExpressionAttributeNames(req.expressionAttributeNames);
  }

  // Snapshot-isolation: capture all referenced items BEFORE the read loop.
  // After this await resolves, the view is frozen — even a concurrent
  // writer landing on a microtask boundary inside the loop can't change
  // what the transaction observes.
  const view = await store.prefetch(
    input.transactItems.map(req => ({ tableName: req.tableName, key: req.key })),
  );

  const responses: Array<{ item?: Item }> = [];
  for (const req of input.transactItems) {
    const item = view.get(req.tableName, req.key);
    if (!item) {
      responses.push({ item: undefined });
      continue;
    }

    if (req.projectionExpression) {
      const ctx: ExpressionContext = { expressionAttributeNames: req.expressionAttributeNames };
      responses.push({ item: projectItem(item, req.projectionExpression, ctx) });
    } else {
      responses.push({ item: { ...item } });
    }
  }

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
