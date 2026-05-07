import { ValidationException } from '../errors';

/**
 * Security: H-3 — Prototype-pollution defense.
 *
 * Attribute names that resolve to JavaScript prototype-mutation sinks must be
 * rejected before they are ever used as a bracket-lookup key on a plain
 * `Item` (`{}`) object. A request that places `__proto__` on the left of an
 * `=` in `applySet` would otherwise mutate `Object.prototype` for the entire
 * Node process.
 *
 * Reserved names that are always rejected, regardless of context:
 *  - `__proto__`         (re-assigns the prototype of the host object)
 *  - `constructor`       (reads/writes the function used by `new`)
 *  - `prototype`         (function-level prototype slot)
 *
 * Defensive denylist (not a JS sink today, but suspicious dunder shape that
 * DDB has no legitimate use for and that we want to keep out of our `Item`
 * key-space): any name beginning with `__`.
 *
 * Character whitelist: DDB itself documents that attribute names are arbitrary
 * UTF-8 up to 64 KB, but the names that matter for *expressions* (the only
 * place a request can directly place a name onto an item via `applySet`) flow
 * through `ExpressionAttributeNames` resolution. We intentionally keep the
 * expression-side whitelist tight: alphanumerics, `_`, `.`, `-`. This matches
 * the documented `TableName` regex and the practical character set of every
 * SDK's reserved-word workaround. Names containing other characters fall back
 * to `validateAttributeNameLoose`, which only enforces the prototype-pollution
 * denylist and the no-leading-`__` rule (used for raw `PutItem` items and
 * map-key paths so we don't break legitimate uses of `:` / `#` in stored
 * data — DDB does allow it on the wire even though clients can't reference
 * those names from expressions).
 */

const PROTO_DENYLIST = new Set(['__proto__', 'constructor', 'prototype']);

const RESERVED_MSG =
  'Invalid attribute name: must not be a reserved JavaScript identifier';

/** Tight whitelist used for names that flow through expression evaluation. */
const EXPR_NAME_RE = /^[A-Za-z0-9_.\-]+$/;

/**
 * Reject reserved JS identifiers and any leading-`__` shape. Used everywhere
 * an attacker-controlled name might land on the LHS of an object assignment.
 */
export function assertSafeAttributeName(name: unknown): asserts name is string {
  if (typeof name !== 'string' || name.length === 0) {
    throw new ValidationException('Invalid attribute name: must be a non-empty string');
  }
  if (PROTO_DENYLIST.has(name)) {
    throw new ValidationException(RESERVED_MSG);
  }
  if (name.startsWith('__')) {
    throw new ValidationException(RESERVED_MSG);
  }
}

/**
 * Stricter form for names parsed out of expression text or resolved from
 * `ExpressionAttributeNames`. Adds the DDB-shaped character whitelist.
 */
export function assertSafeExpressionName(name: unknown): asserts name is string {
  assertSafeAttributeName(name);
  if (!EXPR_NAME_RE.test(name as string)) {
    throw new ValidationException(
      `Invalid attribute name: must match [A-Za-z0-9_.\\-]+`
    );
  }
}

/**
 * Validate every entry in an `ExpressionAttributeNames` map. Both placeholder
 * keys (`#x`) and resolved values are checked: the placeholder must look like
 * `#<word>` and the *resolved* value must satisfy
 * {@link assertSafeExpressionName}. This is the choke point that stops a
 * `{ "#p": "__proto__" }` payload before any expression touches `item[#p]`.
 */
export function validateExpressionAttributeNames(
  ean: Record<string, string> | undefined,
): void {
  if (!ean) return;
  // `Object.keys` skips inherited / non-enumerable, but a hostile JSON parser
  // could in theory hand us an own `__proto__` key — explicitly walk own
  // properties via `Object.getOwnPropertyNames`.
  for (const placeholder of Object.getOwnPropertyNames(ean)) {
    if (!/^#[A-Za-z0-9_]+$/.test(placeholder)) {
      throw new ValidationException(
        `Invalid ExpressionAttributeNames placeholder: ${placeholder}`
      );
    }
    const resolved = (ean as Record<string, unknown>)[placeholder];
    assertSafeExpressionName(resolved);
  }
}

/**
 * Validate every top-level attribute name in an inbound `PutItem` body. We
 * only check the outermost keys — nested map-key pollution is impossible
 * because nested values live behind an `M` discriminator (`{ M: { ... } }`)
 * and never become bracket-lookup keys on the surrounding item object.
 */
export function validateItemAttributeNames(item: Record<string, unknown>): void {
  for (const name of Object.getOwnPropertyNames(item)) {
    assertSafeAttributeName(name);
  }
}

/**
 * Defense-in-depth assignment helper. Uses `Object.defineProperty` so that
 * even if a denylisted name slipped past validation it could not re-assign
 * `__proto__` (which has a setter on `Object.prototype`). Callers that have
 * already validated `name` via `assertSafeAttributeName` can use plain
 * bracket assignment; this helper is for paths where extra paranoia is cheap.
 */
export function safeAssign<T>(target: Record<string, T>, name: string, value: T): void {
  assertSafeAttributeName(name);
  Object.defineProperty(target, name, {
    value,
    writable: true,
    enumerable: true,
    configurable: true,
  });
}
