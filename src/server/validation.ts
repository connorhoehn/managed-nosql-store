/**
 * Handler-boundary input validation for DDB wire-protocol requests.
 *
 * These functions are invoked at the top of each operation handler in
 * `handlers.ts` BEFORE the body is forwarded into `operations/*`. The goal is
 * to convert malformed requests into a 400 `ValidationException` (which the
 * AWS SDK treats as terminal) rather than letting them slip through into the
 * operation layer where a missing field becomes a `TypeError` and surfaces as
 * a 500 `InternalServerError` (which the SDK retries — storming the server).
 *
 * Authoritative DDB constraints sourced from:
 *   - DDB API Reference (CreateTable / PutItem / Query / Scan / GetRecords)
 *   - Audit `docs/audits/2026-05-06-security-input-validation.md` (H-5, M-6)
 *   - Parity assessment `docs/parity-assessment-2026-05-06.md`
 *
 * All functions throw `ValidationException` on failure; `mapError` in
 * `handlers.ts` already maps that to 400 with `__type: "ValidationException"`.
 */
import { ValidationException } from '../errors';
import { normalizeNumber } from '../expressions/decimal';

/**
 * DDB documented `TableName` regex: `[a-zA-Z0-9_.-]{3,255}`.
 * (See AWS DynamoDB API Reference, CreateTable.TableName.)
 */
const TABLE_NAME_REGEX = /^[a-zA-Z0-9_.-]{3,255}$/;

/**
 * DDB documented expression length cap: 4 KB per expression string.
 * (See AWS DynamoDB Developer Guide, "Expression Limits".)
 */
const MAX_EXPRESSION_BYTES = 4 * 1024;

/** Allowed AttributeValue type tags from `src/types.ts`. */
const VALID_AV_TAGS = new Set(['S', 'N', 'B', 'BOOL', 'NULL', 'L', 'M', 'SS', 'NS', 'BS']);

/**
 * Validates the `TableName` field is a non-empty string matching DDB's regex.
 *
 * Rejects: `undefined`, `null`, non-string types, empty string, strings
 * shorter than 3 / longer than 255 chars, and strings containing characters
 * outside `[a-zA-Z0-9_.-]`.
 */
export function validateTableName(name: unknown): asserts name is string {
  if (typeof name !== 'string') {
    throw new ValidationException(
      `TableName must be a string; got ${name === null ? 'null' : typeof name}`,
    );
  }
  if (!TABLE_NAME_REGEX.test(name)) {
    throw new ValidationException(
      `TableName "${name}" failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]{3,255}`,
    );
  }
}

/**
 * Validates the `KeySchema` array used by `CreateTable` / GSI definitions.
 *
 * DDB requires:
 *   - non-empty array of 1 (HASH-only) or 2 (HASH + RANGE) entries
 *   - exactly one HASH entry
 *   - at most one RANGE entry
 *   - each entry has string `AttributeName` and `KeyType` ∈ {HASH, RANGE}
 */
export function validateKeySchema(keySchema: unknown, context = 'KeySchema'): void {
  if (!Array.isArray(keySchema)) {
    throw new ValidationException(`${context} must be an array`);
  }
  if (keySchema.length === 0) {
    throw new ValidationException(`${context} must not be empty`);
  }
  if (keySchema.length > 2) {
    throw new ValidationException(
      `${context} must contain 1 (HASH only) or 2 (HASH + RANGE) entries; got ${keySchema.length}`,
    );
  }
  let hashCount = 0;
  let rangeCount = 0;
  for (const entry of keySchema) {
    if (!entry || typeof entry !== 'object') {
      throw new ValidationException(`${context} entries must be objects`);
    }
    const e = entry as Record<string, unknown>;
    if (typeof e.AttributeName !== 'string' || e.AttributeName.length === 0) {
      throw new ValidationException(`${context} entry missing or invalid AttributeName`);
    }
    if (e.KeyType !== 'HASH' && e.KeyType !== 'RANGE') {
      throw new ValidationException(
        `${context} entry KeyType must be HASH or RANGE; got ${JSON.stringify(e.KeyType)}`,
      );
    }
    if (e.KeyType === 'HASH') hashCount++;
    if (e.KeyType === 'RANGE') rangeCount++;
  }
  if (hashCount !== 1) {
    throw new ValidationException(`${context} must contain exactly one HASH key (got ${hashCount})`);
  }
  if (rangeCount > 1) {
    throw new ValidationException(`${context} cannot contain more than one RANGE key`);
  }
}

/**
 * Validates `Limit` is a positive integer. Used by Query / Scan / GetRecords.
 *
 * Rejects: non-numbers, NaN, negative, zero, non-integer (e.g. 1.5),
 * `Infinity`, and (when `max` is supplied) values exceeding `max`.
 *
 * `undefined` is allowed — it means "no limit" (or the operation's default).
 */
export function validateLimit(limit: unknown, max?: number): void {
  if (limit === undefined) return;
  if (typeof limit !== 'number' || !Number.isFinite(limit) || !Number.isInteger(limit)) {
    throw new ValidationException(
      `Limit must be a positive integer; got ${typeof limit === 'number' ? String(limit) : typeof limit}`,
    );
  }
  if (limit < 1) {
    throw new ValidationException(
      `Limit must have value greater than or equal to 1; got ${limit}`,
    );
  }
  if (max !== undefined && limit > max) {
    throw new ValidationException(`Limit must be between 1 and ${max}; got ${limit}`);
  }
}

/**
 * Validates an AttributeValue has exactly one of the allowed type tags
 * (`S | N | B | BOOL | NULL | L | M | SS | NS | BS`) and that the inner shape
 * matches that tag. Recurses into `M` / `L`. Numbers are rewritten in place to
 * their canonical spelling (see `normalizeNumber`).
 */
export function validateAttributeValueShape(av: unknown, path = 'value'): void {
  if (av === null || typeof av !== 'object' || Array.isArray(av)) {
    throw new ValidationException(`${path} must be an AttributeValue object`);
  }
  const keys = Object.keys(av as Record<string, unknown>);
  if (keys.length !== 1) {
    throw new ValidationException(
      `${path} must contain exactly one type tag from {S,N,B,BOOL,NULL,L,M,SS,NS,BS}; got ${keys.length} keys (${keys.join(',')})`,
    );
  }
  const tag = keys[0];
  if (!VALID_AV_TAGS.has(tag)) {
    throw new ValidationException(
      `${path} has invalid AttributeValue tag "${tag}"; must be one of S,N,B,BOOL,NULL,L,M,SS,NS,BS`,
    );
  }
  const v = (av as Record<string, unknown>)[tag];
  switch (tag) {
    case 'S':
      if (typeof v !== 'string') throw new ValidationException(`${path}.S must be a string`);
      break;
    case 'N':
      if (typeof v !== 'string') throw new ValidationException(`${path}.N must be a string`);
      // Rewritten in place: 1.0, 01 and 1e0 are the same number, so every
      // later step (key identity above all) must see one spelling of it.
      (av as { N: string }).N = normalizeNumber(v);
      break;
    case 'B':
      // On the wire DDB sends B as base64 string; in-process tests pass Uint8Array.
      if (typeof v !== 'string' && !(v instanceof Uint8Array)) {
        throw new ValidationException(`${path}.B must be a base64 string or Uint8Array`);
      }
      break;
    case 'BOOL':
      if (typeof v !== 'boolean') throw new ValidationException(`${path}.BOOL must be boolean`);
      break;
    case 'NULL':
      if (v !== true) throw new ValidationException(`${path}.NULL must be true`);
      break;
    case 'SS':
      if (!Array.isArray(v) || !v.every(s => typeof s === 'string')) {
        throw new ValidationException(`${path}.SS must be an array of strings`);
      }
      if ((v as unknown[]).length === 0) {
        throw new ValidationException('An String Set may not be empty');
      }
      break;
    case 'NS':
      if (!Array.isArray(v) || !v.every(s => typeof s === 'string')) {
        throw new ValidationException(`${path}.NS must be an array of numeric strings`);
      }
      if ((v as unknown[]).length === 0) {
        throw new ValidationException('An Number Set may not be empty');
      }
      (av as { NS: string[] }).NS = (v as string[]).map(normalizeNumber);
      break;
    case 'BS':
      if (!Array.isArray(v)) {
        throw new ValidationException(`${path}.BS must be an array`);
      }
      if ((v as unknown[]).length === 0) {
        throw new ValidationException('An Binary Set may not be empty');
      }
      break;
    case 'L':
      if (!Array.isArray(v)) throw new ValidationException(`${path}.L must be an array`);
      v.forEach((el, i) => validateAttributeValueShape(el, `${path}.L[${i}]`));
      break;
    case 'M':
      if (!v || typeof v !== 'object' || Array.isArray(v)) {
        throw new ValidationException(`${path}.M must be an object`);
      }
      for (const [k, mv] of Object.entries(v as Record<string, unknown>)) {
        validateAttributeValueShape(mv, `${path}.M.${k}`);
      }
      break;
  }
}

/**
 * Validates an `Item` (PutItem) or `Key` (Get/Update/Delete/...) is an object
 * with at least one attribute and each value has a valid AttributeValue shape.
 */
export function validateItemShape(item: unknown, fieldName: 'Item' | 'Key'): void {
  if (!item || typeof item !== 'object' || Array.isArray(item)) {
    throw new ValidationException(`${fieldName} must be an object with at least one attribute`);
  }
  const entries = Object.entries(item as Record<string, unknown>);
  if (entries.length === 0) {
    throw new ValidationException(`${fieldName} must contain at least one attribute`);
  }
  for (const [name, av] of entries) {
    validateAttributeValueShape(av, `${fieldName}.${name}`);
  }
}

/**
 * Validates a DDB expression string is within the documented 4 KB byte cap.
 *
 * `undefined` is allowed (the expression is optional). Empty string is
 * rejected — DDB rejects "" with `ValidationException: Invalid
 * <X>Expression: The expression cannot be empty`.
 */
export function validateExpressionLength(
  expr: unknown,
  fieldName:
    | 'ConditionExpression'
    | 'FilterExpression'
    | 'KeyConditionExpression'
    | 'UpdateExpression'
    | 'ProjectionExpression',
): void {
  if (expr === undefined || expr === null) return;
  if (typeof expr !== 'string') {
    throw new ValidationException(`${fieldName} must be a string`);
  }
  if (expr.length === 0) {
    throw new ValidationException(`Invalid ${fieldName}: The expression cannot be empty`);
  }
  // Use byte length, not character length — DDB caps the wire bytes at 4 KB.
  const byteLen = Buffer.byteLength(expr, 'utf8');
  if (byteLen > MAX_EXPRESSION_BYTES) {
    throw new ValidationException(
      `${fieldName} length (${byteLen} bytes) exceeds the maximum allowed of ${MAX_EXPRESSION_BYTES} bytes`,
    );
  }
}

/**
 * Validates `ExpressionAttributeNames` is an object whose keys begin with `#`.
 * DDB rejects keys not starting with `#` with `ValidationException:
 * ExpressionAttributeNames contains invalid key: Syntax error; key: <k>`.
 */
export function validateExpressionAttributeNames(eaNames: unknown): void {
  if (eaNames === undefined || eaNames === null) return;
  if (typeof eaNames !== 'object' || Array.isArray(eaNames)) {
    throw new ValidationException('ExpressionAttributeNames must be an object');
  }
  for (const [k, v] of Object.entries(eaNames as Record<string, unknown>)) {
    if (!k.startsWith('#')) {
      throw new ValidationException(
        `ExpressionAttributeNames contains invalid key: Syntax error; key: "${k}" must start with "#"`,
      );
    }
    if (typeof v !== 'string') {
      throw new ValidationException(
        `ExpressionAttributeNames["${k}"] must be a string`,
      );
    }
  }
}

/**
 * H-4 — Cheap pre-validate pass on raw JSON body BEFORE handing to JSON.parse.
 *
 * Native `JSON.parse` is implemented as recursive descent in V8 and accepts
 * arbitrarily deep nesting. A 50K-deep `{"a":{"a":{"a":...}}}` pins the parser
 * via a `RangeError`, and a 10M-key flat object is silently expanded into a
 * massive Map allocation. Combined with the 16 MB body cap, both shapes can
 * stall the event loop for seconds.
 *
 * We elected the cheap pre-scan option (option B from the audit) over a
 * streaming parser (e.g. `stream-json`) for three reasons:
 *
 *   1. Zero new dependencies — keeps the supply-chain surface unchanged.
 *   2. Single-pass O(n) over the raw string, with early-exit on first overflow.
 *      Faster than the parse it replaces in the failure path; ~5–10% slower
 *      than parse alone on the success path.
 *   3. The DDB AttributeValue grammar caps practical depth at ~32 levels
 *      (one per nested `M` / `L`); the body-shape grammar (Item, Key,
 *      RequestItems) adds at most ~6 wrapper levels. A cap of 256 leaves
 *      generous headroom for legitimate clients while pinning the worst
 *      attacker to a small constant.
 *
 * The scanner is JSON-string aware (handles `"`, escapes) so `{"a":"{{{{{{"}`
 * does not falsely register depth.
 */
const DEFAULT_MAX_JSON_DEPTH = 256;
const DEFAULT_MAX_JSON_KEYS = 1_000_000;

export interface JsonDepthOptions {
  maxDepth?: number;
  maxKeys?: number;
}

export function assertJsonDepthAndKeys(raw: string, opts: JsonDepthOptions = {}): void {
  const maxDepth = opts.maxDepth ?? DEFAULT_MAX_JSON_DEPTH;
  const maxKeys = opts.maxKeys ?? DEFAULT_MAX_JSON_KEYS;
  let depth = 0;
  let keys = 0;
  let inString = false;
  let escape = false;
  for (let i = 0; i < raw.length; i++) {
    const c = raw.charCodeAt(i);
    if (inString) {
      if (escape) { escape = false; continue; }
      if (c === 0x5c /* \ */) { escape = true; continue; }
      if (c === 0x22 /* " */) { inString = false; }
      continue;
    }
    if (c === 0x22 /* " */) { inString = true; continue; }
    if (c === 0x7b /* { */ || c === 0x5b /* [ */) {
      depth++;
      if (depth > maxDepth) {
        throw new ValidationException(
          `Request JSON nesting exceeds maximum depth of ${maxDepth} levels`,
        );
      }
    } else if (c === 0x7d /* } */ || c === 0x5d /* ] */) {
      depth--;
    } else if (c === 0x3a /* : */) {
      // Each `:` outside a string roughly corresponds to one key in an object.
      // (`true`/`false`/`null` and arrays don't trigger this; objects do.)
      keys++;
      if (keys > maxKeys) {
        throw new ValidationException(
          `Request JSON contains too many keys (limit: ${maxKeys})`,
        );
      }
    }
  }
}

/**
 * Validates `ExpressionAttributeValues` is an object whose keys begin with `:`
 * and whose values have valid AttributeValue shape.
 */
export function validateExpressionAttributeValues(eaValues: unknown): void {
  if (eaValues === undefined || eaValues === null) return;
  if (typeof eaValues !== 'object' || Array.isArray(eaValues)) {
    throw new ValidationException('ExpressionAttributeValues must be an object');
  }
  for (const [k, v] of Object.entries(eaValues as Record<string, unknown>)) {
    if (!k.startsWith(':')) {
      throw new ValidationException(
        `ExpressionAttributeValues contains invalid key: Syntax error; key: "${k}" must start with ":"`,
      );
    }
    validateAttributeValueShape(v, `ExpressionAttributeValues["${k}"]`);
  }
}
