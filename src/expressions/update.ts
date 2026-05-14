import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';
import { assertSafeExpressionName } from './attribute-name-validator';

// ---------------------------------------------------------------------------
// Document-path tokenizer
// ---------------------------------------------------------------------------

export type PathToken =
  | { kind: 'attr'; name: string }
  | { kind: 'index'; idx: number };

/**
 * Tokenize a raw DynamoDB document-path expression into an ordered sequence
 * of PathTokens. Supports:
 *   - `.`-separated attribute names  (e.g. `address.city`)
 *   - `[n]` list-index selectors     (e.g. `tags[0]`)
 *   - `#placeholder` names           (resolved against `expressionAttributeNames`)
 *   - Any combination thereof        (e.g. `#a[0].#b[2]`)
 *
 * Validates each resolved name via assertSafeExpressionName.
 * Throws ValidationException on malformed input (trailing `.`, mismatched
 * brackets, non-numeric indices, etc.).
 */
export function parseDocumentPath(raw: string, ctx: ExpressionContext): PathToken[] {
  const tokens: PathToken[] = [];
  const s = raw.trim();
  let i = 0;

  // Helper: resolve a raw name segment (possibly starting with '#')
  function resolveSegment(seg: string): string {
    const name = resolveName(seg, ctx);
    return name;
  }

  // Consume one attribute-name segment starting at position i.
  // A segment is a sequence of [A-Za-z0-9_#] characters (the '#' prefix for
  // ExpressionAttributeNames placeholders is included as the first character).
  function consumeAttrSegment(): void {
    if (i >= s.length) {
      throw new ValidationException(`Invalid document path (empty segment): ${raw}`);
    }
    let j = i;
    // First char can be '#' for placeholder, or alpha/underscore
    if (s[j] === '#') {
      j++; // skip '#'
      while (j < s.length && /[\w]/.test(s[j])) j++;
    } else if (/[A-Za-z_]/.test(s[j])) {
      while (j < s.length && /[\w]/.test(s[j])) j++;
    } else {
      throw new ValidationException(`Invalid document path (unexpected char '${s[j]}'): ${raw}`);
    }
    const seg = s.slice(i, j);
    i = j;
    tokens.push({ kind: 'attr', name: resolveSegment(seg) });

    // After a name segment, consume any immediately-following index selectors
    while (i < s.length && s[i] === '[') {
      consumeIndexSelector();
    }
  }

  // Consume a `[n]` index selector starting at position i (which must be '[').
  function consumeIndexSelector(): void {
    i++; // skip '['
    let j = i;
    while (j < s.length && s[j] !== ']') j++;
    if (j >= s.length) {
      throw new ValidationException(`Invalid document path (unmatched '['): ${raw}`);
    }
    const idxStr = s.slice(i, j).trim();
    if (!/^\d+$/.test(idxStr)) {
      throw new ValidationException(`Invalid document path (non-numeric index '${idxStr}'): ${raw}`);
    }
    const idx = parseInt(idxStr, 10);
    i = j + 1; // skip ']'
    tokens.push({ kind: 'index', idx });

    // Allow more index selectors immediately after
    while (i < s.length && s[i] === '[') {
      consumeIndexSelector();
    }
  }

  if (s.length === 0) {
    throw new ValidationException(`Invalid document path (empty): ${raw}`);
  }

  // Parse the first segment
  consumeAttrSegment();

  // Parse remaining segments separated by '.'
  while (i < s.length) {
    if (s[i] !== '.') {
      throw new ValidationException(`Invalid document path (unexpected char '${s[i]}' at position ${i}): ${raw}`);
    }
    i++; // skip '.'
    if (i >= s.length) {
      throw new ValidationException(`Invalid document path (trailing '.'): ${raw}`);
    }
    consumeAttrSegment();
  }

  if (tokens.length === 0) {
    throw new ValidationException(`Invalid document path (no tokens): ${raw}`);
  }

  return tokens;
}

// ---------------------------------------------------------------------------
// Document-path navigator
// ---------------------------------------------------------------------------

type Container = Record<string, AttributeValue> | AttributeValue[];

/**
 * Walk `path` tokens from the item root. Returns the parent container and the
 * last key (string for map entries, number for list indices) so that callers
 * can read, write, or delete the leaf.
 *
 * @param create  When true, create missing intermediate Maps (`{M:{}}`) along
 *                the path. When false, return `parent: undefined` if any
 *                intermediate is missing or has the wrong type.
 */
export function navigatePath(
  item: Item,
  path: PathToken[],
  opts: { create?: boolean },
): { parent: Container | undefined; lastKey: string | number } {
  const create = opts.create ?? false;

  if (path.length === 0) {
    throw new ValidationException('navigatePath called with empty path');
  }

  // The root container is the item itself (a Record<string, AttributeValue>)
  let parent: Container = item;
  // The "current key" in `parent` points to the current node as we descend.
  // We start with the first token's key and advance one step behind — i.e. we
  // keep track of (parent, key) so the caller can do parent[key] = ...

  // We iterate through all tokens *except the last*; for each intermediate
  // token we navigate into the child, optionally creating it.
  for (let i = 0; i < path.length - 1; i++) {
    const tok = path[i];
    let child: AttributeValue | undefined;

    if (tok.kind === 'attr') {
      if (!Array.isArray(parent)) {
        const rec = parent as Record<string, AttributeValue>;
        child = rec[tok.name];
        if (child === undefined) {
          if (!create) return { parent: undefined, lastKey: '' };
          // Create a new map
          const newMap: AttributeValue = { M: {} };
          rec[tok.name] = newMap;
          child = newMap;
        }
      } else {
        // Trying to do attr access on a list — not valid
        if (!create) return { parent: undefined, lastKey: '' };
        throw new ValidationException(
          `Document path navigates into a list with attribute name '${tok.name}'`
        );
      }
    } else {
      // index token
      if (!Array.isArray(parent)) {
        // parent could be an AttributeValue with L
        // But navigatePath works at the AttributeValue level for intermediate
        // nodes. At root level parent is Item (Record). So we need to look
        // at the child as an AttributeValue and descend into its L.
        // This case means the previous token should have moved us into an L.
        // If parent is not an array here, that's an error.
        if (!create) return { parent: undefined, lastKey: '' };
        throw new ValidationException(
          `Document path uses list index [${tok.idx}] on a non-list value`
        );
      }
      const arr = parent as AttributeValue[];
      child = arr[tok.idx];
      if (child === undefined) {
        if (!create) return { parent: undefined, lastKey: '' };
        // AWS: extend with NULLs
        while (arr.length <= tok.idx) arr.push({ NULL: true });
        child = arr[tok.idx];
        if (child === undefined) {
          const newMap: AttributeValue = { M: {} };
          arr[tok.idx] = newMap;
          child = newMap;
        }
      }
    }

    // Descend into child — unwrap M or L
    if ('M' in (child as AttributeValue)) {
      parent = (child as { M: Record<string, AttributeValue> }).M;
    } else if ('L' in (child as AttributeValue)) {
      parent = (child as { L: AttributeValue[] }).L;
    } else {
      // Intermediate node is a scalar — can't navigate further
      if (!create) return { parent: undefined, lastKey: '' };
      throw new ValidationException(
        `Document path tries to navigate through a scalar (non-map, non-list) value`
      );
    }
  }

  // Now return (parent, lastKey) for the final token
  const last = path[path.length - 1];
  if (last.kind === 'attr') {
    if (Array.isArray(parent)) {
      throw new ValidationException(
        `Document path uses attribute name '${last.name}' on a list`
      );
    }
    return { parent, lastKey: last.name };
  } else {
    if (!Array.isArray(parent)) {
      // parent is a map Record — we need to get the L from a value if it's a list
      // This shouldn't happen in normal flow since we unwrap L above, but be defensive
      if (!create) return { parent: undefined, lastKey: 0 };
      throw new ValidationException(
        `Document path uses list index [${last.idx}] on a non-list value`
      );
    }
    return { parent, lastKey: last.idx };
  }
}

/**
 * H-2 — Recursive call cap for nested function calls inside SET clauses.
 *
 * `resolveSetValue` recurses through `resolveOperand` for nested
 * `if_not_exists(if_not_exists(...))` / `list_append(list_append(...))`
 * payloads. Without a bound, deeply-nested expressions can blow the V8 stack
 * and surface as a 500. Cap recursion at 100 levels (DDB documents 100-level
 * nesting limits on attribute paths).
 */
const DEFAULT_MAX_SET_DEPTH = 100;

export class UpdateParserDepthExceededError extends ValidationException {
  constructor(maxDepth: number) {
    super(`UpdateExpression nesting exceeds maximum depth of ${maxDepth} levels`);
  }
}

function resolveName(name: string, ctx: ExpressionContext): string {
  // H-3: validate any name that will be used as a bracket-lookup key on the
  // item — including names we resolve through ExpressionAttributeNames.
  let resolved: string;
  if (name.startsWith('#')) {
    const ean = ctx.expressionAttributeNames;
    const hit =
      ean && Object.prototype.hasOwnProperty.call(ean, name)
        ? (ean as Record<string, string>)[name]
        : undefined;
    resolved = hit ?? name.slice(1);
  } else {
    resolved = name;
  }
  assertSafeExpressionName(resolved);
  return resolved;
}

function resolveValue(placeholder: string, ctx: ExpressionContext): AttributeValue {
  const v = ctx.expressionAttributeValues?.[placeholder];
  if (v === undefined) throw new ValidationException(`Unresolved placeholder: ${placeholder}`);
  return v;
}

function isNumberAttr(v: AttributeValue | undefined): v is { N: string } {
  return !!v && typeof v === 'object' && 'N' in v;
}

/**
 * String-based decimal arithmetic for DynamoDB number precision (38 significant digits).
 * No floating point involved — avoids precision loss beyond 2^53.
 */
function parseDecimal(s: string): { negative: boolean; intPart: string; fracPart: string } {
  s = s.trim();
  let negative = false;
  if (s.startsWith('-')) { negative = true; s = s.slice(1); }
  else if (s.startsWith('+')) { s = s.slice(1); }
  let [intPart, fracPart] = s.split('.');
  intPart = (intPart || '0').replace(/^0+/, '') || '0';
  fracPart = (fracPart || '').replace(/0+$/, '');
  return { negative, intPart, fracPart };
}

function normalizeDecimalStr(negative: boolean, intPart: string, fracPart: string): string {
  const isZero = intPart === '0' && fracPart === '';
  const sign = negative && !isZero ? '-' : '';
  return fracPart ? `${sign}${intPart}.${fracPart}` : `${sign}${intPart}`;
}

/**
 * Add two non-negative decimal digit strings (without sign).
 * Operands are already aligned to same fractional length.
 */
function addUnsigned(aInt: string, aFrac: string, bInt: string, bFrac: string): { intPart: string; fracPart: string } {
  const fracLen = Math.max(aFrac.length, bFrac.length);
  const af = aFrac.padEnd(fracLen, '0');
  const bf = bFrac.padEnd(fracLen, '0');
  const intLen = Math.max(aInt.length, bInt.length);
  const ai = aInt.padStart(intLen, '0');
  const bi = bInt.padStart(intLen, '0');
  // Combine digits: integer + fractional as one string
  const aDigits = ai + af;
  const bDigits = bi + bf;
  const result: number[] = [];
  let carry = 0;
  for (let i = aDigits.length - 1; i >= 0; i--) {
    const sum = Number(aDigits[i]) + Number(bDigits[i]) + carry;
    result.push(sum % 10);
    carry = Math.floor(sum / 10);
  }
  if (carry) result.push(carry);
  result.reverse();
  const full = result.join('');
  let intResult = full.slice(0, full.length - fracLen) || '0';
  let fracResult = fracLen > 0 ? full.slice(full.length - fracLen) : '';
  intResult = intResult.replace(/^0+/, '') || '0';
  fracResult = fracResult.replace(/0+$/, '');
  return { intPart: intResult, fracPart: fracResult };
}

/**
 * Subtract b from a where a >= b (both non-negative).
 */
function subtractUnsigned(aInt: string, aFrac: string, bInt: string, bFrac: string): { intPart: string; fracPart: string } {
  const fracLen = Math.max(aFrac.length, bFrac.length);
  const af = aFrac.padEnd(fracLen, '0');
  const bf = bFrac.padEnd(fracLen, '0');
  const intLen = Math.max(aInt.length, bInt.length);
  const ai = aInt.padStart(intLen, '0');
  const bi = bInt.padStart(intLen, '0');
  const aDigits = ai + af;
  const bDigits = bi + bf;
  const result: number[] = [];
  let borrow = 0;
  for (let i = aDigits.length - 1; i >= 0; i--) {
    let diff = Number(aDigits[i]) - Number(bDigits[i]) - borrow;
    if (diff < 0) { diff += 10; borrow = 1; } else { borrow = 0; }
    result.push(diff);
  }
  result.reverse();
  const full = result.join('');
  let intResult = full.slice(0, full.length - fracLen) || '0';
  let fracResult = fracLen > 0 ? full.slice(full.length - fracLen) : '';
  intResult = intResult.replace(/^0+/, '') || '0';
  fracResult = fracResult.replace(/0+$/, '');
  return { intPart: intResult, fracPart: fracResult };
}

/**
 * Compare magnitudes of two non-negative decimals. Returns -1, 0, or 1.
 */
function compareMagnitude(aInt: string, aFrac: string, bInt: string, bFrac: string): number {
  if (aInt.length !== bInt.length) return aInt.length < bInt.length ? -1 : 1;
  if (aInt !== bInt) return aInt < bInt ? -1 : 1;
  const maxFrac = Math.max(aFrac.length, bFrac.length);
  const af = aFrac.padEnd(maxFrac, '0');
  const bf = bFrac.padEnd(maxFrac, '0');
  if (af < bf) return -1;
  if (af > bf) return 1;
  return 0;
}

function decimalAdd(aStr: string, bStr: string): string {
  const a = parseDecimal(aStr);
  const b = parseDecimal(bStr);

  if (a.negative === b.negative) {
    // Same sign: add magnitudes, keep sign
    const { intPart, fracPart } = addUnsigned(a.intPart, a.fracPart, b.intPart, b.fracPart);
    return normalizeDecimalStr(a.negative, intPart, fracPart);
  }
  // Different signs: subtract smaller magnitude from larger
  const cmp = compareMagnitude(a.intPart, a.fracPart, b.intPart, b.fracPart);
  if (cmp === 0) return '0';
  if (cmp > 0) {
    // |a| > |b|, result has sign of a
    const { intPart, fracPart } = subtractUnsigned(a.intPart, a.fracPart, b.intPart, b.fracPart);
    return normalizeDecimalStr(a.negative, intPart, fracPart);
  }
  // |b| > |a|, result has sign of b
  const { intPart, fracPart } = subtractUnsigned(b.intPart, b.fracPart, a.intPart, a.fracPart);
  return normalizeDecimalStr(b.negative, intPart, fracPart);
}

function decimalSubtract(aStr: string, bStr: string): string {
  // a - b = a + (-b)
  const bNeg = bStr.trim().startsWith('-') ? bStr.trim().slice(1) : `-${bStr.trim()}`;
  return decimalAdd(aStr, bNeg);
}

function addNumbers(a: AttributeValue, b: AttributeValue): AttributeValue {
  if (!isNumberAttr(a) || !isNumberAttr(b)) {
    throw new ValidationException('Arithmetic on non-numeric value');
  }
  return { N: decimalAdd(a.N, b.N) };
}

function subtractNumbers(a: AttributeValue, b: AttributeValue): AttributeValue {
  if (!isNumberAttr(a) || !isNumberAttr(b)) {
    throw new ValidationException('Arithmetic on non-numeric value');
  }
  return { N: decimalSubtract(a.N, b.N) };
}

/**
 * Find the index of `op` in `s` at paren-depth 0. Returns -1 if not found.
 * Used so that arithmetic operators inside `if_not_exists(a, b)` aren't matched.
 */
function findTopLevel(s: string, op: '+' | '-'): number {
  let depth = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === '(') depth++;
    else if (c === ')') depth--;
    else if (depth === 0 && c === op) return i;
  }
  return -1;
}

function findTopLevelComma(s: string): number {
  let depth = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === '(') depth++;
    else if (c === ')') depth--;
    else if (depth === 0 && c === ',') return i;
  }
  return -1;
}

function resolveOperand(
  token: string,
  item: Item,
  ctx: ExpressionContext,
  depth: number,
  maxDepth: number,
): AttributeValue {
  const t = token.trim();
  // function call inside an operand: only if_not_exists / list_append are valid
  if (/^[a-z_]+\(/i.test(t)) {
    return resolveSetValue(t, item, ctx, depth, maxDepth);
  }
  if (t.startsWith(':')) return resolveValue(t, ctx);
  // Support nested paths as operands (e.g. SET x = addr.count + :inc)
  if (t.includes('.') || t.includes('[')) {
    const pathTokens = parseDocumentPath(t, ctx);
    const nav = navigatePath(item, pathTokens, { create: false });
    if (nav.parent === undefined) return undefined as unknown as AttributeValue;
    if (Array.isArray(nav.parent)) {
      return (nav.parent as AttributeValue[])[nav.lastKey as number] as AttributeValue;
    }
    return (nav.parent as Record<string, AttributeValue>)[nav.lastKey as string] as AttributeValue;
  }
  return item[resolveName(t, ctx)] as AttributeValue;
}

export interface ApplyUpdateOptions {
  /** Cap on `if_not_exists` / `list_append` / arithmetic nesting. Default 100. */
  maxParserDepth?: number;
}

/** Parse and apply a DDB UpdateExpression against item (mutates a copy). */
export function applyUpdateExpression(
  expression: string,
  item: Item,
  ctx: ExpressionContext,
  opts: ApplyUpdateOptions = {},
): Item {
  const result = { ...item };
  const maxDepth = opts.maxParserDepth ?? DEFAULT_MAX_SET_DEPTH;
  // Cheap pre-check on raw `(` count — same rationale as in condition.ts.
  let openParens = 0;
  for (let i = 0; i < expression.length; i++) {
    if (expression[i] === '(') {
      openParens++;
      if (openParens > maxDepth) throw new UpdateParserDepthExceededError(maxDepth);
    } else if (expression[i] === ')') {
      openParens--;
    }
  }

  // Split into clause sections: SET ..., REMOVE ..., ADD ..., DELETE ...
  const sectionRe = /\b(SET|REMOVE|ADD|DELETE)\b/gi;
  const sections: Array<{ action: string; body: string }> = [];
  let match: RegExpExecArray | null;
  let lastIndex = 0;
  let lastAction = '';
  const full = expression;

  sectionRe.lastIndex = 0;
  while ((match = sectionRe.exec(full)) !== null) {
    if (lastAction) sections.push({ action: lastAction, body: full.slice(lastIndex, match.index).trim() });
    lastAction = match[0].toUpperCase();
    lastIndex = match.index + match[0].length;
  }
  if (lastAction) sections.push({ action: lastAction, body: full.slice(lastIndex).trim() });

  for (const { action, body } of sections) {
    switch (action) {
      case 'SET': applySet(body, result, ctx, maxDepth); break;
      case 'REMOVE': applyRemove(body, result, ctx); break;
      case 'ADD': applyAdd(body, result, ctx); break;
      case 'DELETE': applyDelete(body, result, ctx); break;
    }
  }
  return result;
}

/**
 * M-5 invariant (load-bearing).
 *
 * `splitOnCommas` and `findTopLevel` (used inside `resolveSetValue` for `+`,
 * `-`, `if_not_exists`, `list_append`) walk the raw expression string and
 * only respect `(` / `)` depth — they do NOT respect string or set/list
 * literals. This is currently safe because DynamoDB update expressions
 * forbid raw literals: every value must be a `:placeholder` resolved from
 * `ExpressionAttributeValues`. Placeholders contain only `[A-Za-z0-9_]`, so
 * they never embed `,`, `(`, `)`, `+`, or `-` characters that would confuse
 * the splitters.
 *
 * If we ever extend the grammar to accept literal values inline (e.g.,
 * `SET x = "a,b"`), the splitters MUST be updated to skip quoted regions
 * and bracket-balanced literals — otherwise an attacker-supplied literal
 * containing `,` or `)` breaks tokenization across SET clauses.
 */
function applySet(body: string, item: Item, ctx: ExpressionContext, maxDepth: number): void {
  for (const assignment of splitOnCommas(body)) {
    const eqIdx = assignment.indexOf('=');
    if (eqIdx < 0) throw new ValidationException('Invalid SET clause: ' + assignment);
    const rawAttr = assignment.slice(0, eqIdx).trim();
    const rawVal = assignment.slice(eqIdx + 1).trim();
    const value = resolveSetValue(rawVal, item, ctx, 0, maxDepth);

    // Fast path: single-token path (no '.' and no '[') — keep old top-level behavior
    if (!rawAttr.includes('.') && !rawAttr.includes('[')) {
      const attrName = resolveName(rawAttr, ctx);
      item[attrName] = value;
    } else {
      const path = parseDocumentPath(rawAttr, ctx);
      const nav = navigatePath(item, path, { create: true });
      if (nav.parent === undefined) {
        throw new ValidationException(`Cannot SET nested path: ${rawAttr}`);
      }
      if (Array.isArray(nav.parent)) {
        // list parent — extend if needed, then assign
        const arr = nav.parent as AttributeValue[];
        const idx = nav.lastKey as number;
        while (arr.length <= idx) arr.push({ NULL: true });
        arr[idx] = value;
      } else {
        (nav.parent as Record<string, AttributeValue>)[nav.lastKey as string] = value;
      }
    }
  }
}

function resolveSetValue(
  rawIn: string,
  item: Item,
  ctx: ExpressionContext,
  depth: number,
  maxDepth: number,
): AttributeValue {
  if (depth > maxDepth) {
    throw new UpdateParserDepthExceededError(maxDepth);
  }
  const raw = rawIn.trim();

  // Arithmetic must be parsed BEFORE function-call patterns, but only when the
  // operator is at paren-depth 0 — otherwise `if_not_exists(a, :b) + :c` gets
  // mis-split as `if_not_exists(a` + ` :b) + :c`, which triggers the
  // 'Cannot use in operator on undefined' crash (Bug A from shadow recon).
  const plusAt = findTopLevel(raw, '+');
  if (plusAt >= 0) {
    const a = resolveOperand(raw.slice(0, plusAt), item, ctx, depth + 1, maxDepth);
    const b = resolveOperand(raw.slice(plusAt + 1), item, ctx, depth + 1, maxDepth);
    return addNumbers(a, b);
  }
  const minusAt = findTopLevel(raw, '-');
  if (minusAt > 0) {
    // require >0 so a leading '-' on a number isn't treated as binary minus
    const a = resolveOperand(raw.slice(0, minusAt), item, ctx, depth + 1, maxDepth);
    const b = resolveOperand(raw.slice(minusAt + 1), item, ctx, depth + 1, maxDepth);
    return subtractNumbers(a, b);
  }

  // if_not_exists(path, value)
  if (/^if_not_exists\(/i.test(raw)) {
    const inner = raw.slice('if_not_exists('.length, raw.lastIndexOf(')'));
    const splitIdx = findTopLevelComma(inner);
    if (splitIdx >= 0) {
      const rawPath = inner.slice(0, splitIdx).trim();
      const fallback = resolveOperand(inner.slice(splitIdx + 1).trim(), item, ctx, depth + 1, maxDepth);
      // Support nested paths (e.g. if_not_exists(addr.city, :default))
      if (!rawPath.includes('.') && !rawPath.includes('[')) {
        const attrName = resolveName(rawPath, ctx);
        return item[attrName] ?? fallback;
      } else {
        const pathTokens = parseDocumentPath(rawPath, ctx);
        const nav = navigatePath(item, pathTokens, { create: false });
        if (nav.parent === undefined) {
          return fallback;
        }
        let existing: AttributeValue | undefined;
        if (Array.isArray(nav.parent)) {
          existing = (nav.parent as AttributeValue[])[nav.lastKey as number];
        } else {
          existing = (nav.parent as Record<string, AttributeValue>)[nav.lastKey as string];
        }
        return existing ?? fallback;
      }
    }
  }
  // list_append(a, b)
  if (/^list_append\(/i.test(raw)) {
    const inner = raw.slice('list_append('.length, raw.lastIndexOf(')'));
    const splitIdx = findTopLevelComma(inner);
    if (splitIdx >= 0) {
      const a = resolveOperand(inner.slice(0, splitIdx).trim(), item, ctx, depth + 1, maxDepth);
      const b = resolveOperand(inner.slice(splitIdx + 1).trim(), item, ctx, depth + 1, maxDepth);
      if (!a || !('L' in a) || !b || !('L' in b)) {
        throw new ValidationException('list_append requires List type');
      }
      return { L: [...a.L, ...b.L] };
    }
  }

  return resolveOperand(raw, item, ctx, depth + 1, maxDepth);
}

function applyRemove(body: string, item: Item, ctx: ExpressionContext): void {
  for (const raw of splitOnCommas(body)) {
    const trimmed = raw.trim();
    if (!trimmed) continue;

    // Fast path: single-token (no '.' and no '[') — top-level delete
    if (!trimmed.includes('.') && !trimmed.includes('[')) {
      delete item[resolveName(trimmed, ctx)];
    } else {
      const path = parseDocumentPath(trimmed, ctx);
      const nav = navigatePath(item, path, { create: false });
      // AWS spec: REMOVE on a missing path is a no-op
      if (nav.parent === undefined) continue;
      if (Array.isArray(nav.parent)) {
        // REMOVE on a list index: splice out the element (list shrinks)
        const arr = nav.parent as AttributeValue[];
        const idx = nav.lastKey as number;
        if (idx < arr.length) arr.splice(idx, 1);
      } else {
        delete (nav.parent as Record<string, AttributeValue>)[nav.lastKey as string];
      }
    }
  }
}

function applyAdd(body: string, item: Item, ctx: ExpressionContext): void {
  for (const assignment of splitOnCommas(body)) {
    const parts = assignment.trim().match(/^([^\s]+)\s+([^\s]+)$/);
    if (!parts) throw new ValidationException('Invalid ADD clause: ' + assignment);
    // AWS spec: ADD only operates on top-level attributes
    const rawPath = parts[1];
    if (rawPath.includes('.') || rawPath.includes('[')) {
      throw new ValidationException(
        `ADD requires a top-level attribute path; nested paths are not supported: ${rawPath}`
      );
    }
    const attrName = resolveName(rawPath, ctx);
    const delta = resolveValue(parts[2], ctx);
    const existing = item[attrName];
    if (!existing) {
      if ('N' in delta) item[attrName] = delta;
      else if ('SS' in delta) item[attrName] = { SS: [...delta.SS] };
      else if ('NS' in delta) item[attrName] = { NS: [...delta.NS] };
      else if ('BS' in delta) item[attrName] = { BS: [...delta.BS] };
    } else {
      if ('N' in existing && 'N' in delta) {
        item[attrName] = addNumbers(existing, delta);
      } else if ('SS' in existing && 'SS' in delta) {
        item[attrName] = { SS: [...new Set([...existing.SS, ...delta.SS])] };
      } else if ('NS' in existing && 'NS' in delta) {
        item[attrName] = { NS: [...new Set([...existing.NS, ...delta.NS])] };
      } else if ('BS' in existing && 'BS' in delta) {
        // Byte-wise deduplication: mirror the applyDelete BS pattern
        const merged: Uint8Array[] = [...existing.BS];
        for (const newElem of delta.BS) {
          const newBuf = Buffer.from(newElem);
          const alreadyPresent = merged.some(existElem =>
            Buffer.from(existElem).equals(newBuf)
          );
          if (!alreadyPresent) merged.push(newElem);
        }
        item[attrName] = { BS: merged };
      } else throw new ValidationException('ADD type mismatch');
    }
  }
}

function applyDelete(body: string, item: Item, ctx: ExpressionContext): void {
  for (const assignment of splitOnCommas(body)) {
    const parts = assignment.trim().match(/^([^\s]+)\s+([^\s]+)$/);
    if (!parts) throw new ValidationException('Invalid DELETE clause: ' + assignment);
    // AWS spec: DELETE (set-delete) only operates on top-level attributes
    const rawPath = parts[1];
    if (rawPath.includes('.') || rawPath.includes('[')) {
      throw new ValidationException(
        `DELETE requires a top-level attribute path; nested paths are not supported: ${rawPath}`
      );
    }
    const attrName = resolveName(rawPath, ctx);
    const delta = resolveValue(parts[2], ctx);
    const existing = item[attrName];
    if (!existing) return;
    if ('SS' in existing && 'SS' in delta) {
      item[attrName] = { SS: existing.SS.filter(s => !delta.SS.includes(s)) };
    } else if ('NS' in existing && 'NS' in delta) {
      item[attrName] = { NS: existing.NS.filter(n => !delta.NS.includes(n)) };
    } else if ('BS' in existing && 'BS' in delta) {
      item[attrName] = {
        BS: existing.BS.filter(existingBuf => {
          const eBuf = Buffer.from(existingBuf);
          return !delta.BS.some(delBuf => Buffer.from(delBuf).equals(eBuf));
        }),
      };
    } else throw new ValidationException('DELETE requires Set type');
  }
}

function splitOnCommas(body: string): string[] {
  const parts: string[] = [];
  let depth = 0, start = 0;
  for (let i = 0; i < body.length; i++) {
    if (body[i] === '(') depth++;
    else if (body[i] === ')') depth--;
    else if (body[i] === ',' && depth === 0) {
      parts.push(body.slice(start, i));
      start = i + 1;
    }
  }
  parts.push(body.slice(start));
  return parts;
}
