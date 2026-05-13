import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';
import { assertSafeExpressionName } from './attribute-name-validator';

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
    const attrName = resolveName(rawAttr, ctx);
    item[attrName] = resolveSetValue(rawVal, item, ctx, 0, maxDepth);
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
      const path = resolveName(inner.slice(0, splitIdx).trim(), ctx);
      const fallback = resolveOperand(inner.slice(splitIdx + 1).trim(), item, ctx, depth + 1, maxDepth);
      return item[path] ?? fallback;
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
    delete item[resolveName(trimmed, ctx)];
  }
}

function applyAdd(body: string, item: Item, ctx: ExpressionContext): void {
  for (const assignment of splitOnCommas(body)) {
    const parts = assignment.trim().match(/^([^\s]+)\s+([^\s]+)$/);
    if (!parts) throw new ValidationException('Invalid ADD clause: ' + assignment);
    const attrName = resolveName(parts[1], ctx);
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
      } else throw new ValidationException('ADD type mismatch');
    }
  }
}

function applyDelete(body: string, item: Item, ctx: ExpressionContext): void {
  for (const assignment of splitOnCommas(body)) {
    const parts = assignment.trim().match(/^([^\s]+)\s+([^\s]+)$/);
    if (!parts) throw new ValidationException('Invalid DELETE clause: ' + assignment);
    const attrName = resolveName(parts[1], ctx);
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
