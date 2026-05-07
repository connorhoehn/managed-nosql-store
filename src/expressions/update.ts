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

function addNumbers(a: AttributeValue, b: AttributeValue): AttributeValue {
  if (!isNumberAttr(a) || !isNumberAttr(b)) {
    throw new ValidationException('Arithmetic on non-numeric value');
  }
  return { N: String(parseFloat(a.N) + parseFloat(b.N)) };
}

function subtractNumbers(a: AttributeValue, b: AttributeValue): AttributeValue {
  if (!isNumberAttr(a) || !isNumberAttr(b)) {
    throw new ValidationException('Arithmetic on non-numeric value');
  }
  return { N: String(parseFloat(a.N) - parseFloat(b.N)) };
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
  const ifMatch = raw.match(/^if_not_exists\(\s*([^,]+?)\s*,\s*(.+)\s*\)$/i);
  if (ifMatch) {
    const path = resolveName(ifMatch[1].trim(), ctx);
    const fallback = resolveOperand(ifMatch[2].trim(), item, ctx, depth + 1, maxDepth);
    return item[path] ?? fallback;
  }
  // list_append(a, b)
  const listMatch = raw.match(/^list_append\(\s*(.+?)\s*,\s*(.+)\s*\)$/i);
  if (listMatch) {
    const a = resolveOperand(listMatch[1].trim(), item, ctx, depth + 1, maxDepth);
    const b = resolveOperand(listMatch[2].trim(), item, ctx, depth + 1, maxDepth);
    if (!a || !('L' in a) || !b || !('L' in b)) {
      throw new ValidationException('list_append requires List type');
    }
    return { L: [...a.L, ...b.L] };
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
