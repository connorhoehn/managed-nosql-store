import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';

function resolveValue(placeholder: string, ctx: ExpressionContext): AttributeValue {
  const v = ctx.expressionAttributeValues?.[placeholder];
  if (v === undefined) throw new ValidationException(`Unresolved placeholder: ${placeholder}`);
  return v;
}

function resolveName(name: string, ctx: ExpressionContext): string {
  if (name.startsWith('#')) return ctx.expressionAttributeNames?.[name] ?? name.slice(1);
  return name;
}

function getAttr(item: Item, name: string): AttributeValue | undefined {
  return item[name];
}

function attrStr(v: AttributeValue): string {
  if ('S' in v) return v.S;
  if ('N' in v) return v.N;
  return JSON.stringify(v);
}

function compareAttrs(a: AttributeValue, b: AttributeValue): number {
  if ('S' in a && 'S' in b) return a.S < b.S ? -1 : a.S > b.S ? 1 : 0;
  if ('N' in a && 'N' in b) return parseFloat(a.N) < parseFloat(b.N) ? -1 : parseFloat(a.N) > parseFloat(b.N) ? 1 : 0;
  throw new ValidationException('Cannot compare these types');
}

export interface KeyConditionResult {
  hashKeyName: string;
  hashKeyValue: AttributeValue;
  sortKeyFilter?: (item: Item) => boolean;
}

/**
 * Parses a KeyConditionExpression and returns the hash key value + an optional
 * sort-key predicate that callers apply after fetching by hash key.
 *
 * Supported sort-key operators: =, <, >, <=, >=, BETWEEN, begins_with.
 */
export function parseKeyCondition(
  expression: string,
  ctx: ExpressionContext,
): KeyConditionResult {
  // Split on top-level AND
  const parts = splitTopLevelAnd(expression);
  if (parts.length < 1 || parts.length > 2) {
    throw new ValidationException('KeyConditionExpression must have 1 or 2 conditions joined by AND');
  }

  let hashResult: KeyConditionResult | undefined;
  let sortFilter: ((item: Item) => boolean) | undefined;

  for (const part of parts) {
    const parsed = parseOnePredicate(part.trim(), ctx);
    if (!hashResult) {
      hashResult = { hashKeyName: parsed.attrName, hashKeyValue: parsed.value!, sortKeyFilter: undefined };
    } else {
      sortFilter = buildSortFilter(parsed.attrName, parsed.op, parsed.value, parsed.value2, ctx);
    }
  }

  if (!hashResult) throw new ValidationException('No hash key condition found');
  hashResult.sortKeyFilter = sortFilter;
  return hashResult;
}

interface Predicate {
  attrName: string;
  op: string;
  value?: AttributeValue;
  value2?: AttributeValue;
}

function parseOnePredicate(part: string, ctx: ExpressionContext): Predicate {
  // begins_with(attr, :val)
  const bwMatch = part.match(/^begins_with\s*\(\s*([^,]+?)\s*,\s*(:[\w]+)\s*\)$/i);
  if (bwMatch) {
    return {
      attrName: resolveName(bwMatch[1].trim(), ctx),
      op: 'begins_with',
      value: resolveValue(bwMatch[2].trim(), ctx),
    };
  }
  // attr BETWEEN :lo AND :hi
  const btMatch = part.match(/^([^\s]+)\s+BETWEEN\s+(:[\w]+)\s+AND\s+(:[\w]+)$/i);
  if (btMatch) {
    return {
      attrName: resolveName(btMatch[1].trim(), ctx),
      op: 'BETWEEN',
      value: resolveValue(btMatch[2].trim(), ctx),
      value2: resolveValue(btMatch[3].trim(), ctx),
    };
  }
  // attr OP :val (=, <, >, <=, >=)
  const cmpMatch = part.match(/^([^\s<>=!]+)\s*(=|<>|<=|>=|<|>)\s*(:[\w]+)$/);
  if (cmpMatch) {
    return {
      attrName: resolveName(cmpMatch[1].trim(), ctx),
      op: cmpMatch[2].trim(),
      value: resolveValue(cmpMatch[3].trim(), ctx),
    };
  }
  throw new ValidationException(`Cannot parse key condition: ${part}`);
}

function buildSortFilter(
  attrName: string,
  op: string,
  value?: AttributeValue,
  value2?: AttributeValue,
  _ctx?: ExpressionContext,
): (item: Item) => boolean {
  return (item: Item) => {
    const av = getAttr(item, attrName);
    if (!av) return false;
    switch (op) {
      case '=': return compareAttrs(av, value!) === 0;
      case '<': return compareAttrs(av, value!) < 0;
      case '<=': return compareAttrs(av, value!) <= 0;
      case '>': return compareAttrs(av, value!) > 0;
      case '>=': return compareAttrs(av, value!) >= 0;
      case '<>': return compareAttrs(av, value!) !== 0;
      case 'begins_with':
        if ('S' in av && value && 'S' in value) return av.S.startsWith(value.S);
        return false;
      case 'BETWEEN':
        return compareAttrs(av, value!) >= 0 && compareAttrs(av, value2!) <= 0;
      default: throw new ValidationException(`Unknown sort key op: ${op}`);
    }
  };
}

function splitTopLevelAnd(expr: string): string[] {
  // Split on top-level AND, but NOT the AND inside BETWEEN ... AND ...
  // Strategy: find all ' AND ' positions not inside parens, skip if preceded by a placeholder (BETWEEN case).
  const parts: string[] = [];
  const upper = expr.toUpperCase();
  let depth = 0, start = 0, inBetween = false;
  for (let i = 0; i < expr.length; i++) {
    if (expr[i] === '(') { depth++; continue; }
    if (expr[i] === ')') { depth--; continue; }
    if (depth > 0) continue;
    // Check for ' AND ' at position i (with surrounding spaces)
    if (upper.slice(i, i + 5) === ' AND ') {
      if (inBetween) {
        // This is the AND inside BETWEEN — skip it, reset flag
        inBetween = false;
        i += 4;
        continue;
      }
      parts.push(expr.slice(start, i));
      start = i + 5;
      i += 4;
      continue;
    }
    // Detect BETWEEN keyword
    if (upper.slice(i, i + 8) === ' BETWEEN') {
      inBetween = true;
    }
  }
  parts.push(expr.slice(start));
  return parts;
}

export function sortItems(
  items: Item[],
  sortKeyName: string,
  ascending: boolean,
): Item[] {
  return [...items].sort((a, b) => {
    const va = a[sortKeyName];
    const vb = b[sortKeyName];
    if (!va || !vb) return 0;
    try {
      const cmp = compareAttrs(va, vb);
      return ascending ? cmp : -cmp;
    } catch { return 0; }
  });
}
