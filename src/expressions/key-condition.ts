import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';
import { assertSafeExpressionName } from './attribute-name-validator';
import { compareDecimalStrings } from './decimal';

function resolveValue(placeholder: string, ctx: ExpressionContext): AttributeValue {
  const v = ctx.expressionAttributeValues?.[placeholder];
  if (v === undefined) throw new ValidationException(`Unresolved placeholder: ${placeholder}`);
  return v;
}

function resolveName(name: string, ctx: ExpressionContext): string {
  // H-3: same defense as in condition/update — validate every resolved name.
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

function getAttr(item: Item, name: string): AttributeValue | undefined {
  return item[name];
}

function compareAttrs(a: AttributeValue, b: AttributeValue): number {
  if ('S' in a && 'S' in b) return a.S < b.S ? -1 : a.S > b.S ? 1 : 0;
  if ('N' in a && 'N' in b) return compareDecimalStrings(a.N, b.N);
  if ('B' in a && 'B' in b) {
    const bufA = Buffer.from(a.B instanceof Uint8Array ? a.B : Buffer.from(a.B as unknown as string, 'base64'));
    const bufB = Buffer.from(b.B instanceof Uint8Array ? b.B : Buffer.from(b.B as unknown as string, 'base64'));
    return Buffer.compare(bufA, bufB);
  }
  throw new ValidationException('Cannot compare these types');
}

export interface KeyConditionResult {
  hashKeyName: string;
  hashKeyValue: AttributeValue;
  sortKeyFilter?: (item: Item) => boolean;
  /** What `sortKeyFilter` tests, for a reader that can seek. */
  sortCondition?: SortCondition;
}

export interface SortCondition {
  attrName: string;
  op: string;
  value?: AttributeValue;
  value2?: AttributeValue;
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
  const parts = splitTopLevelAnd(expression);
  if (parts.length < 1 || parts.length > 2) {
    throw new ValidationException('KeyConditionExpression must have 1 or 2 conditions joined by AND');
  }

  let hashResult: KeyConditionResult | undefined;
  let sortFilter: ((item: Item) => boolean) | undefined;
  let sortCondition: SortCondition | undefined;

  for (const part of parts) {
    const parsed = parseOnePredicate(part.trim(), ctx);
    if (!hashResult) {
      // Bug #1: AWS requires hash key to use only `=` operator.
      if (parsed.op !== '=') {
        throw new ValidationException('Query key condition not supported');
      }
      hashResult = { hashKeyName: parsed.attrName, hashKeyValue: parsed.value!, sortKeyFilter: undefined };
    } else {
      sortCondition = parsed;
      sortFilter = buildSortFilter(parsed.attrName, parsed.op, parsed.value, parsed.value2, ctx);
    }
  }

  if (!hashResult) throw new ValidationException('No hash key condition found');
  hashResult.sortKeyFilter = sortFilter;
  hashResult.sortCondition = sortCondition;
  return hashResult;
}

function parseOnePredicate(part: string, ctx: ExpressionContext): SortCondition {
  const bwMatch = part.match(/^begins_with\s*\(\s*([^,]+?)\s*,\s*(:[\w]+)\s*\)$/i);
  if (bwMatch) {
    return {
      attrName: resolveName(bwMatch[1].trim(), ctx),
      op: 'begins_with',
      value: resolveValue(bwMatch[2].trim(), ctx),
    };
  }
  const btMatch = part.match(/^([^\s]+)\s+BETWEEN\s+(:[\w]+)\s+AND\s+(:[\w]+)$/i);
  if (btMatch) {
    return {
      attrName: resolveName(btMatch[1].trim(), ctx),
      op: 'BETWEEN',
      value: resolveValue(btMatch[2].trim(), ctx),
      value2: resolveValue(btMatch[3].trim(), ctx),
    };
  }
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
      case 'begins_with': {
        if ('S' in av && value && 'S' in value) return av.S.startsWith(value.S);
        if ('B' in av && value && 'B' in value) {
          // Binary prefix match: convert base64 to Buffer and check prefix bytes
          const bufV = av.B instanceof Uint8Array ? Buffer.from(av.B) : Buffer.from(av.B as unknown as string, 'base64');
          const bufP = value.B instanceof Uint8Array ? Buffer.from(value.B) : Buffer.from(value.B as unknown as string, 'base64');
          if (bufP.length > bufV.length) return false;
          return Buffer.compare(bufV.subarray(0, bufP.length), bufP) === 0;
        }
        return false;
      }
      case 'BETWEEN':
        return compareAttrs(av, value!) >= 0 && compareAttrs(av, value2!) <= 0;
      default: throw new ValidationException(`Unknown sort key op: ${op}`);
    }
  };
}

function splitTopLevelAnd(expr: string): string[] {
  const parts: string[] = [];
  let depth = 0, start = 0;
  const upper = expr.toUpperCase();
  for (let i = 0; i < expr.length; i++) {
    if (expr[i] === '(') depth++;
    else if (expr[i] === ')') depth--;
    else if (depth === 0 && upper.slice(i, i + 5) === ' AND ') {
      // Check if this is part of BETWEEN ... AND
      const beforeContext = upper.slice(Math.max(0, i - 20), i);
      if (!beforeContext.includes('BETWEEN')) {
        parts.push(expr.slice(start, i));
        start = i + 5;
        i += 4;
      }
    }
  }
  parts.push(expr.slice(start));
  return parts;
}

/**
 * Order of two sort-key values. An item without the attribute (possible in a
 * GSI here) comes first; values of different types order by type.
 */
export function compareSortValues(a: AttributeValue | undefined, b: AttributeValue | undefined): number {
  if (!a || !b) return a ? 1 : b ? -1 : 0;
  const ta = Object.keys(a)[0];
  const tb = Object.keys(b)[0];
  if (ta !== tb) return ta < tb ? -1 : 1;
  return ta === 'S' || ta === 'N' || ta === 'B' ? compareAttrs(a, b) : 0;
}
