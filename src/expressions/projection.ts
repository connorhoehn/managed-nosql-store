/**
 * Shared ProjectionExpression utility supporting nested map access (a.b.c)
 * and list indexing (a[0], a[0].b).
 */
import { Item, AttributeValue, ExpressionContext } from '../types';
import { assertSafeExpressionName } from './attribute-name-validator';

type PathSegmentType = { type: 'key'; name: string } | { type: 'index'; index: number };

/**
 * Parse a single projection path into segments.
 * Supports: `a`, `a.b.c`, `a[0]`, `a[0].b`, `a.b[2].c`
 */
function parsePath(path: string): PathSegmentType[] {
  const segments: PathSegmentType[] = [];
  let i = 0;
  let current = '';

  while (i < path.length) {
    const ch = path[i];
    if (ch === '.') {
      if (current.length > 0) {
        segments.push({ type: 'key', name: current });
        current = '';
      }
      i++;
    } else if (ch === '[') {
      if (current.length > 0) {
        segments.push({ type: 'key', name: current });
        current = '';
      }
      i++; // skip '['
      let indexStr = '';
      while (i < path.length && path[i] !== ']') {
        indexStr += path[i];
        i++;
      }
      i++; // skip ']'
      segments.push({ type: 'index', index: parseInt(indexStr, 10) });
    } else {
      current += ch;
      i++;
    }
  }

  if (current.length > 0) {
    segments.push({ type: 'key', name: current });
  }

  return segments;
}

/**
 * Resolve expression attribute name placeholders in a path string.
 * Each segment separated by `.` or before `[` that starts with `#` is resolved.
 */
function resolvePath(path: string, ctx: ExpressionContext): string {
  const ean = ctx.expressionAttributeNames;
  if (!ean) return path;

  // We need to resolve placeholders that appear as attribute names.
  // Placeholders look like #name and can appear between dots or before brackets.
  // Strategy: tokenize by `.` and `[`, resolve each token starting with #
  let result = '';
  let i = 0;
  let token = '';

  while (i < path.length) {
    const ch = path[i];
    if (ch === '.' || ch === '[') {
      // Resolve the current token if needed
      if (token.length > 0) {
        result += resolveToken(token, ean);
        token = '';
      }
      result += ch;
      i++;
    } else if (ch === ']') {
      // Index content - just pass through
      result += token + ch;
      token = '';
      i++;
    } else {
      token += ch;
      i++;
    }
  }
  if (token.length > 0) {
    result += resolveToken(token, ean);
  }

  return result;
}

function resolveToken(token: string, ean: Record<string, string>): string {
  if (token.startsWith('#') && Object.prototype.hasOwnProperty.call(ean, token)) {
    return ean[token];
  }
  return token;
}

/**
 * Navigate into a DynamoDB AttributeValue following the given path segments.
 * Returns undefined if the path doesn't exist.
 */
function navigateValue(value: AttributeValue, segments: PathSegmentType[], startIdx: number): AttributeValue | undefined {
  let current: AttributeValue | undefined = value;

  for (let i = startIdx; i < segments.length; i++) {
    if (current === undefined) return undefined;
    const seg = segments[i];

    if (seg.type === 'key') {
      // Must be a Map type
      if ('M' in current) {
        current = (current as { M: Record<string, AttributeValue> }).M[seg.name];
      } else {
        return undefined;
      }
    } else {
      // Must be a List type
      if ('L' in current) {
        const list: AttributeValue[] = (current as { L: AttributeValue[] }).L;
        if (seg.index >= 0 && seg.index < list.length) {
          current = list[seg.index];
        } else {
          return undefined;
        }
      } else {
        return undefined;
      }
    }
  }

  return current;
}

/**
 * Set a value at a nested path in the result item, creating intermediate
 * Map/List structures as needed.
 */
function setNestedValue(result: Item, segments: PathSegmentType[], value: AttributeValue): void {
  if (segments.length === 0) return;

  // The first segment must be a key (top-level attribute name)
  const first = segments[0];
  if (first.type !== 'key') return;

  if (segments.length === 1) {
    result[first.name] = value;
    return;
  }

  // Build nested structure
  // Initialize the top-level attribute if needed
  if (!Object.prototype.hasOwnProperty.call(result, first.name)) {
    const next = segments[1];
    if (next.type === 'index') {
      result[first.name] = { L: [] };
    } else {
      result[first.name] = { M: {} };
    }
  }

  let current: AttributeValue = result[first.name];

  for (let i = 1; i < segments.length - 1; i++) {
    const seg = segments[i];
    const nextSeg = segments[i + 1];

    if (seg.type === 'key') {
      if (!('M' in current)) {
        current = { M: {} };
      }
      const map = (current as { M: Record<string, AttributeValue> }).M;
      if (!Object.prototype.hasOwnProperty.call(map, seg.name)) {
        map[seg.name] = nextSeg.type === 'index' ? { L: [] } : { M: {} };
      }
      current = map[seg.name];
    } else {
      if (!('L' in current)) {
        current = { L: [] };
      }
      const list = (current as { L: AttributeValue[] }).L;
      while (list.length <= seg.index) {
        list.push({ NULL: true });
      }
      if (list[seg.index] === undefined || ('NULL' in list[seg.index] && (list[seg.index] as { NULL: true }).NULL === true)) {
        list[seg.index] = nextSeg.type === 'index' ? { L: [] } : { M: {} };
      }
      current = list[seg.index];
    }
  }

  // Set the final value
  const lastSeg = segments[segments.length - 1];
  if (lastSeg.type === 'key') {
    if ('M' in current) {
      (current as { M: Record<string, AttributeValue> }).M[lastSeg.name] = value;
    }
  } else {
    if ('L' in current) {
      const list = (current as { L: AttributeValue[] }).L;
      while (list.length <= lastSeg.index) {
        list.push({ NULL: true });
      }
      list[lastSeg.index] = value;
    }
  }
}

/**
 * Project an item using a ProjectionExpression that supports nested paths.
 * This is the shared implementation used by GetItem, Query, and Scan.
 */
export function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  const result: Item = Object.create(null);
  const paths = expr.split(',').map(p => p.trim());

  for (const rawPath of paths) {
    // Resolve expression attribute names
    const resolved = resolvePath(rawPath, ctx);
    const segments = parsePath(resolved);

    if (segments.length === 0) continue;

    // Validate first segment name for security
    const firstSeg = segments[0];
    if (firstSeg.type === 'key') {
      assertSafeExpressionName(firstSeg.name);
    }

    if (segments.length === 1 && firstSeg.type === 'key') {
      // Simple top-level attribute
      if (Object.prototype.hasOwnProperty.call(item, firstSeg.name)) {
        result[firstSeg.name] = item[firstSeg.name];
      }
    } else if (firstSeg.type === 'key') {
      // Nested path: navigate into the item
      if (!Object.prototype.hasOwnProperty.call(item, firstSeg.name)) continue;

      const topValue = item[firstSeg.name];
      const nestedValue = navigateValue(topValue, segments, 1);
      if (nestedValue !== undefined) {
        setNestedValue(result, segments, nestedValue);
      }
    }
  }

  return result;
}
