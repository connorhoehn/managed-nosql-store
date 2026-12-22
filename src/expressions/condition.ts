import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';
import { assertSafeExpressionName } from './attribute-name-validator';
import { attributesEqual, compareDecimalStrings } from './decimal';

type Token = { type: 'NAME' | 'PLACEHOLDER' | 'OP' | 'LPAREN' | 'RPAREN' | 'COMMA'; value: string };

function readWord(expr: string, i: number): number {
  while (i < expr.length && /[\w]/.test(expr[i])) i++;
  return i;
}

/**
 * A document path continues past its first segment with `.member`
 * (`.name` or `.#placeholder`) and `[index]` dereferences, e.g. `#d.x`,
 * `a.b.c`, `list[0].#n`. Returns the index just past the whole path so the
 * path becomes one NAME token; getAttrByPath splits it back into segments.
 */
function readPathTail(expr: string, j: number): number {
  for (;;) {
    if (expr[j] === '.' && /[#A-Za-z_]/.test(expr[j + 1] ?? '')) {
      j = readWord(expr, j + (expr[j + 1] === '#' ? 2 : 1));
      continue;
    }
    if (expr[j] === '[') {
      const close = readDigits(expr, j + 1);
      if (close > j + 1 && expr[close] === ']') { j = close + 1; continue; }
    }
    return j;
  }
}

function readDigits(expr: string, i: number): number {
  while (i < expr.length && /[0-9]/.test(expr[i])) i++;
  return i;
}

function tokenize(expr: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  while (i < expr.length) {
    if (/\s/.test(expr[i])) { i++; continue; }
    if (expr[i] === '(') { tokens.push({ type: 'LPAREN', value: '(' }); i++; continue; }
    if (expr[i] === ')') { tokens.push({ type: 'RPAREN', value: ')' }); i++; continue; }
    if (expr[i] === ',') { tokens.push({ type: 'COMMA', value: ',' }); i++; continue; }
    if (expr[i] === ':') {
      let j = i + 1;
      while (j < expr.length && /[\w]/.test(expr[j])) j++;
      tokens.push({ type: 'PLACEHOLDER', value: expr.slice(i, j) });
      i = j; continue;
    }
    if (expr[i] === '#') {
      const j = readPathTail(expr, readWord(expr, i + 1));
      tokens.push({ type: 'NAME', value: expr.slice(i, j) });
      i = j; continue;
    }
    // M-4: simplified. The original second clause (`expr[i] === '<' && expr[i + 1] === '>'`)
    // was unreachable because the first regex already matches `<`. Two-char
    // operators (`<>`, `<=`, `>=`) are detected by the look-ahead below.
    if (/[<>!]/.test(expr[i])) {
      const two = expr.slice(i, i + 2);
      if (two === '<>' || two === '<=' || two === '>=') { tokens.push({ type: 'OP', value: two }); i += 2; continue; }
      tokens.push({ type: 'OP', value: expr[i] }); i++; continue;
    }
    if (expr[i] === '=') { tokens.push({ type: 'OP', value: '=' }); i++; continue; }
    if (/[A-Za-z_]/.test(expr[i])) {
      const j = readPathTail(expr, readWord(expr, i));
      tokens.push({ type: 'NAME', value: expr.slice(i, j) });
      i = j; continue;
    }
    i++;
  }
  return tokens;
}

function resolveName(name: string, ctx: ExpressionContext): string {
  // H-3: validate before doing anything that could turn into a bracket-lookup
  // on an item. We check both the placeholder-resolved value AND raw names
  // pulled directly from the expression text.
  let resolved: string;
  if (name.startsWith('#')) {
    const ean = ctx.expressionAttributeNames;
    // Use Object.prototype.hasOwnProperty so an own `__proto__` placeholder
    // cannot fall through to the prototype chain.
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

type PathSegment = { name: string } | { index: number };

/**
 * Split a tokenized path (`#d.x`, `steps[1].#n`) into segments. Names are
 * resolved one segment at a time, so a placeholder whose value contains a
 * dot (`#dn` -> `dot.name`) stays a single top-level attribute name.
 */
function parsePath(path: string, ctx: ExpressionContext): PathSegment[] {
  const segments: PathSegment[] = [];
  const re = /\[(\d+)\]|\.?([^.[\]]+)/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(path)) !== null) {
    if (m[1] !== undefined) segments.push({ index: Number(m[1]) });
    else segments.push({ name: resolveName(m[2], ctx) });
  }
  if (segments.length === 0 || !('name' in segments[0])) {
    throw new ValidationException(`Invalid document path: ${path}`);
  }
  return segments;
}

function getAttrByPath(item: Item, path: string, ctx: ExpressionContext): AttributeValue | undefined {
  const [first, ...rest] = parsePath(path, ctx);
  let cur: AttributeValue | undefined = Object.prototype.hasOwnProperty.call(item, (first as { name: string }).name)
    ? item[(first as { name: string }).name]
    : undefined;
  for (const seg of rest) {
    if (!cur) return undefined;
    if ('index' in seg) {
      if (!('L' in cur)) return undefined;
      cur = cur.L[seg.index];
    } else {
      if (!('M' in cur) || !Object.prototype.hasOwnProperty.call(cur.M, seg.name)) return undefined;
      cur = cur.M[seg.name];
    }
  }
  return cur;
}

function attrType(v: AttributeValue): string {
  return Object.keys(v)[0];
}

function compareAttrs(a: AttributeValue, b: AttributeValue): number {
  const ta = attrType(a), tb = attrType(b);
  if (ta !== tb) throw new ValidationException('Type mismatch in comparison');
  if ('S' in a && 'S' in b) return a.S < b.S ? -1 : a.S > b.S ? 1 : 0;
  if ('N' in a && 'N' in b) return compareDecimalStrings(a.N, b.N);
  if ('B' in a && 'B' in b) {
    const bufA = Buffer.from(a.B instanceof Uint8Array ? a.B : Buffer.from(a.B as unknown as string, 'base64'));
    const bufB = Buffer.from(b.B instanceof Uint8Array ? b.B : Buffer.from(b.B as unknown as string, 'base64'));
    return Buffer.compare(bufA, bufB);
  }
  if ('BOOL' in a && 'BOOL' in b) return a.BOOL === b.BOOL ? 0 : (a.BOOL ? 1 : -1);
  if ('NULL' in a && 'NULL' in b) return 0; // Both NULL
  throw new ValidationException(`Cannot compare type ${ta}`);
}

/**
 * H-2 — Recursive-descent parser depth cap.
 *
 * The condition parser recurses on `(`, `NOT`, `parseOr` / `parseAnd` /
 * `parseNot` / `parsePrimary`. Without a bound, a payload like
 * `((((((... 10000x ...))))))` or `NOT NOT NOT … NOT x` blows the V8 stack
 * (~10–15 K frames default) and surfaces as a 500 InternalServerError that
 * leaks the stack in the response. We track recursion depth and convert any
 * overflow into a `ValidationException` (400) — matching the shape the AWS SDK
 * already retries-cleanly against.
 *
 * Default cap is 100 — DDB's documented "100 levels deep" attribute nesting
 * cap (and well below V8's stack ceiling for our two-frame-per-level use).
 */
const DEFAULT_MAX_PARSER_DEPTH = 100;

export class ParserDepthExceededError extends ValidationException {
  constructor(maxDepth: number) {
    super(
      `Expression nesting exceeds maximum depth of ${maxDepth} levels`,
    );
  }
}

class ConditionParser {
  private pos = 0;
  private depth = 0;
  private readonly maxDepth: number;
  constructor(
    private tokens: Token[],
    private item: Item,
    private ctx: ExpressionContext,
    maxDepth: number = DEFAULT_MAX_PARSER_DEPTH,
  ) {
    this.maxDepth = maxDepth;
  }

  parse(): boolean {
    const result = this.parseOr();
    const rest = this.peek();
    if (rest) throw new ValidationException(`Invalid ConditionExpression: unexpected token '${rest.value}'`);
    return result;
  }

  private enter(): void {
    this.depth++;
    if (this.depth > this.maxDepth) {
      throw new ParserDepthExceededError(this.maxDepth);
    }
  }
  private leave(): void {
    this.depth--;
  }

  private parseOr(): boolean {
    let left = this.parseAnd();
    // Evaluation may short-circuit, parsing must not: always read the right
    // operand so the rest of the expression is consumed and validated.
    while (this.peek()?.value === 'OR') { this.consume(); const right = this.parseAnd(); left = left || right; }
    return left;
  }

  private parseAnd(): boolean {
    let left = this.parseNot();
    while (this.peek()?.value === 'AND') { this.consume(); const right = this.parseNot(); left = left && right; }
    return left;
  }

  private parseNot(): boolean {
    if (this.peek()?.value === 'NOT') {
      this.consume();
      // NOT increments user-visible nesting (NOT NOT NOT ... is unbounded
      // recursion otherwise).
      this.enter();
      try {
        return !this.parseNot();
      } finally {
        this.leave();
      }
    }
    return this.parsePrimary();
  }

  private parsePrimary(): boolean {
    if (this.peek()?.type === 'LPAREN') {
      this.consume();
      // Each paren level is one user-visible nesting step. Bound here to
      // match DDB's documented 100-level nesting cap.
      this.enter();
      let result: boolean;
      try {
        result = this.parseOr();
      } finally {
        this.leave();
      }
      this.expect('RPAREN');
      return result;
    }

    const fname = this.peek()?.value;

    if (fname === 'attribute_exists') {
      this.consume();
      this.expect('LPAREN');
      const path = this.consumeName();
      this.expect('RPAREN');
      return getAttrByPath(this.item, path, this.ctx) !== undefined;
    }
    if (fname === 'attribute_not_exists') {
      this.consume();
      this.expect('LPAREN');
      const path = this.consumeName();
      this.expect('RPAREN');
      return getAttrByPath(this.item, path, this.ctx) === undefined;
    }
    if (fname === 'attribute_type') {
      this.consume();
      this.expect('LPAREN');
      const path = this.consumeName();
      this.expect('COMMA');
      const typeVal = resolveValue(this.consumePlaceholder(), this.ctx);
      this.expect('RPAREN');
      const v = getAttrByPath(this.item, path, this.ctx);
      return v !== undefined && 'S' in typeVal && attrType(v) === typeVal.S;
    }
    if (fname === 'begins_with') {
      this.consume();
      this.expect('LPAREN');
      const path = this.consumeName();
      this.expect('COMMA');
      const prefix = resolveValue(this.consumePlaceholder(), this.ctx);
      this.expect('RPAREN');
      const v = getAttrByPath(this.item, path, this.ctx);
      if (!v) return false;
      // String prefix
      if ('S' in v && 'S' in prefix) return v.S.startsWith(prefix.S);
      // Binary prefix: byte-wise comparison
      if ('B' in v && 'B' in prefix) {
        const bufV = v.B instanceof Uint8Array ? Buffer.from(v.B) : Buffer.from(v.B as unknown as string, 'base64');
        const bufP = prefix.B instanceof Uint8Array ? Buffer.from(prefix.B) : Buffer.from(prefix.B as unknown as string, 'base64');
        if (bufP.length > bufV.length) return false;
        return Buffer.compare(bufV.subarray(0, bufP.length), bufP) === 0;
      }
      return false;
    }
    if (fname === 'contains') {
      this.consume();
      this.expect('LPAREN');
      const path = this.consumeName();
      this.expect('COMMA');
      const operand = resolveValue(this.consumePlaceholder(), this.ctx);
      this.expect('RPAREN');
      const v = getAttrByPath(this.item, path, this.ctx);
      if (!v) return false;
      if ('S' in v && 'S' in operand) return v.S.includes(operand.S);
      if ('L' in v) return v.L.some(el => attributesEqual(el, operand));
      if ('SS' in v && 'S' in operand) return v.SS.includes(operand.S);
      if ('NS' in v && 'N' in operand) return v.NS.some(n => attributesEqual({ N: n }, operand));
      // Bug #4: Binary Set membership — compare base64 strings directly since BS elements are base64
      if ('BS' in v && 'B' in operand) {
        const opB = operand.B instanceof Uint8Array
          ? Buffer.from(operand.B).toString('base64')
          : (operand.B as unknown as string);
        return v.BS.some(el => {
          const elB = el instanceof Uint8Array
            ? Buffer.from(el).toString('base64')
            : (el as unknown as string);
          return elB === opB;
        });
      }
      return false;
    }
    if (fname === 'size') {
      // size() used as left-side of comparison — fall through to comparison logic
    }

    // Left-hand operand: path or size()
    const lhVal = this.parseOperand();

    const op = this.peek();
    const isOp = op && (op.type === 'OP' || op.value === 'BETWEEN' || op.value === 'IN');
    if (!isOp) throw new ValidationException(`Expected operator, got: ${op?.value}`);
    const opStr = op!.value;
    this.consume();

    if (opStr === 'BETWEEN') {
      const lo = resolveValue(this.consumePlaceholder(), this.ctx);
      this.expect('AND');
      const hi = resolveValue(this.consumePlaceholder(), this.ctx);
      if (lhVal === undefined) return false;
      if (attrType(lhVal) !== attrType(lo) || attrType(lhVal) !== attrType(hi)) return false;
      return compareAttrs(lhVal, lo) >= 0 && compareAttrs(lhVal, hi) <= 0;
    }
    if (opStr === 'IN') {
      this.expect('LPAREN');
      const vals: AttributeValue[] = [];
      vals.push(resolveValue(this.consumePlaceholder(), this.ctx));
      while (this.peek()?.type === 'COMMA') { this.consume(); vals.push(resolveValue(this.consumePlaceholder(), this.ctx)); }
      this.expect('RPAREN');
      // Bug #7: AWS caps IN operand list at 100 values
      if (vals.length > 100) {
        throw new ValidationException('Invalid ConditionExpression: The IN operator supports up to 100 values');
      }
      if (lhVal === undefined) return false;
      return vals.some(v => attributesEqual(v, lhVal));
    }

    const rhVal = this.parseOperand();
    if (lhVal === undefined || rhVal === undefined) return false;
    // DynamoDB: operands of different types are never equal and never
    // ordered — the comparison evaluates false (`<>` true), it is not an error.
    // This matters now that both sides of AND/OR are always evaluated.
    if (attrType(lhVal) !== attrType(rhVal)) return opStr === '<>';
    const cmp = compareAttrs(lhVal, rhVal);
    switch (opStr) {
      case '=': return cmp === 0;
      case '<>': return cmp !== 0;
      case '<': return cmp < 0;
      case '<=': return cmp <= 0;
      case '>': return cmp > 0;
      case '>=': return cmp >= 0;
      default: throw new ValidationException(`Unknown operator: ${opStr}`);
    }
  }

  private parseOperand(): AttributeValue | undefined {
    const t = this.peek();
    if (!t) return undefined;
    if (t.type === 'PLACEHOLDER') { this.consume(); return resolveValue(t.value, this.ctx); }
    if (t.type === 'NAME') {
      if (t.value === 'size') {
        this.consume();
        this.expect('LPAREN');
        const path = this.consumeName();
        this.expect('RPAREN');
        const v = getAttrByPath(this.item, path, this.ctx);
        // Bug #8: AWS returns undefined (not {N:'0'}) for missing attributes in size()
        if (!v) return undefined;
        if ('S' in v) return { N: String(v.S.length) };
        if ('B' in v) {
          const buf = v.B instanceof Uint8Array ? v.B : Buffer.from(v.B as unknown as string, 'base64');
          return { N: String(buf.length) };
        }
        if ('L' in v) return { N: String(v.L.length) };
        if ('M' in v) return { N: String(Object.keys(v.M).length) };
        if ('SS' in v) return { N: String(v.SS.length) };
        if ('NS' in v) return { N: String(v.NS.length) };
        if ('BS' in v) return { N: String(v.BS.length) };
        return { N: '0' };
      }
      this.consume();
      return getAttrByPath(this.item, t.value, this.ctx);
    }
    return undefined;
  }

  private consumeName(): string {
    const t = this.consume();
    if (t.type !== 'NAME') throw new ValidationException(`Expected name, got ${t.value}`);
    return t.value;
  }

  private consumePlaceholder(): string {
    const t = this.consume();
    if (t.type !== 'PLACEHOLDER') throw new ValidationException(`Expected placeholder, got ${t.value}`);
    return t.value;
  }

  private peek(): Token | undefined { return this.tokens[this.pos]; }
  private consume(): Token {
    const t = this.tokens[this.pos++];
    if (!t) throw new ValidationException('Unexpected end of expression');
    return t;
  }
  private expect(typeOrValue: string): void {
    const t = this.consume();
    if (t.type !== typeOrValue && t.value !== typeOrValue) {
      throw new ValidationException(`Expected '${typeOrValue}', got '${t.value}'`);
    }
  }
}

export interface EvaluateConditionOptions {
  /** Override the recursion depth cap (default 100, matching DDB nesting). */
  maxParserDepth?: number;
}

export function evaluateCondition(
  expression: string,
  item: Item,
  ctx: ExpressionContext,
  opts: EvaluateConditionOptions = {},
): boolean {
  const tokens = tokenize(expression);
  // Cheap pre-check: cap LPAREN count so we don't even start the parser on
  // pathological inputs. Each `(` adds 2 frames (parsePrimary → parseOr).
  const maxDepth = opts.maxParserDepth ?? DEFAULT_MAX_PARSER_DEPTH;
  let parens = 0;
  for (const t of tokens) {
    if (t.type === 'LPAREN') {
      parens++;
      if (parens > maxDepth) {
        throw new ParserDepthExceededError(maxDepth);
      }
    } else if (t.type === 'RPAREN') {
      parens--;
    }
  }
  return new ConditionParser(tokens, item, ctx, maxDepth).parse();
}
