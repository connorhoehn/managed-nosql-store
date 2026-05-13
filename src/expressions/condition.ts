import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';
import { assertSafeExpressionName } from './attribute-name-validator';

type Token = { type: 'NAME' | 'PLACEHOLDER' | 'OP' | 'LPAREN' | 'RPAREN' | 'COMMA'; value: string };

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
      let j = i + 1;
      while (j < expr.length && /[\w]/.test(expr[j])) j++;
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
      let j = i;
      while (j < expr.length && /[\w]/.test(expr[j])) j++;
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

function getAttrByPath(item: Item, path: string, ctx: ExpressionContext): AttributeValue | undefined {
  const parts = path.split('.').map(p => resolveName(p, ctx));
  let cur: AttributeValue | undefined = item[parts[0]];
  for (let i = 1; i < parts.length; i++) {
    if (!cur || !('M' in cur)) return undefined;
    cur = cur.M[parts[i]];
  }
  return cur;
}

function attrType(v: AttributeValue): string {
  return Object.keys(v)[0];
}

/**
 * Compare two decimal number strings without floating point.
 * Handles signs, leading zeros, decimal points, up to 38 significant digits.
 */
function compareDecimalStrings(aStr: string, bStr: string): number {
  const parseNum = (s: string) => {
    s = s.trim();
    let negative = false;
    if (s.startsWith('-')) { negative = true; s = s.slice(1); }
    else if (s.startsWith('+')) { s = s.slice(1); }
    // Split on decimal point
    let [intPart, fracPart] = s.split('.');
    intPart = intPart || '0';
    fracPart = fracPart || '';
    // Remove leading zeros from integer part
    intPart = intPart.replace(/^0+/, '') || '0';
    // Remove trailing zeros from fractional part
    fracPart = fracPart.replace(/0+$/, '');
    return { negative, intPart, fracPart };
  };

  const a = parseNum(aStr);
  const b = parseNum(bStr);

  // Handle zeros: -0 == 0
  const aIsZero = a.intPart === '0' && a.fracPart === '';
  const bIsZero = b.intPart === '0' && b.fracPart === '';
  if (aIsZero && bIsZero) return 0;

  // Different signs
  if (a.negative && !b.negative) return aIsZero ? 0 : -1;
  if (!a.negative && b.negative) return bIsZero ? 0 : 1;

  // Same sign — compare magnitudes
  const cmpMag = (): number => {
    // Compare integer part lengths (more digits = larger magnitude)
    if (a.intPart.length !== b.intPart.length) {
      return a.intPart.length < b.intPart.length ? -1 : 1;
    }
    // Same length integer parts — compare lexicographically
    if (a.intPart !== b.intPart) {
      return a.intPart < b.intPart ? -1 : 1;
    }
    // Integer parts equal — compare fractional parts digit by digit
    const maxFrac = Math.max(a.fracPart.length, b.fracPart.length);
    const af = a.fracPart.padEnd(maxFrac, '0');
    const bf = b.fracPart.padEnd(maxFrac, '0');
    if (af < bf) return -1;
    if (af > bf) return 1;
    return 0;
  };

  const mag = cmpMag();
  // If both negative, flip the magnitude comparison
  return a.negative ? -mag : mag;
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
    while (this.peek()?.value === 'OR') { this.consume(); left = left || this.parseAnd(); }
    return left;
  }

  private parseAnd(): boolean {
    let left = this.parseNot();
    while (this.peek()?.value === 'AND') { this.consume(); left = left && this.parseNot(); }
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
      if (!v || !('S' in v) || !('S' in prefix)) return false;
      return v.S.startsWith(prefix.S);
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
      if ('L' in v) return v.L.some(el => JSON.stringify(el) === JSON.stringify(operand));
      if ('SS' in v && 'S' in operand) return v.SS.includes(operand.S);
      if ('NS' in v && 'N' in operand) return v.NS.includes(operand.N);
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
      return compareAttrs(lhVal, lo) >= 0 && compareAttrs(lhVal, hi) <= 0;
    }
    if (opStr === 'IN') {
      this.expect('LPAREN');
      const vals: AttributeValue[] = [];
      vals.push(resolveValue(this.consumePlaceholder(), this.ctx));
      while (this.peek()?.type === 'COMMA') { this.consume(); vals.push(resolveValue(this.consumePlaceholder(), this.ctx)); }
      this.expect('RPAREN');
      if (lhVal === undefined) return false;
      return vals.some(v => JSON.stringify(v) === JSON.stringify(lhVal));
    }

    const rhVal = this.parseOperand();
    if (lhVal === undefined || rhVal === undefined) return false;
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
        if (!v) return { N: '0' };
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
