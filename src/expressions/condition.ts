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
    if (/[<>!]/.test(expr[i]) || (expr[i] === '<' && expr[i + 1] === '>')) {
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

function compareAttrs(a: AttributeValue, b: AttributeValue): number {
  const ta = attrType(a), tb = attrType(b);
  if (ta !== tb) throw new ValidationException('Type mismatch in comparison');
  if ('S' in a && 'S' in b) return a.S < b.S ? -1 : a.S > b.S ? 1 : 0;
  if ('N' in a && 'N' in b) return parseFloat(a.N) < parseFloat(b.N) ? -1 : parseFloat(a.N) > parseFloat(b.N) ? 1 : 0;
  if ('BOOL' in a && 'BOOL' in b) return a.BOOL === b.BOOL ? 0 : (a.BOOL ? 1 : -1);
  if ('NULL' in a && 'NULL' in b) return 0; // Both NULL
  throw new ValidationException(`Cannot compare type ${ta}`);
}

class ConditionParser {
  private pos = 0;
  constructor(private tokens: Token[], private item: Item, private ctx: ExpressionContext) {}

  parse(): boolean {
    const result = this.parseOr();
    return result;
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
    if (this.peek()?.value === 'NOT') { this.consume(); return !this.parseNot(); }
    return this.parsePrimary();
  }

  private parsePrimary(): boolean {
    if (this.peek()?.type === 'LPAREN') {
      this.consume();
      const result = this.parseOr();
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
        if ('L' in v) return { N: String(v.L.length) };
        if ('M' in v) return { N: String(Object.keys(v.M).length) };
        if ('SS' in v) return { N: String(v.SS.length) };
        if ('NS' in v) return { N: String(v.NS.length) };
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

export function evaluateCondition(
  expression: string,
  item: Item,
  ctx: ExpressionContext,
): boolean {
  const tokens = tokenize(expression);
  return new ConditionParser(tokens, item, ctx).parse();
}
