/**
 * PartiQL support: ExecuteStatement, BatchExecuteStatement, ExecuteTransaction.
 *
 * Implements a basic parser for DynamoDB-compatible PartiQL statements:
 * - SELECT * FROM "Table" WHERE pk = 'value'
 * - INSERT INTO "Table" value {'pk': 'v', 'data': 'x'}
 * - UPDATE "Table" SET data='new' WHERE pk='v'
 * - DELETE FROM "Table" WHERE pk='v'
 */
import { Item, AttributeValue } from '../types';
import { ItemStore } from '../store/ItemStore';
import { putItem } from './put-item';
import { deleteItem } from './delete-item';
import { updateItem } from './update-item';
import { ValidationException } from '../errors';
import { attributesEqual, canonicalAttribute, compareDecimalStrings, normalizeNumber } from '../expressions/decimal';
import {
  ReturnConsumedCapacity,
  ConsumedCapacity,
  buildReadCapacity,
  buildWriteCapacityWithGSIs,
  scaleConsumedCapacity,
  TRANSACTION_MULTIPLIER,
} from './capacity';

export interface ExecuteStatementInput {
  Statement: string;
  Parameters?: AttributeValue[];
  ConsistentRead?: boolean;
  NextToken?: string;
  Limit?: number;
  ReturnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface ExecuteStatementOutput {
  Items?: Item[];
  NextToken?: string;
  ConsumedCapacity?: ConsumedCapacity;
}

export interface BatchExecuteStatementInput {
  Statements: Array<{ Statement: string; Parameters?: AttributeValue[] }>;
  ReturnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface BatchExecuteStatementOutput {
  Responses: Array<{ Item?: Item; Error?: { Code: string; Message: string } }>;
  ConsumedCapacity?: ConsumedCapacity[];
}

export interface ExecuteTransactionInput {
  TransactStatements: Array<{ Statement: string; Parameters?: AttributeValue[] }>;
  ClientRequestToken?: string;
  ReturnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface ExecuteTransactionOutput {
  Responses: Array<{ Item?: Item }>;
  ConsumedCapacity?: ConsumedCapacity[];
}

// ParsedStatement — uses WhereTree for richer WHERE expressions.
type ParsedStatement =
  | { type: 'SELECT'; tableName: string; projections: string[]; where: WhereTree | null }
  | { type: 'INSERT'; tableName: string; item: Item }
  | {
      type: 'UPDATE';
      tableName: string;
      sets: Array<{ attr: string; value: AttributeValue }>;
      removes: string[];
      where: WhereTree | null;
      returning?: 'ALL_OLD' | 'ALL_NEW' | 'MODIFIED_OLD' | 'MODIFIED_NEW';
    }
  | {
      type: 'DELETE';
      tableName: string;
      where: WhereTree | null;
      returning?: 'ALL_OLD' | 'ALL_NEW' | 'MODIFIED_OLD' | 'MODIFIED_NEW';
    };

/**
 * One condition in a WHERE clause. AWS PartiQL for DynamoDB supports a
 * richer set of operators than the original `attribute = value` form:
 *
 *   = | <> | < | <= | > | >=
 *   BETWEEN value AND value
 *   IN (value, value, ...)
 *   BEGINS_WITH(attribute, value)
 *   attribute_exists(attribute) / attribute_not_exists(attribute)
 *   contains(attribute, value)
 *
 * Multiple clauses join with AND (left-to-right). OR is also supported
 * by promoting WhereClause to a discriminated tree node — handled below.
 */
type ComparisonOp = '=' | '<>' | '<' | '<=' | '>' | '>=';
export type WhereClause =
  | { kind: 'cmp'; op: ComparisonOp; attribute: string; value: AttributeValue }
  | { kind: 'between'; attribute: string; low: AttributeValue; high: AttributeValue }
  | { kind: 'in'; attribute: string; values: AttributeValue[] }
  | { kind: 'begins_with'; attribute: string; value: AttributeValue }
  | { kind: 'contains'; attribute: string; value: AttributeValue }
  | { kind: 'attribute_exists'; attribute: string; expected: boolean };

/**
 * WhereTree — the rich AST produced by the recursive-descent parser.
 * AND/OR are binary nodes; NOT is unary; leaf wraps the existing WhereClause.
 */
export type WhereTree =
  | { kind: 'and' | 'or'; left: WhereTree; right: WhereTree }
  | { kind: 'not'; inner: WhereTree }
  | { kind: 'leaf'; clause: WhereClause };

// ─────────────────────────────────────────────────────────────────────────────
// ─── Tokenizer ───────────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

// Keyword set — all matched case-insensitively. Function names are treated as
// keywords so the parser can recognise them without identifier-vs-function
// lookahead.
const KW_SET = new Set([
  'and', 'or', 'not', 'between', 'in', 'begins_with', 'contains',
  'attribute_exists', 'attribute_not_exists',
  'select', 'from', 'where', 'insert', 'into', 'value',
  'update', 'set', 'remove', 'delete', 'returning', 'all', 'old', 'new', 'modified',
]);

type TokenKind =
  | { kind: 'ident'; value: string }
  | { kind: 'string'; value: string }
  | { kind: 'number'; value: string }
  | { kind: 'param' }
  | { kind: 'op'; value: string }
  | { kind: 'kw'; value: string }
  | { kind: 'punct'; value: string }
  | { kind: 'eof' };

type Token = TokenKind & { pos: number };

function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  const len = input.length;

  while (i < len) {
    // Skip whitespace
    if (/\s/.test(input[i])) { i++; continue; }

    const pos = i;

    // Single-quoted string
    if (input[i] === "'") {
      i++; // skip opening quote
      let val = '';
      while (i < len && input[i] !== "'") {
        // Handle escaped single-quote ''
        if (input[i] === "'" && input[i + 1] === "'") { val += "'"; i += 2; continue; }
        val += input[i++];
      }
      if (i >= len) throw new ValidationException('Unterminated string literal in PartiQL');
      i++; // skip closing quote
      tokens.push({ kind: 'string', value: val, pos });
      continue;
    }

    // Double-quoted identifier (table/attribute name)
    if (input[i] === '"') {
      i++;
      let val = '';
      while (i < len && input[i] !== '"') { val += input[i++]; }
      if (i >= len) throw new ValidationException('Unterminated quoted identifier in PartiQL');
      i++;
      tokens.push({ kind: 'ident', value: val, pos });
      continue;
    }

    // Parameter placeholder
    if (input[i] === '?') {
      tokens.push({ kind: 'param', pos });
      i++;
      continue;
    }

    // Operators (longest-match first)
    if (input[i] === '<' || input[i] === '>' || input[i] === '!' || input[i] === '=') {
      let op = input[i];
      if (i + 1 < len && (input[i + 1] === '=' || input[i + 1] === '>')) {
        op += input[i + 1]; i += 2;
      } else {
        i++;
      }
      tokens.push({ kind: 'op', value: op, pos });
      continue;
    }

    // Punctuation (including braces for value objects, colon for key-value
    // pairs, and * for SELECT *)
    if ('(){},*:'.includes(input[i])) {
      tokens.push({ kind: 'punct', value: input[i], pos });
      i++;
      continue;
    }

    // Numbers (leading minus handled separately as we don't have unary minus in
    // the WHERE grammar — negative numbers appear only as literals)
    if (/[0-9]/.test(input[i]) || (input[i] === '-' && i + 1 < len && /[0-9]/.test(input[i + 1]))) {
      let num = input[i++];
      while (i < len && /[0-9.]/.test(input[i])) num += input[i++];
      tokens.push({ kind: 'number', value: num, pos });
      continue;
    }

    // Identifiers and keywords (including dotted paths like a.b.c)
    if (/[A-Za-z_]/.test(input[i])) {
      let word = '';
      while (i < len && /[A-Za-z0-9_."]/.test(input[i])) {
        // A double-quote mid-identifier closes a path segment — stop at quotes
        // that aren't part of a dotted path.
        if (input[i] === '"') break;
        word += input[i++];
      }
      const lower = word.toLowerCase();
      if (KW_SET.has(lower)) {
        tokens.push({ kind: 'kw', value: lower, pos });
      } else {
        tokens.push({ kind: 'ident', value: word, pos });
      }
      continue;
    }

    throw new ValidationException(`Unexpected character '${input[i]}' at position ${i} in PartiQL statement`);
  }

  tokens.push({ kind: 'eof', pos: len });
  return tokens;
}

// ─────────────────────────────────────────────────────────────────────────────
// ─── Parser ──────────────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

class PartiQLParser {
  private tokens: Token[];
  private pos: number = 0;
  // Parameters are consumed left-to-right as '?' tokens are encountered.
  private params: AttributeValue[];

  constructor(tokens: Token[], params: AttributeValue[]) {
    this.tokens = tokens;
    this.params = params;
  }

  private peek(): Token { return this.tokens[this.pos]; }

  private advance(): Token {
    const t = this.tokens[this.pos];
    if (t.kind !== 'eof') this.pos++;
    return t;
  }

  private expect(kind: string, value?: string): Token {
    const t = this.peek();
    const kindMatch = t.kind === kind;
    const valMatch = value === undefined || (t as { value?: string }).value === value;
    if (!kindMatch || !valMatch) {
      const got = t.kind === 'eof' ? 'end of input' : `'${(t as { value?: string }).value ?? t.kind}'`;
      const want = value ? `'${value}'` : kind;
      throw new ValidationException(`PartiQL parse error: expected ${want} but got ${got}`);
    }
    return this.advance();
  }

  private check(kind: string, value?: string): boolean {
    const t = this.peek();
    if (t.kind !== kind) return false;
    if (value !== undefined && (t as { value?: string }).value !== value) return false;
    return true;
  }

  private consumeParam(): AttributeValue {
    if (this.params.length === 0) throw new ValidationException('Not enough parameters for statement');
    return canonicalAttribute(this.params.shift()!, normalizeNumber);
  }

  // ── Top-level statement dispatchers ────────────────────────────────────────

  parseStatement(): ParsedStatement {
    const t = this.peek();
    if (t.kind === 'kw') {
      switch (t.value) {
        case 'select': return this.parseSelect();
        case 'insert': return this.parseInsert();
        case 'update': return this.parseUpdate();
        case 'delete': return this.parseDelete();
      }
    }
    throw new ValidationException(`Cannot parse PartiQL statement: unexpected token '${(t as { value?: string }).value ?? t.kind}'`);
  }

  // ── SELECT ──────────────────────────────────────────────────────────────────

  private parseSelect(): ParsedStatement {
    this.expect('kw', 'select');
    const projections = this.parseProjections();
    this.expect('kw', 'from');
    const tableName = this.parseTableName();
    let where: WhereTree | null = null;
    if (this.check('kw', 'where')) {
      this.advance();
      where = this.parseExpr();
    }
    return { type: 'SELECT', tableName, projections, where };
  }

  private parseProjections(): string[] {
    // '*' is tokenized as punct since it's not a comparison operator.
    if (this.check('punct', '*')) { this.advance(); return ['*']; }
    const projs: string[] = [];
    projs.push(this.parseAttrName());
    while (this.check('punct', ',')) {
      this.advance();
      projs.push(this.parseAttrName());
    }
    return projs;
  }

  private parseTableName(): string {
    const t = this.peek();
    if (t.kind === 'ident' || t.kind === 'string') {
      this.advance();
      return t.value;
    }
    throw new ValidationException('Expected table name');
  }

  // ── INSERT ──────────────────────────────────────────────────────────────────

  private parseInsert(): ParsedStatement {
    this.expect('kw', 'insert');
    this.expect('kw', 'into');
    const tableName = this.parseTableName();
    this.expect('kw', 'value');
    const item = this.parseValueArg();
    return { type: 'INSERT', tableName, item };
  }

  // Accepts either an inline object literal {'k': v, ...} or a bare '?'
  // parameter (which must be a Map type).
  private parseValueArg(): Item {
    if (this.check('param')) {
      this.advance();
      const av = this.consumeParam();
      if (!('M' in av)) {
        throw new ValidationException("INSERT VALUE ? parameter must be of type M (map)");
      }
      return av.M as Item;
    }
    // Otherwise parse an inline object literal. We reconstruct it as text
    // and delegate to the existing parseValueObject for now.
    return this.parseInlineObject();
  }

  private parseInlineObject(): Item {
    this.expect('punct', '{');
    const item: Item = {};
    // Empty object
    if (this.check('punct', '}')) { this.advance(); return item; }
    // 'key': value pairs
    this.parseKeyValuePair(item);
    while (this.check('punct', ',')) {
      this.advance();
      if (this.check('punct', '}')) break; // trailing comma tolerance
      this.parseKeyValuePair(item);
    }
    this.expect('punct', '}');
    return item;
  }

  private parseKeyValuePair(item: Item): void {
    // Key must be a single-quoted string
    const kt = this.peek();
    if (kt.kind !== 'string') throw new ValidationException('Expected quoted key in value object');
    this.advance();
    const key = kt.value;
    this.expect('punct', ':');
    item[key] = this.parseLiteralValue();
  }

  // ── UPDATE ──────────────────────────────────────────────────────────────────

  private parseUpdate(): ParsedStatement {
    this.expect('kw', 'update');
    const tableName = this.parseTableName();
    const { sets, removes } = this.parseSetRemove();
    let where: WhereTree | null = null;
    if (this.check('kw', 'where')) {
      this.advance();
      where = this.parseExpr();
    }
    const returning = this.parseReturning();
    return { type: 'UPDATE', tableName, sets, removes, where, ...(returning ? { returning } : {}) };
  }

  private parseSetRemove(): { sets: Array<{ attr: string; value: AttributeValue }>; removes: string[] } {
    const sets: Array<{ attr: string; value: AttributeValue }> = [];
    const removes: string[] = [];

    // At least one SET or REMOVE clause is required.
    if (!this.check('kw', 'set') && !this.check('kw', 'remove')) {
      throw new ValidationException('UPDATE statement must include SET and/or REMOVE');
    }

    while (this.check('kw', 'set') || this.check('kw', 'remove')) {
      if (this.check('kw', 'set')) {
        this.advance();
        sets.push(this.parseSetPair());
        while (this.check('punct', ',')) {
          this.advance();
          // Stop at SET/REMOVE/WHERE keywords
          if (this.check('kw', 'set') || this.check('kw', 'remove') || this.check('kw', 'where')) break;
          sets.push(this.parseSetPair());
        }
      } else {
        this.advance(); // consume 'remove'
        removes.push(this.parseAttrName());
        while (this.check('punct', ',')) {
          this.advance();
          if (this.check('kw', 'set') || this.check('kw', 'remove') || this.check('kw', 'where')) break;
          removes.push(this.parseAttrName());
        }
      }
    }

    return { sets, removes };
  }

  private parseSetPair(): { attr: string; value: AttributeValue } {
    const attr = this.parseAttrName();
    this.expect('op', '=');
    const value = this.parseLiteralValue();
    return { attr, value };
  }

  // ── DELETE ──────────────────────────────────────────────────────────────────

  private parseDelete(): ParsedStatement {
    this.expect('kw', 'delete');
    this.expect('kw', 'from');
    const tableName = this.parseTableName();
    let where: WhereTree | null = null;
    if (this.check('kw', 'where')) {
      this.advance();
      where = this.parseExpr();
    }
    const returning = this.parseReturning();
    if (returning && returning !== 'ALL_OLD') {
      throw new ValidationException('DELETE statements can only RETURN ALL OLD');
    }
    return { type: 'DELETE', tableName, where, ...(returning ? { returning } : {}) };
  }

  // ── RETURNING clause ─────────────────────────────────────────────────────────

  private parseReturning(): 'ALL_OLD' | 'ALL_NEW' | 'MODIFIED_OLD' | 'MODIFIED_NEW' | undefined {
    if (!this.check('kw', 'returning')) return undefined;
    this.advance();
    // (ALL | MODIFIED) (OLD | NEW)
    const quantifier = this.peek();
    if (quantifier.kind !== 'kw' || (quantifier.value !== 'all' && quantifier.value !== 'modified')) {
      throw new ValidationException("RETURNING expects ALL or MODIFIED");
    }
    this.advance();
    const temporal = this.peek();
    if (temporal.kind !== 'kw' || (temporal.value !== 'old' && temporal.value !== 'new')) {
      throw new ValidationException("RETURNING expects OLD or NEW after quantifier");
    }
    this.advance();
    const key = `${quantifier.value.toUpperCase()}_${temporal.value.toUpperCase()}` as
      'ALL_OLD' | 'ALL_NEW' | 'MODIFIED_OLD' | 'MODIFIED_NEW';
    return key;
  }

  // ── WHERE expression: recursive descent (OR > AND > NOT > primary) ──────────

  // parseExpr handles OR at the lowest precedence.
  parseExpr(): WhereTree {
    let left = this.parseAnd();
    while (this.check('kw', 'or')) {
      this.advance();
      const right = this.parseAnd();
      left = { kind: 'or', left, right };
    }
    return left;
  }

  private parseAnd(): WhereTree {
    let left = this.parseNot();
    while (this.check('kw', 'and')) {
      this.advance();
      const right = this.parseNot();
      left = { kind: 'and', left, right };
    }
    return left;
  }

  private parseNot(): WhereTree {
    if (this.check('kw', 'not')) {
      this.advance();
      const inner = this.parsePrimary();
      return { kind: 'not', inner };
    }
    return this.parsePrimary();
  }

  private parsePrimary(): WhereTree {
    // Parenthesized sub-expression
    if (this.check('punct', '(')) {
      // Disambiguate: function calls like BEGINS_WITH( or contains( are
      // handled by parseClause, not here. A bare '(' that precedes an
      // identifier or NOT is a grouping paren.
      this.advance(); // consume '('
      const inner = this.parseExpr();
      this.expect('punct', ')');
      return inner;
    }
    return { kind: 'leaf', clause: this.parseClause() };
  }

  // ── Individual leaf clause parsers ──────────────────────────────────────────

  private parseClause(): WhereClause {
    const t = this.peek();

    // Function-style clauses: BEGINS_WITH, contains, attribute_exists/not_exists
    if (t.kind === 'kw') {
      switch (t.value) {
        case 'begins_with': return this.parseFnClause('begins_with');
        case 'contains':    return this.parseFnClause('contains');
        case 'attribute_exists':
        case 'attribute_not_exists': return this.parseAttrExistsClause(t.value);
      }
    }

    // attribute-name-based clauses: cmp / BETWEEN / IN
    const attr = this.parseAttrName();
    const next = this.peek();

    // BETWEEN attr AND hi
    if (next.kind === 'kw' && next.value === 'between') {
      this.advance(); // consume 'between'
      const low = this.parseLiteralValue();
      this.expect('kw', 'and');
      const high = this.parseLiteralValue();
      return { kind: 'between', attribute: attr, low, high };
    }

    // IN (val, ...)
    if (next.kind === 'kw' && next.value === 'in') {
      this.advance(); // consume 'in'
      this.expect('punct', '(');
      const values: AttributeValue[] = [this.parseLiteralValue()];
      while (this.check('punct', ',')) {
        this.advance();
        values.push(this.parseLiteralValue());
      }
      this.expect('punct', ')');
      return { kind: 'in', attribute: attr, values };
    }

    // Comparison: =, <>, !=, <, <=, >, >=
    if (next.kind === 'op') {
      this.advance(); // consume operator
      const op: ComparisonOp = next.value === '!=' ? '<>' : (next.value as ComparisonOp);
      const value = this.parseLiteralValue();
      return { kind: 'cmp', op, attribute: attr, value };
    }

    throw new ValidationException(`Cannot parse WHERE condition near '${attr}'`);
  }

  private parseFnClause(fn: 'begins_with' | 'contains'): WhereClause {
    this.advance(); // consume keyword
    this.expect('punct', '(');
    const attr = this.parseAttrName();
    this.expect('punct', ',');
    const value = this.parseLiteralValue();
    this.expect('punct', ')');
    return { kind: fn, attribute: attr, value };
  }

  private parseAttrExistsClause(fn: 'attribute_exists' | 'attribute_not_exists'): WhereClause {
    this.advance(); // consume keyword
    this.expect('punct', '(');
    const attr = this.parseAttrName();
    this.expect('punct', ')');
    return { kind: 'attribute_exists', attribute: attr, expected: fn === 'attribute_exists' };
  }

  // ── Attribute name (bare ident or double-quoted, optional dotted path) ──────

  private parseAttrName(): string {
    const t = this.peek();
    if (t.kind === 'ident') { this.advance(); return t.value; }
    // Double-quoted already yielded an ident token from tokenizer.
    throw new ValidationException(`Expected attribute name, got ${t.kind === 'eof' ? 'end of input' : `'${(t as { value?: string }).value}'`}`);
  }

  // ── Literal values ────────────────────────────────────────────────────────────

  parseLiteralValue(): AttributeValue {
    const t = this.peek();
    if (t.kind === 'param') { this.advance(); return this.consumeParam(); }
    if (t.kind === 'string') { this.advance(); return { S: t.value }; }
    if (t.kind === 'number') { this.advance(); return { N: normalizeNumber(t.value) }; }
    if (t.kind === 'kw' && t.value === 'true') { this.advance(); return { BOOL: true }; }
    if (t.kind === 'kw' && t.value === 'false') { this.advance(); return { BOOL: false }; }
    if (t.kind === 'kw' && t.value === 'null') { this.advance(); return { NULL: true }; }
    throw new ValidationException(`Expected literal value, got ${t.kind === 'eof' ? 'end of input' : `'${(t as { value?: string }).value}'`}`);
  }
}

/**
 * Parse a PartiQL statement using the Pratt / recursive-descent parser.
 */
function parseStatement(statement: string, parameters?: AttributeValue[]): ParsedStatement {
  const params = parameters ? [...parameters] : [];
  const tokens = tokenize(statement.trim());
  const parser = new PartiQLParser(tokens, params);
  const parsed = parser.parseStatement();
  // Ensure all input was consumed (the final token should be eof).
  const leftover = parser['peek']();
  if (leftover.kind !== 'eof') {
    throw new ValidationException(
      `Unexpected token '${(leftover as { value?: string }).value ?? leftover.kind}' after end of statement`,
    );
  }
  return parsed;
}

// ─────────────────────────────────────────────────────────────────────────────
// ─── Evaluator ───────────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Evaluate a WhereTree against an item. AND/OR short-circuit; NOT inverts.
 * Leaf delegates to the existing evaluateClause function.
 */
function evaluateTree(tree: WhereTree, item: Item): boolean {
  switch (tree.kind) {
    case 'and':
      return evaluateTree(tree.left, item) && evaluateTree(tree.right, item);
    case 'or':
      return evaluateTree(tree.left, item) || evaluateTree(tree.right, item);
    case 'not':
      return !evaluateTree(tree.inner, item);
    case 'leaf':
      return evaluateClause(tree.clause, item);
  }
}

/**
 * Walk the tree collecting all top-level AND-connected equality clauses on
 * key attributes. Used by the executor to decide if a point-read is safe.
 *
 * Returns null if ANY OR or NOT node is encountered at the root AND-chain
 * level (forcing a scan).
 */
function extractKeyEqualities(
  tree: WhereTree,
  hashKeyName: string,
  sortKeyName: string | undefined,
): Record<string, AttributeValue> | null {
  const key: Record<string, AttributeValue> = {};

  function walk(node: WhereTree): boolean {
    if (node.kind === 'or' || node.kind === 'not') return false;
    if (node.kind === 'and') {
      return walk(node.left) && walk(node.right);
    }
    // leaf — equality on a key attribute contributes; everything else is ok
    if (node.kind === 'leaf') {
      const c = node.clause;
      if (c.kind === 'cmp' && c.op === '=') {
        if (c.attribute === hashKeyName || c.attribute === sortKeyName) {
          key[c.attribute] = c.value;
        }
      }
      return true;
    }
    return true;
  }

  const ok = walk(tree);
  return ok ? key : null;
}

/**
 * Determine if a WHERE tree is a pure point-read (hash+sort equality only,
 * no OR/NOT, all leaf predicates are = on key columns).
 */
function isPureKeyEquality(
  tree: WhereTree,
  hashKeyName: string,
  sortKeyName: string | undefined,
): boolean {
  function walk(node: WhereTree): boolean {
    if (node.kind === 'or' || node.kind === 'not') return false;
    if (node.kind === 'and') return walk(node.left) && walk(node.right);
    if (node.kind === 'leaf') {
      const c = node.clause;
      return c.kind === 'cmp' && c.op === '=' &&
        (c.attribute === hashKeyName || c.attribute === sortKeyName);
    }
    return false;
  }
  return walk(tree);
}

// ─────────────────────────────────────────────────────────────────────────────
// ─── executeStatement ────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

// ─────────────────────────────────────────────────────────────────────────────
// ─── NextToken encoding / decoding ───────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Build a stable hash for a PartiQL statement so tokens issued for one
 * query cannot be replayed against another. SHA-256 would be ideal but
 * we keep this dep-free: a 32-bit Bernstein djb2 hash encoded as an 8-char
 * hex string is more than sufficient as a binding check — its purpose is
 * detecting accidental token reuse across different statements, not
 * cryptographic security.
 */
function statementHash(statement: string): string {
  let h = 5381;
  for (let i = 0; i < statement.length; i++) {
    h = (((h << 5) + h) ^ statement.charCodeAt(i)) >>> 0;
  }
  return h.toString(16).padStart(8, '0');
}

function encodeNextToken(offset: number, statement: string): string {
  return Buffer.from(JSON.stringify({ offset, statementHash: statementHash(statement) })).toString('base64');
}

function decodeNextToken(token: string, statement: string): number {
  let parsed: { offset?: number; statementHash?: string };
  try {
    parsed = JSON.parse(Buffer.from(token, 'base64').toString('utf8'));
  } catch {
    throw new ValidationException('Invalid NextToken');
  }
  if (typeof parsed.offset !== 'number' || typeof parsed.statementHash !== 'string') {
    throw new ValidationException('Invalid NextToken');
  }
  if (parsed.statementHash !== statementHash(statement)) {
    throw new ValidationException('NextToken was issued for a different statement');
  }
  return parsed.offset;
}

export function executeStatement(store: ItemStore, input: ExecuteStatementInput): ExecuteStatementOutput {
  const parsed = parseStatement(input.Statement, input.Parameters ? [...input.Parameters] : undefined);
  const rcc = input.ReturnConsumedCapacity;
  const consistentRead = !!input.ConsistentRead;

  const attachReadCC = (items: Item[]): ExecuteStatementOutput => {
    const cc = buildReadCapacity(rcc, parsed.tableName, items, consistentRead);
    return { Items: items, ...(cc ? { ConsumedCapacity: cc } : {}) };
  };

  switch (parsed.type) {
    case 'SELECT': {
      const schema = store.getSchema(parsed.tableName);
      const where = parsed.where;

      // Resolve pagination offset from NextToken if provided.
      const pageOffset = input.NextToken
        ? decodeNextToken(input.NextToken, input.Statement)
        : 0;
      const pageLimit = input.Limit; // undefined = no limit

      /**
       * Apply post-filter pagination: slice [offset, offset+limit) from the
       * full filtered result set, emit NextToken when there are more rows.
       * AWS applies Limit AFTER the filter pass.
       */
      const paginateResult = (filteredItems: Item[], scannedForCC: Item[]): ExecuteStatementOutput => {
        const sliced = pageLimit !== undefined
          ? filteredItems.slice(pageOffset, pageOffset + pageLimit)
          : filteredItems.slice(pageOffset);
        const nextOffset = pageOffset + sliced.length;
        const hasMore = pageLimit !== undefined && nextOffset < filteredItems.length;
        const nextToken = hasMore ? encodeNextToken(nextOffset, input.Statement) : undefined;
        const cc = buildReadCapacity(rcc, parsed.tableName, scannedForCC, consistentRead);
        return {
          Items: sliced,
          ...(nextToken ? { NextToken: nextToken } : {}),
          ...(cc ? { ConsumedCapacity: cc } : {}),
        };
      };

      if (where === null) {
        // No WHERE clause — full scan
        const scanned = store.scan(parsed.tableName);
        let items = applyProjections(scanned as Item[], parsed.projections);
        return paginateResult(items, scanned);
      }

      const keyEqualities = extractKeyEqualities(where, schema.hashKey.name, schema.sortKey?.name);
      const hasHashKey = keyEqualities !== null && keyEqualities[schema.hashKey.name] !== undefined;
      const hasSortKey = !schema.sortKey || (keyEqualities !== null && keyEqualities[schema.sortKey.name] !== undefined);
      const pureKey = where ? isPureKeyEquality(where, schema.hashKey.name, schema.sortKey?.name) : false;

      if (hasHashKey && hasSortKey && pureKey) {
        // Point read — at most 1 item, pagination trivially applies
        const item = store.get(parsed.tableName, keyEqualities!);
        if (!item) return attachReadCC([]);
        const items = applyProjections([item], parsed.projections);
        const cc = buildReadCapacity(rcc, parsed.tableName, [item], consistentRead);
        return { Items: items, ...(cc ? { ConsumedCapacity: cc } : {}) };
      } else if (hasHashKey && keyEqualities !== null) {
        // Hash-key query + filter
        const hashKeyValue = keyEqualities[schema.hashKey.name];
        const scanned = store.queryByHashKey(parsed.tableName, schema.hashKey.name, hashKeyValue);
        let items = scanned.filter(item => evaluateTree(where, item));
        items = applyProjections(items, parsed.projections);
        return paginateResult(items, scanned);
      } else {
        // Full scan with tree-based filter
        const scanned = store.scan(parsed.tableName);
        let items = scanned.filter(item => evaluateTree(where, item));
        items = applyProjections(items, parsed.projections);
        return paginateResult(items, scanned);
      }
    }

    case 'INSERT': {
      putItem(store, { tableName: parsed.tableName, item: parsed.item });
      const schema = store.getSchema(parsed.tableName);
      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, parsed.item, schema);
      return cc ? { ConsumedCapacity: cc } : {};
    }

    case 'UPDATE': {
      const where = parsed.where;
      if (!where) throw new ValidationException('UPDATE requires a WHERE clause');

      const schema = store.getSchema(parsed.tableName);
      const keyEqualities = extractKeyEqualities(where, schema.hashKey.name, schema.sortKey?.name);
      if (!keyEqualities || keyEqualities[schema.hashKey.name] === undefined) {
        throw new ValidationException('UPDATE WHERE must identify a unique item via key equality');
      }
      const key = keyEqualities;

      const preImage = store.get(parsed.tableName, key);
      const exprAttrValues: Record<string, AttributeValue> = {};
      const setParts: string[] = [];
      parsed.sets.forEach((s, idx) => {
        const placeholder = `:v${idx}`;
        setParts.push(`${s.attr} = ${placeholder}`);
        exprAttrValues[placeholder] = s.value;
      });
      const removeParts = parsed.removes ?? [];
      const updateExpressionPieces: string[] = [];
      if (setParts.length > 0) updateExpressionPieces.push(`SET ${setParts.join(', ')}`);
      if (removeParts.length > 0) updateExpressionPieces.push(`REMOVE ${removeParts.join(', ')}`);
      if (updateExpressionPieces.length === 0) {
        throw new ValidationException('UPDATE statement must include SET and/or REMOVE');
      }
      const updateExpression = updateExpressionPieces.join(' ');

      // Map RETURNING to updateItem returnValues
      type UpdateReturnValues = 'NONE' | 'ALL_OLD' | 'ALL_NEW' | 'UPDATED_OLD' | 'UPDATED_NEW';
      const returningMap: Record<string, UpdateReturnValues> = {
        ALL_OLD: 'ALL_OLD', ALL_NEW: 'ALL_NEW',
        MODIFIED_OLD: 'UPDATED_OLD', MODIFIED_NEW: 'UPDATED_NEW',
      };
      const rv: UpdateReturnValues = parsed.returning ? returningMap[parsed.returning] : 'NONE';

      const updateResult = updateItem(store, {
        tableName: parsed.tableName,
        key,
        updateExpression,
        expressionAttributeValues: Object.keys(exprAttrValues).length > 0 ? exprAttrValues : undefined,
        returnValues: rv,
      });

      const postImage = store.get(parsed.tableName, key);
      const preBytes = preImage ? JSON.stringify(preImage).length : 0;
      const postBytes = postImage ? JSON.stringify(postImage).length : 0;
      const capacityImage = postBytes >= preBytes ? (postImage ?? key) : (preImage ?? key);
      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, capacityImage, schema);

      const output: ExecuteStatementOutput = cc ? { ConsumedCapacity: cc } : {};
      if (parsed.returning && updateResult.attributes) {
        output.Items = [updateResult.attributes];
      }
      return output;
    }

    case 'DELETE': {
      const where = parsed.where;
      if (!where) throw new ValidationException('DELETE requires a WHERE clause');

      const schema = store.getSchema(parsed.tableName);
      const keyEqualities = extractKeyEqualities(where, schema.hashKey.name, schema.sortKey?.name);
      if (!keyEqualities || keyEqualities[schema.hashKey.name] === undefined) {
        throw new ValidationException('DELETE WHERE must identify a unique item via key equality');
      }
      const key = keyEqualities;
      const existing = store.get(parsed.tableName, key);

      const deleteResult = deleteItem(store, {
        tableName: parsed.tableName,
        key,
        returnValues: parsed.returning === 'ALL_OLD' ? 'ALL_OLD' : 'NONE',
      });

      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, existing ?? key, schema);
      const output: ExecuteStatementOutput = cc ? { ConsumedCapacity: cc } : {};
      if (parsed.returning && deleteResult.attributes) {
        output.Items = [deleteResult.attributes];
      }
      return output;
    }
  }
}

/** Apply column projections to a list of items. Mutates nothing. */
function applyProjections(items: Item[], projections: string[]): Item[] {
  if (projections[0] === '*') return items;
  return items.map(item => {
    const projected: Item = {};
    for (const proj of projections) {
      if (Object.prototype.hasOwnProperty.call(item, proj)) projected[proj] = item[proj];
    }
    return projected;
  });
}

/**
 * Evaluate a single WhereClause against an item. Returns true iff the
 * item satisfies it. Comparison ordering for non-numeric types uses
 * stringified-JSON lexical comparison (matches the convention used
 * elsewhere in this codebase).
 */
function evaluateClause(clause: WhereClause, item: Item): boolean {
  const val = item[clause.attribute];

  if (clause.kind === 'attribute_exists') {
    return clause.expected ? val !== undefined : val === undefined;
  }
  if (val === undefined) return false;

  switch (clause.kind) {
    case 'cmp':
      return compareValues(val, clause.value, clause.op);
    case 'between':
      return (
        compareValues(val, clause.low, '>=') && compareValues(val, clause.high, '<=')
      );
    case 'in':
      return clause.values.some(v => attrEq(val, v));
    case 'begins_with': {
      // AttributeValue is a discriminated union; accessing via `in` keeps
      // TS happy without widening.
      if (!('S' in val) || !('S' in clause.value)) return false;
      return val.S.startsWith(clause.value.S);
    }
    case 'contains': {
      const cv = clause.value;
      // Strings: substring match.
      if ('S' in val && 'S' in cv) return val.S.includes(cv.S);
      // String set: element membership.
      if ('SS' in val && 'S' in cv) return val.SS.includes(cv.S);
      // Number set: element membership (by string equality of the N form).
      if ('NS' in val && 'N' in cv) return val.NS.includes(cv.N);
      // List: deep-equality membership over the element list.
      if ('L' in val) return val.L.some(x => attrEq(x, cv));
      return false;
    }
  }
}

function attrEq(a: AttributeValue, b: AttributeValue): boolean {
  return attributesEqual(a, b);
}

/**
 * Type-aware comparison for the 6 PartiQL comparison operators. Numeric
 * attributes compare as decimals; strings compare lexically;
 * other types compare via stringified-JSON equality with '=' / '<>' only
 * (ordering on a Map or List is not well-defined in DynamoDB).
 */
function compareValues(a: AttributeValue, b: AttributeValue, op: ComparisonOp): boolean {
  // Numeric path
  if ('N' in a && 'N' in b) {
    const x = compareDecimalStrings(a.N, b.N);
    const y = 0;
    switch (op) {
      case '=': return x === y;
      case '<>': return x !== y;
      case '<': return x < y;
      case '<=': return x <= y;
      case '>': return x > y;
      case '>=': return x >= y;
    }
  }
  // String path
  if ('S' in a && 'S' in b) {
    const x = a.S;
    const y = b.S;
    switch (op) {
      case '=': return x === y;
      case '<>': return x !== y;
      case '<': return x < y;
      case '<=': return x <= y;
      case '>': return x > y;
      case '>=': return x >= y;
    }
  }
  // Mixed / non-orderable types: only equality/inequality is well-defined.
  if (op === '=') return attrEq(a, b);
  if (op === '<>') return !attrEq(a, b);
  return false;
}


/**
 * Execute a batch of PartiQL statements.
 */
export function batchExecuteStatement(store: ItemStore, input: BatchExecuteStatementInput): BatchExecuteStatementOutput {
  const responses: Array<{ Item?: Item; Error?: { Code: string; Message: string } }> = [];
  const consumedCapacity: ConsumedCapacity[] = [];
  const rcc = input.ReturnConsumedCapacity;

  for (const stmt of input.Statements) {
    try {
      const result = executeStatement(store, {
        Statement: stmt.Statement,
        Parameters: stmt.Parameters,
        ReturnConsumedCapacity: rcc,
      });
      if (result.Items && result.Items.length > 0) {
        responses.push({ Item: result.Items[0] });
      } else {
        responses.push({});
      }
      if (result.ConsumedCapacity) consumedCapacity.push(result.ConsumedCapacity);
    } catch (err) {
      const error = err as Error;
      responses.push({ Error: { Code: error.name || 'ValidationException', Message: error.message } });
    }
  }

  return {
    Responses: responses,
    ...(rcc && rcc !== 'NONE' && consumedCapacity.length > 0 ? { ConsumedCapacity: consumedCapacity } : {}),
  };
}

/**
 * Execute a transaction of PartiQL statements.
 *
 * Per DDB, transactional PartiQL ops consume 2× the capacity of an
 * equivalent non-transactional statement. Aggregation is per-table.
 */
export function executeTransaction(store: ItemStore, input: ExecuteTransactionInput): ExecuteTransactionOutput {
  const responses: Array<{ Item?: Item }> = [];
  const rcc = input.ReturnConsumedCapacity;

  // Aggregate ConsumedCapacity per table across all statements, then apply
  // the 2× transaction multiplier.
  const perTable = new Map<string, ConsumedCapacity>();
  for (const stmt of input.TransactStatements) {
    const result = executeStatement(store, {
      Statement: stmt.Statement,
      Parameters: stmt.Parameters,
      ReturnConsumedCapacity: rcc,
    });
    if (result.Items && result.Items.length > 0) {
      responses.push({ Item: result.Items[0] });
    } else {
      responses.push({});
    }
    if (result.ConsumedCapacity) {
      const existing = perTable.get(result.ConsumedCapacity.TableName);
      if (!existing) {
        perTable.set(result.ConsumedCapacity.TableName, { ...result.ConsumedCapacity });
      } else {
        existing.CapacityUnits = (existing.CapacityUnits ?? 0) + (result.ConsumedCapacity.CapacityUnits ?? 0);
        existing.ReadCapacityUnits = (existing.ReadCapacityUnits ?? 0) + (result.ConsumedCapacity.ReadCapacityUnits ?? 0);
        existing.WriteCapacityUnits = (existing.WriteCapacityUnits ?? 0) + (result.ConsumedCapacity.WriteCapacityUnits ?? 0);
      }
    }
  }

  const scaled: ConsumedCapacity[] = [];
  for (const cc of perTable.values()) {
    const s = scaleConsumedCapacity(cc, TRANSACTION_MULTIPLIER);
    if (s) scaled.push(s);
  }

  return {
    Responses: responses,
    ...(rcc && rcc !== 'NONE' && scaled.length > 0 ? { ConsumedCapacity: scaled } : {}),
  };
}
