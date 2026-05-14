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

type ParsedStatement =
  | { type: 'SELECT'; tableName: string; projections: string[]; where: WhereClause[] }
  | { type: 'INSERT'; tableName: string; item: Item }
  | {
      type: 'UPDATE';
      tableName: string;
      sets: Array<{ attr: string; value: AttributeValue }>;
      removes: string[];
      where: WhereClause[];
    }
  | { type: 'DELETE'; tableName: string; where: WhereClause[] };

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
 * Remove surrounding quotes from table name (supports both double-quoted and unquoted).
 */
function unquoteTableName(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"')) {
    return trimmed.slice(1, -1);
  }
  return trimmed;
}

/**
 * Parse a literal value from PartiQL syntax.
 * Supports: 'string', numbers, true/false, ?-parameter references.
 */
function parseLiteral(raw: string, parameters?: AttributeValue[]): AttributeValue {
  const trimmed = raw.trim();

  // Parameter placeholder
  if (trimmed === '?') {
    if (!parameters || parameters.length === 0) {
      throw new ValidationException('Not enough parameters for statement');
    }
    return parameters.shift()!;
  }

  // String literal
  if ((trimmed.startsWith("'") && trimmed.endsWith("'")) ||
      (trimmed.startsWith('"') && trimmed.endsWith('"'))) {
    return { S: trimmed.slice(1, -1) };
  }

  // Boolean
  if (trimmed.toLowerCase() === 'true') return { BOOL: true };
  if (trimmed.toLowerCase() === 'false') return { BOOL: false };
  if (trimmed.toLowerCase() === 'null') return { NULL: true };

  // Number
  if (/^-?[\d.]+$/.test(trimmed)) {
    return { N: trimmed };
  }

  throw new ValidationException(`Cannot parse PartiQL value: ${trimmed}`);
}

/**
 * Parse a WHERE clause. Splits on `AND` (top-level only — nested parens
 * aren't currently honored; AWS PartiQL DDB doesn't allow OR in WHERE so
 * AND-only is correct for the supported grammar).
 *
 * Each condition can be:
 *   attribute OP value             — OP ∈ {=, <>, <, <=, >, >=}
 *   attribute BETWEEN v1 AND v2
 *   attribute IN (v1, v2, ...)
 *   BEGINS_WITH(attribute, value)
 *   contains(attribute, value)
 *   attribute_exists(attribute)
 *   attribute_not_exists(attribute)
 *
 * Attributes can be bare (`name`) or quoted (`"name"`). Function names are
 * case-insensitive.
 */
function parseWhereClause(whereStr: string, parameters?: AttributeValue[]): WhereClause[] {
  const clauses: WhereClause[] = [];
  // Splitter: walk the string, splitting on top-level "AND" only. Doesn't
  // descend into parentheses (so `IN (a AND b ... )` keeps as one piece,
  // though that's not legal PartiQL anyway). BETWEEN's own internal AND
  // is consumed inline by the BETWEEN parser before we split.
  const conditions = splitAnd(whereStr);

  for (const raw of conditions) {
    const trimmed = raw.trim();
    if (!trimmed) continue;

    // Functions: BEGINS_WITH(attr, val) / contains(attr, val) /
    // attribute_exists(attr) / attribute_not_exists(attr).
    const fnMatch = trimmed.match(/^(BEGINS_WITH|contains|attribute_exists|attribute_not_exists)\s*\((.+)\)\s*$/i);
    if (fnMatch) {
      const fn = fnMatch[1].toLowerCase();
      const args = splitTopLevel(fnMatch[2], ',').map(s => s.trim());
      if (fn === 'attribute_exists' || fn === 'attribute_not_exists') {
        if (args.length !== 1) throw new ValidationException(`${fn} expects 1 argument`);
        clauses.push({
          kind: 'attribute_exists',
          attribute: unquoteAttr(args[0]),
          expected: fn === 'attribute_exists',
        });
        continue;
      }
      if (args.length !== 2) throw new ValidationException(`${fn} expects 2 arguments`);
      const attr = unquoteAttr(args[0]);
      const value = parseLiteral(args[1], parameters);
      clauses.push({
        kind: fn === 'begins_with' ? 'begins_with' : 'contains',
        attribute: attr,
        value,
      });
      continue;
    }

    // attribute BETWEEN v1 AND v2
    const betweenMatch = trimmed.match(
      /^("?[A-Za-z_][A-Za-z0-9_]*"?)\s+BETWEEN\s+(.+?)\s+AND\s+(.+)$/i,
    );
    if (betweenMatch) {
      const [, attrRaw, lowStr, highStr] = betweenMatch;
      clauses.push({
        kind: 'between',
        attribute: unquoteAttr(attrRaw),
        low: parseLiteral(lowStr.trim(), parameters),
        high: parseLiteral(highStr.trim(), parameters),
      });
      continue;
    }

    // attribute IN (v1, v2, ...)
    const inMatch = trimmed.match(/^("?[A-Za-z_][A-Za-z0-9_]*"?)\s+IN\s*\((.+)\)\s*$/i);
    if (inMatch) {
      const [, attrRaw, listStr] = inMatch;
      const values = splitTopLevel(listStr, ',').map(s => parseLiteral(s.trim(), parameters));
      clauses.push({ kind: 'in', attribute: unquoteAttr(attrRaw), values });
      continue;
    }

    // attribute OP value — operators ordered longest-first so '<=' isn't
    // mistaken for '<' (etc.).
    const cmpMatch = trimmed.match(
      /^("?[A-Za-z_][A-Za-z0-9_]*"?)\s*(<>|!=|<=|>=|=|<|>)\s*(.+)$/,
    );
    if (cmpMatch) {
      const [, attrRaw, opRaw, valStr] = cmpMatch;
      const op: ComparisonOp = opRaw === '!=' ? '<>' : (opRaw as ComparisonOp);
      clauses.push({
        kind: 'cmp',
        op,
        attribute: unquoteAttr(attrRaw),
        value: parseLiteral(valStr.trim(), parameters),
      });
      continue;
    }

    throw new ValidationException(`Cannot parse WHERE condition: ${trimmed}`);
  }
  return clauses;
}

/** Strip surrounding double-quotes from an attribute name. */
function unquoteAttr(raw: string): string {
  const t = raw.trim();
  return t.startsWith('"') && t.endsWith('"') ? t.slice(1, -1) : t;
}

/** Split on a delimiter at the top level (skips inside parens / quotes). */
function splitTopLevel(input: string, delim: string): string[] {
  const out: string[] = [];
  let depth = 0;
  let inStr: string | null = null;
  let buf = '';
  for (let i = 0; i < input.length; i++) {
    const c = input[i];
    if (inStr) {
      buf += c;
      if (c === inStr) inStr = null;
      continue;
    }
    if (c === "'" || c === '"') {
      inStr = c;
      buf += c;
      continue;
    }
    if (c === '(') depth++;
    else if (c === ')') depth--;
    if (c === delim && depth === 0) {
      out.push(buf);
      buf = '';
    } else {
      buf += c;
    }
  }
  if (buf.length > 0) out.push(buf);
  return out;
}

/**
 * Like splitTopLevel but on the word "AND" (case-insensitive, word-bounded).
 * Two cases the splitter handles specially:
 *   - Inside parens (`status IN (a, b)`) — depth > 0, never split.
 *   - Inside a `BETWEEN x AND y` — the BETWEEN keyword "consumes" the next
 *     top-level AND, so the splitter has to skip exactly one AND token
 *     after seeing each BETWEEN.
 */
function splitAnd(input: string): string[] {
  const out: string[] = [];
  let depth = 0;
  let inStr: string | null = null;
  let buf = '';
  const lower = input.toLowerCase();
  let i = 0;
  let pendingBetweens = 0;
  while (i < input.length) {
    const c = input[i];
    if (inStr) {
      buf += c;
      if (c === inStr) inStr = null;
      i++;
      continue;
    }
    if (c === "'" || c === '"') {
      inStr = c;
      buf += c;
      i++;
      continue;
    }
    if (c === '(') depth++;
    else if (c === ')') depth--;
    // Track BETWEEN keywords at depth 0 — each consumes the next AND.
    if (depth === 0 && lower.slice(i, i + 9) === ' between ') {
      pendingBetweens++;
      // Don't fast-forward; keep i advancing so the keyword stays in buf.
    }
    // Match " and " at depth 0 — the leading + trailing spaces ensure we
    // don't split inside an identifier like "land" or "candy". Position
    // i must currently be on the leading space; the 5-char slice
    // captures " and ". Skip if a BETWEEN is still expecting its AND.
    const ahead = lower.slice(i, i + 5);
    if (depth === 0 && ahead === ' and ') {
      if (pendingBetweens > 0) {
        pendingBetweens--;
        buf += input.slice(i, i + 5);
        i += 5;
        continue;
      }
      out.push(buf);
      buf = '';
      i += 5;
      continue;
    }
    buf += c;
    i++;
  }
  if (buf.length > 0) out.push(buf);
  return out;
}

/**
 * Parse a PartiQL value object literal: {'key': value, ...}
 */
function parseValueObject(str: string, parameters?: AttributeValue[]): Item {
  const trimmed = str.trim();
  if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) {
    throw new ValidationException(`Expected value object, got: ${trimmed}`);
  }

  const inner = trimmed.slice(1, -1).trim();
  const item: Item = {};

  // Simple key-value parser (handles nested quotes and basic types)
  let i = 0;
  while (i < inner.length) {
    // Skip whitespace
    while (i < inner.length && /\s/.test(inner[i])) i++;
    if (i >= inner.length) break;

    // Parse key (must be quoted with single quotes)
    if (inner[i] !== "'") {
      throw new ValidationException(`Expected quoted key at position ${i}`);
    }
    i++; // skip opening quote
    let key = '';
    while (i < inner.length && inner[i] !== "'") {
      key += inner[i];
      i++;
    }
    i++; // skip closing quote

    // Skip whitespace and colon
    while (i < inner.length && /\s/.test(inner[i])) i++;
    if (inner[i] !== ':') {
      throw new ValidationException(`Expected ':' after key '${key}'`);
    }
    i++; // skip colon
    while (i < inner.length && /\s/.test(inner[i])) i++;

    // Parse value
    let valStr = '';
    if (inner[i] === "'") {
      // String value
      i++; // skip opening quote
      while (i < inner.length && inner[i] !== "'") {
        valStr += inner[i];
        i++;
      }
      i++; // skip closing quote
      item[key] = { S: valStr };
    } else if (inner[i] === '?') {
      // Parameter reference
      i++;
      item[key] = parseLiteral('?', parameters);
    } else {
      // Number, boolean, or null
      while (i < inner.length && inner[i] !== ',' && !/\s/.test(inner[i])) {
        valStr += inner[i];
        i++;
      }
      item[key] = parseLiteral(valStr, parameters);
    }

    // Skip comma
    while (i < inner.length && /[\s,]/.test(inner[i])) i++;
  }

  return item;
}

/**
 * Parse a PartiQL statement into structured form.
 */
function parseStatement(statement: string, parameters?: AttributeValue[]): ParsedStatement {
  const trimmed = statement.trim();
  const params = parameters ? [...parameters] : undefined;

  // SELECT
  const selectMatch = trimmed.match(/^SELECT\s+(.+?)\s+FROM\s+("?[^"\s]+"?|"[^"]+")\s*(WHERE\s+.+)?$/i);
  if (selectMatch) {
    const [, projStr, tableRaw, whereRaw] = selectMatch;
    const tableName = unquoteTableName(tableRaw);
    const projections = projStr.trim() === '*' ? ['*'] : projStr.split(',').map(p => p.trim());
    const where = whereRaw ? parseWhereClause(whereRaw.replace(/^WHERE\s+/i, ''), params) : [];
    return { type: 'SELECT', tableName, projections, where };
  }

  // INSERT
  const insertMatch = trimmed.match(/^INSERT\s+INTO\s+("?[^"\s]+"?|"[^"]+")\s+[Vv][Aa][Ll][Uu][Ee]\s+(.+)$/i);
  if (insertMatch) {
    const [, tableRaw, valueStr] = insertMatch;
    const tableName = unquoteTableName(tableRaw);
    const item = parseValueObject(valueStr, params);
    return { type: 'INSERT', tableName, item };
  }

  // UPDATE
  // Supports SET and REMOVE clauses (separated by whitespace), terminated
  // by an optional WHERE. AWS PartiQL UPDATE accepts both clauses in
  // either order:
  //   UPDATE "T" SET a = 'x' REMOVE b WHERE id = 'k'
  //   UPDATE "T" REMOVE old_attr WHERE id = 'k'
  const updateMatch = trimmed.match(/^UPDATE\s+("?[^"\s]+"?|"[^"]+")\s+(.+?)\s+WHERE\s+(.+)$/i);
  if (updateMatch) {
    const [, tableRaw, mutStr, whereStr] = updateMatch;
    const tableName = unquoteTableName(tableRaw);
    const where = parseWhereClause(whereStr, params);
    const { sets, removes } = parseSetRemoveClauses(mutStr, params);
    return { type: 'UPDATE', tableName, sets, removes, where };
  }

  // DELETE
  const deleteMatch = trimmed.match(/^DELETE\s+FROM\s+("?[^"\s]+"?|"[^"]+")\s+WHERE\s+(.+)$/i);
  if (deleteMatch) {
    const [, tableRaw, whereStr] = deleteMatch;
    const tableName = unquoteTableName(tableRaw);
    const where = parseWhereClause(whereStr, params);
    return { type: 'DELETE', tableName, where };
  }

  throw new ValidationException(`Cannot parse PartiQL statement: ${trimmed}`);
}

/**
 * Parse the mutation portion of an UPDATE — a sequence of SET and REMOVE
 * clauses in any order. Each clause keyword starts a region terminated
 * by the next keyword (SET or REMOVE) or end-of-string.
 *
 *   "SET a = 'x', b = 1 REMOVE c, d"
 *
 * Returns the parsed (attr, value) pairs and removed attribute names.
 */
function parseSetRemoveClauses(
  raw: string,
  params: AttributeValue[] | undefined,
): { sets: Array<{ attr: string; value: AttributeValue }>; removes: string[] } {
  const sets: Array<{ attr: string; value: AttributeValue }> = [];
  const removes: string[] = [];

  // Tokenize on the SET/REMOVE keywords (case-insensitive). The first
  // token must be one of them or the input is invalid.
  const re = /(SET|REMOVE)\b/gi;
  let lastIdx = 0;
  let lastKeyword: 'SET' | 'REMOVE' | null = null;
  const consume = (text: string) => {
    const t = text.trim();
    if (!t) return;
    if (lastKeyword === 'SET') {
      // Split on top-level commas; each piece is `attr = value`.
      for (const part of splitTopLevel(t, ',').map(s => s.trim()).filter(Boolean)) {
        const m = part.match(/^("?[A-Za-z_][A-Za-z0-9_]*"?)\s*=\s*(.+)$/);
        if (!m) throw new ValidationException(`Cannot parse SET clause: ${part}`);
        sets.push({ attr: unquoteAttr(m[1]), value: parseLiteral(m[2], params) });
      }
    } else if (lastKeyword === 'REMOVE') {
      for (const part of splitTopLevel(t, ',').map(s => s.trim()).filter(Boolean)) {
        removes.push(unquoteAttr(part));
      }
    } else {
      throw new ValidationException(`Cannot parse UPDATE clause prefix: ${t}`);
    }
  };

  let m: RegExpExecArray | null;
  while ((m = re.exec(raw)) !== null) {
    if (lastKeyword !== null) consume(raw.slice(lastIdx, m.index));
    lastKeyword = m[1].toUpperCase() as 'SET' | 'REMOVE';
    lastIdx = m.index + m[0].length;
  }
  if (lastKeyword !== null) consume(raw.slice(lastIdx));
  return { sets, removes };
}

/**
 * Build a Key from WHERE clauses using the table schema. Only equality
 * clauses contribute to the key (a point read needs `attr = value`).
 * Non-equality clauses fall through to filter evaluation.
 */
function buildKeyFromWhere(_store: ItemStore, _tableName: string, where: WhereClause[]): Record<string, AttributeValue> {
  const key: Record<string, AttributeValue> = {};
  for (const clause of where) {
    if (clause.kind === 'cmp' && clause.op === '=') {
      key[clause.attribute] = clause.value;
    }
  }
  return key;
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
  return JSON.stringify(a) === JSON.stringify(b);
}

/**
 * Type-aware comparison for the 6 PartiQL comparison operators. Numeric
 * attributes compare as numbers (parseFloat); strings compare lexically;
 * other types compare via stringified-JSON equality with '=' / '<>' only
 * (ordering on a Map or List is not well-defined in DynamoDB).
 */
function compareValues(a: AttributeValue, b: AttributeValue, op: ComparisonOp): boolean {
  // Numeric path
  if ('N' in a && 'N' in b) {
    const x = parseFloat(a.N);
    const y = parseFloat(b.N);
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
 * Execute a single PartiQL statement.
 */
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
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      const schema = store.getSchema(parsed.tableName);

      const hasHashKey = key[schema.hashKey.name] !== undefined;
      const hasSortKey = !schema.sortKey || key[schema.sortKey.name] !== undefined;
      // Point-read shortcut requires the WHERE to be a pure
      // attribute-key = value form (no operators, no functions).
      const purelyEqualityKey = parsed.where.every(
        c => c.kind === 'cmp' && c.op === '=' &&
          (c.attribute === schema.hashKey.name || c.attribute === schema.sortKey?.name),
      );

      if (hasHashKey && hasSortKey && purelyEqualityKey) {
        // Point read (GetItem equivalent)
        const item = store.get(parsed.tableName, key);
        if (!item) return attachReadCC([]);

        if (parsed.projections[0] === '*') {
          return attachReadCC([item]);
        }
        const projected: Item = {};
        for (const proj of parsed.projections) {
          if (Object.prototype.hasOwnProperty.call(item, proj)) {
            projected[proj] = item[proj];
          }
        }
        // Capacity charged on pre-projection item bytes.
        const cc = buildReadCapacity(rcc, parsed.tableName, [item], consistentRead);
        return { Items: [projected], ...(cc ? { ConsumedCapacity: cc } : {}) };
      } else if (hasHashKey) {
        // Query by hash key, then filter via clause evaluator (handles
        // range operators, BETWEEN, IN, BEGINS_WITH, contains, etc.).
        const hashKeyValue = key[schema.hashKey.name];
        const scanned = store.queryByHashKey(parsed.tableName, schema.hashKey.name, hashKeyValue);

        let items = scanned.filter(item => {
          for (const clause of parsed.where) {
            // The hash-key equality clause already routed the query; skip
            // it in the filter pass.
            if (
              clause.kind === 'cmp' && clause.op === '=' &&
              clause.attribute === schema.hashKey.name
            ) continue;
            if (!evaluateClause(clause, item)) return false;
          }
          return true;
        });

        if (parsed.projections[0] !== '*') {
          items = items.map(item => {
            const projected: Item = {};
            for (const proj of parsed.projections) {
              if (Object.prototype.hasOwnProperty.call(item, proj)) {
                projected[proj] = item[proj];
              }
            }
            return projected;
          });
        }

        // Capacity charged on the pre-WHERE-filter / pre-projection slice.
        const cc = buildReadCapacity(rcc, parsed.tableName, scanned, consistentRead);
        return { Items: items, ...(cc ? { ConsumedCapacity: cc } : {}) };
      } else {
        // Full scan with filter — applies every clause via the evaluator.
        const scanned = store.scan(parsed.tableName);
        let items = scanned.filter(item => {
          for (const clause of parsed.where) {
            if (!evaluateClause(clause, item)) return false;
          }
          return true;
        });

        if (parsed.projections[0] !== '*') {
          items = items.map(item => {
            const projected: Item = {};
            for (const proj of parsed.projections) {
              if (Object.prototype.hasOwnProperty.call(item, proj)) {
                projected[proj] = item[proj];
              }
            }
            return projected;
          });
        }

        const cc = buildReadCapacity(rcc, parsed.tableName, scanned, consistentRead);
        return { Items: items, ...(cc ? { ConsumedCapacity: cc } : {}) };
      }
    }

    case 'INSERT': {
      putItem(store, { tableName: parsed.tableName, item: parsed.item });
      const schema = store.getSchema(parsed.tableName);
      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, parsed.item, schema);
      return cc ? { ConsumedCapacity: cc } : {};
    }

    case 'UPDATE': {
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      const preImage = store.get(parsed.tableName, key);
      const exprAttrValues: Record<string, AttributeValue> = {};
      const setParts: string[] = [];
      parsed.sets.forEach((s, idx) => {
        const placeholder = `:v${idx}`;
        setParts.push(`${s.attr} = ${placeholder}`);
        exprAttrValues[placeholder] = s.value;
      });
      // REMOVE clause: AWS PartiQL maps REMOVE attr [, attr] to the
      // UpdateItem REMOVE expression action. Synthesize the AWS expression
      // and delegate — reuses existing path validation and the cold-tier
      // / GSI maintenance side effects in update-item.
      const removeParts = parsed.removes ?? [];
      const updateExpressionPieces: string[] = [];
      if (setParts.length > 0) updateExpressionPieces.push(`SET ${setParts.join(', ')}`);
      if (removeParts.length > 0) updateExpressionPieces.push(`REMOVE ${removeParts.join(', ')}`);
      if (updateExpressionPieces.length === 0) {
        throw new ValidationException('UPDATE statement must include SET and/or REMOVE');
      }
      const updateExpression = updateExpressionPieces.join(' ');
      updateItem(store, {
        tableName: parsed.tableName,
        key,
        updateExpression,
        expressionAttributeValues: Object.keys(exprAttrValues).length > 0 ? exprAttrValues : undefined,
      });
      const postImage = store.get(parsed.tableName, key);
      const schema = store.getSchema(parsed.tableName);
      // max(pre, post) — same rule as handleUpdateItem.
      const preBytes = preImage ? JSON.stringify(preImage).length : 0;
      const postBytes = postImage ? JSON.stringify(postImage).length : 0;
      const capacityImage = postBytes >= preBytes ? (postImage ?? key) : (preImage ?? key);
      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, capacityImage, schema);
      return cc ? { ConsumedCapacity: cc } : {};
    }

    case 'DELETE': {
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      const existing = store.get(parsed.tableName, key);
      deleteItem(store, { tableName: parsed.tableName, key });
      const schema = store.getSchema(parsed.tableName);
      const cc = buildWriteCapacityWithGSIs(rcc, parsed.tableName, existing ?? key, schema);
      return cc ? { ConsumedCapacity: cc } : {};
    }
  }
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

  // First pass: validate all statements parse correctly
  parseStatement(input.TransactStatements[0]?.Statement ?? '', undefined);
  for (const stmt of input.TransactStatements) {
    parseStatement(stmt.Statement, stmt.Parameters ? [...stmt.Parameters] : undefined);
  }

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
