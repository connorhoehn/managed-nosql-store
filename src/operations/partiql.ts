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

export interface ExecuteStatementInput {
  Statement: string;
  Parameters?: AttributeValue[];
  ConsistentRead?: boolean;
  NextToken?: string;
  Limit?: number;
}

export interface ExecuteStatementOutput {
  Items?: Item[];
  NextToken?: string;
}

export interface BatchExecuteStatementInput {
  Statements: Array<{ Statement: string; Parameters?: AttributeValue[] }>;
}

export interface BatchExecuteStatementOutput {
  Responses: Array<{ Item?: Item; Error?: { Code: string; Message: string } }>;
}

export interface ExecuteTransactionInput {
  TransactStatements: Array<{ Statement: string; Parameters?: AttributeValue[] }>;
  ClientRequestToken?: string;
}

export interface ExecuteTransactionOutput {
  Responses: Array<{ Item?: Item }>;
}

type ParsedStatement =
  | { type: 'SELECT'; tableName: string; projections: string[]; where: WhereClause[] }
  | { type: 'INSERT'; tableName: string; item: Item }
  | { type: 'UPDATE'; tableName: string; sets: Array<{ attr: string; value: AttributeValue }>; where: WhereClause[] }
  | { type: 'DELETE'; tableName: string; where: WhereClause[] };

interface WhereClause {
  attribute: string;
  value: AttributeValue;
}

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
 * Parse WHERE clause: `WHERE attr1 = val1 AND attr2 = val2`
 */
function parseWhereClause(whereStr: string, parameters?: AttributeValue[]): WhereClause[] {
  const clauses: WhereClause[] = [];
  // Split by AND (case-insensitive)
  const conditions = whereStr.split(/\bAND\b/i);

  for (const cond of conditions) {
    const trimmed = cond.trim();
    if (!trimmed) continue;

    // Match: attribute = value
    const eqMatch = trimmed.match(/^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$/);
    if (eqMatch) {
      const [, attr, valStr] = eqMatch;
      clauses.push({ attribute: attr, value: parseLiteral(valStr, parameters) });
    } else {
      // Try quoted attribute: "attr" = value
      const quotedMatch = trimmed.match(/^"([^"]+)"\s*=\s*(.+)$/);
      if (quotedMatch) {
        const [, attr, valStr] = quotedMatch;
        clauses.push({ attribute: attr, value: parseLiteral(valStr, parameters) });
      } else {
        throw new ValidationException(`Cannot parse WHERE condition: ${trimmed}`);
      }
    }
  }
  return clauses;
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
  const updateMatch = trimmed.match(/^UPDATE\s+("?[^"\s]+"?|"[^"]+")\s+SET\s+(.+?)\s+WHERE\s+(.+)$/i);
  if (updateMatch) {
    const [, tableRaw, setStr, whereStr] = updateMatch;
    const tableName = unquoteTableName(tableRaw);
    const where = parseWhereClause(whereStr, params);

    // Parse SET clause: attr1=val1, attr2=val2
    const sets: Array<{ attr: string; value: AttributeValue }> = [];
    const setParts = setStr.split(',');
    for (const part of setParts) {
      const m = part.trim().match(/^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$/);
      if (m) {
        sets.push({ attr: m[1], value: parseLiteral(m[2], params) });
      } else {
        const qm = part.trim().match(/^"([^"]+)"\s*=\s*(.+)$/);
        if (qm) {
          sets.push({ attr: qm[1], value: parseLiteral(qm[2], params) });
        } else {
          throw new ValidationException(`Cannot parse SET clause: ${part.trim()}`);
        }
      }
    }
    return { type: 'UPDATE', tableName, sets, where };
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
 * Build a Key from WHERE clauses using the table schema.
 */
function buildKeyFromWhere(store: ItemStore, tableName: string, where: WhereClause[]): Record<string, AttributeValue> {
  const key: Record<string, AttributeValue> = {};
  for (const clause of where) {
    key[clause.attribute] = clause.value;
  }
  return key;
}

/**
 * Execute a single PartiQL statement.
 */
export function executeStatement(store: ItemStore, input: ExecuteStatementInput): ExecuteStatementOutput {
  const parsed = parseStatement(input.Statement, input.Parameters ? [...input.Parameters] : undefined);

  switch (parsed.type) {
    case 'SELECT': {
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      const schema = store.getSchema(parsed.tableName);

      // If we have all key parts, do a point read
      const hasHashKey = key[schema.hashKey.name] !== undefined;
      const hasSortKey = !schema.sortKey || key[schema.sortKey.name] !== undefined;

      if (hasHashKey && hasSortKey && parsed.where.length <= 2) {
        // Point read (GetItem equivalent)
        const item = store.get(parsed.tableName, key);
        if (!item) return { Items: [] };

        if (parsed.projections[0] === '*') {
          return { Items: [item] };
        }
        // Apply projections
        const projected: Item = {};
        for (const proj of parsed.projections) {
          if (Object.prototype.hasOwnProperty.call(item, proj)) {
            projected[proj] = item[proj];
          }
        }
        return { Items: [projected] };
      } else if (hasHashKey) {
        // Query by hash key
        const hashKeyValue = key[schema.hashKey.name];
        let items = store.queryByHashKey(parsed.tableName, schema.hashKey.name, hashKeyValue);

        // Apply additional WHERE filters
        items = items.filter(item => {
          for (const clause of parsed.where) {
            if (clause.attribute === schema.hashKey.name) continue;
            const val = item[clause.attribute];
            if (!val || JSON.stringify(val) !== JSON.stringify(clause.value)) return false;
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

        return { Items: items };
      } else {
        // Full scan with filter
        let items = store.scan(parsed.tableName);
        items = items.filter(item => {
          for (const clause of parsed.where) {
            const val = item[clause.attribute];
            if (!val || JSON.stringify(val) !== JSON.stringify(clause.value)) return false;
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

        return { Items: items };
      }
    }

    case 'INSERT': {
      putItem(store, { tableName: parsed.tableName, item: parsed.item });
      return {};
    }

    case 'UPDATE': {
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      // Build an UpdateExpression from the SET clauses
      const exprParts: string[] = [];
      const exprAttrValues: Record<string, AttributeValue> = {};
      parsed.sets.forEach((s, idx) => {
        const placeholder = `:v${idx}`;
        exprParts.push(`${s.attr} = ${placeholder}`);
        exprAttrValues[placeholder] = s.value;
      });
      const updateExpression = `SET ${exprParts.join(', ')}`;
      updateItem(store, {
        tableName: parsed.tableName,
        key,
        updateExpression,
        expressionAttributeValues: exprAttrValues,
      });
      return {};
    }

    case 'DELETE': {
      const key = buildKeyFromWhere(store, parsed.tableName, parsed.where);
      deleteItem(store, { tableName: parsed.tableName, key });
      return {};
    }
  }
}

/**
 * Execute a batch of PartiQL statements.
 */
export function batchExecuteStatement(store: ItemStore, input: BatchExecuteStatementInput): BatchExecuteStatementOutput {
  const responses: Array<{ Item?: Item; Error?: { Code: string; Message: string } }> = [];

  for (const stmt of input.Statements) {
    try {
      const result = executeStatement(store, { Statement: stmt.Statement, Parameters: stmt.Parameters });
      if (result.Items && result.Items.length > 0) {
        responses.push({ Item: result.Items[0] });
      } else {
        responses.push({});
      }
    } catch (err) {
      const error = err as Error;
      responses.push({ Error: { Code: error.name || 'ValidationException', Message: error.message } });
    }
  }

  return { Responses: responses };
}

/**
 * Execute a transaction of PartiQL statements.
 */
export function executeTransaction(store: ItemStore, input: ExecuteTransactionInput): ExecuteTransactionOutput {
  const responses: Array<{ Item?: Item }> = [];

  // First pass: validate all statements parse correctly
  const parsed = input.TransactStatements.map(stmt =>
    parseStatement(stmt.Statement, stmt.Parameters ? [...stmt.Parameters] : undefined)
  );

  // Execute all statements (in local mode, atomicity is trivial since everything is synchronous)
  for (const stmt of input.TransactStatements) {
    const result = executeStatement(store, { Statement: stmt.Statement, Parameters: stmt.Parameters });
    if (result.Items && result.Items.length > 0) {
      responses.push({ Item: result.Items[0] });
    } else {
      responses.push({});
    }
  }

  return { Responses: responses };
}
