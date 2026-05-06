import { AttributeValue, Item, ExpressionContext } from '../types';
import { ValidationException } from '../errors';

function resolveName(name: string, ctx: ExpressionContext): string {
  if (name.startsWith('#')) return ctx.expressionAttributeNames?.[name] ?? name.slice(1);
  return name;
}

function resolveValue(placeholder: string, ctx: ExpressionContext): AttributeValue {
  const v = ctx.expressionAttributeValues?.[placeholder];
  if (v === undefined) throw new ValidationException(`Unresolved placeholder: ${placeholder}`);
  return v;
}

function addNumbers(a: AttributeValue, b: AttributeValue): AttributeValue {
  if (!('N' in a) || !('N' in b)) throw new ValidationException('ADD on non-numeric value');
  return { N: String(parseFloat(a.N) + parseFloat(b.N)) };
}

function resolveOperand(token: string, item: Item, ctx: ExpressionContext): AttributeValue {
  if (token.startsWith(':')) return resolveValue(token, ctx);
  return item[resolveName(token, ctx)] as AttributeValue;
}

/** Parse and apply a DDB UpdateExpression against item (mutates a copy). */
export function applyUpdateExpression(
  expression: string,
  item: Item,
  ctx: ExpressionContext,
): Item {
  const result = { ...item };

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
      case 'SET': applySet(body, result, ctx); break;
      case 'REMOVE': applyRemove(body, result, ctx); break;
      case 'ADD': applyAdd(body, result, ctx); break;
      case 'DELETE': applyDelete(body, result, ctx); break;
    }
  }
  return result;
}

function applySet(body: string, item: Item, ctx: ExpressionContext): void {
  for (const assignment of splitOnCommas(body)) {
    const eqIdx = assignment.indexOf('=');
    if (eqIdx < 0) throw new ValidationException('Invalid SET clause: ' + assignment);
    const rawAttr = assignment.slice(0, eqIdx).trim();
    const rawVal = assignment.slice(eqIdx + 1).trim();
    const attrName = resolveName(rawAttr, ctx);
    item[attrName] = resolveSetValue(rawVal, item, ctx);
  }
}

function resolveSetValue(raw: string, item: Item, ctx: ExpressionContext): AttributeValue {
  // if_not_exists(path, value)
  const ifMatch = raw.match(/^if_not_exists\(([^,]+),\s*([^)]+)\)$/);
  if (ifMatch) {
    const path = resolveName(ifMatch[1].trim(), ctx);
    const fallback = resolveOperand(ifMatch[2].trim(), item, ctx);
    return item[path] ?? fallback;
  }
  // list_append(a, b)
  const listMatch = raw.match(/^list_append\(([^,]+),\s*([^)]+)\)$/);
  if (listMatch) {
    const a = resolveOperand(listMatch[1].trim(), item, ctx);
    const b = resolveOperand(listMatch[2].trim(), item, ctx);
    if (!('L' in a) || !('L' in b)) throw new ValidationException('list_append requires List type');
    return { L: [...a.L, ...b.L] };
  }
  // arithmetic: operand + operand or operand - operand
  const addMatch = raw.match(/^(.+?)\s*\+\s*(.+)$/);
  if (addMatch) {
    const a = resolveOperand(addMatch[1].trim(), item, ctx);
    const b = resolveOperand(addMatch[2].trim(), item, ctx);
    return addNumbers(a, b);
  }
  const subMatch = raw.match(/^(.+?)\s*-\s*(.+)$/);
  if (subMatch) {
    const a = resolveOperand(subMatch[1].trim(), item, ctx);
    const b = resolveOperand(subMatch[2].trim(), item, ctx);
    if (!('N' in a) || !('N' in b)) throw new ValidationException('Subtraction requires Number type');
    return { N: String(parseFloat(a.N) - parseFloat(b.N)) };
  }
  return resolveOperand(raw, item, ctx);
}

function applyRemove(body: string, item: Item, ctx: ExpressionContext): void {
  for (const raw of splitOnCommas(body)) {
    delete item[resolveName(raw.trim(), ctx)];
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
      // For Number: start from 0; for Set: start from empty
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
  // Simple comma split — doesn't handle nested parens; adequate for our grammar.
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
