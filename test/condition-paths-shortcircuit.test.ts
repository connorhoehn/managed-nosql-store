import { describe, it, expect } from 'vitest';
import { evaluateCondition } from '../src/expressions/condition';
import { Item } from '../src/types';

// DynamoDB semantics: document paths in conditions (`#d.x`, `a.b`, `list[0]`,
// `#m.#n[1].c`) and full-expression parsing regardless of how AND/OR
// short-circuit during evaluation.
const item: Item = {
  pk: { S: 'run#1' },
  data: { M: { status: { S: 'open' }, nested: { M: { n: { N: '3' } } } } },
  steps: { L: [{ S: 'first' }, { M: { name: { S: 'second' } } }] },
  'dot.name': { S: 'literal' },
  count: { N: '5' },
};

describe('condition document paths', () => {
  it('#d.x resolves a map member through a name placeholder', () => {
    expect(evaluateCondition('#d.status = :s', item, {
      expressionAttributeNames: { '#d': 'data' },
      expressionAttributeValues: { ':s': { S: 'open' } },
    })).toBe(true);
  });
  it('#d.#s mixes placeholders and nested members', () => {
    expect(evaluateCondition('attribute_exists(#d.#s) AND attribute_not_exists(#d.gone)', item, {
      expressionAttributeNames: { '#d': 'data', '#s': 'status' },
    })).toBe(true);
  });
  it('a.b.c plain nested path', () => {
    expect(evaluateCondition('data.nested.n > :z', item, { expressionAttributeValues: { ':z': { N: '1' } } })).toBe(true);
  });
  it('list index paths', () => {
    expect(evaluateCondition('steps[0] = :f', item, { expressionAttributeValues: { ':f': { S: 'first' } } })).toBe(true);
    expect(evaluateCondition('#st[1].#n = :s', item, {
      expressionAttributeNames: { '#st': 'steps', '#n': 'name' },
      expressionAttributeValues: { ':s': { S: 'second' } },
    })).toBe(true);
    expect(evaluateCondition('attribute_exists(steps[5])', item, {})).toBe(false);
    expect(evaluateCondition('size(steps[1]) = :one', item, { expressionAttributeValues: { ':one': { N: '1' } } })).toBe(true);
  });
  it('a placeholder whose value contains a dot is one attribute name, not a path', () => {
    expect(evaluateCondition('#dn = :v', item, {
      expressionAttributeNames: { '#dn': 'dot.name' },
      expressionAttributeValues: { ':v': { S: 'literal' } },
    })).toBe(true);
  });
});

describe('AND/OR parse the whole expression even when short-circuiting', () => {
  it('true OR ... inside parentheses', () => {
    expect(evaluateCondition('(attribute_exists(pk) OR attribute_exists(nope)) AND #c = :five', item, {
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':five': { N: '5' } },
    })).toBe(true);
  });
  it('true OR followed by AND', () => {
    expect(evaluateCondition('attribute_exists(pk) OR attribute_exists(nope) AND attribute_exists(nope2)', item, {})).toBe(true);
  });
  it('false AND ... inside parentheses then OR', () => {
    expect(evaluateCondition('(attribute_exists(nope) AND #c = :five) OR attribute_exists(pk)', item, {
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':five': { N: '5' } },
    })).toBe(true);
  });
  it('false AND does not decide a later OR', () => {
    expect(evaluateCondition('attribute_exists(nope) AND attribute_exists(pk) OR #c = :five', item, {
      expressionAttributeNames: { '#c': 'count' },
      expressionAttributeValues: { ':five': { N: '5' } },
    })).toBe(true);
  });
  it('the skipped side is still validated (unresolved placeholder)', () => {
    expect(() => evaluateCondition('attribute_exists(pk) OR #c = :missing', item, {
      expressionAttributeNames: { '#c': 'count' },
    })).toThrow(/placeholder/i);
  });
  it('a type-mismatched comparison on the decided side evaluates, it does not throw', () => {
    const ctx = { expressionAttributeValues: { ':n': { N: '1' } } };
    expect(evaluateCondition('attribute_exists(pk) OR pk = :n', item, ctx)).toBe(true);
    expect(evaluateCondition('pk = :n', item, ctx)).toBe(false);
    expect(evaluateCondition('pk <> :n', item, ctx)).toBe(true);
    expect(evaluateCondition('pk < :n', item, ctx)).toBe(false);
  });
  it('trailing garbage is rejected', () => {
    expect(() => evaluateCondition('attribute_exists(pk) attribute_exists(pk)', item, {})).toThrow();
  });
});
