import { describe, it, expect } from 'vitest';
import { applyUpdateExpression, parseDocumentPath } from '../src/expressions/update';
import { Item } from '../src/types';
import { ValidationException } from '../src/errors';

describe('UpdateExpression', () => {
  it('SET simple value', () => {
    const item: Item = { pk: { S: 'a' } };
    const result = applyUpdateExpression('SET #n = :v', item, {
      expressionAttributeNames: { '#n': 'name' },
      expressionAttributeValues: { ':v': { S: 'Alice' } },
    });
    expect(result['name']).toEqual({ S: 'Alice' });
  });

  it('SET numeric increment', () => {
    const item: Item = { pk: { S: 'a' }, count: { N: '5' } };
    const result = applyUpdateExpression('SET count = count + :one', item, {
      expressionAttributeValues: { ':one': { N: '1' } },
    });
    expect(result['count']).toEqual({ N: '6' });
  });

  it('SET if_not_exists — attr missing', () => {
    const item: Item = { pk: { S: 'a' } };
    const result = applyUpdateExpression('SET score = if_not_exists(score, :zero)', item, {
      expressionAttributeValues: { ':zero': { N: '0' } },
    });
    expect(result['score']).toEqual({ N: '0' });
  });

  it('SET if_not_exists — attr exists', () => {
    const item: Item = { pk: { S: 'a' }, score: { N: '42' } };
    const result = applyUpdateExpression('SET score = if_not_exists(score, :zero)', item, {
      expressionAttributeValues: { ':zero': { N: '0' } },
    });
    expect(result['score']).toEqual({ N: '42' });
  });

  it('REMOVE attribute', () => {
    const item: Item = { pk: { S: 'a' }, tmp: { S: 'x' } };
    const result = applyUpdateExpression('REMOVE tmp', item, {});
    expect(result['tmp']).toBeUndefined();
  });

  it('ADD number', () => {
    const item: Item = { pk: { S: 'a' }, views: { N: '10' } };
    const result = applyUpdateExpression('ADD views :inc', item, {
      expressionAttributeValues: { ':inc': { N: '5' } },
    });
    expect(result['views']).toEqual({ N: '15' });
  });

  it('ADD number — attribute missing starts from delta', () => {
    const item: Item = { pk: { S: 'a' } };
    const result = applyUpdateExpression('ADD views :inc', item, {
      expressionAttributeValues: { ':inc': { N: '3' } },
    });
    expect(result['views']).toEqual({ N: '3' });
  });

  it('ADD string set', () => {
    const item: Item = { pk: { S: 'a' }, roles: { SS: ['user'] } };
    const result = applyUpdateExpression('ADD roles :r', item, {
      expressionAttributeValues: { ':r': { SS: ['admin'] } },
    });
    expect((result['roles'] as any).SS).toContain('admin');
    expect((result['roles'] as any).SS).toContain('user');
  });

  it('DELETE from string set', () => {
    const item: Item = { pk: { S: 'a' }, roles: { SS: ['user', 'admin'] } };
    const result = applyUpdateExpression('DELETE roles :r', item, {
      expressionAttributeValues: { ':r': { SS: ['admin'] } },
    });
    expect((result['roles'] as any).SS).toEqual(['user']);
  });

  it('multiple SET clauses', () => {
    const item: Item = { pk: { S: 'a' } };
    const result = applyUpdateExpression('SET a = :a, b = :b', item, {
      expressionAttributeValues: { ':a': { S: 'x' }, ':b': { N: '1' } },
    });
    expect(result['a']).toEqual({ S: 'x' });
    expect(result['b']).toEqual({ N: '1' });
  });

  it('SET and REMOVE together', () => {
    const item: Item = { pk: { S: 'a' }, old: { S: 'bye' } };
    const result = applyUpdateExpression('SET newAttr = :v REMOVE old', item, {
      expressionAttributeValues: { ':v': { S: 'hello' } },
    });
    expect(result['newAttr']).toEqual({ S: 'hello' });
    expect(result['old']).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// parseDocumentPath unit tests
// ---------------------------------------------------------------------------

describe('parseDocumentPath', () => {
  const emptyCtx = {};

  it('single plain attribute name', () => {
    const tokens = parseDocumentPath('city', emptyCtx);
    expect(tokens).toEqual([{ kind: 'attr', name: 'city' }]);
  });

  it('two-level dot path', () => {
    const tokens = parseDocumentPath('address.city', emptyCtx);
    expect(tokens).toEqual([
      { kind: 'attr', name: 'address' },
      { kind: 'attr', name: 'city' },
    ]);
  });

  it('three-level dot path', () => {
    const tokens = parseDocumentPath('a.b.c', emptyCtx);
    expect(tokens).toEqual([
      { kind: 'attr', name: 'a' },
      { kind: 'attr', name: 'b' },
      { kind: 'attr', name: 'c' },
    ]);
  });

  it('single list index', () => {
    const tokens = parseDocumentPath('tags[0]', emptyCtx);
    expect(tokens).toEqual([
      { kind: 'attr', name: 'tags' },
      { kind: 'index', idx: 0 },
    ]);
  });

  it('multi-digit list index', () => {
    const tokens = parseDocumentPath('tags[10]', emptyCtx);
    expect(tokens).toEqual([
      { kind: 'attr', name: 'tags' },
      { kind: 'index', idx: 10 },
    ]);
  });

  it('#placeholder name resolved', () => {
    const tokens = parseDocumentPath('#a.#b', {
      expressionAttributeNames: { '#a': 'address', '#b': 'city' },
    });
    expect(tokens).toEqual([
      { kind: 'attr', name: 'address' },
      { kind: 'attr', name: 'city' },
    ]);
  });

  it('mixed: #placeholder[idx].#placeholder[idx]', () => {
    const tokens = parseDocumentPath('#a[0].#b[2]', {
      expressionAttributeNames: { '#a': 'matrix', '#b': 'row' },
    });
    expect(tokens).toEqual([
      { kind: 'attr', name: 'matrix' },
      { kind: 'index', idx: 0 },
      { kind: 'attr', name: 'row' },
      { kind: 'index', idx: 2 },
    ]);
  });

  it('attr then index then attr', () => {
    const tokens = parseDocumentPath('list[0].name', emptyCtx);
    expect(tokens).toEqual([
      { kind: 'attr', name: 'list' },
      { kind: 'index', idx: 0 },
      { kind: 'attr', name: 'name' },
    ]);
  });

  it('throws on trailing dot', () => {
    expect(() => parseDocumentPath('a.', emptyCtx)).toThrow(ValidationException);
  });

  it('throws on unmatched open bracket', () => {
    expect(() => parseDocumentPath('tags[0', emptyCtx)).toThrow(ValidationException);
  });

  it('throws on non-numeric index', () => {
    expect(() => parseDocumentPath('tags[abc]', emptyCtx)).toThrow(ValidationException);
  });

  it('throws on empty path', () => {
    expect(() => parseDocumentPath('', emptyCtx)).toThrow(ValidationException);
  });

  it('throws on leading dot', () => {
    // '.foo' starts with '.', which is not a valid attr start char
    expect(() => parseDocumentPath('.foo', emptyCtx)).toThrow(ValidationException);
  });
});

// ---------------------------------------------------------------------------
// Nested document-path integration tests (SET / REMOVE / if_not_exists / ADD / DELETE)
// ---------------------------------------------------------------------------

describe('UpdateExpression nested paths', () => {
  // Test 1: SET addr.city = :v → item has nested map structure
  it('SET addr.city = :v creates nested map structure', () => {
    const item: Item = { pk: { S: 'x' }, addr: { M: { zip: { S: '10001' } } } };
    const result = applyUpdateExpression('SET addr.city = :v', item, {
      expressionAttributeValues: { ':v': { S: 'New York' } },
    });
    expect((result['addr'] as { M: Record<string, unknown> }).M['city']).toEqual({ S: 'New York' });
    // Existing sibling attribute preserved
    expect((result['addr'] as { M: Record<string, unknown> }).M['zip']).toEqual({ S: '10001' });
  });

  // Test 2: SET addr.city = :v where addr doesn't exist → addr created as map
  it('SET addr.city = :v auto-creates addr as a map when missing', () => {
    const item: Item = { pk: { S: 'x' } };
    const result = applyUpdateExpression('SET addr.city = :v', item, {
      expressionAttributeValues: { ':v': { S: 'Boston' } },
    });
    expect(result['addr']).toBeDefined();
    expect((result['addr'] as { M: Record<string, unknown> }).M['city']).toEqual({ S: 'Boston' });
  });

  // Test 3: SET addr.city = :v where addr is a scalar → ValidationException
  it('SET addr.city = :v where addr is a string → ValidationException', () => {
    const item: Item = { pk: { S: 'x' }, addr: { S: 'flat string' } };
    expect(() =>
      applyUpdateExpression('SET addr.city = :v', item, {
        expressionAttributeValues: { ':v': { S: 'fail' } },
      })
    ).toThrow(ValidationException);
  });

  // Test 4: SET addr.city.name = :v (3 levels) → creates nested structure
  it('SET addr.city.name = :v creates 3-level nested structure', () => {
    const item: Item = { pk: { S: 'x' } };
    const result = applyUpdateExpression('SET addr.city.name = :v', item, {
      expressionAttributeValues: { ':v': { S: 'Springfield' } },
    });
    const addr = (result['addr'] as { M: Record<string, unknown> }).M;
    const city = (addr['city'] as { M: Record<string, unknown> }).M;
    expect(city['name']).toEqual({ S: 'Springfield' });
  });

  // Test 5: SET tags[0] = :v → list element set
  it('SET tags[0] = :v sets first list element', () => {
    const item: Item = { pk: { S: 'x' }, tags: { L: [{ S: 'old' }, { S: 'keep' }] } };
    const result = applyUpdateExpression('SET tags[0] = :v', item, {
      expressionAttributeValues: { ':v': { S: 'new' } },
    });
    expect((result['tags'] as { L: unknown[] }).L[0]).toEqual({ S: 'new' });
    expect((result['tags'] as { L: unknown[] }).L[1]).toEqual({ S: 'keep' });
  });

  // Test 6: SET tags[5] = :v on a 3-element list → extends with NULLs
  it('SET tags[5] = :v on 3-element list extends with NULLs', () => {
    const item: Item = { pk: { S: 'x' }, tags: { L: [{ S: 'a' }, { S: 'b' }, { S: 'c' }] } };
    const result = applyUpdateExpression('SET tags[5] = :v', item, {
      expressionAttributeValues: { ':v': { S: 'z' } },
    });
    const l = (result['tags'] as { L: unknown[] }).L;
    expect(l.length).toBe(6);
    expect(l[5]).toEqual({ S: 'z' });
    // Indices 3 and 4 should be NULL
    expect(l[3]).toEqual({ NULL: true });
    expect(l[4]).toEqual({ NULL: true });
  });

  // Test 7: REMOVE addr.city removes city, addr remains with other attrs
  it('REMOVE addr.city removes city; addr map remains with other attrs', () => {
    const item: Item = {
      pk: { S: 'x' },
      addr: { M: { city: { S: 'NYC' }, zip: { S: '10001' } } },
    };
    const result = applyUpdateExpression('REMOVE addr.city', item, {});
    const addrM = (result['addr'] as { M: Record<string, unknown> }).M;
    expect(addrM['city']).toBeUndefined();
    expect(addrM['zip']).toEqual({ S: '10001' });
  });

  // Test 8: REMOVE tags[0] removes first element; list shrinks
  it('REMOVE tags[0] removes first element and shrinks list', () => {
    const item: Item = {
      pk: { S: 'x' },
      tags: { L: [{ S: 'a' }, { S: 'b' }, { S: 'c' }] },
    };
    const result = applyUpdateExpression('REMOVE tags[0]', item, {});
    const l = (result['tags'] as { L: unknown[] }).L;
    expect(l.length).toBe(2);
    expect(l[0]).toEqual({ S: 'b' });
    expect(l[1]).toEqual({ S: 'c' });
  });

  // Test 9: REMOVE missing.path is a no-op
  it('REMOVE missing.path is a no-op (no error)', () => {
    const item: Item = { pk: { S: 'x' } };
    expect(() => applyUpdateExpression('REMOVE missing.path', item, {})).not.toThrow();
    // item should be unchanged (just the pk)
    const result = applyUpdateExpression('REMOVE missing.path', item, {});
    expect(Object.keys(result)).toEqual(['pk']);
  });

  // Test 10: if_not_exists(addr.city, :default) — leaf present and absent
  it('if_not_exists(addr.city, :d) returns leaf when present', () => {
    const item: Item = {
      pk: { S: 'x' },
      addr: { M: { city: { S: 'Denver' } } },
    };
    const result = applyUpdateExpression('SET result = if_not_exists(addr.city, :d)', item, {
      expressionAttributeValues: { ':d': { S: 'fallback' } },
    });
    expect(result['result']).toEqual({ S: 'Denver' });
  });

  it('if_not_exists(addr.city, :d) returns default when leaf absent', () => {
    const item: Item = { pk: { S: 'x' }, addr: { M: {} } };
    const result = applyUpdateExpression('SET result = if_not_exists(addr.city, :d)', item, {
      expressionAttributeValues: { ':d': { S: 'fallback' } },
    });
    expect(result['result']).toEqual({ S: 'fallback' });
  });

  it('if_not_exists(addr.city, :d) returns default when addr absent', () => {
    const item: Item = { pk: { S: 'x' } };
    const result = applyUpdateExpression('SET result = if_not_exists(addr.city, :d)', item, {
      expressionAttributeValues: { ':d': { S: 'fallback' } },
    });
    expect(result['result']).toEqual({ S: 'fallback' });
  });

  // Test 11: ADD on nested path → ValidationException
  it('ADD addr.counter :n → ValidationException (ADD requires top-level)', () => {
    const item: Item = { pk: { S: 'x' } };
    expect(() =>
      applyUpdateExpression('ADD addr.counter :n', item, {
        expressionAttributeValues: { ':n': { N: '1' } },
      })
    ).toThrow(ValidationException);
  });

  // Test 12: DELETE on nested path → ValidationException
  it('DELETE addr.tags :v → ValidationException (DELETE requires top-level)', () => {
    const item: Item = { pk: { S: 'x' } };
    expect(() =>
      applyUpdateExpression('DELETE addr.tags :v', item, {
        expressionAttributeValues: { ':v': { SS: ['foo'] } },
      })
    ).toThrow(ValidationException);
  });

  // Regression: #placeholder on nested path for SET
  it('SET #a.#b = :v with ExpressionAttributeNames resolves correctly', () => {
    const item: Item = { pk: { S: 'x' } };
    const result = applyUpdateExpression('SET #a.#b = :v', item, {
      expressionAttributeNames: { '#a': 'address', '#b': 'city' },
      expressionAttributeValues: { ':v': { S: 'LA' } },
    });
    expect((result['address'] as { M: Record<string, unknown> }).M['city']).toEqual({ S: 'LA' });
  });

  // Regression: existing flat-path behavior unaffected
  it('SET flat attribute still works (regression guard)', () => {
    const item: Item = { pk: { S: 'x' } };
    const result = applyUpdateExpression('SET score = :v', item, {
      expressionAttributeValues: { ':v': { N: '99' } },
    });
    expect(result['score']).toEqual({ N: '99' });
  });
});
