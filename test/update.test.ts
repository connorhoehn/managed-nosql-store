import { describe, it, expect } from 'vitest';
import { applyUpdateExpression } from '../src/expressions/update';
import { Item } from '../src/types';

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
