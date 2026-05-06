import { describe, it, expect } from 'vitest';
import { evaluateCondition } from '../src/expressions/condition';
import { Item } from '../src/types';

const item: Item = {
  pk: { S: 'user#1' },
  sk: { S: 'profile' },
  age: { N: '30' },
  name: { S: 'Alice' },
  tags: { SS: ['admin', 'user'] },
  score: { N: '100' },
};

describe('ConditionExpression evaluator', () => {
  it('attribute_exists true', () => expect(evaluateCondition('attribute_exists(pk)', item, {})).toBe(true));
  it('attribute_exists false', () => expect(evaluateCondition('attribute_exists(missing)', item, {})).toBe(false));
  it('attribute_not_exists true', () => expect(evaluateCondition('attribute_not_exists(missing)', item, {})).toBe(true));
  it('attribute_not_exists false', () => expect(evaluateCondition('attribute_not_exists(pk)', item, {})).toBe(false));

  it('= string', () => expect(evaluateCondition('name = :n', item, { expressionAttributeValues: { ':n': { S: 'Alice' } } })).toBe(true));
  it('<> string', () => expect(evaluateCondition('name <> :n', item, { expressionAttributeValues: { ':n': { S: 'Bob' } } })).toBe(true));
  it('< number', () => expect(evaluateCondition('age < :a', item, { expressionAttributeValues: { ':a': { N: '40' } } })).toBe(true));
  it('> number', () => expect(evaluateCondition('age > :a', item, { expressionAttributeValues: { ':a': { N: '20' } } })).toBe(true));
  it('<= number', () => expect(evaluateCondition('age <= :a', item, { expressionAttributeValues: { ':a': { N: '30' } } })).toBe(true));
  it('>= number', () => expect(evaluateCondition('age >= :a', item, { expressionAttributeValues: { ':a': { N: '30' } } })).toBe(true));

  it('BETWEEN number true', () => expect(evaluateCondition('age BETWEEN :lo AND :hi', item, { expressionAttributeValues: { ':lo': { N: '25' }, ':hi': { N: '35' } } })).toBe(true));
  it('BETWEEN number false', () => expect(evaluateCondition('age BETWEEN :lo AND :hi', item, { expressionAttributeValues: { ':lo': { N: '50' }, ':hi': { N: '99' } } })).toBe(false));

  it('IN match', () => expect(evaluateCondition('name IN (:a, :b)', item, { expressionAttributeValues: { ':a': { S: 'Alice' }, ':b': { S: 'Bob' } } })).toBe(true));
  it('IN no match', () => expect(evaluateCondition('name IN (:a, :b)', item, { expressionAttributeValues: { ':a': { S: 'Carol' }, ':b': { S: 'Bob' } } })).toBe(false));

  it('AND both true', () => expect(evaluateCondition('attribute_exists(pk) AND attribute_exists(sk)', item, {})).toBe(true));
  it('AND one false', () => expect(evaluateCondition('attribute_exists(pk) AND attribute_exists(missing)', item, {})).toBe(false));
  it('OR one true', () => expect(evaluateCondition('attribute_exists(missing) OR attribute_exists(pk)', item, {})).toBe(true));
  it('NOT false', () => expect(evaluateCondition('NOT attribute_exists(pk)', item, {})).toBe(false));

  it('begins_with true', () => expect(evaluateCondition('begins_with(pk, :p)', item, { expressionAttributeValues: { ':p': { S: 'user#' } } })).toBe(true));
  it('begins_with false', () => expect(evaluateCondition('begins_with(pk, :p)', item, { expressionAttributeValues: { ':p': { S: 'admin#' } } })).toBe(false));

  it('contains SS true', () => expect(evaluateCondition('contains(tags, :t)', item, { expressionAttributeValues: { ':t': { S: 'admin' } } })).toBe(true));
  it('contains SS false', () => expect(evaluateCondition('contains(tags, :t)', item, { expressionAttributeValues: { ':t': { S: 'superuser' } } })).toBe(false));
  it('contains S true', () => expect(evaluateCondition('contains(name, :t)', item, { expressionAttributeValues: { ':t': { S: 'lic' } } })).toBe(true));

  it('parentheses grouping', () => expect(evaluateCondition('(attribute_exists(pk) AND attribute_not_exists(missing)) OR attribute_not_exists(name)', item, {})).toBe(true));

  it('ExpressionAttributeNames', () => expect(evaluateCondition('#n = :v', item, {
    expressionAttributeNames: { '#n': 'name' },
    expressionAttributeValues: { ':v': { S: 'Alice' } },
  })).toBe(true));

  it('attribute_exists on missing → false for condition check', () => {
    const empty: Item = {};
    expect(evaluateCondition('attribute_not_exists(postId)', empty, {})).toBe(true);
  });
});
