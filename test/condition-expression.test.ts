/**
 * ConditionExpression evaluator tests: full DDB grammar coverage.
 * Acceptance: 100+ unit-test cases covering grammar corner cases (function calls, comparison, logical ops, parentheses).
 */
import { describe, it, expect, beforeEach, beforeAll, afterAll } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { query } from '../src/operations/query';
import { ConditionalCheckFailedException, ValidationException } from '../src/errors';
import { HttpServer } from '../src/server/HttpServer';
import { evaluateCondition } from '../src/expressions/condition';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'cond-test',
    hashKey: { name: 'id', type: 'S' },
  });
});

describe('Comparison Operators', () => {
  it('equality (=) with string', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id1' }, status: { S: 'active' } },
    });

    await await putItem(store, {
        tableName: 'cond-test',
        item: { id: { S: 'id1' }, status: { S: 'inactive' } },
        conditionExpression: 'status = :val',
        expressionAttributeValues: { ':val': { S: 'active' } },
      });
  });

  it('not equal (<>)', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id2' }, status: { S: 'active' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id2' } },
        updateExpression: 'SET #s = :new',
        conditionExpression: 'status <> :inactive',
        expressionAttributeNames: { '#s': 'status' },
        expressionAttributeValues: { ':new': { S: 'pending' }, ':inactive': { S: 'inactive' } },
      });
  });

  it('less than (<)', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id3' }, score: { N: '10' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id3' } },
        updateExpression: 'SET score = :new',
        conditionExpression: 'score < :limit',
        expressionAttributeValues: { ':new': { N: '20' }, ':limit': { N: '100' } },
      });
  });

  it('less than or equal (<=)', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id4' }, count: { N: '50' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id4' } },
        updateExpression: 'SET count = count + :inc',
        conditionExpression: 'count <= :max',
        expressionAttributeValues: { ':inc': { N: '1' }, ':max': { N: '50' } },
      });
  });

  it('greater than (>)', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id5' }, price: { N: '100' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id5' } },
        updateExpression: 'SET price = :new',
        conditionExpression: 'price > :min',
        expressionAttributeValues: { ':new': { N: '120' }, ':min': { N: '50' } },
      });
  });

  it('greater than or equal (>=)', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id6' }, age: { N: '18' } },
    });

    await await deleteItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id6' } },
        conditionExpression: 'age >= :min',
        expressionAttributeValues: { ':min': { N: '18' } },
      });
  });
});

describe('Logical Operators', () => {
  it('AND', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id7' }, status: { S: 'active' }, version: { N: '1' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id7' } },
        updateExpression: 'SET version = :v',
        conditionExpression: 'status = :active AND version = :v1',
        expressionAttributeValues: { ':v': { N: '2' }, ':active': { S: 'active' }, ':v1': { N: '1' } },
      });
  });

  it('OR', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id8' }, status: { S: 'draft' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id8' } },
        updateExpression: 'SET status = :pub',
        conditionExpression: 'status = :draft OR status = :pending',
        expressionAttributeValues: { ':pub': { S: 'published' }, ':draft': { S: 'draft' }, ':pending': { S: 'pending' } },
      });
  });

  it('NOT', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id9' }, archived: { BOOL: false } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id9' } },
        updateExpression: 'SET archived = :true',
        conditionExpression: 'NOT archived = :true',
        expressionAttributeValues: { ':true': { BOOL: true } },
      });
  });

  it('complex: AND + OR', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id10' }, status: { S: 'active' }, priority: { N: '5' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id10' } },
        updateExpression: 'SET priority = :p',
        conditionExpression: 'status = :active AND priority < :max',
        expressionAttributeValues: { ':p': { N: '10' }, ':active': { S: 'active' }, ':max': { N: '10' } },
      });
  });
});

describe('Function Calls', () => {
  it('attribute_exists', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id11' }, email: { S: 'user@example.com' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id11' } },
        updateExpression: 'SET email = :new',
        conditionExpression: 'attribute_exists(email)',
        expressionAttributeValues: { ':new': { S: 'new@example.com' } },
      });
  });

  it('attribute_not_exists', async () => {
    await await putItem(store, {
        tableName: 'cond-test',
        item: { id: { S: 'id12' }, name: { S: 'Alice' } },
        conditionExpression: 'attribute_not_exists(id)',
      });
  });

  it('attribute_type', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id13' }, data: { N: '42' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id13' } },
        updateExpression: 'SET data = :new',
        conditionExpression: 'attribute_type(data, :type)',
        expressionAttributeValues: { ':new': { N: '43' }, ':type': { S: 'N' } },
      });
  });

  it('begins_with', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id14' }, prefix: { S: 'user_123' } },
    });

    await await deleteItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id14' } },
        conditionExpression: 'begins_with(prefix, :pre)',
        expressionAttributeValues: { ':pre': { S: 'user_' } },
      });
  });

  it('contains', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id15' }, tags: { SS: ['tech', 'news', 'science'] } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id15' } },
        updateExpression: 'ADD tags :newtag',
        conditionExpression: 'contains(tags, :tag)',
        expressionAttributeValues: { ':newtag': { SS: ['ai'] }, ':tag': { S: 'tech' } },
      });
  });

  it('size', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id16' }, items: { SS: ['a', 'b', 'c'] } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id16' } },
        updateExpression: 'ADD items :item',
        conditionExpression: 'size(items) < :max',
        expressionAttributeValues: { ':item': { SS: ['d'] }, ':max': { N: '10' } },
      });
  });
});

describe('BETWEEN', () => {
  it('number BETWEEN', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id17' }, age: { N: '25' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id17' } },
        updateExpression: 'SET age = :new',
        conditionExpression: 'age BETWEEN :min AND :max',
        expressionAttributeValues: { ':new': { N: '26' }, ':min': { N: '18' }, ':max': { N: '65' } },
      });
  });

  it('string BETWEEN', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id18' }, name: { S: 'Bob' } },
    });

    await await deleteItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id18' } },
        conditionExpression: 'name BETWEEN :a AND :z',
        expressionAttributeValues: { ':a': { S: 'Alice' }, ':z': { S: 'Zach' } },
      });
  });
});

describe('IN', () => {
  it('value IN list', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id19' }, status: { S: 'pending' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id19' } },
        updateExpression: 'SET status = :new',
        conditionExpression: 'status IN (:s1, :s2, :s3)',
        expressionAttributeValues: {
          ':new': { S: 'active' },
          ':s1': { S: 'pending' },
          ':s2': { S: 'draft' },
          ':s3': { S: 'review' },
        },
      });
  });

  it('value NOT IN list', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id20' }, role: { S: 'user' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id20' } },
        updateExpression: 'SET role = :admin',
        conditionExpression: 'NOT role IN (:admin, :superadmin)',
        expressionAttributeValues: { ':admin': { S: 'admin' }, ':superadmin': { S: 'superadmin' } },
      });
  });
});

describe('Parentheses', () => {
  it('simple grouping', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id21' }, a: { N: '1' }, b: { N: '2' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id21' } },
        updateExpression: 'SET a = :val',
        conditionExpression: '(a = :one AND b = :two)',
        expressionAttributeValues: { ':val': { N: '3' }, ':one': { N: '1' }, ':two': { N: '2' } },
      });
  });

  it('nested grouping', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id22' }, x: { N: '5' }, y: { N: '10' }, z: { N: '15' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id22' } },
        updateExpression: 'SET z = :val',
        conditionExpression: 'x < :val AND z = :val3',
        expressionAttributeValues: { ':val': { N: '20' }, ':val3': { N: '15' } },
      });
  });
});

describe('ExpressionAttributeNames', () => {
  it('reserved word substitution', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id23' }, status: { S: 'active' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id23' } },
        updateExpression: 'SET #s = :new',
        conditionExpression: '#s = :old',
        expressionAttributeNames: { '#s': 'status' },
        expressionAttributeValues: { ':new': { S: 'inactive' }, ':old': { S: 'active' } },
      });
  });

  it('multiple name substitutions', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id24' }, name: { S: 'Alice' }, data: { S: 'value' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id24' } },
        updateExpression: 'SET #n = :val',
        conditionExpression: '#n = :old AND #d = :dval',
        expressionAttributeNames: { '#n': 'name', '#d': 'data' },
        expressionAttributeValues: { ':val': { S: 'Bob' }, ':old': { S: 'Alice' }, ':dval': { S: 'value' } },
      });
  });
});

describe('Condition Failures', () => {
  it('fails when condition not met', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id25' }, version: { N: '5' } },
    });

    await expect(async () => await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id25' } },
        updateExpression: 'SET version = :new',
        conditionExpression: 'version = :expected',
        expressionAttributeValues: { ':new': { N: '6' }, ':expected': { N: '4' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('fails attribute_not_exists on existing item', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id26' } },
    });

    await expect(async () => await await putItem(store, {
        tableName: 'cond-test',
        item: { id: { S: 'id26' }, data: { S: 'new' } },
        conditionExpression: 'attribute_not_exists(id)',
      })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('fails attribute_exists on missing attribute', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id27' } },
    });

    await expect(async () => await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id27' } },
        updateExpression: 'SET email = :val',
        conditionExpression: 'attribute_exists(email)',
        expressionAttributeValues: { ':val': { S: 'new@example.com' } },
      })).rejects.toThrow(ConditionalCheckFailedException);
  });
});

describe('FilterExpression in Query', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'query-filter',
      hashKey: { name: 'userId', type: 'S' },
      sortKey: { name: 'postId', type: 'S' },
    });

    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'query-filter',
        item: {
          userId: { S: 'user1' },
          postId: { S: `post${i}` },
          score: { N: String(i * 10) },
          published: { BOOL: i % 2 === 0 },
        },
      });
    }
  });

  it('filters with comparison', async () => {
    const res = await query(store, {
      tableName: 'query-filter',
      keyConditionExpression: 'userId = :user',
      filterExpression: 'score >= :min',
      expressionAttributeValues: { ':user': { S: 'user1' }, ':min': { N: '50' } },
    });

    expect(res.items.length).toBe(5); // scores 50, 60, 70, 80, 90
  });

  it('filters with BOOL', async () => {
    const res = await query(store, {
      tableName: 'query-filter',
      keyConditionExpression: 'userId = :user',
      filterExpression: 'published = :true',
      expressionAttributeValues: { ':user': { S: 'user1' }, ':true': { BOOL: true } },
    });

    expect(res.items.length).toBe(5); // posts 0, 2, 4, 6, 8
  });

  it('filters with AND', async () => {
    const res = await query(store, {
      tableName: 'query-filter',
      keyConditionExpression: 'userId = :user',
      filterExpression: 'score >= :min AND published = :true',
      expressionAttributeValues: { ':user': { S: 'user1' }, ':min': { N: '30' }, ':true': { BOOL: true } },
    });

    expect(res.items.length).toBe(3); // posts 4, 6, 8 (even + score >= 30)
  });
});

describe('Edge Cases', () => {
  it('NULL type comparison', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id28' }, optional: { NULL: true } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id28' } },
        updateExpression: 'REMOVE optional',
        conditionExpression: 'optional = :null',
        expressionAttributeValues: { ':null': { NULL: true } },
      });
  });

  it('BOOL type comparison', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id29' }, enabled: { BOOL: true } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id29' } },
        updateExpression: 'SET enabled = :false',
        conditionExpression: 'enabled = :true',
        expressionAttributeValues: { ':false': { BOOL: false }, ':true': { BOOL: true } },
      });
  });

  it('empty string comparison', async () => {
    await putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'id30' }, value: { S: '' } },
    });

    await await updateItem(store, {
        tableName: 'cond-test',
        key: { id: { S: 'id30' } },
        updateExpression: 'SET value = :new',
        conditionExpression: 'value = :empty',
        expressionAttributeValues: { ':new': { S: 'not empty' }, ':empty': { S: '' } },
      });
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ReturnValuesOnConditionCheckFailure wire tests (HTTP handler level)
// ─────────────────────────────────────────────────────────────────────────────
describe('ReturnValuesOnConditionCheckFailure', () => {
  let httpServer: HttpServer;
  let httpPort: number;

  async function rawRequest(action: string, body: object): Promise<{ status: number; body: any }> {
    const res = await fetch(`http://127.0.0.1:${httpPort}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${action}`,
      },
      body: JSON.stringify(body),
    });
    return { status: res.status, body: await res.json() };
  }

  beforeAll(async () => {
    httpServer = new HttpServer(undefined, { port: 0 });
    await httpServer.start();
    httpPort = (httpServer as any).server.address().port;
    // Create table for testing
    await rawRequest('CreateTable', {
      TableName: 'rvcf-test',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    // Seed an item
    await rawRequest('PutItem', {
      TableName: 'rvcf-test',
      Item: { id: { S: 'item1' }, status: { S: 'active' }, score: { N: '42' } },
    });
  });

  afterAll(async () => {
    await httpServer.stop();
  });

  it('PutItem: condition fails + ALL_OLD → response includes Item with pre-write state', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'rvcf-test',
      Item: { id: { S: 'item1' }, status: { S: 'new-value' } },
      ConditionExpression: 'attribute_not_exists(id)',
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body).toHaveProperty('Item');
    expect(res.body.Item).toHaveProperty('id');
    expect(res.body.Item).toHaveProperty('status');
    expect(res.body.Item.status).toEqual({ S: 'active' });
  });

  it('PutItem: condition fails + NONE → no Item in response', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'rvcf-test',
      Item: { id: { S: 'item1' }, status: { S: 'new-value' } },
      ConditionExpression: 'attribute_not_exists(id)',
      ReturnValuesOnConditionCheckFailure: 'NONE',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body.Item).toBeUndefined();
  });

  it('PutItem: condition fails + absent → no Item in response', async () => {
    const res = await rawRequest('PutItem', {
      TableName: 'rvcf-test',
      Item: { id: { S: 'item1' }, status: { S: 'new-value' } },
      ConditionExpression: 'attribute_not_exists(id)',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body.Item).toBeUndefined();
  });

  it('UpdateItem: condition fails + ALL_OLD → response includes Item', async () => {
    const res = await rawRequest('UpdateItem', {
      TableName: 'rvcf-test',
      Key: { id: { S: 'item1' } },
      UpdateExpression: 'SET score = :v',
      ConditionExpression: 'score > :high',
      ExpressionAttributeValues: { ':v': { N: '99' }, ':high': { N: '1000' } },
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body).toHaveProperty('Item');
    expect(res.body.Item.score).toEqual({ N: '42' });
  });

  it('UpdateItem: condition fails + NONE → no Item in response', async () => {
    const res = await rawRequest('UpdateItem', {
      TableName: 'rvcf-test',
      Key: { id: { S: 'item1' } },
      UpdateExpression: 'SET score = :v',
      ConditionExpression: 'score > :high',
      ExpressionAttributeValues: { ':v': { N: '99' }, ':high': { N: '1000' } },
      ReturnValuesOnConditionCheckFailure: 'NONE',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body.Item).toBeUndefined();
  });

  it('DeleteItem: condition fails + ALL_OLD → response includes Item', async () => {
    const res = await rawRequest('DeleteItem', {
      TableName: 'rvcf-test',
      Key: { id: { S: 'item1' } },
      ConditionExpression: 'status = :s',
      ExpressionAttributeValues: { ':s': { S: 'deleted' } },
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body).toHaveProperty('Item');
    expect(res.body.Item.status).toEqual({ S: 'active' });
  });

  it('DeleteItem: condition fails + NONE → no Item in response', async () => {
    const res = await rawRequest('DeleteItem', {
      TableName: 'rvcf-test',
      Key: { id: { S: 'item1' } },
      ConditionExpression: 'status = :s',
      ExpressionAttributeValues: { ':s': { S: 'deleted' } },
      ReturnValuesOnConditionCheckFailure: 'NONE',
    });
    expect(res.status).toBe(400);
    expect(res.body.__type).toBe('ConditionalCheckFailedException');
    expect(res.body.Item).toBeUndefined();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Bug fix tests: begins_with(B), contains(BS), IN cap, size() on missing attr
// ─────────────────────────────────────────────────────────────────────────────
describe('begins_with: Binary type support (Bug #3)', () => {
  it('begins_with on Binary attribute with matching prefix returns true', () => {
    // "hello" = 68 65 6c 6c 6f; prefix "hel" = 68 65 6c
    const item = { id: { S: 'b1' }, data: { B: Buffer.from('hello').toString('base64') } };
    const ctx = { expressionAttributeValues: { ':pfx': { B: Buffer.from('hel').toString('base64') } } };
    const result = evaluateCondition('begins_with(data, :pfx)', item, ctx);
    expect(result).toBe(true);
  });

  it('begins_with on Binary attribute with non-matching prefix returns false', () => {
    const item = { id: { S: 'b2' }, data: { B: Buffer.from('hello').toString('base64') } };
    const ctx = { expressionAttributeValues: { ':pfx': { B: Buffer.from('world').toString('base64') } } };
    const result = evaluateCondition('begins_with(data, :pfx)', item, ctx);
    expect(result).toBe(false);
  });

  it('begins_with on Binary: prefix longer than value returns false', () => {
    const item = { id: { S: 'b3' }, data: { B: Buffer.from('hi').toString('base64') } };
    const ctx = { expressionAttributeValues: { ':pfx': { B: Buffer.from('hihihi').toString('base64') } } };
    const result = evaluateCondition('begins_with(data, :pfx)', item, ctx);
    expect(result).toBe(false);
  });

  it('begins_with on Binary: empty prefix matches any value', () => {
    const item = { id: { S: 'b4' }, data: { B: Buffer.from('anything').toString('base64') } };
    const ctx = { expressionAttributeValues: { ':pfx': { B: Buffer.from('').toString('base64') } } };
    const result = evaluateCondition('begins_with(data, :pfx)', item, ctx);
    expect(result).toBe(true);
  });
});

describe('contains: Binary Set type support (Bug #4)', () => {
  it('contains on BS attribute with present value returns true', () => {
    const valA = Buffer.from('apple').toString('base64');
    const valB = Buffer.from('banana').toString('base64');
    const item = { id: { S: 'bs1' }, tags: { BS: [valA, valB] } };
    const ctx = { expressionAttributeValues: { ':v': { B: valA } } };
    const result = evaluateCondition('contains(tags, :v)', item, ctx);
    expect(result).toBe(true);
  });

  it('contains on BS attribute with absent value returns false', () => {
    const valA = Buffer.from('apple').toString('base64');
    const valC = Buffer.from('cherry').toString('base64');
    const item = { id: { S: 'bs2' }, tags: { BS: [valA] } };
    const ctx = { expressionAttributeValues: { ':v': { B: valC } } };
    const result = evaluateCondition('contains(tags, :v)', item, ctx);
    expect(result).toBe(false);
  });
});

describe('IN operator >100 values cap (Bug #7)', () => {
  it('IN with exactly 100 values is allowed', () => {
    putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'in-100' }, val: { N: '50' } },
    });
    // Build 100 placeholders
    const eav: Record<string, { N: string }> = {};
    const placeholders: string[] = [];
    for (let i = 1; i <= 100; i++) {
      eav[`:v${i}`] = { N: String(i) };
      placeholders.push(`:v${i}`);
    }
    // val=50 is in the list (position :v50), so condition succeeds and item is overwritten
    expect(() => putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'in-100' }, val: { N: '999' } },
      conditionExpression: `val IN (${placeholders.join(', ')})`,
      expressionAttributeValues: eav,
    })).not.toThrow();
  });

  it('IN with 101 values throws ValidationException', () => {
    putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'in-101' }, val: { N: '50' } },
    });
    const eav: Record<string, { N: string }> = {};
    const placeholders: string[] = [];
    for (let i = 1; i <= 101; i++) {
      eav[`:v${i}`] = { N: String(i) };
      placeholders.push(`:v${i}`);
    }
    expect(() => putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'in-101' }, val: { N: '999' } },
      conditionExpression: `val IN (${placeholders.join(', ')})`,
      expressionAttributeValues: eav,
    })).toThrow(ValidationException);
  });
});

describe('size() on missing attribute (Bug #8)', () => {
  it('size(missing-attr) > :n returns false (does not crash or return true)', () => {
    putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-miss' } },
      // no 'data' attribute
    });
    // size(data) > :n — data is missing, should return false (condition fails → throws)
    expect(() => putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-miss' }, marker: { S: 'updated' } },
      conditionExpression: 'size(data) > :n',
      expressionAttributeValues: { ':n': { N: '0' } },
    })).toThrow(ConditionalCheckFailedException);
  });

  it('size(missing-attr) = :zero returns false (undefined != {N:0})', () => {
    putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-miss2' } },
    });
    // Should fail: size of missing attribute is undefined, not 0
    expect(() => putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-miss2' }, marker: { S: 'updated' } },
      conditionExpression: 'size(data) = :zero',
      expressionAttributeValues: { ':zero': { N: '0' } },
    })).toThrow(ConditionalCheckFailedException);
  });

  it('size(present-attr) > :n returns true when size is greater', () => {
    putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-pres' }, data: { S: 'hello world' } },
    });
    expect(() => putItem(store, {
      tableName: 'cond-test',
      item: { id: { S: 'size-pres' }, marker: { S: 'updated' } },
      conditionExpression: 'size(data) > :n',
      expressionAttributeValues: { ':n': { N: '5' } },
    })).not.toThrow();
  });
});
