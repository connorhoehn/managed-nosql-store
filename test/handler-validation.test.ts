/**
 * Handler-boundary input validation tests.
 *
 * Asserts that malformed wire-protocol requests produce a 400
 * `ValidationException` instead of a 500 `InternalServerError`. The latter
 * triggers AWS SDK retry storms; the former is treated as terminal.
 *
 * Covers parity gap #2 + audit findings H-5 (TableName / KeySchema regex)
 * and M-6 (negative / zero / NaN Limit). Each rule is exercised with both a
 * happy path and a sad path.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';

let server: HttpServer;
let baseUrl: string;

function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const req = http.request({
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    }, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

function expectValidationFailure(res: { status: number; data: any }): void {
  expect(res.status).toBe(400);
  expect(res.data.__type).toBe('ValidationException');
  expect(typeof res.data.message).toBe('string');
}

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
  // Seed a valid table for happy paths.
  await ddbPost('CreateTable', {
    TableName: 'valid_table',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  });
  await ddbPost('PutItem', {
    TableName: 'valid_table',
    Item: { pk: { S: 'seed' } },
  });
});

afterAll(async () => { await server.stop(); });

describe('Handler validation — TableName regex (H-5)', () => {
  it('happy: 3-char table name passes', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'abc',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(res.status).toBe(200);
  });

  it('sad: 2-char TableName rejected (regex {3,255})', async () => {
    const res = await ddbPost('PutItem', { TableName: 'ab', Item: { pk: { S: '1' } } });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/regular expression pattern/);
  });

  it('sad: empty TableName rejected', async () => {
    const res = await ddbPost('PutItem', { TableName: '', Item: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });

  it('sad: TableName containing spaces rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: 'invalid name', Key: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });

  it('sad: TableName containing slash rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: 'foo/bar', Key: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });

  it('sad: 256-char TableName rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: 'a'.repeat(256), Key: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });

  it('sad: non-string TableName (number) rejected (no longer 500s)', async () => {
    const res = await ddbPost('GetItem', { TableName: 42, Key: { pk: { S: '1' } } });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/must be a string/);
  });

  it('sad: null TableName rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: null, Key: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });

  it('sad: missing TableName rejected', async () => {
    const res = await ddbPost('PutItem', { Item: { pk: { S: '1' } } });
    expectValidationFailure(res);
  });
});

describe('Handler validation — KeySchema (H-5)', () => {
  it('happy: HASH-only KeySchema accepted', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_hash_only',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(res.status).toBe(200);
  });

  it('happy: HASH + RANGE KeySchema accepted', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_hash_range',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
    });
    expect(res.status).toBe(200);
  });

  it('sad: empty KeySchema=[] returns 400, not 500 (was H-5 main symptom)', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_empty',
      KeySchema: [],
      AttributeDefinitions: [],
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/must not be empty/);
  });

  it('sad: KeySchema=null returns 400, not 500', async () => {
    const res = await ddbPost('CreateTable', { TableName: 'ks_null', KeySchema: null });
    expectValidationFailure(res);
  });

  it('sad: KeySchema missing returns 400', async () => {
    const res = await ddbPost('CreateTable', { TableName: 'ks_missing' });
    expectValidationFailure(res);
  });

  it('sad: KeySchema with no HASH key rejected', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_no_hash',
      KeySchema: [{ AttributeName: 'sk', KeyType: 'RANGE' }],
      AttributeDefinitions: [{ AttributeName: 'sk', AttributeType: 'S' }],
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/exactly one HASH key/);
  });

  it('sad: KeySchema with two HASH keys rejected', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_two_hash',
      KeySchema: [
        { AttributeName: 'a', KeyType: 'HASH' },
        { AttributeName: 'b', KeyType: 'HASH' },
      ],
    });
    expectValidationFailure(res);
  });

  it('sad: KeySchema with invalid KeyType rejected', async () => {
    const res = await ddbPost('CreateTable', {
      TableName: 'ks_bad_kt',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'PRIMARY' }],
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/HASH or RANGE/);
  });
});

describe('Handler validation — Limit (M-6)', () => {
  it('happy: positive integer Limit accepted on Query', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeValues: { ':p': { S: 'seed' } },
      Limit: 10,
    });
    expect(res.status).toBe(200);
  });

  it('sad: Limit=0 rejected on Query (was infinite-loop trigger)', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeValues: { ':p': { S: 'seed' } },
      Limit: 0,
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/greater than or equal to 1/);
  });

  it('sad: negative Limit rejected on Scan (was silent-data-loss trigger)', async () => {
    const res = await ddbPost('Scan', { TableName: 'valid_table', Limit: -1 });
    expectValidationFailure(res);
  });

  it('sad: non-integer Limit (1.5) rejected on Scan', async () => {
    const res = await ddbPost('Scan', { TableName: 'valid_table', Limit: 1.5 });
    expectValidationFailure(res);
  });

  it('sad: string Limit ("abc") rejected on Scan (was NaN trigger)', async () => {
    const res = await ddbPost('Scan', { TableName: 'valid_table', Limit: 'abc' });
    expectValidationFailure(res);
  });

  it('sad: GetRecords Limit > 1000 rejected (DDB Streams cap)', async () => {
    const res = await ddbPost('GetRecords', { ShardIterator: 'fake-iter', Limit: 1001 });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/between 1 and 1000/);
  });
});

describe('Handler validation — Item / Key shape', () => {
  it('happy: PutItem with valid Item succeeds', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 'k1' } },
    });
    expect(res.status).toBe(200);
  });

  it('sad: PutItem with empty Item={} rejected', async () => {
    const res = await ddbPost('PutItem', { TableName: 'valid_table', Item: {} });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/at least one attribute/);
  });

  it('sad: PutItem with Item=null rejected', async () => {
    const res = await ddbPost('PutItem', { TableName: 'valid_table', Item: null });
    expectValidationFailure(res);
  });

  it('sad: PutItem with Item being an array rejected', async () => {
    const res = await ddbPost('PutItem', { TableName: 'valid_table', Item: [] });
    expectValidationFailure(res);
  });

  it('sad: GetItem with empty Key={} rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: 'valid_table', Key: {} });
    expectValidationFailure(res);
  });

  it('sad: GetItem with missing Key rejected', async () => {
    const res = await ddbPost('GetItem', { TableName: 'valid_table' });
    expectValidationFailure(res);
  });

  it('sad: AttributeValue with multiple type tags rejected', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 'a', N: '1' } },
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/exactly one type tag/);
  });

  it('sad: AttributeValue with unknown type tag (X) rejected', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { X: 'whatever' } },
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/invalid AttributeValue tag/);
  });

  it('sad: AttributeValue {S: 42} (wrong inner type) rejected', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 42 } },
    });
    expectValidationFailure(res);
  });

  it('sad: AttributeValue {N: "not-a-number"} rejected', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 'x' }, count: { N: 'abc' } },
    });
    expectValidationFailure(res);
  });

  it('happy: nested Map / List AttributeValues accepted', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: {
        pk: { S: 'nested' },
        meta: { M: { age: { N: '42' }, tags: { L: [{ S: 'a' }, { S: 'b' }] } } },
      },
    });
    expect(res.status).toBe(200);
  });
});

describe('Handler validation — Expression length caps (4 KB)', () => {
  it('happy: 4 KB FilterExpression accepted', async () => {
    // pk = :p plus padding-as-attribute-names trick - just send a long but
    // valid-looking expression (we only validate length here, not syntax).
    const expr = 'pk = :p AND ' + '#a'.repeat(2030); // ~4090 bytes
    const res = await ddbPost('Scan', {
      TableName: 'valid_table',
      FilterExpression: expr,
    });
    // Will fail expression parsing (or return empty) — but must NOT trip the
    // length validation. We accept any non-ValidationException-length status.
    if (res.status === 400 && res.data.__type === 'ValidationException') {
      expect(res.data.message).not.toMatch(/exceeds the maximum/);
    }
  });

  it('sad: ConditionExpression > 4 KB rejected on PutItem', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 'k1' } },
      ConditionExpression: 'a'.repeat(4097),
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/exceeds the maximum/);
  });

  it('sad: FilterExpression > 4 KB rejected on Scan', async () => {
    const res = await ddbPost('Scan', {
      TableName: 'valid_table',
      FilterExpression: 'b'.repeat(5000),
    });
    expectValidationFailure(res);
  });

  it('sad: KeyConditionExpression > 4 KB rejected on Query', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'c'.repeat(5000),
    });
    expectValidationFailure(res);
  });

  it('sad: UpdateExpression > 4 KB rejected on UpdateItem', async () => {
    const res = await ddbPost('UpdateItem', {
      TableName: 'valid_table',
      Key: { pk: { S: 'k1' } },
      UpdateExpression: 'SET ' + 'd'.repeat(5000),
    });
    expectValidationFailure(res);
  });

  it('sad: ProjectionExpression > 4 KB rejected on GetItem', async () => {
    const res = await ddbPost('GetItem', {
      TableName: 'valid_table',
      Key: { pk: { S: 'k1' } },
      ProjectionExpression: 'e'.repeat(5000),
    });
    expectValidationFailure(res);
  });

  it('sad: empty ConditionExpression="" rejected', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'valid_table',
      Item: { pk: { S: 'k1' } },
      ConditionExpression: '',
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/cannot be empty/);
  });
});

describe('Handler validation — ExpressionAttributeNames / Values prefixes', () => {
  it('happy: EAN with #-prefixed key accepted', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: '#p = :p',
      ExpressionAttributeNames: { '#p': 'pk' },
      ExpressionAttributeValues: { ':p': { S: 'seed' } },
    });
    expect(res.status).toBe(200);
  });

  it('sad: EAN with non-# key rejected', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeNames: { 'foo': 'pk' },
      ExpressionAttributeValues: { ':p': { S: 'seed' } },
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/must start with "#"/);
  });

  it('sad: EAV with non-: key rejected', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeValues: { 'p': { S: 'seed' } },
    });
    expectValidationFailure(res);
    expect(res.data.message).toMatch(/must start with ":"/);
  });

  it('sad: EAN as array rejected', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeNames: ['#p'],
      ExpressionAttributeValues: { ':p': { S: 'seed' } },
    });
    expectValidationFailure(res);
  });

  it('sad: EAV with malformed AttributeValue rejected', async () => {
    const res = await ddbPost('Query', {
      TableName: 'valid_table',
      KeyConditionExpression: 'pk = :p',
      ExpressionAttributeValues: { ':p': { S: 'a', N: '1' } },
    });
    expectValidationFailure(res);
  });
});

describe('Handler validation — error class consistency', () => {
  it('all validation errors return 400, not 500', async () => {
    const cases = [
      ddbPost('PutItem', { TableName: 'ab', Item: { pk: { S: '1' } } }),
      ddbPost('Scan', { TableName: 'valid_table', Limit: -1 }),
      ddbPost('GetItem', { TableName: 'valid_table', Key: {} }),
      ddbPost('CreateTable', { TableName: 'xyz', KeySchema: [] }),
    ];
    const results = await Promise.all(cases);
    for (const r of results) {
      expect(r.status).toBe(400);
      expect(r.data.__type).toBe('ValidationException');
    }
  });
});
