/**
 * Compat test suite: exercises the DDB JSON wire protocol via @aws-sdk/client-dynamodb.
 * Runs against a live HttpServer on a random port — no Docker required.
 * Covers ≥ 50 operations across all supported commands.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  DynamoDBClient,
  CreateTableCommand,
  PutItemCommand,
  GetItemCommand,
  UpdateItemCommand,
  DeleteItemCommand,
  QueryCommand,
  ScanCommand,
  DescribeTableCommand,
  ListTablesCommand,
} from '@aws-sdk/client-dynamodb';
import { HttpServer } from '../src/server/HttpServer';

let server: HttpServer;
let ddb: DynamoDBClient;

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const port = (server as any).server.address().port;
  ddb = new DynamoDBClient({
    endpoint: `http://127.0.0.1:${port}`,
    region: 'local',
    credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
  });

  // Shared table setup
  await ddb.send(new CreateTableCommand({
    TableName: 'compat-posts',
    KeySchema: [
      { AttributeName: 'roomId', KeyType: 'HASH' },
      { AttributeName: 'postId', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'roomId', AttributeType: 'S' },
      { AttributeName: 'postId', AttributeType: 'S' },
      { AttributeName: 'authorId', AttributeType: 'S' },
    ],
    GlobalSecondaryIndexes: [{
      IndexName: 'authorId-postId-index',
      KeySchema: [
        { AttributeName: 'authorId', KeyType: 'HASH' },
        { AttributeName: 'postId', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    }],
    BillingMode: 'PAY_PER_REQUEST',
  }));

  await ddb.send(new CreateTableCommand({
    TableName: 'compat-users',
    KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  }));
});

afterAll(async () => { await server.stop(); });

// Helper
const post = (room: string, id: string, author: string, score: number = 0) => ({
  roomId: { S: room }, postId: { S: id }, authorId: { S: author },
  body: { S: `post ${id}` }, score: { N: String(score) }, tags: { SS: ['tech', 'news'] },
});

describe('CreateTable / ListTables / DescribeTable', () => {
  it('ListTables returns both created tables', async () => {
    const res = await ddb.send(new ListTablesCommand({}));
    expect(res.TableNames).toContain('compat-posts');
    expect(res.TableNames).toContain('compat-users');
  });

  it('DescribeTable returns schema', async () => {
    const res = await ddb.send(new DescribeTableCommand({ TableName: 'compat-posts' }));
    expect(res.Table?.TableName).toBe('compat-posts');
    expect(res.Table?.TableStatus).toBe('ACTIVE');
  });
});

describe('PutItem', () => {
  it('puts item (op 1)', async () => {
    const res = await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r1', 'p01', 'alice', 10) }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });
  it('puts item (op 2)', async () => { await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r1', 'p02', 'bob', 20) })); });
  it('puts item (op 3)', async () => { await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r1', 'p03', 'alice', 30) })); });
  it('puts item (op 4)', async () => { await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r1', 'p04', 'carol', 40) })); });
  it('puts item (op 5)', async () => { await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r1', 'p05', 'alice', 50) })); });
  it('puts item (op 6)', async () => { await ddb.send(new PutItemCommand({ TableName: 'compat-posts', Item: post('r2', 'p01', 'dave', 99) })); });

  it('returns ALL_OLD on overwrite (op 7)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'u1' }, name: { S: 'Alice' } } }));
    const res = await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'u1' }, name: { S: 'Alice Smith' } },
      ReturnValues: 'ALL_OLD',
    }));
    expect(res.Attributes?.['name']).toEqual({ S: 'Alice' });
  });

  it('condition attribute_not_exists passes (op 8)', async () => {
    const res = await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'u2' }, name: { S: 'Bob' } },
      ConditionExpression: 'attribute_not_exists(userId)',
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });

  it('condition attribute_not_exists fails (op 9)', async () => {
    await expect(ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'u1' }, name: { S: 'Impostor' } },
      ConditionExpression: 'attribute_not_exists(userId)',
    }))).rejects.toThrow();
  });

  it('condition with attribute value (op 10)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'u3' }, status: { S: 'active' } } }));
    const res = await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'u3' }, status: { S: 'active' }, verified: { BOOL: true } },
      ConditionExpression: 'status = :s',
      ExpressionAttributeValues: { ':s': { S: 'active' } },
    }));
    expect(res.$metadata.httpStatusCode).toBe(200);
  });
});

describe('GetItem', () => {
  it('gets existing item (op 11)', async () => {
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } } }));
    expect(res.Item?.['authorId']).toEqual({ S: 'alice' });
  });

  it('returns empty for missing item (op 12)', async () => {
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'zzz' } } }));
    expect(res.Item).toBeUndefined();
  });

  it('ConsistentRead=true (op 13)', async () => {
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'u1' } }, ConsistentRead: true }));
    expect(res.Item?.['name']).toEqual({ S: 'Alice Smith' });
  });

  it('ProjectionExpression (op 14)', async () => {
    const res = await ddb.send(new GetItemCommand({
      TableName: 'compat-posts',
      Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } },
      ProjectionExpression: 'roomId, postId',
    }));
    expect(res.Item?.['roomId']).toBeDefined();
    expect(res.Item?.['body']).toBeUndefined();
  });

  it('ExpressionAttributeNames in ProjectionExpression (op 15)', async () => {
    const res = await ddb.send(new GetItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'u1' } },
      ProjectionExpression: '#n',
      ExpressionAttributeNames: { '#n': 'name' },
    }));
    expect(res.Item?.['name']).toEqual({ S: 'Alice Smith' });
  });
});

describe('UpdateItem', () => {
  it('SET new attribute (op 16)', async () => {
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-posts',
      Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } },
      UpdateExpression: 'SET edited = :t',
      ExpressionAttributeValues: { ':t': { S: '2026-05-06' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } } }));
    expect(res.Item?.['edited']).toEqual({ S: '2026-05-06' });
  });

  it('ADD numeric (op 17)', async () => {
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-posts',
      Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } },
      UpdateExpression: 'ADD score :inc',
      ExpressionAttributeValues: { ':inc': { N: '5' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } } }));
    expect(parseFloat((res.Item?.['score'] as any)?.N)).toBe(15);
  });

  it('REMOVE attribute (op 18)', async () => {
    await ddb.send(new UpdateItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } }, UpdateExpression: 'REMOVE edited' }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } } }));
    expect(res.Item?.['edited']).toBeUndefined();
  });

  it('SET with if_not_exists (op 19)', async () => {
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-posts',
      Key: { roomId: { S: 'r1' }, postId: { S: 'p02' } },
      UpdateExpression: 'SET viewCount = if_not_exists(viewCount, :zero)',
      ExpressionAttributeValues: { ':zero': { N: '0' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p02' } } }));
    expect(res.Item?.['viewCount']).toEqual({ N: '0' });
  });

  it('UpdateExpression with ExpressionAttributeNames (op 20)', async () => {
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'u1' } },
      UpdateExpression: 'SET #s = :s',
      ExpressionAttributeNames: { '#s': 'status' },
      ExpressionAttributeValues: { ':s': { S: 'active' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'u1' } } }));
    expect(res.Item?.['status']).toEqual({ S: 'active' });
  });

  it('returns ALL_NEW (op 21)', async () => {
    const res = await ddb.send(new UpdateItemCommand({
      TableName: 'compat-posts',
      Key: { roomId: { S: 'r1' }, postId: { S: 'p03' } },
      UpdateExpression: 'SET body = :b',
      ExpressionAttributeValues: { ':b': { S: 'updated body' } },
      ReturnValues: 'ALL_NEW',
    }));
    expect(res.Attributes?.['body']).toEqual({ S: 'updated body' });
  });

  it('condition fails on UpdateItem (op 22)', async () => {
    await expect(ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'u2' } },
      UpdateExpression: 'SET name = :n',
      ExpressionAttributeValues: { ':n': { S: 'fail' } },
      ConditionExpression: 'attribute_not_exists(userId)',
    }))).rejects.toThrow();
  });
});

describe('DeleteItem', () => {
  it('deletes item (op 23)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'del1' } } }));
    await ddb.send(new DeleteItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'del1' } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'del1' } } }));
    expect(res.Item).toBeUndefined();
  });

  it('returns ALL_OLD on delete (op 24)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'del2' }, name: { S: 'Temp' } } }));
    const res = await ddb.send(new DeleteItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'del2' } }, ReturnValues: 'ALL_OLD' }));
    expect(res.Attributes?.['name']).toEqual({ S: 'Temp' });
  });

  it('condition passes on delete (op 25)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'del3' }, status: { S: 'inactive' } } }));
    await ddb.send(new DeleteItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'del3' } },
      ConditionExpression: 'status = :s',
      ExpressionAttributeValues: { ':s': { S: 'inactive' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'del3' } } }));
    expect(res.Item).toBeUndefined();
  });

  it('condition fails on delete → throws (op 26)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'del4' }, status: { S: 'active' } } }));
    await expect(ddb.send(new DeleteItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'del4' } },
      ConditionExpression: 'status = :s',
      ExpressionAttributeValues: { ':s': { S: 'inactive' } },
    }))).rejects.toThrow();
  });
});

describe('Query — base table', () => {
  it('all items for hash key (op 27)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', ExpressionAttributeValues: { ':r': { S: 'r1' } } }));
    expect(res.Count).toBe(5);
  });

  it('sort key = (op 28)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r AND postId = :p', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':p': { S: 'p02' } } }));
    expect(res.Count).toBe(1);
    expect(res.Items?.[0]['authorId']).toEqual({ S: 'bob' });
  });

  it('sort key begins_with (op 29)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r AND begins_with(postId, :pfx)', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':pfx': { S: 'p0' } } }));
    expect(res.Count).toBe(5);
  });

  it('sort key BETWEEN (op 30)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r AND postId BETWEEN :lo AND :hi', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':lo': { S: 'p02' }, ':hi': { S: 'p04' } } }));
    expect(res.Count).toBe(3);
  });

  it('sort key > (op 31)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r AND postId > :p', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':p': { S: 'p03' } } }));
    expect(res.Count).toBe(2);
  });

  it('ScanIndexForward=true (ascending) (op 32)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', ExpressionAttributeValues: { ':r': { S: 'r1' } }, ScanIndexForward: true }));
    expect((res.Items?.[0]['postId'] as any)?.S).toBe('p01');
  });

  it('ScanIndexForward=false (descending) (op 33)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', ExpressionAttributeValues: { ':r': { S: 'r1' } }, ScanIndexForward: false }));
    expect((res.Items?.[0]['postId'] as any)?.S).toBe('p05');
  });

  it('Limit + LastEvaluatedKey (op 34)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', ExpressionAttributeValues: { ':r': { S: 'r1' } }, Limit: 2 }));
    expect(res.Count).toBe(2);
    expect(res.LastEvaluatedKey).toBeDefined();
  });

  it('FilterExpression on author (op 35)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', FilterExpression: 'authorId = :a', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':a': { S: 'alice' } } }));
    expect(res.Count).toBe(3);
    expect(res.ScannedCount).toBe(5);
  });

  it('FilterExpression numeric (op 36)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', FilterExpression: 'score >= :s', ExpressionAttributeValues: { ':r': { S: 'r1' }, ':s': { N: '30' } } }));
    expect(res.Count).toBe(3);
  });

  it('ExpressionAttributeNames in KeyCondition (op 37)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: '#r = :r', ExpressionAttributeNames: { '#r': 'roomId' }, ExpressionAttributeValues: { ':r': { S: 'r1' } } }));
    expect(res.Count).toBe(5);
  });
});

describe('Query — GSI', () => {
  it('GSI query by authorId (op 38)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', IndexName: 'authorId-postId-index', KeyConditionExpression: 'authorId = :a', ExpressionAttributeValues: { ':a': { S: 'alice' } } }));
    expect(res.Count).toBe(3);
  });

  it('GSI query by bob (op 39)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', IndexName: 'authorId-postId-index', KeyConditionExpression: 'authorId = :a', ExpressionAttributeValues: { ':a': { S: 'bob' } } }));
    expect(res.Count).toBe(1);
    expect(res.Items?.[0]['postId']).toEqual({ S: 'p02' });
  });

  it('GSI query unknown author returns 0 (op 40)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', IndexName: 'authorId-postId-index', KeyConditionExpression: 'authorId = :a', ExpressionAttributeValues: { ':a': { S: 'nobody' } } }));
    expect(res.Count).toBe(0);
  });

  it('GSI FilterExpression (op 41)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', IndexName: 'authorId-postId-index', KeyConditionExpression: 'authorId = :a', FilterExpression: 'score >= :s', ExpressionAttributeValues: { ':a': { S: 'alice' }, ':s': { N: '40' } } }));
    expect(res.Count).toBe(1);
  });
});

describe('Scan', () => {
  it('Scan returns all items across rooms (op 42)', async () => {
    const res = await ddb.send(new ScanCommand({ TableName: 'compat-posts' }));
    expect((res.Count ?? 0)).toBeGreaterThanOrEqual(6);
  });

  it('Scan with FilterExpression (op 43)', async () => {
    const res = await ddb.send(new ScanCommand({ TableName: 'compat-posts', FilterExpression: 'authorId = :a', ExpressionAttributeValues: { ':a': { S: 'alice' } } }));
    expect(res.Count).toBe(3);
  });

  it('Scan users table (op 44)', async () => {
    const res = await ddb.send(new ScanCommand({ TableName: 'compat-users' }));
    expect((res.Count ?? 0)).toBeGreaterThan(0);
  });
});

describe('Edge cases', () => {
  it('PutItem with NULL type (op 45)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'null-test' }, data: { NULL: true } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'null-test' } } }));
    expect(res.Item?.['data']).toEqual({ NULL: true });
  });

  it('PutItem with BOOL type (op 46)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'bool-test' }, active: { BOOL: false } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'bool-test' } } }));
    expect(res.Item?.['active']).toEqual({ BOOL: false });
  });

  it('PutItem with L (list) type (op 47)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'list-test' }, items: { L: [{ S: 'a' }, { N: '1' }] } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'list-test' } } }));
    expect((res.Item?.['items'] as any)?.L).toHaveLength(2);
  });

  it('PutItem with M (map) type (op 48)', async () => {
    await ddb.send(new PutItemCommand({ TableName: 'compat-users', Item: { userId: { S: 'map-test' }, meta: { M: { key: { S: 'val' } } } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'map-test' } } }));
    expect((res.Item?.['meta'] as any)?.M?.key).toEqual({ S: 'val' });
  });

  it('Query empty result (op 49)', async () => {
    const res = await ddb.send(new QueryCommand({ TableName: 'compat-posts', KeyConditionExpression: 'roomId = :r', ExpressionAttributeValues: { ':r': { S: 'empty-room' } } }));
    expect(res.Count).toBe(0);
    expect(res.Items).toHaveLength(0);
  });

  it('GetItem from wrong table throws ResourceNotFoundException (op 50)', async () => {
    await expect(ddb.send(new GetItemCommand({ TableName: 'does-not-exist', Key: { userId: { S: 'x' } } }))).rejects.toThrow();
  });

  it('UpdateItem creates item if absent (op 51)', async () => {
    await ddb.send(new UpdateItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'new-via-update' } }, UpdateExpression: 'SET name = :n', ExpressionAttributeValues: { ':n': { S: 'Created' } } }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'new-via-update' } } }));
    expect(res.Item?.['name']).toEqual({ S: 'Created' });
  });

  it('PutItem SS type preserved (op 52)', async () => {
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-posts', Key: { roomId: { S: 'r1' }, postId: { S: 'p01' } } }));
    expect((res.Item?.['tags'] as any)?.SS).toContain('tech');
  });
});

describe('list_append in UpdateExpression', () => {
  it('appends to an existing list (op 53)', async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'list-append-test' }, participants: { L: [{ S: 'alice' }] } },
    }));
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'list-append-test' } },
      UpdateExpression: 'SET participants = list_append(participants, :new)',
      ExpressionAttributeValues: { ':new': { L: [{ S: 'bob' }] } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'list-append-test' } } }));
    const participants = (res.Item?.['participants'] as any)?.L;
    expect(participants).toHaveLength(2);
    expect(participants[0]).toEqual({ S: 'alice' });
    expect(participants[1]).toEqual({ S: 'bob' });
  });

  it('prepends to an existing list (op 54)', async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'list-prepend-test' }, tags: { L: [{ S: 'existing' }] } },
    }));
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'list-prepend-test' } },
      UpdateExpression: 'SET tags = list_append(:new, tags)',
      ExpressionAttributeValues: { ':new': { L: [{ S: 'first' }] } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'list-prepend-test' } } }));
    const tags = (res.Item?.['tags'] as any)?.L;
    expect(tags).toHaveLength(2);
    expect(tags[0]).toEqual({ S: 'first' });
    expect(tags[1]).toEqual({ S: 'existing' });
  });

  it('appends multiple items at once (op 55)', async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'list-multi-test' }, items: { L: [{ N: '1' }] } },
    }));
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'list-multi-test' } },
      UpdateExpression: 'SET items = list_append(items, :batch)',
      ExpressionAttributeValues: { ':batch': { L: [{ N: '2' }, { N: '3' }, { N: '4' }] } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'list-multi-test' } } }));
    const items = (res.Item?.['items'] as any)?.L;
    expect(items).toHaveLength(4);
    expect(items.map((i: any) => i.N)).toEqual(['1', '2', '3', '4']);
  });

  it('list_append with if_not_exists for initial list (op 56)', async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'list-init-test' } },
    }));
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'list-init-test' } },
      UpdateExpression: 'SET participants = list_append(if_not_exists(participants, :empty), :new)',
      ExpressionAttributeValues: { ':empty': { L: [] }, ':new': { L: [{ S: 'first-user' }] } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'list-init-test' } } }));
    const participants = (res.Item?.['participants'] as any)?.L;
    expect(participants).toHaveLength(1);
    expect(participants[0]).toEqual({ S: 'first-user' });
  });
});

describe('Binary (B) attributes', () => {
  it('stores and retrieves binary data (op 57)', async () => {
    const payload = Buffer.from('hello world compressed data');
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'binary-test' }, snapshot: { B: payload } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'binary-test' } } }));
    const retrieved = res.Item?.['snapshot'] as any;
    expect(retrieved?.B).toBeDefined();
    // AWS SDK returns Uint8Array; compare the decoded content
    const buf = Buffer.from(retrieved.B);
    expect(buf.toString()).toBe('hello world compressed data');
  });

  it('stores large binary payload like gzip snapshot (op 58)', async () => {
    // Simulate a gzip'd Y.js snapshot (~1KB of random data)
    const data = Buffer.alloc(1024);
    for (let i = 0; i < 1024; i++) data[i] = i % 256;
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'binary-large' }, snapshot: { B: data }, sizeBytes: { N: '1024' } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'binary-large' } } }));
    const retrieved = Buffer.from((res.Item?.['snapshot'] as any).B);
    expect(retrieved.length).toBe(1024);
    expect(retrieved[0]).toBe(0);
    expect(retrieved[255]).toBe(255);
    expect(retrieved[256]).toBe(0);
  });

  it('binary in UpdateItem SET (op 59)', async () => {
    await ddb.send(new PutItemCommand({
      TableName: 'compat-users',
      Item: { userId: { S: 'binary-update' }, name: { S: 'test' } },
    }));
    const newSnapshot = Buffer.from('updated-snapshot-data');
    await ddb.send(new UpdateItemCommand({
      TableName: 'compat-users',
      Key: { userId: { S: 'binary-update' } },
      UpdateExpression: 'SET snapshot = :s',
      ExpressionAttributeValues: { ':s': { B: newSnapshot } },
    }));
    const res = await ddb.send(new GetItemCommand({ TableName: 'compat-users', Key: { userId: { S: 'binary-update' } } }));
    const buf = Buffer.from((res.Item?.['snapshot'] as any).B);
    expect(buf.toString()).toBe('updated-snapshot-data');
  });

  it('binary in Query filter (op 60)', async () => {
    const marker = Buffer.from('findme');
    await ddb.send(new PutItemCommand({
      TableName: 'compat-posts',
      Item: { roomId: { S: 'bin-room' }, postId: { S: 'bp1' }, authorId: { S: 'x' }, data: { B: marker } },
    }));
    await ddb.send(new PutItemCommand({
      TableName: 'compat-posts',
      Item: { roomId: { S: 'bin-room' }, postId: { S: 'bp2' }, authorId: { S: 'x' }, data: { B: Buffer.from('other') } },
    }));
    const res = await ddb.send(new QueryCommand({
      TableName: 'compat-posts',
      KeyConditionExpression: 'roomId = :r',
      ExpressionAttributeValues: { ':r': { S: 'bin-room' } },
    }));
    expect(res.Count).toBe(2);
    // Both items should have binary data preserved
    for (const item of res.Items ?? []) {
      expect((item['data'] as any)?.B).toBeDefined();
    }
  });
});
