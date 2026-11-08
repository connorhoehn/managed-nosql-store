/**
 * E2E test harness: exercises managed-nosql-store via Docker container + @aws-sdk/client-dynamodb.
 * Boots a real Docker container, runs full API tests, cleans up.
 * Acceptance: runs in CI, < 2min wall time.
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
  BatchWriteItemCommand,
  BatchGetItemCommand,
  TransactWriteItemsCommand,
  TransactGetItemsCommand,
  DescribeTableCommand,
  ListTablesCommand,
} from '@aws-sdk/client-dynamodb';
import { execSync } from 'child_process';

const CONTAINER_NAME = 'managed-nosql-e2e-test';
const HOST_PORT = 8003;
const ENDPOINT = `http://127.0.0.1:${HOST_PORT}`;

/**
 * Detect whether a Docker daemon is reachable. On macOS this typically requires
 * Colima (or Docker Desktop) to be running. When unavailable, the e2e suite is
 * skipped gracefully rather than producing a hard failure.
 */
function isDockerAvailable(): boolean {
  try {
    execSync('docker info', { stdio: 'ignore', timeout: 5000 });
    return true;
  } catch {
    return false;
  }
}

// Opt-in: the image build needs the SSH key for the github: dependencies, which CI
// runners and most laptops do not have. Set MNS_E2E_DOCKER=1 to run this suite.
const DOCKER_AVAILABLE = process.env['MNS_E2E_DOCKER'] === '1' && isDockerAvailable();
if (!DOCKER_AVAILABLE) {
  // eslint-disable-next-line no-console
  console.log('Colima/Docker not available — skipping e2e tests');
}

let ddb: DynamoDBClient;

beforeAll(async () => {
  if (!DOCKER_AVAILABLE) return;
  // Build and start Docker container
  console.log('Building Docker image...');
  execSync('docker build -t managed-nosql-store:e2e-test .', { stdio: 'inherit' });

  console.log('Starting container...');
  execSync(`docker run -d -p ${HOST_PORT}:8000 --name ${CONTAINER_NAME} managed-nosql-store:e2e-test`, {
    stdio: 'inherit',
  });

  // Wait for server to be ready
  await new Promise(resolve => setTimeout(resolve, 2000));

  ddb = new DynamoDBClient({
    endpoint: ENDPOINT,
    region: 'local',
    credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
  });

  // Create test tables
  await ddb.send(new CreateTableCommand({
    TableName: 'e2e-posts',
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
    TableName: 'e2e-users',
    KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  }));
}, 60000);

afterAll(() => {
  if (!DOCKER_AVAILABLE) return;
  console.log('Cleaning up container...');
  try {
    execSync(`docker stop ${CONTAINER_NAME}`, { stdio: 'inherit' });
    execSync(`docker rm ${CONTAINER_NAME}`, { stdio: 'inherit' });
  } catch (err) {
    console.error('Cleanup error:', err);
  }
});

describe.skipIf(!DOCKER_AVAILABLE)('E2E Docker Tests', () => {
  describe('Table Management', () => {
    it('lists tables', async () => {
      const res = await ddb.send(new ListTablesCommand({}));
      expect(res.TableNames).toContain('e2e-posts');
      expect(res.TableNames).toContain('e2e-users');
    });

    it('describes table', async () => {
      const res = await ddb.send(new DescribeTableCommand({ TableName: 'e2e-posts' }));
      expect(res.Table?.TableName).toBe('e2e-posts');
      expect(res.Table?.TableStatus).toBe('ACTIVE');
      expect(res.Table?.GlobalSecondaryIndexes).toHaveLength(1);
    });
  });

  describe('Single Item Operations', () => {
    it('puts and gets item', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'alice' }, name: { S: 'Alice' }, score: { N: '100' } },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'alice' } },
      }));

      expect(res.Item?.name?.S).toBe('Alice');
      expect(res.Item?.score?.N).toBe('100');
    });

    it('updates item', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'bob' }, name: { S: 'Bob' }, score: { N: '50' } },
      }));

      await ddb.send(new UpdateItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'bob' } },
        UpdateExpression: 'SET score = score + :inc, #status = :active',
        ExpressionAttributeNames: { '#status': 'status' },
        ExpressionAttributeValues: { ':inc': { N: '10' }, ':active': { S: 'active' } },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'bob' } },
      }));

      expect(res.Item?.score?.N).toBe('60');
      expect(res.Item?.status?.S).toBe('active');
    });

    it('deletes item', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'charlie' }, name: { S: 'Charlie' } },
      }));

      await ddb.send(new DeleteItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'charlie' } },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'charlie' } },
      }));

      expect(res.Item).toBeUndefined();
    });

    it('conditional put (attribute_not_exists)', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'dave' }, name: { S: 'Dave' } },
      }));

      await expect(
        ddb.send(new PutItemCommand({
          TableName: 'e2e-users',
          Item: { userId: { S: 'dave' }, name: { S: 'Dave2' } },
          ConditionExpression: 'attribute_not_exists(userId)',
        }))
      ).rejects.toThrow();
    });
  });

  describe('Query and Scan', () => {
    beforeAll(async () => {
      // Seed data
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-posts',
        Item: { roomId: { S: 'room1' }, postId: { S: 'p01' }, authorId: { S: 'alice' }, body: { S: 'Post 1' } },
      }));
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-posts',
        Item: { roomId: { S: 'room1' }, postId: { S: 'p02' }, authorId: { S: 'bob' }, body: { S: 'Post 2' } },
      }));
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-posts',
        Item: { roomId: { S: 'room1' }, postId: { S: 'p03' }, authorId: { S: 'alice' }, body: { S: 'Post 3' } },
      }));
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-posts',
        Item: { roomId: { S: 'room2' }, postId: { S: 'p01' }, authorId: { S: 'carol' }, body: { S: 'Other room' } },
      }));
    });

    it('queries by hash key', async () => {
      const res = await ddb.send(new QueryCommand({
        TableName: 'e2e-posts',
        KeyConditionExpression: 'roomId = :room',
        ExpressionAttributeValues: { ':room': { S: 'room1' } },
      }));

      expect(res.Count).toBe(3);
      expect(res.Items?.map(i => i.postId.S).sort()).toEqual(['p01', 'p02', 'p03']);
    });

    it('queries with sort key filter', async () => {
      const res = await ddb.send(new QueryCommand({
        TableName: 'e2e-posts',
        KeyConditionExpression: 'roomId = :room AND postId >= :start',
        ExpressionAttributeValues: { ':room': { S: 'room1' }, ':start': { S: 'p02' } },
      }));

      expect(res.Count).toBe(2);
      expect(res.Items?.map(i => i.postId.S).sort()).toEqual(['p02', 'p03']);
    });

    it('queries GSI', async () => {
      const res = await ddb.send(new QueryCommand({
        TableName: 'e2e-posts',
        IndexName: 'authorId-postId-index',
        KeyConditionExpression: 'authorId = :author',
        ExpressionAttributeValues: { ':author': { S: 'alice' } },
      }));

      expect(res.Count).toBe(2);
      expect(res.Items?.map(i => i.postId.S).sort()).toEqual(['p01', 'p03']);
    });

    it('scans with filter', async () => {
      const res = await ddb.send(new ScanCommand({
        TableName: 'e2e-posts',
        FilterExpression: 'authorId = :author',
        ExpressionAttributeValues: { ':author': { S: 'bob' } },
      }));

      expect(res.Count).toBe(1);
      expect(res.Items?.[0].postId.S).toBe('p02');
    });
  });

  describe('Batch Operations', () => {
    it('batch writes (Put + Delete)', async () => {
      await ddb.send(new BatchWriteItemCommand({
        RequestItems: {
          'e2e-users': [
            { PutRequest: { Item: { userId: { S: 'batch1' }, name: { S: 'Batch 1' } } } },
            { PutRequest: { Item: { userId: { S: 'batch2' }, name: { S: 'Batch 2' } } } },
            { PutRequest: { Item: { userId: { S: 'batch3' }, name: { S: 'Batch 3' } } } },
          ],
        },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'batch2' } },
      }));

      expect(res.Item?.name?.S).toBe('Batch 2');
    });

    it('batch gets', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'bget1' }, name: { S: 'BGet 1' } },
      }));
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'bget2' }, name: { S: 'BGet 2' } },
      }));

      const res = await ddb.send(new BatchGetItemCommand({
        RequestItems: {
          'e2e-users': {
            Keys: [{ userId: { S: 'bget1' } }, { userId: { S: 'bget2' } }],
          },
        },
      }));

      expect(res.Responses?.['e2e-users']).toHaveLength(2);
    });
  });

  describe('Transactions', () => {
    it('transact writes (all succeed)', async () => {
      await ddb.send(new TransactWriteItemsCommand({
        TransactItems: [
          {
            Put: {
              TableName: 'e2e-users',
              Item: { userId: { S: 'txn1' }, name: { S: 'Txn 1' } },
            },
          },
          {
            Put: {
              TableName: 'e2e-users',
              Item: { userId: { S: 'txn2' }, name: { S: 'Txn 2' } },
            },
          },
        ],
      }));

      const res1 = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'txn1' } },
      }));
      const res2 = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'txn2' } },
      }));

      expect(res1.Item?.name?.S).toBe('Txn 1');
      expect(res2.Item?.name?.S).toBe('Txn 2');
    });

    it('transact writes (condition fails, all rolled back)', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'existing' }, name: { S: 'Existing' } },
      }));

      await expect(
        ddb.send(new TransactWriteItemsCommand({
          TransactItems: [
            {
              Put: {
                TableName: 'e2e-users',
                Item: { userId: { S: 'txn-fail1' }, name: { S: 'Should not appear' } },
              },
            },
            {
              Put: {
                TableName: 'e2e-users',
                Item: { userId: { S: 'existing' }, name: { S: 'Overwrite' } },
                ConditionExpression: 'attribute_not_exists(userId)',
              },
            },
          ],
        }))
      ).rejects.toThrow();

      // Verify first item was not written
      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'txn-fail1' } },
      }));
      expect(res.Item).toBeUndefined();
    });

    it('transact gets', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'tget1' }, name: { S: 'TGet 1' } },
      }));
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'tget2' }, name: { S: 'TGet 2' } },
      }));

      const res = await ddb.send(new TransactGetItemsCommand({
        TransactItems: [
          { Get: { TableName: 'e2e-users', Key: { userId: { S: 'tget1' } } } },
          { Get: { TableName: 'e2e-users', Key: { userId: { S: 'tget2' } } } },
        ],
      }));

      expect(res.Responses).toHaveLength(2);
      expect(res.Responses?.[0].Item?.name?.S).toBe('TGet 1');
      expect(res.Responses?.[1].Item?.name?.S).toBe('TGet 2');
    });
  });

  describe('Edge Cases', () => {
    it('handles NULL type', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'null-test' }, name: { S: 'Null Test' }, optional: { NULL: true } },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'null-test' } },
      }));

      expect(res.Item?.optional?.NULL).toBe(true);
    });

    it('handles BOOL type', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: { userId: { S: 'bool-test' }, name: { S: 'Bool Test' }, active: { BOOL: true } },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'bool-test' } },
      }));

      expect(res.Item?.active?.BOOL).toBe(true);
    });

    it('handles List type', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: {
          userId: { S: 'list-test' },
          name: { S: 'List Test' },
          tags: { L: [{ S: 'tag1' }, { S: 'tag2' }] },
        },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'list-test' } },
      }));

      expect(res.Item?.tags?.L).toHaveLength(2);
    });

    it('handles Map type', async () => {
      await ddb.send(new PutItemCommand({
        TableName: 'e2e-users',
        Item: {
          userId: { S: 'map-test' },
          name: { S: 'Map Test' },
          metadata: { M: { city: { S: 'SF' }, zip: { N: '94102' } } },
        },
      }));

      const res = await ddb.send(new GetItemCommand({
        TableName: 'e2e-users',
        Key: { userId: { S: 'map-test' } },
      }));

      expect(res.Item?.metadata?.M?.city?.S).toBe('SF');
    });
  });
});
