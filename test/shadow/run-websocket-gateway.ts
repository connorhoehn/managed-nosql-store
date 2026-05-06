#!/usr/bin/env tsx
/**
 * Shadow parity test: websocket-gateway workload
 *
 * Exercises:
 * - 14 tables (crdt-snapshots, crdt-documents, social-profiles,
 *   social-relationships, social-groups, social-group-members, social-rooms,
 *   social-room-members, social-posts, social-comments, social-likes,
 *   user-activity, social-outbox, pipeline-documents)
 * - 3 GSIs (followeeId-followerId-index, userId-roomId-index, authorId-postId-index)
 * - BatchWriteItem (25-item batches)
 * - ConditionExpressions (attribute_not_exists)
 * - UpdateItem (ADD count :n)
 * - Query with KeyConditionExpression
 */
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  QueryCommand,
  BatchWriteItemCommand,
  UpdateItemCommand,
} from '@aws-sdk/client-dynamodb';
import type {
  AttributeDefinition,
  KeySchemaElement,
  GlobalSecondaryIndex,
  ScalarAttributeType,
} from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';
import { ShadowWriter } from './ShadowWriter';

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

const args = {
  primary: process.env.PRIMARY_ENDPOINT || 'http://localhost:8000',
  shadow: process.env.SHADOW_ENDPOINT || 'http://localhost:8001',
  duration: parseInt(process.env.DURATION || '60', 10), // seconds
  report: process.env.REPORT_PATH || `logs/shadow-wsg-${Date.now()}.jsonl`,
};

console.log('Shadow test: websocket-gateway workload');
console.log(`Primary: ${args.primary}, Shadow: ${args.shadow}`);
console.log(`Duration: ${args.duration}s, Report: ${args.report}`);

// ---------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------

const primaryClient = new DynamoDBClient({
  endpoint: args.primary,
  region: 'local',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

const shadowClient = new DynamoDBClient({
  endpoint: args.shadow,
  region: 'local',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

const reporter = new DivergenceReporter(args.report);
const shadowWriter = new ShadowWriter(primaryClient, shadowClient, reporter);

// ---------------------------------------------------------------------------
// Table definitions (14 tables, 3 GSIs)
// ---------------------------------------------------------------------------

interface TableDef {
  name: string;
  pk: string;
  pkType?: string;
  sk?: string;
  skType?: string;
  gsis?: Array<{
    indexName: string;
    pk: string;
    pkType?: string;
    sk: string;
    skType?: string;
  }>;
}

const TABLES: TableDef[] = [
  { name: 'crdt-snapshots', pk: 'documentId', sk: 'timestamp', skType: 'N' },
  { name: 'crdt-documents', pk: 'documentId' },
  { name: 'social-profiles', pk: 'userId' },
  {
    name: 'social-relationships',
    pk: 'followerId',
    sk: 'followeeId',
    gsis: [
      { indexName: 'followeeId-followerId-index', pk: 'followeeId', sk: 'followerId' },
    ],
  },
  { name: 'social-groups', pk: 'groupId' },
  { name: 'social-group-members', pk: 'groupId', sk: 'userId' },
  { name: 'social-rooms', pk: 'roomId' },
  {
    name: 'social-room-members',
    pk: 'roomId',
    sk: 'userId',
    gsis: [
      { indexName: 'userId-roomId-index', pk: 'userId', sk: 'roomId' },
    ],
  },
  {
    name: 'social-posts',
    pk: 'roomId',
    sk: 'postId',
    gsis: [
      { indexName: 'authorId-postId-index', pk: 'authorId', sk: 'postId' },
    ],
  },
  { name: 'social-comments', pk: 'postId', sk: 'commentId' },
  { name: 'social-likes', pk: 'targetId', sk: 'userId' },
  { name: 'user-activity', pk: 'userId', sk: 'timestamp' },
  { name: 'social-outbox', pk: 'outboxId' },
  {
    name: 'pipeline-documents',
    pk: 'documentId',
    sk: 'version',
    gsis: [
      { indexName: 'typeId-index', pk: 'typeId', sk: 'version' },
    ],
  },
];

// ---------------------------------------------------------------------------
// Setup
// ---------------------------------------------------------------------------

async function createTableOnBothEndpoints(def: TableDef): Promise<void> {
  const keySchema: KeySchemaElement[] = [
    { AttributeName: def.pk, KeyType: 'HASH' },
  ];
  const attrDefs: AttributeDefinition[] = [
    { AttributeName: def.pk, AttributeType: (def.pkType || 'S') as ScalarAttributeType },
  ];

  if (def.sk) {
    keySchema.push({ AttributeName: def.sk, KeyType: 'RANGE' });
    attrDefs.push({ AttributeName: def.sk, AttributeType: (def.skType || 'S') as ScalarAttributeType });
  }

  let gsiDefs: GlobalSecondaryIndex[] | undefined;
  if (def.gsis && def.gsis.length > 0) {
    gsiDefs = [];
    for (const gsi of def.gsis) {
      // Add GSI key attributes if not already in attrDefs
      if (!attrDefs.find((a) => a.AttributeName === gsi.pk)) {
        attrDefs.push({ AttributeName: gsi.pk, AttributeType: (gsi.pkType || 'S') as ScalarAttributeType });
      }
      if (!attrDefs.find((a) => a.AttributeName === gsi.sk)) {
        attrDefs.push({ AttributeName: gsi.sk, AttributeType: (gsi.skType || 'S') as ScalarAttributeType });
      }
      gsiDefs.push({
        IndexName: gsi.indexName,
        KeySchema: [
          { AttributeName: gsi.pk, KeyType: 'HASH' },
          { AttributeName: gsi.sk, KeyType: 'RANGE' },
        ],
        Projection: { ProjectionType: 'ALL' },
      });
    }
  }

  const params = {
    TableName: def.name,
    KeySchema: keySchema,
    AttributeDefinitions: attrDefs,
    GlobalSecondaryIndexes: gsiDefs,
    BillingMode: 'PAY_PER_REQUEST' as const,
  };

  for (const client of [primaryClient, shadowClient]) {
    try {
      await client.send(new CreateTableCommand(params));
    } catch (err: any) {
      if (
        !err.message?.includes('already exists') &&
        err.name !== 'ResourceInUseException'
      ) {
        throw err;
      }
    }
  }
}

async function setupTables(): Promise<void> {
  for (const table of TABLES) {
    await createTableOnBothEndpoints(table);
  }
  console.log(`  Created ${TABLES.length} tables on both endpoints`);
}

// ---------------------------------------------------------------------------
// Workload scenarios
// ---------------------------------------------------------------------------

function randomId(prefix: string, range: number): string {
  return `${prefix}-${Math.floor(Math.random() * range)}`;
}

async function scenarioFollowUser(_opIndex: number): Promise<void> {
  const followerId = randomId('user', 500);
  const followeeId = randomId('user', 500);

  // PutItem with ConditionExpression
  try {
    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'social-relationships',
        Item: {
          followerId: { S: followerId },
          followeeId: { S: followeeId },
          timestamp: { N: String(Date.now()) },
        },
        ConditionExpression: 'attribute_not_exists(followerId)',
      }),
    );
  } catch (err: any) {
    // ConditionalCheckFailedException expected for duplicates
    if (err.name !== 'ConditionalCheckFailedException') throw err;
  }

  // GSI Query (followee-index) to get followers of a user
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'social-relationships',
      IndexName: 'followeeId-followerId-index',
      KeyConditionExpression: 'followeeId = :fid',
      ExpressionAttributeValues: { ':fid': { S: followeeId } },
      Limit: 10,
    }),
  );
}

async function scenarioCreatePostAndFetchByRoom(opIndex: number): Promise<void> {
  const roomId = randomId('room', 50);
  const postId = `post-${Date.now()}-${opIndex}`;
  const authorId = randomId('user', 200);

  // PutItem post
  await shadowWriter.send(
    new PutItemCommand({
      TableName: 'social-posts',
      Item: {
        roomId: { S: roomId },
        postId: { S: postId },
        authorId: { S: authorId },
        content: { S: `Post content ${opIndex}` },
        createdAt: { N: String(Date.now()) },
      },
    }),
  );

  // Query posts by room (sort key range)
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'social-posts',
      KeyConditionExpression: 'roomId = :rid',
      ExpressionAttributeValues: { ':rid': { S: roomId } },
      Limit: 20,
      ScanIndexForward: false,
    }),
  );

  // Query posts by author (GSI)
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'social-posts',
      IndexName: 'authorId-postId-index',
      KeyConditionExpression: 'authorId = :aid',
      ExpressionAttributeValues: { ':aid': { S: authorId } },
      Limit: 10,
    }),
  );
}

async function scenarioAddCommentWithCondition(opIndex: number): Promise<void> {
  const postId = randomId('post', 200);
  const commentId = `comment-${Date.now()}-${opIndex}`;

  try {
    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'social-comments',
        Item: {
          postId: { S: postId },
          commentId: { S: commentId },
          authorId: { S: randomId('user', 100) },
          body: { S: 'Test comment' },
          createdAt: { N: String(Date.now()) },
        },
        ConditionExpression: 'attribute_not_exists(commentId)',
      }),
    );
  } catch (err: any) {
    if (err.name !== 'ConditionalCheckFailedException') throw err;
  }
}

async function scenarioBatchWriteOutbox(opIndex: number): Promise<void> {
  // BatchWriteItem with 25 items (max batch size)
  const items = Array.from({ length: 25 }, (_, i) => ({
    PutRequest: {
      Item: {
        outboxId: { S: `outbox-${Date.now()}-${opIndex}-${i}` },
        payload: { S: JSON.stringify({ type: 'notification', batch: opIndex, idx: i }) },
        createdAt: { N: String(Date.now()) },
        processed: { BOOL: false },
      },
    },
  }));

  await shadowWriter.send(
    new BatchWriteItemCommand({
      RequestItems: { 'social-outbox': items },
    }),
  );
}

async function scenarioUpdateReactionCount(_opIndex: number): Promise<void> {
  const roomId = randomId('room', 50);
  const postId = randomId('post', 200);

  // Ensure the item exists first
  await shadowWriter.send(
    new PutItemCommand({
      TableName: 'social-posts',
      Item: {
        roomId: { S: roomId },
        postId: { S: postId },
        authorId: { S: randomId('user', 100) },
        content: { S: 'Seed post for reaction' },
        reactionCount: { N: '0' },
      },
    }),
  );

  // UpdateItem with ADD expression
  await shadowWriter.send(
    new UpdateItemCommand({
      TableName: 'social-posts',
      Key: { roomId: { S: roomId }, postId: { S: postId } },
      UpdateExpression: 'ADD reactionCount :n',
      ExpressionAttributeValues: { ':n': { N: '1' } },
    }),
  );
}

async function scenarioUserActivity(opIndex: number): Promise<void> {
  const userId = randomId('user', 200);
  const ts = new Date().toISOString();

  await shadowWriter.send(
    new PutItemCommand({
      TableName: 'user-activity',
      Item: {
        userId: { S: userId },
        timestamp: { S: ts },
        action: { S: 'page_view' },
        metadata: { S: JSON.stringify({ page: '/home', opIndex }) },
      },
    }),
  );

  // Query recent activity for user
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'user-activity',
      KeyConditionExpression: 'userId = :uid',
      ExpressionAttributeValues: { ':uid': { S: userId } },
      ScanIndexForward: false,
      Limit: 10,
    }),
  );
}

async function scenarioRoomMembership(_opIndex: number): Promise<void> {
  const roomId = randomId('room', 30);
  const userId = randomId('user', 200);

  await shadowWriter.send(
    new PutItemCommand({
      TableName: 'social-room-members',
      Item: {
        roomId: { S: roomId },
        userId: { S: userId },
        joinedAt: { N: String(Date.now()) },
      },
    }),
  );

  // Query rooms for a user via GSI
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'social-room-members',
      IndexName: 'userId-roomId-index',
      KeyConditionExpression: 'userId = :uid',
      ExpressionAttributeValues: { ':uid': { S: userId } },
    }),
  );
}

async function scenarioGroupMembership(_opIndex: number): Promise<void> {
  const groupId = randomId('group', 20);
  const userId = randomId('user', 200);

  try {
    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'social-group-members',
        Item: {
          groupId: { S: groupId },
          userId: { S: userId },
          role: { S: 'member' },
        },
        ConditionExpression: 'attribute_not_exists(groupId)',
      }),
    );
  } catch (err: any) {
    if (err.name !== 'ConditionalCheckFailedException') throw err;
  }
}

async function scenarioLikes(_opIndex: number): Promise<void> {
  const targetId = randomId('post', 200);
  const userId = randomId('user', 300);

  await shadowWriter.send(
    new PutItemCommand({
      TableName: 'social-likes',
      Item: {
        targetId: { S: targetId },
        userId: { S: userId },
        createdAt: { N: String(Date.now()) },
      },
    }),
  );

  // Query likes on a target
  await shadowWriter.send(
    new QueryCommand({
      TableName: 'social-likes',
      KeyConditionExpression: 'targetId = :tid',
      ExpressionAttributeValues: { ':tid': { S: targetId } },
      Limit: 50,
    }),
  );
}

// ---------------------------------------------------------------------------
// Main workload loop
// ---------------------------------------------------------------------------

async function runWorkload(endTime: number): Promise<void> {
  let opCount = 0;

  while (Date.now() < endTime) {
    opCount++;

    // Distribute scenarios based on documented volumes:
    // Follow user: ~500 pairs (high frequency)
    // Create post: ~1000 posts (high frequency)
    // Comment with condition: ~500 (moderate)
    // BatchWrite outbox: every 10th iteration (20 batches target)
    // Update reaction: every 5th iteration (500 target)

    await scenarioFollowUser(opCount);
    await scenarioCreatePostAndFetchByRoom(opCount);

    if (opCount % 2 === 0) {
      await scenarioAddCommentWithCondition(opCount);
    }

    if (opCount % 10 === 0) {
      await scenarioBatchWriteOutbox(opCount);
    }

    if (opCount % 5 === 0) {
      await scenarioUpdateReactionCount(opCount);
    }

    if (opCount % 3 === 0) {
      await scenarioUserActivity(opCount);
    }

    if (opCount % 4 === 0) {
      await scenarioRoomMembership(opCount);
    }

    if (opCount % 7 === 0) {
      await scenarioGroupMembership(opCount);
    }

    if (opCount % 6 === 0) {
      await scenarioLikes(opCount);
    }

    if (opCount % 100 === 0) {
      console.log(`  ${opCount} iterations completed...`);
    }

    // Throttle to avoid overwhelming endpoints
    await new Promise((r) => setTimeout(r, 10));
  }

  console.log(`Completed ${opCount} iterations`);
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  console.log('Setting up tables...');
  await setupTables();

  console.log('Running workload...');
  const endTime = Date.now() + args.duration * 1000;
  await runWorkload(endTime);

  // Wait for all shadow comparisons to complete
  console.log('Draining inflight shadow operations...');
  await shadowWriter.drain();

  console.log('Writing summary report...');
  const summaryPath = args.report.replace('.jsonl', '-summary.md');
  reporter.writeSummaryReport(summaryPath);

  const summary = reporter.getSummary();
  console.log('\n--- Results ---');
  console.log(`  Total ops: ${summary.totalOps}`);
  console.log(
    `  Divergences: ${summary.divergenceCount} (${(summary.divergenceRate * 100).toFixed(4)}%)`,
  );
  console.log(`  Shadow errors: ${summary.shadowErrors}`);
  console.log(`  P95 latency delta: ${summary.latencyDeltaP95.toFixed(2)}ms`);
  if (summary.mostCommonDiffs.length > 0) {
    console.log('  Most common diffs:');
    for (const d of summary.mostCommonDiffs) {
      console.log(`    - ${d}`);
    }
  }
  console.log(`\nFull report: ${summaryPath}`);

  const passed = summary.divergenceRate < 0.0001 && summary.shadowErrors === 0;
  console.log(`\nResult: ${passed ? 'PASS' : 'FAIL'}`);
  process.exit(passed ? 0 : 1);
}

main().catch((err) => {
  console.error('Shadow test failed:', err);
  process.exit(1);
});
