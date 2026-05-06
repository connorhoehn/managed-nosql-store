#!/usr/bin/env tsx
/**
 * Shadow parity test: videonowandlater workload
 *
 * Exercises:
 * - Single-table design with composite PK/SK prefixes
 * - 5 GSIs (GSI1 through GSI5)
 * - begins_with queries on sort key
 * - UpdateItem with ADD, SET, REMOVE expressions
 * - ConditionExpression with attribute_not_exists
 * - ExpressionAttributeNames for reserved words
 */
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  QueryCommand,
  UpdateItemCommand,
} from '@aws-sdk/client-dynamodb';
import type {
  AttributeDefinition,
  KeySchemaElement,
  GlobalSecondaryIndex,
} from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';
import { ShadowWriter } from './ShadowWriter';

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

const args = {
  primary: process.env.PRIMARY_ENDPOINT || 'http://localhost:8000',
  shadow: process.env.SHADOW_ENDPOINT || 'http://localhost:8001',
  duration: parseInt(process.env.DURATION || '60', 10),
  report: process.env.REPORT_PATH || `logs/shadow-vnl-${Date.now()}.jsonl`,
};

console.log('Shadow test: videonowandlater workload');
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
// Table definition: single-table with 5 GSIs
// ---------------------------------------------------------------------------

const TABLE_NAME = 'vnl-single-table';

async function setupTable(): Promise<void> {
  const attrDefs: AttributeDefinition[] = [
    { AttributeName: 'PK', AttributeType: 'S' },
    { AttributeName: 'SK', AttributeType: 'S' },
    { AttributeName: 'GSI1PK', AttributeType: 'S' },
    { AttributeName: 'GSI1SK', AttributeType: 'S' },
    { AttributeName: 'GSI2PK', AttributeType: 'S' },
    { AttributeName: 'GSI2SK', AttributeType: 'S' },
    { AttributeName: 'GSI3PK', AttributeType: 'S' },
    { AttributeName: 'GSI3SK', AttributeType: 'S' },
    { AttributeName: 'GSI4PK', AttributeType: 'S' },
    { AttributeName: 'GSI4SK', AttributeType: 'S' },
    { AttributeName: 'GSI5PK', AttributeType: 'S' },
    { AttributeName: 'GSI5SK', AttributeType: 'S' },
  ];

  const gsiDefs: GlobalSecondaryIndex[] = [];
  for (let i = 1; i <= 5; i++) {
    gsiDefs.push({
      IndexName: `GSI${i}`,
      KeySchema: [
        { AttributeName: `GSI${i}PK`, KeyType: 'HASH' },
        { AttributeName: `GSI${i}SK`, KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    });
  }

  const params = {
    TableName: TABLE_NAME,
    KeySchema: [
      { AttributeName: 'PK', KeyType: 'HASH' } as KeySchemaElement,
      { AttributeName: 'SK', KeyType: 'RANGE' } as KeySchemaElement,
    ],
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
  console.log('  Created vnl-single-table with 5 GSIs on both endpoints');
}

// ---------------------------------------------------------------------------
// Workload scenarios
// ---------------------------------------------------------------------------

function randomId(prefix: string, range: number): string {
  return `${prefix}-${Math.floor(Math.random() * range)}`;
}

/**
 * Scenario 1: Session lifecycle (GSI1 status lookup)
 * - PutItem a session with GSI1PK = STATUS#<status>, GSI1SK = <sessionId>
 * - Query GSI1 for all LIVE sessions
 */
async function scenarioSessionLifecycle(opIndex: number): Promise<void> {
  const sessionId = randomId('session', 200);
  const stageArn = randomId('stage', 20);
  const status = opIndex % 3 === 0 ? 'ENDED' : 'LIVE';

  // Create session with condition (no overwrite)
  try {
    await shadowWriter.send(
      new PutItemCommand({
        TableName: TABLE_NAME,
        Item: {
          PK: { S: `SESSION#${sessionId}` },
          SK: { S: 'METADATA' },
          GSI1PK: { S: `STATUS#${status}` },
          GSI1SK: { S: sessionId },
          GSI2PK: { S: `STAGE#${stageArn}` },
          GSI2SK: { S: 'METADATA' },
          status: { S: status },
          stageArn: { S: stageArn },
          createdAt: { N: String(Date.now()) },
          hostUserId: { S: randomId('user', 100) },
        },
        ConditionExpression: 'attribute_not_exists(PK)',
      }),
    );
  } catch (err: any) {
    if (err.name !== 'ConditionalCheckFailedException') throw err;
  }

  // Query live sessions via GSI1
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI1',
      KeyConditionExpression: 'GSI1PK = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'STATUS#LIVE' } },
      Limit: 20,
    }),
  );

  // Query by stageArn via GSI2 (stageArn + metadata)
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI2',
      KeyConditionExpression: 'GSI2PK = :stage AND GSI2SK = :sk',
      ExpressionAttributeValues: {
        ':stage': { S: `STAGE#${stageArn}` },
        ':sk': { S: 'METADATA' },
      },
    }),
  );
}

/**
 * Scenario 2: Story view count increment
 * - UpdateItem with ADD storyViewCount :n
 * - Also tests SET and REMOVE in combination
 */
async function scenarioStoryViewCount(opIndex: number): Promise<void> {
  const storyId = randomId('story', 100);
  const userId = randomId('user', 200);

  // Seed story item
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: `STORY#${storyId}` },
        SK: { S: 'METADATA' },
        GSI3PK: { S: `USER#${userId}` },
        GSI3SK: { S: `STORY#${storyId}` },
        storyViewCount: { N: '0' },
        title: { S: `Story ${storyId}` },
        userId: { S: userId },
      },
    }),
  );

  // ADD storyViewCount
  await shadowWriter.send(
    new UpdateItemCommand({
      TableName: TABLE_NAME,
      Key: { PK: { S: `STORY#${storyId}` }, SK: { S: 'METADATA' } },
      UpdateExpression: 'ADD storyViewCount :inc',
      ExpressionAttributeValues: { ':inc': { N: '1' } },
    }),
  );

  // SET + REMOVE combination update (e.g., add AI summary, remove temp field)
  if (opIndex % 3 === 0) {
    await shadowWriter.send(
      new UpdateItemCommand({
        TableName: TABLE_NAME,
        Key: { PK: { S: `STORY#${storyId}` }, SK: { S: 'METADATA' } },
        UpdateExpression: 'SET #aiSummary = :summary, #version = if_not_exists(#version, :zero) + :inc REMOVE #tempFlag',
        ExpressionAttributeNames: {
          '#aiSummary': 'aiSummary',
          '#version': 'version',
          '#tempFlag': 'tempFlag',
        },
        ExpressionAttributeValues: {
          ':summary': { S: 'AI generated summary text' },
          ':zero': { N: '0' },
          ':inc': { N: '1' },
        },
      }),
    );
  }

  // Query stories by user via GSI3
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI3',
      KeyConditionExpression: 'GSI3PK = :pk',
      ExpressionAttributeValues: { ':pk': { S: `USER#${userId}` } },
      Limit: 10,
    }),
  );
}

/**
 * Scenario 3: Chat message fetch with begins_with(SK, prefix)
 * - First write some chat messages, then query with begins_with
 */
async function scenarioChatMessages(opIndex: number): Promise<void> {
  const roomId = randomId('room', 30);
  const userId = randomId('user', 100);
  const msgTs = Date.now();

  // Write a chat message
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: `ROOM#${roomId}` },
        SK: { S: `MSG#${msgTs}#${opIndex}` },
        GSI4PK: { S: `USER#${userId}` },
        GSI4SK: { S: `MSG#${msgTs}` },
        content: { S: `Message content ${opIndex}` },
        userId: { S: userId },
        roomId: { S: roomId },
        createdAt: { N: String(msgTs) },
      },
    }),
  );

  // Query messages in room with begins_with on SK
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      KeyConditionExpression: 'PK = :pk AND begins_with(SK, :prefix)',
      ExpressionAttributeValues: {
        ':pk': { S: `ROOM#${roomId}` },
        ':prefix': { S: 'MSG#' },
      },
      ScanIndexForward: false,
      Limit: 50,
    }),
  );

  // Query user messages via GSI4
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI4',
      KeyConditionExpression: 'GSI4PK = :pk AND begins_with(GSI4SK, :prefix)',
      ExpressionAttributeValues: {
        ':pk': { S: `USER#${userId}` },
        ':prefix': { S: 'MSG#' },
      },
      ScanIndexForward: false,
      Limit: 20,
    }),
  );
}

/**
 * Scenario 4: UpdateItem with conditional expression (userId match)
 * Tests ConditionExpression: 'userId = :uid'
 */
async function scenarioConditionalUpdate(_opIndex: number): Promise<void> {
  const sessionId = randomId('session', 50);
  const userId = randomId('user', 50);

  // Seed the session
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: `SESSION#${sessionId}` },
        SK: { S: `PARTICIPANT#${userId}` },
        userId: { S: userId },
        role: { S: 'viewer' },
        joinedAt: { N: String(Date.now()) },
      },
    }),
  );

  // Conditional update: only if userId matches
  try {
    await shadowWriter.send(
      new UpdateItemCommand({
        TableName: TABLE_NAME,
        Key: {
          PK: { S: `SESSION#${sessionId}` },
          SK: { S: `PARTICIPANT#${userId}` },
        },
        UpdateExpression: 'SET #role = :newRole',
        ConditionExpression: 'userId = :uid',
        ExpressionAttributeNames: { '#role': 'role' },
        ExpressionAttributeValues: {
          ':newRole': { S: 'presenter' },
          ':uid': { S: userId },
        },
      }),
    );
  } catch (err: any) {
    if (err.name !== 'ConditionalCheckFailedException') throw err;
  }
}

/**
 * Scenario 5: UpdateItem with REMOVE (user leaves session)
 */
async function scenarioRemoveAttribute(_opIndex: number): Promise<void> {
  const storyId = randomId('story', 50);

  // Ensure item exists with a userId field
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: `STORY#${storyId}` },
        SK: { S: 'VIEWERS' },
        userId: { S: randomId('user', 100) },
        viewerCount: { N: '5' },
        GSI5PK: { S: 'ACTIVE_STORIES' },
        GSI5SK: { S: storyId },
      },
    }),
  );

  // REMOVE userId attribute
  await shadowWriter.send(
    new UpdateItemCommand({
      TableName: TABLE_NAME,
      Key: { PK: { S: `STORY#${storyId}` }, SK: { S: 'VIEWERS' } },
      UpdateExpression: 'REMOVE userId',
    }),
  );

  // Query active stories via GSI5
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI5',
      KeyConditionExpression: 'GSI5PK = :pk',
      ExpressionAttributeValues: { ':pk': { S: 'ACTIVE_STORIES' } },
      Limit: 20,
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

    // Every iteration runs session lifecycle + story views + chat
    await scenarioSessionLifecycle(opCount);
    await scenarioStoryViewCount(opCount);
    await scenarioChatMessages(opCount);

    // Less frequent scenarios
    if (opCount % 3 === 0) {
      await scenarioConditionalUpdate(opCount);
    }

    if (opCount % 4 === 0) {
      await scenarioRemoveAttribute(opCount);
    }

    if (opCount % 100 === 0) {
      console.log(`  ${opCount} iterations completed...`);
    }

    // Throttle
    await new Promise((r) => setTimeout(r, 10));
  }

  console.log(`Completed ${opCount} iterations`);
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  console.log('Setting up table...');
  await setupTable();

  console.log('Running workload...');
  const endTime = Date.now() + args.duration * 1000;
  await runWorkload(endTime);

  // Drain shadow ops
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
