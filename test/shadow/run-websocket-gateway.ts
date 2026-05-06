#!/usr/bin/env tsx
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  QueryCommand,
  BatchWriteItemCommand,
  UpdateItemCommand,
} from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';
import { ShadowWriter } from './ShadowWriter';

const args = {
  primary: process.env.PRIMARY_ENDPOINT || 'http://localhost:8000',
  shadow: process.env.SHADOW_ENDPOINT || 'http://localhost:8001',
  duration: parseInt(process.env.DURATION || '60', 10), // seconds
  report: process.env.REPORT_PATH || `logs/shadow-wsg-${Date.now()}.jsonl`,
};

console.log('Shadow test: websocket-gateway workload');
console.log(`Primary: ${args.primary}, Shadow: ${args.shadow}`);
console.log(`Duration: ${args.duration}s, Report: ${args.report}`);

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

async function setupTables(): Promise<void> {
  const tables = [
    { name: 'social-profiles', pk: 'userId' },
    { name: 'social-relationships', pk: 'followerId', sk: 'followeeId', gsi: 'followeeId-followerId-index' },
    { name: 'social-rooms', pk: 'roomId' },
    { name: 'social-room-members', pk: 'roomId', sk: 'userId', gsi: 'userId-roomId-index' },
    { name: 'social-posts', pk: 'roomId', sk: 'postId', gsi: 'authorId-postId-index' },
    { name: 'social-outbox', pk: 'outboxId' },
  ];

  for (const t of tables) {
    const keySchema: any[] = [{ AttributeName: t.pk, KeyType: 'HASH' }];
    const attrDefs: any[] = [{ AttributeName: t.pk, AttributeType: 'S' }];
    if (t.sk) {
      keySchema.push({ AttributeName: t.sk, KeyType: 'RANGE' });
      attrDefs.push({ AttributeName: t.sk, AttributeType: 'S' });
    }

    const gsiDefs = [];
    if (t.gsi) {
      const gsiPK = t.sk; // In this schema, GSI swaps PK/SK
      const gsiSK = t.pk;
      gsiDefs.push({
        IndexName: t.gsi,
        KeySchema: [
          { AttributeName: gsiPK!, KeyType: 'HASH' },
          { AttributeName: gsiSK, KeyType: 'RANGE' },
        ],
        Projection: { ProjectionType: 'ALL' },
      });
    }

    try {
      await primaryClient.send(
        new CreateTableCommand({
          TableName: t.name,
          KeySchema: keySchema,
          AttributeDefinitions: attrDefs,
          GlobalSecondaryIndexes: gsiDefs.length > 0 ? gsiDefs : undefined,
          BillingMode: 'PAY_PER_REQUEST',
        })
      );
      await shadowClient.send(
        new CreateTableCommand({
          TableName: t.name,
          KeySchema: keySchema,
          AttributeDefinitions: attrDefs,
          GlobalSecondaryIndexes: gsiDefs.length > 0 ? gsiDefs : undefined,
          BillingMode: 'PAY_PER_REQUEST',
        })
      );
    } catch (err: any) {
      if (!err.message.includes('already exists')) throw err;
    }
  }
}

async function runWorkload(endTime: number): Promise<void> {
  let opCount = 0;

  while (Date.now() < endTime) {
    opCount++;

    // Scenario 1: User follows another user
    const followerId = `user-${Math.floor(Math.random() * 500)}`;
    const followeeId = `user-${Math.floor(Math.random() * 500)}`;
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
      {}
    );

    // Scenario 2: Query followers via GSI
    await shadowWriter.send(
      new QueryCommand({
        TableName: 'social-relationships',
        IndexName: 'followeeId-followerId-index',
        KeyConditionExpression: 'followeeId = :fid',
        ExpressionAttributeValues: { ':fid': { S: followeeId } },
        Limit: 10,
      }),
      {}
    );

    // Scenario 3: Create post + fetch by room
    const roomId = `room-${Math.floor(Math.random() * 50)}`;
    const postId = `post-${Date.now()}-${opCount}`;
    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'social-posts',
        Item: {
          roomId: { S: roomId },
          postId: { S: postId },
          authorId: { S: followerId },
          content: { S: 'Test post content' },
        },
      }),
      {}
    );

    await shadowWriter.send(
      new QueryCommand({
        TableName: 'social-posts',
        KeyConditionExpression: 'roomId = :rid',
        ExpressionAttributeValues: { ':rid': { S: roomId } },
        Limit: 20,
      }),
      {}
    );

    // Scenario 4: Batch write to outbox
    if (opCount % 10 === 0) {
      await shadowWriter.send(
        new BatchWriteItemCommand({
          RequestItems: {
            'social-outbox': Array.from({ length: 5 }, (_, i) => ({
              PutRequest: {
                Item: {
                  outboxId: { S: `outbox-${Date.now()}-${i}` },
                  payload: { S: JSON.stringify({ type: 'notification', i }) },
                },
              },
            })),
          },
        }),
        {}
      );
    }

    // Scenario 5: Update reaction count
    if (opCount % 5 === 0) {
      await shadowWriter.send(
        new UpdateItemCommand({
          TableName: 'social-posts',
          Key: { roomId: { S: roomId }, postId: { S: postId } },
          UpdateExpression: 'ADD reactionCount :n',
          ExpressionAttributeValues: { ':n': { N: '1' } },
        }),
        {}
      );
    }

    if (opCount % 100 === 0) {
      console.log(`  ${opCount} ops completed...`);
    }

    await new Promise((r) => setTimeout(r, 10)); // Throttle to ~100 ops/sec
  }

  console.log(`Completed ${opCount} operations`);
}

async function main(): Promise<void> {
  console.log('Setting up tables...');
  await setupTables();

  console.log('Running workload...');
  const endTime = Date.now() + args.duration * 1000;
  await runWorkload(endTime);

  console.log('Writing summary report...');
  const summaryPath = args.report.replace('.jsonl', '-summary.md');
  reporter.writeSummaryReport(summaryPath);

  const summary = reporter.getSummary();
  console.log(`\nSummary:`);
  console.log(`  Total ops: ${summary.totalOps}`);
  console.log(`  Divergences: ${summary.divergenceCount} (${(summary.divergenceRate * 100).toFixed(4)}%)`);
  console.log(`  Shadow errors: ${summary.shadowErrors}`);
  console.log(`  P95 latency delta: ${summary.latencyDeltaP95.toFixed(2)}ms`);
  console.log(`\nFull report: ${summaryPath}`);

  process.exit(summary.divergenceRate < 0.0001 && summary.shadowErrors === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('Shadow test failed:', err);
  process.exit(1);
});
