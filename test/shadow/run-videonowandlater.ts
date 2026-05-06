#!/usr/bin/env tsx
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  QueryCommand,
  UpdateItemCommand,
} from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';
import { ShadowWriter } from './ShadowWriter';

const args = {
  primary: process.env.PRIMARY_ENDPOINT || 'http://localhost:8000',
  shadow: process.env.SHADOW_ENDPOINT || 'http://localhost:8001',
  duration: parseInt(process.env.DURATION || '60', 10),
  report: process.env.REPORT_PATH || `logs/shadow-vnl-${Date.now()}.jsonl`,
};

console.log('Shadow test: videonowandlater workload');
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

async function setupTable(): Promise<void> {
  const attrDefs = [
    { AttributeName: 'PK', AttributeType: 'S' },
    { AttributeName: 'SK', AttributeType: 'S' },
    { AttributeName: 'GSI1PK', AttributeType: 'S' },
    { AttributeName: 'GSI1SK', AttributeType: 'S' },
    { AttributeName: 'GSI4PK', AttributeType: 'S' },
    { AttributeName: 'GSI4SK', AttributeType: 'S' },
  ];

  const gsiDefs = [
    {
      IndexName: 'GSI1',
      KeySchema: [
        { AttributeName: 'GSI1PK', KeyType: 'HASH' },
        { AttributeName: 'GSI1SK', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    },
    {
      IndexName: 'GSI4',
      KeySchema: [
        { AttributeName: 'GSI4PK', KeyType: 'HASH' },
        { AttributeName: 'GSI4SK', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    },
  ];

  try {
    for (const client of [primaryClient, shadowClient]) {
      await client.send(
        new CreateTableCommand({
          TableName: 'vnl-single-table',
          KeySchema: [
            { AttributeName: 'PK', KeyType: 'HASH' },
            { AttributeName: 'SK', KeyType: 'RANGE' },
          ],
          AttributeDefinitions: attrDefs,
          GlobalSecondaryIndexes: gsiDefs,
          BillingMode: 'PAY_PER_REQUEST',
        })
      );
    }
  } catch (err: any) {
    if (!err.message.includes('already exists')) throw err;
  }
}

async function runWorkload(endTime: number): Promise<void> {
  let opCount = 0;

  while (Date.now() < endTime) {
    opCount++;

    // Scenario 1: Session lifecycle with GSI1 status lookup
    const sessionId = `session-${Math.floor(Math.random() * 100)}`;
    const status = opCount % 2 === 0 ? 'LIVE' : 'ENDED';
    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'vnl-single-table',
        Item: {
          PK: { S: `SESSION#${sessionId}` },
          SK: { S: 'METADATA' },
          GSI1PK: { S: `STATUS#${status}` },
          GSI1SK: { S: sessionId },
          status: { S: status },
          timestamp: { N: String(Date.now()) },
        },
        ConditionExpression: 'attribute_not_exists(PK)',
      }),
      {}
    );

    // Query live sessions via GSI1
    await shadowWriter.send(
      new QueryCommand({
        TableName: 'vnl-single-table',
        IndexName: 'GSI1',
        KeyConditionExpression: 'GSI1PK = :pk',
        ExpressionAttributeValues: { ':pk': { S: 'STATUS#LIVE' } },
        Limit: 20,
      }),
      {}
    );

    // Scenario 2: Story view count increment
    const storyId = `story-${Math.floor(Math.random() * 50)}`;
    await shadowWriter.send(
      new UpdateItemCommand({
        TableName: 'vnl-single-table',
        Key: { PK: { S: `STORY#${storyId}` }, SK: { S: 'METADATA' } },
        UpdateExpression: 'ADD storyViewCount :n',
        ExpressionAttributeValues: { ':n': { N: '1' } },
      }),
      {}
    );

    // Scenario 3: Chat message fetch with begins_with SK
    const roomId = `room-${Math.floor(Math.random() * 20)}`;
    await shadowWriter.send(
      new QueryCommand({
        TableName: 'vnl-single-table',
        KeyConditionExpression: 'PK = :pk AND begins_with(SK, :prefix)',
        ExpressionAttributeValues: {
          ':pk': { S: `ROOM#${roomId}` },
          ':prefix': { S: 'MSG#' },
        },
        Limit: 50,
      }),
      {}
    );

    if (opCount % 100 === 0) {
      console.log(`  ${opCount} ops completed...`);
    }

    await new Promise((r) => setTimeout(r, 10));
  }

  console.log(`Completed ${opCount} operations`);
}

async function main(): Promise<void> {
  console.log('Setting up table...');
  await setupTable();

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
  console.log(`\nFull report: ${summaryPath}`);

  process.exit(summary.divergenceRate < 0.0001 && summary.shadowErrors === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('Shadow test failed:', err);
  process.exit(1);
});
