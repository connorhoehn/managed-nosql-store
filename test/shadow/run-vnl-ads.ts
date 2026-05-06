#!/usr/bin/env tsx
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  GetItemCommand,
  QueryCommand,
  BatchWriteItemCommand,
} from '@aws-sdk/client-dynamodb';
import { DivergenceReporter } from './DivergenceReporter';
import { ShadowWriter } from './ShadowWriter';

const args = {
  primary: process.env.PRIMARY_ENDPOINT || 'http://localhost:8000',
  shadow: process.env.SHADOW_ENDPOINT || 'http://localhost:8001',
  duration: parseInt(process.env.DURATION || '60', 10),
  report: process.env.REPORT_PATH || `logs/shadow-vnl-ads-${Date.now()}.jsonl`,
};

console.log('Shadow test: vnl-ads workload (electrodb-backed)');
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
    { AttributeName: 'GSI2PK', AttributeType: 'S' },
    { AttributeName: 'GSI2SK', AttributeType: 'S' },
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
      IndexName: 'GSI2',
      KeySchema: [
        { AttributeName: 'GSI2PK', KeyType: 'HASH' },
        { AttributeName: 'GSI2SK', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'ALL' },
    },
  ];

  try {
    for (const client of [primaryClient, shadowClient]) {
      await client.send(
        new CreateTableCommand({
          TableName: 'vnl-ads',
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

    // Scenario 1: Campaign CRUD
    const campaignId = `campaign-${Math.floor(Math.random() * 50)}`;
    const advertiserId = `adv-${Math.floor(Math.random() * 10)}`;

    await shadowWriter.send(
      new PutItemCommand({
        TableName: 'vnl-ads',
        Item: {
          PK: { S: `CAMPAIGN#${campaignId}` },
          SK: { S: 'METADATA' },
          GSI1PK: { S: `ADVERTISER#${advertiserId}` },
          GSI1SK: { S: campaignId },
          status: { S: 'ACTIVE' },
          budget: { N: '1000' },
        },
      }),
      {}
    );

    // GetItem for campaign
    await shadowWriter.send(
      new GetItemCommand({
        TableName: 'vnl-ads',
        Key: { PK: { S: `CAMPAIGN#${campaignId}` }, SK: { S: 'METADATA' } },
      }),
      {}
    );

    // Scenario 2: Assignment query by advertiser (GSI1)
    await shadowWriter.send(
      new QueryCommand({
        TableName: 'vnl-ads',
        IndexName: 'GSI1',
        KeyConditionExpression: 'GSI1PK = :pk',
        ExpressionAttributeValues: { ':pk': { S: `ADVERTISER#${advertiserId}` } },
        Limit: 20,
      }),
      {}
    );

    // Scenario 3: Analytics event append (BatchWrite every 10 ops)
    if (opCount % 10 === 0) {
      await shadowWriter.send(
        new BatchWriteItemCommand({
          RequestItems: {
            'vnl-ads': Array.from({ length: 5 }, (_, i) => ({
              PutRequest: {
                Item: {
                  PK: { S: `EVENT#${Date.now()}-${i}` },
                  SK: { S: 'ANALYTICS' },
                  GSI2PK: { S: `CAMPAIGN#${campaignId}` },
                  GSI2SK: { S: String(Date.now()) },
                  type: { S: 'impression' },
                },
              },
            })),
          },
        }),
        {}
      );
    }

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
