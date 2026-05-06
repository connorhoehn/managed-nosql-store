#!/usr/bin/env tsx
/**
 * Shadow parity test: vnl-ads workload (electrodb-style)
 *
 * Exercises:
 * - Single-table design with electrodb entity-prefix keys
 * - 2 GSIs (GSI1, GSI2)
 * - PutItem / GetItem / UpdateItem (simple CRUD)
 * - Query on base table and GSI1/GSI2
 * - BatchWriteItem for analytics events
 *
 * Entity types: advertiser, campaign, creative, assignment, product,
 * creator-agreement, session, analytics-event
 */
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateTableCommand,
  PutItemCommand,
  GetItemCommand,
  QueryCommand,
  UpdateItemCommand,
  DeleteItemCommand,
  BatchWriteItemCommand,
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
  report: process.env.REPORT_PATH || `logs/shadow-vnl-ads-${Date.now()}.jsonl`,
};

console.log('Shadow test: vnl-ads workload (electrodb-backed)');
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
// Table definition
// ---------------------------------------------------------------------------

const TABLE_NAME = 'vnl-ads';

async function setupTable(): Promise<void> {
  const attrDefs: AttributeDefinition[] = [
    { AttributeName: 'PK', AttributeType: 'S' },
    { AttributeName: 'SK', AttributeType: 'S' },
    { AttributeName: 'GSI1PK', AttributeType: 'S' },
    { AttributeName: 'GSI1SK', AttributeType: 'S' },
    { AttributeName: 'GSI2PK', AttributeType: 'S' },
    { AttributeName: 'GSI2SK', AttributeType: 'S' },
  ];

  const gsiDefs: GlobalSecondaryIndex[] = [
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
  console.log('  Created vnl-ads table with 2 GSIs on both endpoints');
}

// ---------------------------------------------------------------------------
// Electrodb-style key helpers
// ---------------------------------------------------------------------------

/**
 * Electrodb generates composite keys with $ separators:
 *   PK: $<service>#<entity>_<id>
 *   SK: $<entity>_<sort>
 *
 * We replicate this pattern for realistic testing.
 */
function entityPK(entity: string, id: string): string {
  return `$vnlads#${entity}_${id}`;
}

function entitySK(entity: string, sort?: string): string {
  return sort ? `$${entity}_${sort}` : `$${entity}`;
}

function randomId(prefix: string, range: number): string {
  return `${prefix}-${Math.floor(Math.random() * range)}`;
}

// ---------------------------------------------------------------------------
// Workload scenarios
// ---------------------------------------------------------------------------

/**
 * Scenario 1: Campaign CRUD (PutItem / GetItem / UpdateItem)
 */
async function scenarioCampaignCRUD(opIndex: number): Promise<void> {
  const campaignId = randomId('campaign', 50);
  const advertiserId = randomId('adv', 10);
  const status = opIndex % 4 === 0 ? 'PAUSED' : 'ACTIVE';

  // Create campaign (PutItem)
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: entityPK('campaign', campaignId) },
        SK: { S: entitySK('campaign') },
        GSI1PK: { S: `$vnlads#advertiser_${advertiserId}` },
        GSI1SK: { S: `$campaign_${campaignId}` },
        GSI2PK: { S: `$vnlads#status_${status}` },
        GSI2SK: { S: `$campaign_${campaignId}` },
        campaignId: { S: campaignId },
        advertiserId: { S: advertiserId },
        status: { S: status },
        budget: { N: String(Math.floor(Math.random() * 10000)) },
        name: { S: `Campaign ${campaignId}` },
        createdAt: { N: String(Date.now()) },
        __edb_e__: { S: 'campaign' },
        __edb_v__: { S: '1' },
      },
    }),
  );

  // Read campaign (GetItem)
  await shadowWriter.send(
    new GetItemCommand({
      TableName: TABLE_NAME,
      Key: {
        PK: { S: entityPK('campaign', campaignId) },
        SK: { S: entitySK('campaign') },
      },
    }),
  );

  // Update campaign budget (UpdateItem)
  await shadowWriter.send(
    new UpdateItemCommand({
      TableName: TABLE_NAME,
      Key: {
        PK: { S: entityPK('campaign', campaignId) },
        SK: { S: entitySK('campaign') },
      },
      UpdateExpression: 'SET budget = :budget, updatedAt = :now',
      ExpressionAttributeValues: {
        ':budget': { N: String(Math.floor(Math.random() * 10000)) },
        ':now': { N: String(Date.now()) },
      },
    }),
  );
}

/**
 * Scenario 2: Assignment query by advertiser (GSI1 query)
 */
async function scenarioAssignmentQuery(_opIndex: number): Promise<void> {
  const advertiserId = randomId('adv', 10);
  const creativeId = randomId('creative', 30);
  const campaignId = randomId('campaign', 50);

  // Create an assignment entity
  const assignmentId = `${campaignId}_${creativeId}`;
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: entityPK('assignment', assignmentId) },
        SK: { S: entitySK('assignment') },
        GSI1PK: { S: `$vnlads#advertiser_${advertiserId}` },
        GSI1SK: { S: `$assignment_${assignmentId}` },
        campaignId: { S: campaignId },
        creativeId: { S: creativeId },
        advertiserId: { S: advertiserId },
        status: { S: 'ASSIGNED' },
        __edb_e__: { S: 'assignment' },
        __edb_v__: { S: '1' },
      },
    }),
  );

  // Query all entities for an advertiser via GSI1
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI1',
      KeyConditionExpression: 'GSI1PK = :pk',
      ExpressionAttributeValues: {
        ':pk': { S: `$vnlads#advertiser_${advertiserId}` },
      },
      Limit: 20,
    }),
  );

  // Query specific entity type for advertiser (begins_with on GSI1SK)
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI1',
      KeyConditionExpression: 'GSI1PK = :pk AND begins_with(GSI1SK, :prefix)',
      ExpressionAttributeValues: {
        ':pk': { S: `$vnlads#advertiser_${advertiserId}` },
        ':prefix': { S: '$campaign_' },
      },
      Limit: 10,
    }),
  );
}

/**
 * Scenario 3: Analytics event append (BatchWriteItem)
 */
async function scenarioAnalyticsAppend(opIndex: number): Promise<void> {
  const campaignId = randomId('campaign', 50);
  const ts = Date.now();

  const items = Array.from({ length: 5 }, (_, i) => ({
    PutRequest: {
      Item: {
        PK: { S: entityPK('event', `${ts}-${opIndex}-${i}`) },
        SK: { S: entitySK('event', String(ts + i)) },
        GSI2PK: { S: `$vnlads#campaign_${campaignId}` },
        GSI2SK: { S: `$event_${ts + i}` },
        campaignId: { S: campaignId },
        type: { S: i % 2 === 0 ? 'impression' : 'click' },
        timestamp: { N: String(ts + i) },
        metadata: { S: JSON.stringify({ browser: 'chrome', region: 'us-east-1' }) },
        __edb_e__: { S: 'event' },
        __edb_v__: { S: '1' },
      },
    },
  }));

  await shadowWriter.send(
    new BatchWriteItemCommand({
      RequestItems: { [TABLE_NAME]: items },
    }),
  );

  // Query analytics events for a campaign via GSI2
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI2',
      KeyConditionExpression: 'GSI2PK = :pk',
      ExpressionAttributeValues: {
        ':pk': { S: `$vnlads#campaign_${campaignId}` },
      },
      ScanIndexForward: false,
      Limit: 20,
    }),
  );
}

/**
 * Scenario 4: Advertiser CRUD
 */
async function scenarioAdvertiserCRUD(_opIndex: number): Promise<void> {
  const advertiserId = randomId('adv', 10);

  // Create advertiser
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: entityPK('advertiser', advertiserId) },
        SK: { S: entitySK('advertiser') },
        GSI1PK: { S: '$vnlads#advertisers' },
        GSI1SK: { S: `$advertiser_${advertiserId}` },
        advertiserId: { S: advertiserId },
        name: { S: `Advertiser ${advertiserId}` },
        email: { S: `${advertiserId}@example.com` },
        __edb_e__: { S: 'advertiser' },
        __edb_v__: { S: '1' },
      },
    }),
  );

  // Get advertiser
  await shadowWriter.send(
    new GetItemCommand({
      TableName: TABLE_NAME,
      Key: {
        PK: { S: entityPK('advertiser', advertiserId) },
        SK: { S: entitySK('advertiser') },
      },
    }),
  );

  // List all advertisers via GSI1
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI1',
      KeyConditionExpression: 'GSI1PK = :pk',
      ExpressionAttributeValues: {
        ':pk': { S: '$vnlads#advertisers' },
      },
      Limit: 50,
    }),
  );
}

/**
 * Scenario 5: Creative entity + status query via GSI2
 */
async function scenarioCreativeStatusQuery(opIndex: number): Promise<void> {
  const creativeId = randomId('creative', 30);
  const advertiserId = randomId('adv', 10);
  const status = opIndex % 3 === 0 ? 'REVIEW' : 'APPROVED';

  // Create creative
  await shadowWriter.send(
    new PutItemCommand({
      TableName: TABLE_NAME,
      Item: {
        PK: { S: entityPK('creative', creativeId) },
        SK: { S: entitySK('creative') },
        GSI1PK: { S: `$vnlads#advertiser_${advertiserId}` },
        GSI1SK: { S: `$creative_${creativeId}` },
        GSI2PK: { S: `$vnlads#status_${status}` },
        GSI2SK: { S: `$creative_${creativeId}` },
        creativeId: { S: creativeId },
        advertiserId: { S: advertiserId },
        status: { S: status },
        mediaUrl: { S: `https://cdn.example.com/${creativeId}.mp4` },
        __edb_e__: { S: 'creative' },
        __edb_v__: { S: '1' },
      },
    }),
  );

  // Query creatives by status via GSI2
  await shadowWriter.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: 'GSI2',
      KeyConditionExpression: 'GSI2PK = :pk',
      ExpressionAttributeValues: {
        ':pk': { S: `$vnlads#status_${status}` },
      },
      Limit: 20,
    }),
  );
}

/**
 * Scenario 6: Delete entity (campaign removal)
 */
async function scenarioDeleteEntity(_opIndex: number): Promise<void> {
  const campaignId = randomId('campaign', 50);

  // Delete an entity
  await shadowWriter.send(
    new DeleteItemCommand({
      TableName: TABLE_NAME,
      Key: {
        PK: { S: entityPK('campaign', campaignId) },
        SK: { S: entitySK('campaign') },
      },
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

    // Core scenarios every iteration
    await scenarioCampaignCRUD(opCount);
    await scenarioAssignmentQuery(opCount);

    // Analytics batch every 10 iterations
    if (opCount % 10 === 0) {
      await scenarioAnalyticsAppend(opCount);
    }

    // Advertiser CRUD every 5 iterations
    if (opCount % 5 === 0) {
      await scenarioAdvertiserCRUD(opCount);
    }

    // Creative + status query every 3 iterations
    if (opCount % 3 === 0) {
      await scenarioCreativeStatusQuery(opCount);
    }

    // Delete entity occasionally
    if (opCount % 15 === 0) {
      await scenarioDeleteEntity(opCount);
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
