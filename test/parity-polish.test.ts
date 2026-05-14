/**
 * Parity-polish test suite — covers the 10 AWS DynamoDB parity gaps:
 *   1. DescribeTableReplicaAutoScaling shape
 *   2. UpdateTableReplicaAutoScaling shape
 *   3. UpdateKinesisStreamingDestination stub
 *   4. ExportTableToPointInTime / ImportTable typed ValidationException
 *   5. UpdateTable GSI Update on PPR accepts; on PROVISIONED rejects
 *   6. UpdateTable.ReplicaUpdates v2019 auto-promotes to global table
 *   7. DescribeTable.Replicas block on global tables
 *   9. DescribeGlobalTableSettings / UpdateGlobalTableSettings billing-mode echo
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { dispatch } from '../src/server/handlers';
import type { ReplicationTransport } from '../src/cluster/GlobalTables';

// ─── Shared helpers ────────────────────────────────────────────────────────────

let store: ItemStore;
let reg: GlobalTablesRegistry;

function noopTransport(): ReplicationTransport {
  return async () => {};
}

beforeEach(async () => {
  store = new ItemStore();
  reg = new GlobalTablesRegistry(store, 'us-east-1', noopTransport);
  // Create a base PPR table
  await createTable(store, {
    tableName: 'polish-ppr',
    hashKey: { name: 'pk', type: 'S' },
    gsis: [{
      indexName: 'gsi-one',
      hashKey: { name: 'gsiPk', type: 'S' },
      projection: 'ALL',
    }],
  });
  // Create a PROVISIONED table
  await createTable(store, {
    tableName: 'polish-provisioned',
    hashKey: { name: 'pk', type: 'S' },
    billingMode: 'PROVISIONED',
    provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    gsis: [{
      indexName: 'gsi-prov',
      hashKey: { name: 'gsiPk', type: 'S' },
      projection: 'ALL',
    }],
  });
});

afterEach(async () => {
  await reg.stop();
});

async function call(target: string, body: Record<string, unknown>, ctx?: Parameters<typeof dispatch>[3]) {
  return dispatch(store, target, body, ctx ?? { globalTablesRegistry: reg });
}

// ─── Item 1: DescribeTableReplicaAutoScaling ────────────────────────────────

describe('Item 1: DescribeTableReplicaAutoScaling', () => {
  it('returns AutoScalingDisabled=true for a non-global table', async () => {
    const res = await call('DescribeTableReplicaAutoScaling', { TableName: 'polish-ppr' });
    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.TableAutoScalingDescription.TableName).toBe('polish-ppr');
    expect(body.TableAutoScalingDescription.TableStatus).toBe('ACTIVE');
    expect(body.TableAutoScalingDescription.Replicas).toHaveLength(1);
    const replica = body.TableAutoScalingDescription.Replicas[0];
    expect(replica.ReplicaProvisionedReadCapacityAutoScalingSettings.AutoScalingDisabled).toBe(true);
    expect(replica.ReplicaProvisionedWriteCapacityAutoScalingSettings.AutoScalingDisabled).toBe(true);
  });

  it('returns ResourceNotFoundException for a missing table', async () => {
    const res = await call('DescribeTableReplicaAutoScaling', { TableName: 'no-such-table' });
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ResourceNotFoundException');
  });

  it('returns replica list from global-tables registry when table is global', async () => {
    // Promote table to global
    await reg.createGlobalTable({
      globalTableName: 'polish-ppr',
      replicationGroup: [{ regionName: 'us-east-1' }, { regionName: 'eu-west-1' }],
      localRegionId: 'us-east-1',
    });
    const res = await call('DescribeTableReplicaAutoScaling', { TableName: 'polish-ppr' });
    expect(res.status).toBe(200);
    const replicas = (res.body as any).TableAutoScalingDescription.Replicas;
    expect(replicas).toHaveLength(2);
    expect(replicas.every((r: any) => r.ReplicaProvisionedReadCapacityAutoScalingSettings.AutoScalingDisabled === true)).toBe(true);
  });
});

// ─── Item 2: UpdateTableReplicaAutoScaling ─────────────────────────────────

describe('Item 2: UpdateTableReplicaAutoScaling', () => {
  it('echoes the same AutoScalingDescription shape as Describe', async () => {
    const res = await call('UpdateTableReplicaAutoScaling', {
      TableName: 'polish-ppr',
      ReplicaUpdates: [],
    });
    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.TableAutoScalingDescription.TableName).toBe('polish-ppr');
    expect(body.TableAutoScalingDescription.Replicas[0].ReplicaProvisionedReadCapacityAutoScalingSettings.AutoScalingDisabled).toBe(true);
  });

  it('returns ResourceNotFoundException for a missing table', async () => {
    const res = await call('UpdateTableReplicaAutoScaling', { TableName: 'missing' });
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ResourceNotFoundException');
  });
});

// ─── Item 3: UpdateKinesisStreamingDestination ──────────────────────────────

describe('Item 3: UpdateKinesisStreamingDestination', () => {
  it('returns UPDATING with echoed StreamArn', async () => {
    const res = await call('UpdateKinesisStreamingDestination', {
      TableName: 'polish-ppr',
      StreamArn: 'arn:aws:kinesis:us-east-1:123456789012:stream/my-stream',
      EnableKinesisStreamingConfiguration: { ApproximateCreationDateTimePrecision: 'MILLISECOND' },
    });
    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.TableName).toBe('polish-ppr');
    expect(body.StreamArn).toBe('arn:aws:kinesis:us-east-1:123456789012:stream/my-stream');
    expect(body.DestinationStatus).toBe('UPDATING');
    expect(body.EnableKinesisStreamingConfiguration).toBeDefined();
  });
});

// ─── Item 4: ExportTableToPointInTime + ImportTable ValidationException ─────

describe('Item 4: ExportTableToPointInTime and ImportTable throw ValidationException', () => {
  it('ExportTableToPointInTime returns ValidationException with "not supported" message', async () => {
    const res = await call('ExportTableToPointInTime', { TableArn: 'arn:aws:dynamodb:local::table/t', S3Bucket: 'my-bucket' }, {});
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toMatch(/not supported/);
  });

  it('ImportTable returns ValidationException with "not supported" message', async () => {
    const res = await call('ImportTable', { S3BucketSource: { S3Bucket: 'my-bucket' }, InputFormat: 'CSV', TableCreationParameters: {} }, {});
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toMatch(/not supported/);
  });
});

// ─── Item 5: UpdateTable GSI Update PPR vs PROVISIONED ──────────────────────

describe('Item 5: UpdateTable GSI Update under PPR vs PROVISIONED', () => {
  it('accepts GSI Update on a PPR table (returns 200)', async () => {
    const res = await call('UpdateTable', {
      TableName: 'polish-ppr',
      GlobalSecondaryIndexUpdates: [{
        Update: {
          IndexName: 'gsi-one',
          ProvisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
        },
      }],
    }, {});
    expect(res.status).toBe(200);
  });

  it('rejects GSI Update on a PROVISIONED table with ValidationException', async () => {
    const res = await call('UpdateTable', {
      TableName: 'polish-provisioned',
      GlobalSecondaryIndexUpdates: [{
        Update: {
          IndexName: 'gsi-prov',
          ProvisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
        },
      }],
    }, {});
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
  });
});

// ─── Item 6: UpdateTable.ReplicaUpdates v2019 (CDK/Terraform default) ───────

describe('Item 6: UpdateTable.ReplicaUpdates v2019 auto-promotes + remove', () => {
  it('Create replica auto-promotes non-global table to global table', async () => {
    const res = await call('UpdateTable', {
      TableName: 'polish-ppr',
      ReplicaUpdates: [{ Create: { RegionName: 'us-west-2' } }],
    });
    expect(res.status).toBe(200);

    // DescribeGlobalTable should now list us-east-1 + us-west-2
    const desc = await call('DescribeGlobalTable', { GlobalTableName: 'polish-ppr' });
    expect(desc.status).toBe(200);
    const body = desc.body as any;
    const regions: string[] = body.GlobalTableDescription.ReplicationGroup.map((r: any) => r.RegionName);
    expect(regions).toContain('us-east-1');
    expect(regions).toContain('us-west-2');
  });

  it('Delete replica removes it from the global table', async () => {
    // First promote
    await call('UpdateTable', {
      TableName: 'polish-ppr',
      ReplicaUpdates: [{ Create: { RegionName: 'ap-southeast-1' } }],
    });

    // Then delete
    const del = await call('UpdateTable', {
      TableName: 'polish-ppr',
      ReplicaUpdates: [{ Delete: { RegionName: 'ap-southeast-1' } }],
    });
    expect(del.status).toBe(200);

    const desc = await call('DescribeGlobalTable', { GlobalTableName: 'polish-ppr' });
    const regions: string[] = (desc.body as any).GlobalTableDescription.ReplicationGroup.map((r: any) => r.RegionName);
    expect(regions).not.toContain('ap-southeast-1');
  });

  it('returns ValidationException when globalTablesRegistry is not wired', async () => {
    const res = await call('UpdateTable', {
      TableName: 'polish-ppr',
      ReplicaUpdates: [{ Create: { RegionName: 'us-west-2' } }],
    }, {}); // no globalTablesRegistry in ctx
    expect(res.status).toBe(400);
    expect((res.body as any).__type).toBe('ValidationException');
    expect((res.body as any).message).toMatch(/Global Tables not enabled/);
  });
});

// ─── Item 7: DescribeTable.Replicas ────────────────────────────────────────

describe('Item 7: DescribeTable emits Replicas for global tables', () => {
  it('includes Replicas with ReplicaStatus and ReplicaStatusPercentProgress', async () => {
    await reg.createGlobalTable({
      globalTableName: 'polish-ppr',
      replicationGroup: [{ regionName: 'us-east-1' }, { regionName: 'eu-central-1' }],
      localRegionId: 'us-east-1',
    });

    const res = await call('DescribeTable', { TableName: 'polish-ppr' });
    expect(res.status).toBe(200);
    const table = (res.body as any).Table;
    expect(Array.isArray(table.Replicas)).toBe(true);
    expect(table.Replicas).toHaveLength(2);
    const active = table.Replicas.find((r: any) => r.RegionName === 'us-east-1');
    expect(active.ReplicaStatus).toBe('ACTIVE');
    expect(active.ReplicaStatusPercentProgress).toBe('100');
  });

  it('does not include Replicas for a non-global table', async () => {
    const res = await call('DescribeTable', { TableName: 'polish-ppr' });
    expect(res.status).toBe(200);
    // No replicas registered — field should be absent
    expect((res.body as any).Table.Replicas).toBeUndefined();
  });
});

// ─── Item 9: DescribeGlobalTableSettings / UpdateGlobalTableSettings ─────────

describe('Item 9: GlobalTableSettings echoes actual billing mode', () => {
  it('PROVISIONED table echoes PROVISIONED billing mode with capacity units', async () => {
    await reg.createGlobalTable({
      globalTableName: 'polish-provisioned',
      replicationGroup: [{ regionName: 'us-east-1' }],
      localRegionId: 'us-east-1',
    });

    const res = await call('DescribeGlobalTableSettings', { GlobalTableName: 'polish-provisioned' });
    expect(res.status).toBe(200);
    const body = res.body as any;
    const replica = body.ReplicaSettings[0];
    expect(replica.ReplicaBillingModeSummary.BillingMode).toBe('PROVISIONED');
    expect(replica.ReplicaProvisionedReadCapacityUnits).toBe(5);
    expect(replica.ReplicaProvisionedWriteCapacityUnits).toBe(5);
  });

  it('PPR table echoes PAY_PER_REQUEST billing mode', async () => {
    await reg.createGlobalTable({
      globalTableName: 'polish-ppr',
      replicationGroup: [{ regionName: 'us-east-1' }],
      localRegionId: 'us-east-1',
    });

    const res = await call('DescribeGlobalTableSettings', { GlobalTableName: 'polish-ppr' });
    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.ReplicaSettings[0].ReplicaBillingModeSummary.BillingMode).toBe('PAY_PER_REQUEST');
  });

  it('UpdateGlobalTableSettings echoes billing mode after a no-op update', async () => {
    await reg.createGlobalTable({
      globalTableName: 'polish-provisioned',
      replicationGroup: [{ regionName: 'us-east-1' }],
      localRegionId: 'us-east-1',
    });

    const res = await call('UpdateGlobalTableSettings', {
      GlobalTableName: 'polish-provisioned',
      GlobalTableProvisionedWriteCapacityUnits: 10,
    });
    expect(res.status).toBe(200);
    const body = res.body as any;
    const replica = body.ReplicaSettings[0];
    expect(replica.ReplicaBillingModeSummary.BillingMode).toBe('PROVISIONED');
  });
});
