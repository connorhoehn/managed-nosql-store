/**
 * Wire-shape handlers for DynamoDB Global Tables admin APIs.
 *
 * The 6 AWS operations implemented (Global Tables v1):
 *   - CreateGlobalTable
 *   - UpdateGlobalTable (handles add/remove replica via ReplicaUpdates)
 *   - DescribeGlobalTable
 *   - DescribeGlobalTableSettings
 *   - ListGlobalTables
 *   - UpdateGlobalTableSettings
 *
 * Each handler converts the AWS-shape request body to the registry's
 * internal shape and reverses the conversion for the response.
 */
import { ValidationException } from '../errors';
import type { GlobalTableEntry, GlobalTablesRegistry } from '../global-tables/GlobalTablesRegistry';
import type { ItemStore } from '../store/ItemStore';

function entryToDescription(entry: GlobalTableEntry): object {
  return {
    GlobalTableName: entry.globalTableName,
    GlobalTableArn: entry.globalTableArn,
    GlobalTableStatus: entry.globalTableStatus,
    CreationDateTime: entry.createdAt / 1000,
    ReplicationGroup: Array.from(entry.replicas.values()).map((r) => ({
      RegionName: r.regionId,
      ReplicaStatus: r.status,
      // AWS surfaces the replica's table-arn in this region; for a local
      // store we synthesize a deterministic one.
      ReplicaTableArn: `arn:aws:dynamodb:${r.regionId}:000000000000:table/${entry.globalTableName}`,
    })),
  };
}

export async function createGlobalTable(
  registry: GlobalTablesRegistry,
  body: Record<string, unknown>,
): Promise<object> {
  const b = body as { GlobalTableName?: unknown; ReplicationGroup?: unknown };
  if (typeof b.GlobalTableName !== 'string' || b.GlobalTableName.length === 0) {
    throw new ValidationException('GlobalTableName is required');
  }
  if (!Array.isArray(b.ReplicationGroup) || b.ReplicationGroup.length === 0) {
    throw new ValidationException('ReplicationGroup must be a non-empty array');
  }
  const replicationGroup = (b.ReplicationGroup as Array<Record<string, unknown>>).map((r) => {
    if (typeof r.RegionName !== 'string') {
      throw new ValidationException('ReplicationGroup entry missing RegionName');
    }
    return { regionName: r.RegionName as string, endpoint: typeof r.Endpoint === 'string' ? r.Endpoint : undefined };
  });
  const entry = await registry.createGlobalTable({
    globalTableName: b.GlobalTableName,
    replicationGroup,
    localRegionId: registry.getLocalRegionId(),
  });
  return { GlobalTableDescription: entryToDescription(entry) };
}

export async function updateGlobalTable(
  registry: GlobalTablesRegistry,
  body: Record<string, unknown>,
): Promise<object> {
  const b = body as { GlobalTableName?: unknown; ReplicaUpdates?: unknown };
  if (typeof b.GlobalTableName !== 'string') {
    throw new ValidationException('GlobalTableName is required');
  }
  if (!Array.isArray(b.ReplicaUpdates) || b.ReplicaUpdates.length === 0) {
    throw new ValidationException('ReplicaUpdates must be a non-empty array');
  }
  let last: GlobalTableEntry | undefined;
  for (const u of b.ReplicaUpdates as Array<Record<string, unknown>>) {
    if (u.Create && typeof u.Create === 'object') {
      const create = u.Create as { RegionName?: unknown; Endpoint?: unknown };
      if (typeof create.RegionName !== 'string') {
        throw new ValidationException('ReplicaUpdates.Create missing RegionName');
      }
      last = await registry.addReplica({
        globalTableName: b.GlobalTableName,
        regionName: create.RegionName,
        endpoint: typeof create.Endpoint === 'string' ? create.Endpoint : undefined,
      });
    } else if (u.Delete && typeof u.Delete === 'object') {
      const del = u.Delete as { RegionName?: unknown };
      if (typeof del.RegionName !== 'string') {
        throw new ValidationException('ReplicaUpdates.Delete missing RegionName');
      }
      last = await registry.removeReplica({
        globalTableName: b.GlobalTableName,
        regionName: del.RegionName,
      });
    } else {
      throw new ValidationException('ReplicaUpdates entry must specify Create or Delete');
    }
  }
  return { GlobalTableDescription: entryToDescription(last!) };
}

export function describeGlobalTable(
  registry: GlobalTablesRegistry,
  body: Record<string, unknown>,
): object {
  const b = body as { GlobalTableName?: unknown };
  if (typeof b.GlobalTableName !== 'string') {
    throw new ValidationException('GlobalTableName is required');
  }
  const entry = registry.describeGlobalTable(b.GlobalTableName);
  return { GlobalTableDescription: entryToDescription(entry) };
}

export function listGlobalTables(
  registry: GlobalTablesRegistry,
  _body: Record<string, unknown>,
): object {
  const entries = registry.listGlobalTables();
  return {
    GlobalTables: entries.map((e) => ({
      GlobalTableName: e.globalTableName,
      ReplicationGroup: Array.from(e.replicas.values()).map((r) => ({ RegionName: r.regionId })),
    })),
  };
}

function buildReplicaSettings(entry: GlobalTableEntry, store: ItemStore): object[] {
  // Look up the actual billing mode from the underlying table schema so we
  // echo back PROVISIONED tables correctly (AWS does the same).
  let billingMode: string = 'PAY_PER_REQUEST';
  let readCapacityUnits: number | undefined;
  let writeCapacityUnits: number | undefined;
  try {
    const schema = store.describeTable(entry.globalTableName);
    billingMode = schema.billingMode ?? 'PAY_PER_REQUEST';
    if (billingMode === 'PROVISIONED' && schema.provisionedThroughput) {
      readCapacityUnits = schema.provisionedThroughput.ReadCapacityUnits;
      writeCapacityUnits = schema.provisionedThroughput.WriteCapacityUnits;
    }
  } catch {
    // Table not found locally — default to PPR
  }
  return Array.from(entry.replicas.values()).map((r) => {
    const replicaSummary: Record<string, unknown> = {
      RegionName: r.regionId,
      ReplicaStatus: r.status,
      ReplicaBillingModeSummary: { BillingMode: billingMode },
    };
    if (billingMode === 'PROVISIONED') {
      replicaSummary['ReplicaProvisionedReadCapacityUnits'] = readCapacityUnits;
      replicaSummary['ReplicaProvisionedWriteCapacityUnits'] = writeCapacityUnits;
      replicaSummary['ReplicaProvisionedReadCapacityAutoScalingSettings'] = { AutoScalingDisabled: true };
      replicaSummary['ReplicaProvisionedWriteCapacityAutoScalingSettings'] = { AutoScalingDisabled: true };
    }
    return replicaSummary;
  });
}

export function describeGlobalTableSettings(
  registry: GlobalTablesRegistry,
  body: Record<string, unknown>,
  store: ItemStore,
): object {
  const b = body as { GlobalTableName?: unknown };
  if (typeof b.GlobalTableName !== 'string') {
    throw new ValidationException('GlobalTableName is required');
  }
  const entry = registry.describeGlobalTable(b.GlobalTableName);
  return {
    GlobalTableName: entry.globalTableName,
    ReplicaSettings: buildReplicaSettings(entry, store),
  };
}

export async function updateGlobalTableSettings(
  registry: GlobalTablesRegistry,
  body: Record<string, unknown>,
  store: ItemStore,
): Promise<object> {
  const b = body as { GlobalTableName?: unknown };
  if (typeof b.GlobalTableName !== 'string') {
    throw new ValidationException('GlobalTableName is required');
  }
  // Accepts and echoes the current settings unchanged. Returns the same shape
  // AWS would return after a no-op update so SDK consumers don't error.
  const entry = registry.describeGlobalTable(b.GlobalTableName);
  return {
    GlobalTableName: entry.globalTableName,
    ReplicaSettings: buildReplicaSettings(entry, store),
  };
}
