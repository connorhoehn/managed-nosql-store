import { ItemStore } from '../store/ItemStore';
import { GSISchema, TableSchema, BillingMode, ProvisionedThroughput } from '../types';
import { ValidationException } from '../errors';

const MAX_GSIS = 20;

export interface CreateGSIInput {
  indexName: string;
  hashKey: { name: string; type: 'S' | 'N' | 'B' };
  sortKey?: { name: string; type: 'S' | 'N' | 'B' };
  projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
}

export interface DeleteGSIInput {
  indexName: string;
}

export interface GSIUpdate {
  Create?: CreateGSIInput;
  Delete?: DeleteGSIInput;
  Update?: { indexName: string };
}

export interface UpdateTableInput {
  tableName: string;
  gsiUpdates?: GSIUpdate[];
  billingMode?: BillingMode;
  provisionedThroughput?: ProvisionedThroughput;
}

export interface UpdateTableOutput {
  tableDescription: TableSchema & { tableStatus: 'UPDATING' };
}

function buildGSISchema(input: CreateGSIInput): GSISchema {
  return {
    indexName: input.indexName,
    hashKey: input.hashKey,
    sortKey: input.sortKey,
    projection: typeof input.projection === 'string'
      ? { type: input.projection ?? 'ALL' }
      : input.projection
        ? { type: 'INCLUDE', nonKeyAttributes: input.projection.INCLUDE }
        : { type: 'ALL' },
  };
}

export function updateTable(store: ItemStore, input: UpdateTableInput): UpdateTableOutput {
  const schema = store.describeTable(input.tableName);
  const updates = input.gsiUpdates ?? [];

  for (const u of updates) {
    if ((u.Create && u.Delete) || (u.Create && u.Update) || (u.Delete && u.Update)) {
      throw new ValidationException('GlobalSecondaryIndexUpdate must specify exactly one of Create, Update, or Delete');
    }
    if (!u.Create && !u.Delete && !u.Update) {
      throw new ValidationException('GlobalSecondaryIndexUpdate must specify Create, Update, or Delete');
    }
  }

  let projectedCount = (schema.gsis ?? []).length;
  for (const u of updates) {
    if (u.Create) projectedCount++;
    if (u.Delete) projectedCount--;
  }
  if (projectedCount > MAX_GSIS) {
    throw new ValidationException(`Too many global secondary indexes: ${projectedCount}. Maximum allowed is ${MAX_GSIS}.`);
  }

  for (const u of updates) {
    if (u.Create) {
      store.addGSI(input.tableName, buildGSISchema(u.Create));
    } else if (u.Delete) {
      store.removeGSI(input.tableName, u.Delete.indexName);
    } else if (u.Update) {
      // GSI throughput updates are only meaningful when capacity is enforced.
      // We don't track WCU/RCU, so accepting silently would be a footgun —
      // clients would think their throughput change took effect.
      throw new ValidationException(
        `GlobalSecondaryIndexUpdate.Update for index '${u.Update.indexName}' is not supported: ` +
        `this server does not enforce provisioned throughput. Use BillingMode=PAY_PER_REQUEST.`
      );
    }
  }

  // Update billing mode / provisioned throughput if specified
  if (input.billingMode !== undefined || input.provisionedThroughput !== undefined) {
    const newBillingMode = input.billingMode ?? schema.billingMode;
    if (newBillingMode === 'PROVISIONED') {
      const newThroughput = input.provisionedThroughput ?? schema.provisionedThroughput;
      if (!newThroughput) {
        throw new ValidationException(
          'One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must both be specified when BillingMode is PROVISIONED',
        );
      }
      if (newThroughput.ReadCapacityUnits < 1 || newThroughput.WriteCapacityUnits < 1) {
        throw new ValidationException(
          'One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must be at least 1',
        );
      }
    }
    store.updateBillingMode(input.tableName, input.billingMode, input.provisionedThroughput);
  }

  return {
    tableDescription: { ...store.describeTable(input.tableName), tableStatus: 'UPDATING' },
  };
}
