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
  /**
   * Enable, disable, or change the view type of the table's DynamoDB Stream.
   * Matches AWS UpdateTable.StreamSpecification semantics:
   *   - Enabling a stream that is already enabled with the SAME view type is
   *     idempotent (no-op).
   *   - Enabling with a DIFFERENT view type throws ValidationException — AWS
   *     requires you to disable first then re-enable.
   */
  streamSpecification?: {
    streamEnabled: boolean;
    streamViewType?: 'NEW_IMAGE' | 'OLD_IMAGE' | 'KEYS_ONLY' | 'NEW_AND_OLD_IMAGES';
  };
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
      // Under PAY_PER_REQUEST, AWS itself silently ignores GSI.Update
      // (there's no provisioned throughput to change). Under PROVISIONED,
      // reject — we don't track per-GSI WCU/RCU so the change would be
      // invisible to the caller, which is a worse footgun than a clear error.
      const effectiveBillingMode = input.billingMode ?? schema.billingMode ?? 'PAY_PER_REQUEST';
      if (effectiveBillingMode !== 'PAY_PER_REQUEST') {
        throw new ValidationException(
          `GlobalSecondaryIndexUpdate.Update for index '${u.Update.indexName}' is not supported: ` +
          `this server does not enforce provisioned throughput. Use BillingMode=PAY_PER_REQUEST.`
        );
      }
      // PPR: silently accept — no store mutation needed, index already exists.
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

  // Handle stream specification changes
  if (input.streamSpecification !== undefined) {
    const ss = input.streamSpecification;
    if (ss.streamEnabled) {
      const requestedViewType = ss.streamViewType ?? 'NEW_AND_OLD_IMAGES';
      // AWS rejects enabling a stream that is already enabled with a different
      // view type. The caller must disable first then re-enable.
      if (schema.streamEnabled && schema.streamViewType !== undefined && schema.streamViewType !== requestedViewType) {
        throw new ValidationException(
          `Stream is already enabled on table '${input.tableName}' with StreamViewType '${schema.streamViewType}'. ` +
          `Disable the stream first before changing the StreamViewType.`,
        );
      }
      store.enableStream(input.tableName, requestedViewType);
    } else {
      store.disableStream(input.tableName);
    }
  }

  return {
    tableDescription: { ...store.describeTable(input.tableName), tableStatus: 'UPDATING' },
  };
}
