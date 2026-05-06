import { ItemStore } from '../store/ItemStore';
import { GSISchema, TableSchema } from '../types';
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
    }
  }

  return {
    tableDescription: { ...store.describeTable(input.tableName), tableStatus: 'UPDATING' },
  };
}
