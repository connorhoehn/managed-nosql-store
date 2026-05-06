import { TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';

export interface CreateTableInput {
  tableName: string;
  hashKey: { name: string; type: 'S' | 'N' | 'B' };
  sortKey?: { name: string; type: 'S' | 'N' | 'B' };
  gsis?: Array<{
    indexName: string;
    hashKey: { name: string; type: 'S' | 'N' | 'B' };
    sortKey?: { name: string; type: 'S' | 'N' | 'B' };
    projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
  }>;
  lsis?: Array<{
    indexName: string;
    sortKey: { name: string; type: 'S' | 'N' | 'B' };
    projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
  }>;
  ttlAttribute?: string;
  streamEnabled?: boolean;
  streamViewType?: 'NEW_IMAGE' | 'OLD_IMAGE' | 'KEYS_ONLY' | 'NEW_AND_OLD_IMAGES';
}

export function createTable(store: ItemStore, input: CreateTableInput): void {
  const schema: TableSchema = {
    tableName: input.tableName,
    hashKey: input.hashKey,
    sortKey: input.sortKey,
    gsis: input.gsis?.map(g => ({
      indexName: g.indexName,
      hashKey: g.hashKey,
      sortKey: g.sortKey,
      projection: typeof g.projection === 'string'
        ? { type: g.projection ?? 'ALL' }
        : { type: 'INCLUDE', nonKeyAttributes: g.projection?.INCLUDE },
    })),
    lsis: input.lsis?.map(l => ({
      indexName: l.indexName,
      sortKey: l.sortKey,
      projection: typeof l.projection === 'string'
        ? { type: l.projection ?? 'ALL' }
        : { type: 'INCLUDE', nonKeyAttributes: l.projection?.INCLUDE },
    })),
    ttlAttribute: input.ttlAttribute,
    streamEnabled: input.streamEnabled,
    streamViewType: input.streamViewType,
  };
  store.createTable(schema);
}
