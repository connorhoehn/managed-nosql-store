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
  streamEnabled?: boolean;
  ttlAttribute?: string;
}

function normalizeProjection(p: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] } | undefined) {
  if (!p || p === 'ALL') return { type: 'ALL' as const };
  if (p === 'KEYS_ONLY') return { type: 'KEYS_ONLY' as const };
  return { type: 'INCLUDE' as const, nonKeyAttributes: p.INCLUDE };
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
      projection: normalizeProjection(g.projection),
    })),
    lsis: input.lsis?.map(l => ({
      indexName: l.indexName,
      sortKey: l.sortKey,
      projection: normalizeProjection(l.projection),
    })),
    streamEnabled: input.streamEnabled,
    ttlAttribute: input.ttlAttribute,
  };
  store.createTable(schema);
}
