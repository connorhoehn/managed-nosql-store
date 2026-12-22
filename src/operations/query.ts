import { AttributeValue, Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import type { RowPosition } from '../store/RowIndex';
import { takePage } from './page';
import { ValidationException } from '../errors';
import { evaluateCondition } from '../expressions/condition';
import { compareSortValues, parseKeyCondition } from '../expressions/key-condition';
import {
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import { projectItem } from '../expressions/projection';
import {
  Select,
  ReturnConsumedCapacity,
  ConsumedCapacity,
  validateSelect,
  validateConsistentReadOnIndex,
  buildReadCapacity,
} from './capacity';

export interface QueryInput {
  tableName: string;
  keyConditionExpression: string;
  filterExpression?: string;
  indexName?: string;
  scanIndexForward?: boolean;
  limit?: number;
  exclusiveStartKey?: Key;
  projectionExpression?: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, Item[string]>;
  /** Strongly-consistent read on base/LSI; rejected on GSI. */
  consistentRead?: boolean;
  select?: Select;
  returnConsumedCapacity?: ReturnConsumedCapacity;
}

export interface QueryOutput {
  items: Item[];
  count: number;
  scannedCount: number;
  lastEvaluatedKey?: Key;
  consumedCapacity?: ConsumedCapacity;
}

/**
 * Query operation.
 *
 * Reads rows in order from the position of the start key until the page is
 * full, so a page costs about its own size, not that of the partition.
 *
 * Async because tables with cold storage need the merged hot+cold path
 * via `queryByHashKeyAllTiers`, which reads the whole partition. GSIs stay hot-only — cold-tiering them
 * is a v2 concern (the existing GSI keyspaces are sorted RAM stores and
 * making them cold-aware changes Query semantics).
 */
export async function query(store: ItemStore, input: QueryInput): Promise<QueryOutput> {
  const {
    tableName,
    keyConditionExpression,
    filterExpression,
    scanIndexForward = true,
    limit,
    exclusiveStartKey,
  } = input;

  // H-3: fail fast on a malicious EAN map.
  validateExpressionAttributeNames(input.expressionAttributeNames);
  const ctx: ExpressionContext = {
    expressionAttributeNames: input.expressionAttributeNames,
    expressionAttributeValues: input.expressionAttributeValues,
  };

  const schema = store.getSchema(tableName);
  const { hashKeyName, hashKeyValue, sortKeyFilter, sortCondition } = parseKeyCondition(keyConditionExpression, ctx);

  // Determine sort key based on index type (LSI, GSI, or base table)
  let sortKeyName = schema.sortKey?.name ?? '';
  let isLSI = false;
  let isGSI = false;

  if (input.indexName) {
    const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
    if (lsi) {
      sortKeyName = lsi.sortKey.name;
      isLSI = true;
    } else {
      const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
      if (gsi) {
        sortKeyName = gsi.sortKey?.name ?? '';
        isGSI = true;
      }
    }
  }

  // The start key is a position, not an item: its item may be gone by now.
  const after = exclusiveStartKey && await startPosition(store, tableName, exclusiveStartKey, sortKeyName);

  // Index rows stay in memory when the item itself is evicted, so only a query
  // of the base table has to look at the cold tier.
  const isIndex = isGSI || isLSI;
  let rows: Iterable<Item>;
  if (isIndex || (hashKeyName === schema.hashKey.name && !store.hasColdStorage?.(tableName))) {
    rows = store.queryRows(tableName, isIndex ? input.indexName : undefined, hashKeyValue, {
      condition: sortCondition,
      filter: sortKeyFilter,
      after,
      reverse: !scanIndexForward,
    });
  } else {
    let partition = store.hasColdStorage?.(tableName)
      ? await store.queryByHashKeyAllTiers(tableName, hashKeyName, hashKeyValue)
      : store.queryByHashKey(tableName, hashKeyName, hashKeyValue);
    if (sortKeyFilter) partition = partition.filter(sortKeyFilter);
    rows = inOrder(store, tableName, partition, sortKeyName, scanIndexForward, after);
  }

  // DynamoDB semantics: the page is cut at Limit or 1 MB of examined items,
  // BEFORE FilterExpression is applied.
  const { items: page, isCut } = takePage(rows, limit);
  let candidates = page;
  const scannedCount = page.length;

  let lastEvaluatedKey: Key | undefined;
  if (isCut && page.length > 0) {
    lastEvaluatedKey = buildLastEvaluatedKey(store, tableName, schema, page[page.length - 1], input.indexName);
  }

  // Capture the pre-FilterExpression slice for capacity accounting. DDB
  // charges RCU on bytes scanned BEFORE the filter is applied — a Query
  // that scans 1 MB and returns 0 items still costs the full 1 MB read.
  const preFilterCandidates = page;

  if (filterExpression) {
    candidates = candidates.filter(item => evaluateCondition(filterExpression, item, ctx));
  }

  // Apply index projection if querying an index.
  if (input.indexName) {
    if (isLSI) {
      const lsi = schema.lsis?.find(l => l.indexName === input.indexName);
      if (lsi) {
        const projectionParam =
          lsi.projection.type === 'INCLUDE'
            ? { INCLUDE: lsi.projection.nonKeyAttributes ?? [] }
            : lsi.projection.type;
        candidates = candidates.map(item =>
          applyIndexProjection(item, projectionParam, schema, schema.hashKey.name, lsi.sortKey.name)
        );
      }
    } else if (isGSI) {
      const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
      if (gsi) {
        const projectionParam =
          gsi.projection.type === 'INCLUDE'
            ? { INCLUDE: gsi.projection.nonKeyAttributes ?? [] }
            : gsi.projection.type;
        candidates = candidates.map(item =>
          applyIndexProjection(item, projectionParam, schema, gsi.hashKey.name, gsi.sortKey?.name)
        );
      }
    }
  }

  if (input.projectionExpression) {
    candidates = candidates.map(item => projectItem(item, input.projectionExpression!, ctx));
  }

  // Select / ConsistentRead / ReturnConsumedCapacity
  validateConsistentReadOnIndex(input.consistentRead, isGSI);
  validateSelect(input.select, input.projectionExpression, !!input.indexName);

  const items = input.select === 'COUNT' ? [] : candidates;
  // Capacity charged on pre-filter scanned bytes (matches DDB).
  const consumedCapacity = buildReadCapacity(
    input.returnConsumedCapacity,
    tableName,
    preFilterCandidates,
    !!input.consistentRead,
    input.indexName,
    isGSI,
  );

  return {
    items,
    count: candidates.length,
    scannedCount,
    lastEvaluatedKey,
    ...(consumedCapacity ? { consumedCapacity } : {}),
  };
}

/** The order `ItemStore.queryRows` has, for a partition read as a whole. */
function inOrder(
  store: ItemStore,
  tableName: string,
  partition: Item[],
  sortKeyName: string,
  forward: boolean,
  after: RowPosition | undefined,
): Item[] {
  // The table key makes every position unique: an index can hold many items
  // with one sort value.
  const compare = (a: RowPosition, b: RowPosition): number =>
    (forward ? 1 : -1) *
    (compareSortValues(a.sortValue, b.sortValue) || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  return partition
    .map(item => ({
      item,
      sortValue: item[sortKeyName] as AttributeValue | undefined,
      key: store.rowPosition(tableName, item),
    }))
    .filter(p => !after || compare(p, after) > 0)
    .sort(compare)
    .map(p => p.item);
}

/** @param sortKeyName sort attribute of the table or index queried, '' if none. */
async function startPosition(store: ItemStore, tableName: string, key: Key, sortKeyName: string): Promise<RowPosition> {
  const { hashKey, sortKey } = store.getSchema(tableName);
  if (!key[hashKey.name] || (sortKey && !key[sortKey.name])) {
    throw new ValidationException('The provided starting key is invalid');
  }
  let sortValue = key[sortKeyName] as AttributeValue | undefined;
  if (sortKeyName && !sortValue) {
    // Up to 0.13.4 the key of an LSI page held only the table key; an item
    // without the GSI's sort attribute has none to give. Ask the item.
    const item = await store.getAllTiers(tableName, key);
    if (!item) throw new ValidationException('The provided starting key is invalid');
    sortValue = item[sortKeyName];
  }
  return { sortValue, key: store.keyPosition(tableName, key) };
}

function buildLastEvaluatedKey(
  store: ItemStore,
  tableName: string,
  schema: TableSchema,
  item: Item,
  indexName?: string,
): Key {
  const key = store.extractKey(tableName, item);
  if (indexName) {
    const gsi = schema.gsis?.find(g => g.indexName === indexName);
    const lsi = schema.lsis?.find(l => l.indexName === indexName);
    for (const name of [gsi?.hashKey.name, gsi?.sortKey?.name, lsi?.sortKey.name]) {
      if (name !== undefined && name in item) key[name] = item[name];
    }
  }
  return key;
}

function applyIndexProjection(
  item: Item,
  projection: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] } | undefined,
  schema: TableSchema,
  indexHashKey: string,
  indexSortKey?: string,
): Item {
  if (!projection || projection === 'ALL') return item;

  const result: Item = {};
  // Always include base table keys
  result[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey) result[schema.sortKey.name] = item[schema.sortKey.name];

  // Include index keys
  if (indexHashKey in item) result[indexHashKey] = item[indexHashKey];
  if (indexSortKey && indexSortKey in item) result[indexSortKey] = item[indexSortKey];

  if (projection === 'KEYS_ONLY') {
    return result;
  }

  // INCLUDE projection
  if (typeof projection === 'object' && 'INCLUDE' in projection) {
    for (const attr of projection.INCLUDE) {
      if (attr in item) result[attr] = item[attr];
    }
  }

  return result;
}
