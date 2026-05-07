import { AttributeValue, Item, Key, ExpressionContext, TableSchema } from '../types';
import { ItemStore } from '../store/ItemStore';
import { evaluateCondition } from '../expressions/condition';
import { parseKeyCondition, sortItems } from '../expressions/key-condition';
import {
  assertSafeExpressionName,
  validateExpressionAttributeNames,
} from '../expressions/attribute-name-validator';
import {
  Select,
  ReturnConsumedCapacity,
  ConsumedCapacity,
  validateSelect,
  validateConsistentReadOnIndex,
  synthReadCapacity,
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

export function query(store: ItemStore, input: QueryInput): QueryOutput {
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
  const { hashKeyName, hashKeyValue, sortKeyFilter } = parseKeyCondition(keyConditionExpression, ctx);

  let candidates: Item[];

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

  if (isGSI) {
    // Use O(log n) GSI KVStore range scan
    candidates = store.queryGSI(tableName, input.indexName!, hashKeyValue);
  } else {
    // Base table or LSI: use hash key scan on base table
    candidates = store.queryByHashKey(tableName, hashKeyName, hashKeyValue);
  }

  if (sortKeyName) {
    candidates = sortItems(candidates, sortKeyName, scanIndexForward);
  }

  if (sortKeyFilter) {
    candidates = candidates.filter(sortKeyFilter);
  }

  if (exclusiveStartKey) {
    const startKeyStr = JSON.stringify(extractSortValue(exclusiveStartKey, sortKeyName));
    let found = false;
    candidates = candidates.filter(item => {
      if (found) return true;
      const sv = JSON.stringify(item[sortKeyName]);
      if (sv === startKeyStr) { found = true; return false; }
      return false;
    });
  }

  // DynamoDB semantics: Limit applies to the number of items examined
  // (scannedCount), BEFORE FilterExpression is applied. LastEvaluatedKey is
  // set whenever the Limit was HIT — i.e., the slice equals the limit — even
  // if we don't yet know whether more items exist. amazon/dynamodb-local
  // emits LEK whenever the page filled to Limit, regardless of whether
  // additional candidates remain. The caller must paginate via LEK; the next
  // page may return zero items if the end of the dataset was reached
  // exactly. ScannedCount is bounded by Limit. Ref: API_Query.html.
  const totalCandidates = candidates.length;
  let limited = false;
  if (limit !== undefined && totalCandidates > limit) {
    candidates = candidates.slice(0, limit);
    limited = true;
  }
  const scannedCount = candidates.length;

  let lastEvaluatedKey: Key | undefined;
  // Emit LEK whenever the slice equals the limit — matches DDB-local. This
  // includes the boundary case where Count == Limit exactly (totalCandidates
  // == limit, no truncation), since DDB cannot distinguish "ran out of items"
  // from "hit the limit" without scanning one more item.
  const hitLimit = limit !== undefined && limit > 0 && scannedCount === limit;
  if (limited || hitLimit) {
    const last = candidates[candidates.length - 1];
    if (last) lastEvaluatedKey = buildLastEvaluatedKey(store, tableName, schema, last, isGSI ? input.indexName : undefined);
  }

  if (filterExpression) {
    candidates = candidates.filter(item => evaluateCondition(filterExpression, item, ctx));
  }

  // Apply index projection if querying an index.
  //
  // DynamoDB semantics: a GSI/LSI query can ONLY return attributes that are
  // physically projected onto the index. Querying an index never reaches the
  // base item, so non-projected attributes are not retrievable through the
  // index even if they exist on the base record.
  //
  // - GSI: projection is enforced primarily at WRITE time in
  //   `ItemStore.put` via `projectForGSI` — only the projected subset is
  //   stored in the GSI's KVStore, which mirrors what real DynamoDB does
  //   internally and saves storage. We still re-apply the projection here as
  //   a defense-in-depth filter so that any code path which inserts a
  //   non-projected attribute into the GSI store (e.g. backfill bugs, future
  //   adapters) cannot leak attributes onto the wire.
  // - LSI: there is no separate LSI store (LSIs share the base table's
  //   physical layout in DDB and in our store), so the projection MUST be
  //   enforced at read time here.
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
  const consumedCapacity = synthReadCapacity(
    input.returnConsumedCapacity,
    tableName,
    scannedCount,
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

function extractSortValue(key: Key, sortKeyName: string): AttributeValue | undefined {
  return key[sortKeyName];
}

/**
 * Build a LastEvaluatedKey for a Query response.
 *
 * For base-table / LSI queries, LEK is the base table primary key (HK [+ SK]).
 * For GSI queries, real DynamoDB returns LEK that contains BOTH the base table
 * primary key AND the GSI key, so a subsequent Query with that LEK as
 * ExclusiveStartKey resumes correctly on the index.
 */
function buildLastEvaluatedKey(
  store: ItemStore,
  tableName: string,
  schema: TableSchema,
  item: Item,
  gsiIndexName?: string,
): Key {
  const key = store.extractKey(tableName, item);
  if (gsiIndexName) {
    const gsi = schema.gsis?.find(g => g.indexName === gsiIndexName);
    if (gsi) {
      if (gsi.hashKey.name in item) key[gsi.hashKey.name] = item[gsi.hashKey.name];
      if (gsi.sortKey && gsi.sortKey.name in item) key[gsi.sortKey.name] = item[gsi.sortKey.name];
    }
  }
  return key;
}

function projectItem(item: Item, expr: string, ctx: ExpressionContext): Item {
  // H-3: see get-item.ts.projectItem comment.
  const result: Item = Object.create(null);
  const paths = expr.split(',').map(p => p.trim());
  for (const path of paths) {
    let resolved: string;
    if (path.startsWith('#')) {
      const ean = ctx.expressionAttributeNames;
      resolved =
        ean && Object.prototype.hasOwnProperty.call(ean, path)
          ? (ean as Record<string, string>)[path]
          : path.slice(1);
    } else {
      resolved = path;
    }
    assertSafeExpressionName(resolved);
    if (Object.prototype.hasOwnProperty.call(item, resolved)) {
      result[resolved] = item[resolved];
    }
  }
  return result;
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
