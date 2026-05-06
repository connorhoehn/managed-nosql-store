import { AttributeValue, Item, Key, TableSchema, GSISchema } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';

function keyString(schema: TableSchema, key: Key): string {
  const hv = key[schema.hashKey.name];
  if (!hv) throw new ValidationException(`Missing hash key: ${schema.hashKey.name}`);
  const parts: AttributeValue[] = [hv];
  if (schema.sortKey) {
    const sv = key[schema.sortKey.name];
    if (!sv) throw new ValidationException(`Missing sort key: ${schema.sortKey.name}`);
    parts.push(sv);
  }
  return JSON.stringify(parts);
}

function gsiKeyString(gsi: GSISchema, item: Item): string | undefined {
  const hv = item[gsi.hashKey.name];
  if (!hv) return undefined; // sparse GSI — item not indexed
  const parts: AttributeValue[] = [hv];
  if (gsi.sortKey) {
    const sv = item[gsi.sortKey.name];
    if (sv) parts.push(sv);
  }
  return JSON.stringify(parts);
}

function projectForGSI(gsi: GSISchema, baseSchema: TableSchema, item: Item): Item {
  const { type, nonKeyAttributes } = gsi.projection;
  if (type === 'ALL') return { ...item };
  // Always include base table keys + GSI keys
  const keyCols = new Set([
    baseSchema.hashKey.name,
    baseSchema.sortKey?.name,
    gsi.hashKey.name,
    gsi.sortKey?.name,
  ].filter(Boolean) as string[]);
  if (type === 'INCLUDE' && nonKeyAttributes) {
    for (const attr of nonKeyAttributes) keyCols.add(attr);
  }
  const result: Item = {};
  for (const col of keyCols) { if (item[col]) result[col] = item[col]; }
  return result;
}

function extractKey(schema: TableSchema, item: Item): Key {
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
  return key;
}

interface TableData {
  schema: TableSchema;
  items: Map<string, Item>;
  /** indexName → (gsiKeyStr → projected item) */
  gsiIndexes: Map<string, Map<string, Item>>;
}

export class ItemStore {
  private tables = new Map<string, TableData>();

  createTable(schema: TableSchema): void {
    if (this.tables.has(schema.tableName)) {
      throw new ResourceInUseException(schema.tableName);
    }
    const gsiIndexes = new Map<string, Map<string, Item>>();
    for (const gsi of schema.gsis ?? []) {
      gsiIndexes.set(gsi.indexName, new Map());
    }
    this.tables.set(schema.tableName, { schema, items: new Map(), gsiIndexes });
  }

  describeTable(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  listTables(): string[] {
    return Array.from(this.tables.keys());
  }

  deleteTable(tableName: string): void {
    this.requireTable(tableName);
    this.tables.delete(tableName);
  }

  getSchema(tableName: string): TableSchema {
    return this.getTable(tableName).schema;
  }

  put(tableName: string, item: Item): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, item as Key);
    const old = td.items.get(k);
    td.items.set(k, { ...item });
    this.updateGSIIndexes(td, old, item);
    return old;
  }

  get(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    return td.items.get(keyString(td.schema, key));
  }

  delete(tableName: string, key: Key): Item | undefined {
    const td = this.getTable(tableName);
    const k = keyString(td.schema, key);
    const old = td.items.get(k);
    td.items.delete(k);
    if (old) this.updateGSIIndexes(td, old, undefined);
    return old;
  }

  scan(tableName: string): Item[] {
    const td = this.getTable(tableName);
    return Array.from(td.items.values()).map(i => ({ ...i }));
  }

  /** Returns all items with matching hash key from the base table. */
  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const results: Item[] = [];
    for (const item of td.items.values()) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    return results;
  }

  /** Returns all projected items with matching GSI hash key. */
  queryGSIByHashKey(tableName: string, indexName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const idx = td.gsiIndexes.get(indexName);
    if (!idx) throw new ValidationException(`GSI not found: ${indexName}`);
    const results: Item[] = [];
    for (const item of idx.values()) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    return results;
  }

  getGSISchema(tableName: string, indexName: string): GSISchema {
    const td = this.getTable(tableName);
    const gsi = td.schema.gsis?.find(g => g.indexName === indexName);
    if (!gsi) throw new ValidationException(`GSI not found: ${indexName}`);
    return gsi;
  }

  extractKey(tableName: string, item: Item): Key {
    return extractKey(this.getTable(tableName).schema, item);
  }

  private updateGSIIndexes(td: TableData, oldItem: Item | undefined, newItem: Item | undefined): void {
    for (const gsi of td.schema.gsis ?? []) {
      const idx = td.gsiIndexes.get(gsi.indexName)!;
      // Remove old entry if it existed
      if (oldItem) {
        const oldKey = gsiKeyString(gsi, oldItem);
        if (oldKey) idx.delete(oldKey);
      }
      // Insert new entry if it exists and has the GSI hash key
      if (newItem) {
        const newKey = gsiKeyString(gsi, newItem);
        if (newKey) idx.set(newKey, projectForGSI(gsi, td.schema, newItem));
      }
    }
  }

  private getTable(name: string): TableData {
    const td = this.tables.get(name);
    if (!td) throw new ResourceNotFoundException(name);
    return td;
  }

  private requireTable(name: string): void {
    if (!this.tables.has(name)) throw new ResourceNotFoundException(name);
  }
}

function attrEquals(a: AttributeValue | undefined, b: AttributeValue): boolean {
  if (!a) return false;
  return JSON.stringify(a) === JSON.stringify(b);
}
