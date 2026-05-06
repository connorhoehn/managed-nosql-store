import { AttributeValue, Item, Key, TableSchema } from '../types';
import { ResourceNotFoundException, ResourceInUseException, ValidationException } from '../errors';
import { StreamManager } from '../streams/StreamManager';
import { ChangeFeedEntry } from '../streams/projections';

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

function extractKey(schema: TableSchema, item: Item): Key {
  const key: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) key[schema.sortKey.name] = item[schema.sortKey.name];
  return key;
}

interface TableData {
  schema: TableSchema;
  items: Map<string, Item>;
}

export class ItemStore {
  private tables = new Map<string, TableData>();
  readonly streams: StreamManager;

  constructor(streams?: StreamManager) {
    this.streams = streams ?? new StreamManager();
  }

  createTable(schema: TableSchema): void {
    if (this.tables.has(schema.tableName)) {
      throw new ResourceInUseException(schema.tableName);
    }
    this.tables.set(schema.tableName, { schema, items: new Map() });
    if (schema.streamEnabled) {
      this.streams.enableStream(schema.tableName, schema);
    }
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
    if (td.schema.streamEnabled) {
      this.streams.addRecord(tableName, td.schema, old ? 'MODIFY' : 'INSERT', { ...item }, old ? { ...old } : undefined);
    }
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
    if (td.schema.streamEnabled && old) {
      this.streams.addRecord(tableName, td.schema, 'REMOVE', undefined, { ...old });
    }
    return old;
  }

  scan(tableName: string): Item[] {
    const td = this.getTable(tableName);
    return Array.from(td.items.values()).map(i => ({ ...i }));
  }

  /** Returns all items with matching hash key, sorted by sort key string. */
  queryByHashKey(tableName: string, hashKeyName: string, hashKeyValue: AttributeValue): Item[] {
    const td = this.getTable(tableName);
    const results: Item[] = [];
    for (const item of td.items.values()) {
      if (attrEquals(item[hashKeyName], hashKeyValue)) results.push({ ...item });
    }
    return results;
  }

  extractKey(tableName: string, item: Item): Key {
    return extractKey(this.getTable(tableName).schema, item);
  }

  setTtlAttribute(tableName: string, attributeName: string | undefined): void {
    const td = this.getTable(tableName);
    td.schema = { ...td.schema, ttlAttribute: attributeName };
  }

  /** Sweep items that have expired TTL. Returns count of deleted items. */
  sweepExpired(): number {
    const now = Math.floor(Date.now() / 1000);
    let count = 0;
    for (const [tableName, td] of this.tables.entries()) {
      const ttlAttr = td.schema.ttlAttribute;
      if (!ttlAttr) continue;
      const toDelete: string[] = [];
      for (const [k, item] of td.items.entries()) {
        const ttlVal = item[ttlAttr];
        if (ttlVal && 'N' in ttlVal) {
          const expiry = parseInt(ttlVal.N, 10);
          if (expiry <= now) {
            toDelete.push(k);
            if (td.schema.streamEnabled) {
              this.streams.addRecord(tableName, td.schema, 'REMOVE', undefined, { ...item });
            }
          }
        }
      }
      for (const k of toDelete) td.items.delete(k);
      count += toDelete.length;
    }
    return count;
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
