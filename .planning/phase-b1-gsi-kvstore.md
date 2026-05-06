# Phase B1: GSI as Separate KVStore per Index

**Status**: In Progress (Task 2042)  
**Dependencies**: Phase A1, A2, A3 (Complete)

## Current State (Problem)

GSI queries are O(n) full table scans with in-memory filtering:
```typescript
// From operations/query.ts
const gsi = schema.gsis?.find(g => g.indexName === input.indexName);
const candidates = store.queryByHashKey(tableName, gsi.hashKey.name, hashKeyValue);
// ^ This scans entire base table, filters on GSI hash key
```

## Target Architecture

Each GSI gets its own `KVStore` with keys: `[gsiHashKey, gsiSortKey, baseTablePK]`

### Key Design
- **Base table key**: `JSON.stringify([hashKey, sortKey?])`
- **GSI key**: `JSON.stringify([gsiHashKey, gsiSortKey?, basePK])`
  - `basePK` suffix ensures uniqueness (GSI keys aren't unique)

### Synchronous Update Flow
```
PutItem(item) →
  1. Update base table KVStore
  2. For each GSI:
     - Extract GSI keys from item
     - Build GSI key: [gsiHashKey, gsiSortKey, basePK]
     - Put to GSI KVStore
  3. Publish to ChangeFeed
  4. Log to WAL
```

### GSI Key Change Handling
```
UpdateItem(key, newAttrs) →
  1. Get old item
  2. For each GSI:
     - Build oldGsiKey from old item
     - Build newGsiKey from new item
     - If oldGsiKey != newGsiKey:
       - Delete from oldGsiKey
       - Put to newGsiKey
     - Else:
       - Put to existing key (projection update)
```

## Implementation Plan

### Step 1: Add GSI KVStores to TableData
```typescript
interface TableData {
  schema: TableSchema;
  store: KVStore<string, Item>;
  changeFeed: ChangeFeed<string, Item>;
  gsiStores: Map<string, KVStore<string, Item>>; // NEW
}
```

### Step 2: Create GSI KVStores on CreateTable
```typescript
for (const gsi of schema.gsis ?? []) {
  const gsiStore = new MemoryKVStore<string, Item>({ compare });
  gsiStores.set(gsi.indexName, gsiStore);
}
```

### Step 3: Update put() to Write to GSIs
```typescript
async put(tableName: string, item: Item): Promise<Item | undefined> {
  const td = this.getTable(tableName);
  const k = keyString(td.schema, item as Key);
  const old = await td.store.get(k);
  
  // Update base table
  await td.store.put(k, { ...item });
  
  // Update all GSIs
  for (const gsi of td.schema.gsis ?? []) {
    const gsiKey = this.buildGSIKey(gsi, item, k);
    const gsiStore = td.gsiStores.get(gsi.indexName)!;
    await gsiStore.put(gsiKey, this.projectForGSI(item, gsi));
  }
  
  // ... WAL + ChangeFeed
}
```

### Step 4: Add queryGSI() Method
```typescript
async queryGSI(
  tableName: string,
  indexName: string,
  gsiHashKey: AttributeValue,
  options?: { sortKeyRange?, limit?, cursor? }
): Promise<{ items: Item[], nextCursor?: string }> {
  const td = this.getTable(tableName);
  const gsi = td.schema.gsis?.find(g => g.indexName === indexName);
  const gsiStore = td.gsiStores.get(indexName)!;
  
  // Build GSI key prefix
  const prefix = JSON.stringify([gsiHashKey]);
  // Use range scan on GSI KVStore
  const result = await gsiStore.scanPaged({ lo: prefix, hi: prefix + '}', limit });
  
  return { items: result.entries.map(e => e.value), nextCursor: result.nextCursor?.opaque };
}
```

### Step 5: Handle GSI Key Changes in put()
```typescript
// If updating existing item, check for GSI key changes
if (old) {
  for (const gsi of td.schema.gsis ?? []) {
    const oldGsiKey = this.buildGSIKey(gsi, old, k);
    const newGsiKey = this.buildGSIKey(gsi, item, k);
    const gsiStore = td.gsiStores.get(gsi.indexName)!;
    
    if (oldGsiKey !== newGsiKey) {
      await gsiStore.delete(oldGsiKey); // Remove old position
    }
    await gsiStore.put(newGsiKey, this.projectForGSI(item, gsi));
  }
}
```

### Step 6: Handle delete()
```typescript
async delete(tableName: string, key: Key): Promise<Item | undefined> {
  const td = this.getTable(tableName);
  const k = keyString(td.schema, key);
  const old = await td.store.get(k);
  
  await td.store.delete(k);
  
  // Delete from all GSIs
  if (old) {
    for (const gsi of td.schema.gsis ?? []) {
      const gsiKey = this.buildGSIKey(gsi, old, k);
      const gsiStore = td.gsiStores.get(gsi.indexName)!;
      await gsiStore.delete(gsiKey);
    }
  }
  
  // ... WAL + ChangeFeed
}
```

## Testing Strategy

1. **GSI query efficiency**: 100k base items, GSI query returns 100 items in <10ms
2. **GSI key change**: Update item's GSI hash key, verify old GSI entry deleted, new entry added
3. **Delete propagation**: Delete base item, verify GSI entry removed
4. **Multiple GSIs**: Table with 5 GSIs, verify all updated on single write

## Acceptance Criteria

- ✅ GSI query on 100k items completes in <10ms
- ✅ Update item's GSI key → old GSI entry removed, new entry added
- ✅ Delete base item → GSI entries removed from all GSIs
- ✅ Existing GSI tests pass with O(log n) complexity

## Current Blocker

**CRITICAL**: DurableItemStore is not wired into operations yet. All operations (put-item.ts, query.ts, etc.) still use the old synchronous ItemStore. Phase B1 requires async operations to use DurableItemStore.

**Next Steps**:
1. Document async operations refactor as separate task
2. OR: Implement GSI in DurableItemStore now, defer operations integration to next phase
3. Decision: Implement in DurableItemStore first (tests can call it directly)
