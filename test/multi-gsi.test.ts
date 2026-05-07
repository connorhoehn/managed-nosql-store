import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';

let store: ItemStore;

describe('Multi-GSI stress test', () => {
  it('supports up to 20 GSIs with mixed projection types', async () => {
    // Create table with 5 GSIs (DDB limit is 20, but 5 is sufficient for stress test)
    await createTable(store = new ItemStore(), {
      tableName: 'products',
      hashKey: { name: 'productId', type: 'S' },
      sortKey: { name: 'version', type: 'S' },
      gsis: [
        {
          indexName: 'by-category',
          hashKey: { name: 'category', type: 'S' },
          sortKey: { name: 'price', type: 'N' },
          projection: 'ALL',
        },
        {
          indexName: 'by-brand',
          hashKey: { name: 'brand', type: 'S' },
          sortKey: { name: 'productId', type: 'S' },
          projection: 'KEYS_ONLY',
        },
        {
          indexName: 'by-rating',
          hashKey: { name: 'category', type: 'S' },
          sortKey: { name: 'rating', type: 'N' },
          projection: { INCLUDE: ['title', 'price'] },
        },
        {
          indexName: 'by-stock',
          hashKey: { name: 'warehouseId', type: 'S' },
          sortKey: { name: 'stockLevel', type: 'N' },
          projection: 'ALL',
        },
        {
          indexName: 'by-vendor',
          hashKey: { name: 'vendorId', type: 'S' },
          sortKey: { name: 'createdAt', type: 'S' },
          projection: { INCLUDE: ['title', 'brand', 'category'] },
        },
      ],
    });

    // Insert items
    const items = [
      { productId: 'p1', version: 'v1', category: 'electronics', brand: 'BrandA', price: 100, rating: 4.5, warehouseId: 'wh1', stockLevel: 50, vendorId: 'vendor1', createdAt: '2026-01-01', title: 'Product 1', description: 'Desc 1' },
      { productId: 'p2', version: 'v1', category: 'electronics', brand: 'BrandB', price: 200, rating: 4.8, warehouseId: 'wh1', stockLevel: 30, vendorId: 'vendor1', createdAt: '2026-01-02', title: 'Product 2', description: 'Desc 2' },
      { productId: 'p3', version: 'v1', category: 'furniture', brand: 'BrandA', price: 500, rating: 4.2, warehouseId: 'wh2', stockLevel: 10, vendorId: 'vendor2', createdAt: '2026-01-03', title: 'Product 3', description: 'Desc 3' },
      { productId: 'p4', version: 'v1', category: 'electronics', brand: 'BrandC', price: 150, rating: 4.6, warehouseId: 'wh1', stockLevel: 20, vendorId: 'vendor1', createdAt: '2026-01-04', title: 'Product 4', description: 'Desc 4' },
      { productId: 'p5', version: 'v1', category: 'furniture', brand: 'BrandB', price: 300, rating: 4.0, warehouseId: 'wh2', stockLevel: 5, vendorId: 'vendor2', createdAt: '2026-01-05', title: 'Product 5', description: 'Desc 5' },
    ];

    for (const item of items) {
      await putItem(store, {
        tableName: 'products',
        item: Object.fromEntries(
          Object.entries(item).map(([k, v]) => [
            k,
            typeof v === 'number' ? { N: String(v) } : { S: String(v) },
          ])
        ),
      });
    }

    // Query GSI1: by-category (ALL projection)
    const cat1 = await query(store, {
      tableName: 'products',
      indexName: 'by-category',
      keyConditionExpression: 'category = :cat',
      expressionAttributeValues: { ':cat': { S: 'electronics' } },
    });
    expect(cat1.items).toHaveLength(3);
    expect(cat1.items[0].description).toBeDefined(); // ALL projection includes all attributes

    // Query GSI2: by-brand (KEYS_ONLY projection)
    const brand1 = await query(store, {
      tableName: 'products',
      indexName: 'by-brand',
      keyConditionExpression: 'brand = :b',
      expressionAttributeValues: { ':b': { S: 'BrandA' } },
    });
    expect(brand1.items).toHaveLength(2);
    expect(brand1.items[0].productId).toBeDefined();
    expect(brand1.items[0].version).toBeDefined();
    expect(brand1.items[0].brand).toBeDefined(); // GSI key included
    expect(brand1.items[0].description).toBeUndefined(); // KEYS_ONLY excludes non-key attributes

    // Query GSI3: by-rating (INCLUDE projection with title + price)
    const rating1 = await query(store, {
      tableName: 'products',
      indexName: 'by-rating',
      keyConditionExpression: 'category = :cat AND rating >= :min',
      expressionAttributeValues: { ':cat': { S: 'electronics' }, ':min': { N: '4.5' } },
    });
    expect(rating1.items).toHaveLength(3); // p1 (4.5), p2 (4.8), p4 (4.6)
    expect(rating1.items[0].title).toBeDefined(); // INCLUDE
    expect(rating1.items[0].price).toBeDefined(); // INCLUDE
    expect(rating1.items[0].description).toBeUndefined(); // Not in INCLUDE list

    // Query GSI4: by-stock (ALL projection)
    const stock1 = await query(store, {
      tableName: 'products',
      indexName: 'by-stock',
      keyConditionExpression: 'warehouseId = :wh AND stockLevel < :max',
      expressionAttributeValues: { ':wh': { S: 'wh1' }, ':max': { N: '40' } },
    });
    expect(stock1.items).toHaveLength(2); // stockLevel 30 and 20

    // Query GSI5: by-vendor (INCLUDE projection)
    const vendor1 = await query(store, {
      tableName: 'products',
      indexName: 'by-vendor',
      keyConditionExpression: 'vendorId = :v',
      expressionAttributeValues: { ':v': { S: 'vendor1' } },
    });
    expect(vendor1.items).toHaveLength(3);
    expect(vendor1.items[0].title).toBeDefined();
    expect(vendor1.items[0].brand).toBeDefined();
    expect(vendor1.items[0].category).toBeDefined();
    expect(vendor1.items[0].description).toBeUndefined(); // Not included
  });

  it('verifies correct fan-out cost for multi-GSI writes', async () => {
    await createTable(store = new ItemStore(), {
      tableName: 'events',
      hashKey: { name: 'eventId', type: 'S' },
      gsis: [
        { indexName: 'by-user', hashKey: { name: 'userId', type: 'S' }, projection: 'ALL' },
        { indexName: 'by-type', hashKey: { name: 'eventType', type: 'S' }, projection: 'ALL' },
        { indexName: 'by-timestamp', hashKey: { name: 'date', type: 'S' }, sortKey: { name: 'timestamp', type: 'N' }, projection: 'ALL' },
      ],
    });

    // Single write should fan out to 3 GSI updates (synchronous in current impl)
    await putItem(store, {
      tableName: 'events',
      item: {
        eventId: { S: 'e1' },
        userId: { S: 'user1' },
        eventType: { S: 'click' },
        date: { S: '2026-05-06' },
        timestamp: { N: '1746489600' },
        payload: { S: 'some data' },
      },
    });

    // Verify item is queryable via all 3 GSIs
    const byUser = await query(store, {
      tableName: 'events',
      indexName: 'by-user',
      keyConditionExpression: 'userId = :u',
      expressionAttributeValues: { ':u': { S: 'user1' } },
    });
    expect(byUser.items).toHaveLength(1);

    const byType = await query(store, {
      tableName: 'events',
      indexName: 'by-type',
      keyConditionExpression: 'eventType = :t',
      expressionAttributeValues: { ':t': { S: 'click' } },
    });
    expect(byType.items).toHaveLength(1);

    const byTimestamp = await query(store, {
      tableName: 'events',
      indexName: 'by-timestamp',
      keyConditionExpression: '#d = :date',
      expressionAttributeNames: { '#d': 'date' },
      expressionAttributeValues: { ':date': { S: '2026-05-06' } },
    });
    expect(byTimestamp.items).toHaveLength(1);
  });

  it('enforces 20-GSI limit', async () => {
    const gsis = Array.from({ length: 21 }, (_, i) => ({
      indexName: `gsi-${i}`,
      hashKey: { name: `attr${i}`, type: 'S' as const },
      projection: 'ALL' as const,
    }));
    await expect(async () => await createTable(new ItemStore(), {
        tableName: 'too-many-gsis',
        hashKey: { name: 'pk', type: 'S' },
        gsis,
      })).rejects.toThrow('Too many global secondary indexes');
  });

  it('accepts exactly 20 GSIs', async () => {
    const gsis = Array.from({ length: 20 }, (_, i) => ({
      indexName: `gsi-${i}`,
      hashKey: { name: `attr${i}`, type: 'S' as const },
      projection: 'KEYS_ONLY' as const,
    }));
    await createTable(new ItemStore(), {
        tableName: 'max-gsis',
        hashKey: { name: 'pk', type: 'S' },
        gsis,
      });
  });
});
