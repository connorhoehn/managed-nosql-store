import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

describe('LSI (Local Secondary Index)', () => {
  it('queries LSI with alternate sort key', async () => {
    await createTable(store, {
      tableName: 'orders',
      hashKey: { name: 'customerId', type: 'S' },
      sortKey: { name: 'orderId', type: 'S' },
      lsis: [
        {
          indexName: 'orders-by-date',
          sortKey: { name: 'orderDate', type: 'S' },
          projection: 'ALL',
        },
      ],
    });

    // Insert orders for same customer with different dates
    await putItem(store, {
      tableName: 'orders',
      item: {
        customerId: { S: 'cust-1' },
        orderId: { S: 'order-123' },
        orderDate: { S: '2026-05-03' },
        total: { N: '100' },
      },
    });

    await putItem(store, {
      tableName: 'orders',
      item: {
        customerId: { S: 'cust-1' },
        orderId: { S: 'order-456' },
        orderDate: { S: '2026-05-05' },
        total: { N: '200' },
      },
    });

    await putItem(store, {
      tableName: 'orders',
      item: {
        customerId: { S: 'cust-1' },
        orderId: { S: 'order-789' },
        orderDate: { S: '2026-05-01' },
        total: { N: '50' },
      },
    });

    // Query base table (sorted by orderId)
    const baseResult = await query(store, {
      tableName: 'orders',
      keyConditionExpression: 'customerId = :cid',
      expressionAttributeValues: { ':cid': { S: 'cust-1' } },
    });

    expect(baseResult.items.length).toBe(3);
    expect(baseResult.items[0].orderId).toEqual({ S: 'order-123' });
    expect(baseResult.items[1].orderId).toEqual({ S: 'order-456' });
    expect(baseResult.items[2].orderId).toEqual({ S: 'order-789' });

    // Query LSI (sorted by orderDate)
    const lsiResult = await query(store, {
      tableName: 'orders',
      indexName: 'orders-by-date',
      keyConditionExpression: 'customerId = :cid',
      expressionAttributeValues: { ':cid': { S: 'cust-1' } },
    });

    expect(lsiResult.items.length).toBe(3);
    expect(lsiResult.items[0].orderDate).toEqual({ S: '2026-05-01' }); // order-789
    expect(lsiResult.items[1].orderDate).toEqual({ S: '2026-05-03' }); // order-123
    expect(lsiResult.items[2].orderDate).toEqual({ S: '2026-05-05' }); // order-456
  });

  it('LSI with sort key condition', async () => {
    await createTable(store, {
      tableName: 'events',
      hashKey: { name: 'userId', type: 'S' },
      sortKey: { name: 'eventId', type: 'S' },
      lsis: [
        {
          indexName: 'events-by-timestamp',
          sortKey: { name: 'timestamp', type: 'N' },
          projection: 'ALL',
        },
      ],
    });

    const now = Date.now();
    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'events',
        item: {
          userId: { S: 'user-1' },
          eventId: { S: `event-${i}` },
          timestamp: { N: String(now + i * 1000) },
          type: { S: 'click' },
        },
      });
    }

    // Query LSI with sort key filter
    const result = await query(store, {
      tableName: 'events',
      indexName: 'events-by-timestamp',
      keyConditionExpression: 'userId = :uid AND #ts >= :min',
      expressionAttributeNames: { '#ts': 'timestamp' },
      expressionAttributeValues: {
        ':uid': { S: 'user-1' },
        ':min': { N: String(now + 2000) },
      },
    });

    expect(result.items.length).toBe(3); // events 2, 3, 4
    expect(result.items[0].eventId).toEqual({ S: 'event-2' });
    expect(result.items[1].eventId).toEqual({ S: 'event-3' });
    expect(result.items[2].eventId).toEqual({ S: 'event-4' });
  });

  it('LSI with KEYS_ONLY projection', async () => {
    await createTable(store, {
      tableName: 'products',
      hashKey: { name: 'categoryId', type: 'S' },
      sortKey: { name: 'productId', type: 'S' },
      lsis: [
        {
          indexName: 'products-by-price',
          sortKey: { name: 'price', type: 'N' },
          projection: 'KEYS_ONLY',
        },
      ],
    });

    await putItem(store, {
      tableName: 'products',
      item: {
        categoryId: { S: 'cat-1' },
        productId: { S: 'prod-1' },
        price: { N: '100' },
        description: { S: 'Product 1 description' },
      },
    });

    await putItem(store, {
      tableName: 'products',
      item: {
        categoryId: { S: 'cat-1' },
        productId: { S: 'prod-2' },
        price: { N: '50' },
        description: { S: 'Product 2 description' },
      },
    });

    // Query LSI with KEYS_ONLY projection
    const result = await query(store, {
      tableName: 'products',
      indexName: 'products-by-price',
      keyConditionExpression: 'categoryId = :cid',
      expressionAttributeValues: { ':cid': { S: 'cat-1' } },
    });

    expect(result.items.length).toBe(2);
    // KEYS_ONLY: only base table keys + LSI key projected
    expect(result.items[0].categoryId).toEqual({ S: 'cat-1' });
    expect(result.items[0].productId).toEqual({ S: 'prod-2' });
    expect(result.items[0].price).toEqual({ N: '50' });
    expect(result.items[0].description).toBeUndefined(); // Not projected
  });

  it('LSI with INCLUDE projection', async () => {
    await createTable(store, {
      tableName: 'posts',
      hashKey: { name: 'authorId', type: 'S' },
      sortKey: { name: 'postId', type: 'S' },
      lsis: [
        {
          indexName: 'posts-by-date',
          sortKey: { name: 'publishedAt', type: 'S' },
          projection: { INCLUDE: ['title', 'tags'] },
        },
      ],
    });

    await putItem(store, {
      tableName: 'posts',
      item: {
        authorId: { S: 'author-1' },
        postId: { S: 'post-1' },
        publishedAt: { S: '2026-05-05' },
        title: { S: 'Post Title' },
        tags: { SS: ['tech', 'news'] },
        body: { S: 'Post body content...' },
      },
    });

    const result = await query(store, {
      tableName: 'posts',
      indexName: 'posts-by-date',
      keyConditionExpression: 'authorId = :aid',
      expressionAttributeValues: { ':aid': { S: 'author-1' } },
    });

    expect(result.items.length).toBe(1);
    expect(result.items[0].title).toEqual({ S: 'Post Title' });
    expect(result.items[0].tags).toEqual({ SS: ['tech', 'news'] });
    expect(result.items[0].body).toBeUndefined(); // Not in INCLUDE list
  });

  it('LSI descending order (scanIndexForward=false)', async () => {
    await createTable(store, {
      tableName: 'scores',
      hashKey: { name: 'gameId', type: 'S' },
      sortKey: { name: 'playerId', type: 'S' },
      lsis: [
        {
          indexName: 'scores-by-score',
          sortKey: { name: 'score', type: 'N' },
          projection: 'ALL',
        },
      ],
    });

    for (let i = 0; i < 5; i++) {
      await putItem(store, {
        tableName: 'scores',
        item: {
          gameId: { S: 'game-1' },
          playerId: { S: `player-${i}` },
          score: { N: String(i * 100) },
        },
      });
    }

    const result = await query(store, {
      tableName: 'scores',
      indexName: 'scores-by-score',
      keyConditionExpression: 'gameId = :gid',
      expressionAttributeValues: { ':gid': { S: 'game-1' } },
      scanIndexForward: false, // Descending
    });

    expect(result.items.length).toBe(5);
    expect(result.items[0].score).toEqual({ N: '400' }); // Highest first
    expect(result.items[4].score).toEqual({ N: '0' }); // Lowest last
  });
});
