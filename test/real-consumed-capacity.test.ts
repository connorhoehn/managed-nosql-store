import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import {
  buildReadCapacity,
  buildWriteCapacity,
  buildWriteCapacityWithGSIs,
} from '../src/operations/capacity';
import { dispatch } from '../src/server/handlers';
import { Item } from '../src/types';

let store: ItemStore;
beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'test',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
});

describe('Real ConsumedCapacity in responses', () => {
  describe('buildReadCapacity', () => {
    it('returns undefined when mode is NONE', () => {
      const items: Item[] = [{ pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'x' } }];
      expect(buildReadCapacity('NONE', 'test', items, true)).toBeUndefined();
    });

    it('returns undefined when mode is undefined', () => {
      const items: Item[] = [{ pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'x' } }];
      expect(buildReadCapacity(undefined, 'test', items, true)).toBeUndefined();
    });

    it('returns real RCU based on item sizes for TOTAL mode (strongly consistent)', () => {
      // Small item < 4KB = 1 RCU each
      const items: Item[] = [
        { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'hello' } },
        { pk: { S: 'a' }, sk: { S: '2' }, val: { S: 'world' } },
      ];
      const cc = buildReadCapacity('TOTAL', 'test', items, true);
      expect(cc).toBeDefined();
      expect(cc!.TableName).toBe('test');
      expect(cc!.CapacityUnits).toBe(2); // 2 items * 1 RCU each
      expect(cc!.ReadCapacityUnits).toBe(2);
    });

    it('returns half RCU for eventually consistent reads', () => {
      const items: Item[] = [
        { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'hello' } },
      ];
      const cc = buildReadCapacity('TOTAL', 'test', items, false);
      expect(cc!.CapacityUnits).toBe(0.5);
    });

    it('returns RCU proportional to item size', () => {
      // Create a large item > 4KB
      const largeItem: Item = {
        pk: { S: 'a' },
        sk: { S: '1' },
        data: { S: 'x'.repeat(8000) },
      };
      const items: Item[] = [largeItem];
      const cc = buildReadCapacity('TOTAL', 'test', items, true);
      // Size > 4KB, so at least 2 RCU
      expect(cc!.CapacityUnits).toBeGreaterThanOrEqual(2);
    });

    it('returns minimum capacity for empty result set', () => {
      const cc = buildReadCapacity('TOTAL', 'test', [], true);
      expect(cc!.CapacityUnits).toBe(1); // minimum strongly consistent
    });

    it('returns 0.5 minimum for empty eventually consistent read', () => {
      const cc = buildReadCapacity('TOTAL', 'test', [], false);
      expect(cc!.CapacityUnits).toBe(0.5);
    });

    it('includes index breakdown in INDEXES mode', () => {
      const items: Item[] = [{ pk: { S: 'a' }, sk: { S: '1' } }];
      const cc = buildReadCapacity('INDEXES', 'test', items, true, 'gsi-name', true);
      expect(cc!.Table).toBeDefined();
      expect(cc!.Table!.CapacityUnits).toBe(0); // all capacity on index
      expect(cc!.GlobalSecondaryIndexes).toBeDefined();
      expect(cc!.GlobalSecondaryIndexes!['gsi-name'].CapacityUnits).toBe(1);
    });

    it('reports capacity on Table when no index', () => {
      const items: Item[] = [{ pk: { S: 'a' }, sk: { S: '1' } }];
      const cc = buildReadCapacity('INDEXES', 'test', items, true);
      expect(cc!.Table!.CapacityUnits).toBe(1);
    });
  });

  describe('buildWriteCapacity', () => {
    it('returns undefined when mode is NONE', () => {
      const item: Item = { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'x' } };
      expect(buildWriteCapacity('NONE', 'test', item)).toBeUndefined();
    });

    it('returns WCU based on item size', () => {
      const item: Item = { pk: { S: 'a' }, sk: { S: '1' }, val: { S: 'hello' } };
      const cc = buildWriteCapacity('TOTAL', 'test', item);
      expect(cc).toBeDefined();
      expect(cc!.TableName).toBe('test');
      expect(cc!.WriteCapacityUnits).toBe(1); // small item = 1 WCU
    });

    it('returns WCU proportional to item size (>1KB)', () => {
      const largeItem: Item = {
        pk: { S: 'a' },
        sk: { S: '1' },
        data: { S: 'x'.repeat(3000) },
      };
      const cc = buildWriteCapacity('TOTAL', 'test', largeItem);
      // > 3KB -> ceil(size/1024) WCU
      expect(cc!.WriteCapacityUnits).toBeGreaterThanOrEqual(3);
    });
  });

  describe('Query returns real ConsumedCapacity', () => {
    beforeEach(async () => {
      // Insert items of known sizes
      for (let i = 0; i < 5; i++) {
        await putItem(store, {
          tableName: 'test',
          item: { pk: { S: 'user1' }, sk: { S: `item${i}` }, data: { S: `value${i}` } },
        });
      }
    });

    it('returns ConsumedCapacity with TOTAL mode', async () => {
      const result = await query(store, {
        tableName: 'test',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'user1' } },
        returnConsumedCapacity: 'TOTAL',
      });
      expect(result.consumedCapacity).toBeDefined();
      expect(result.consumedCapacity!.TableName).toBe('test');
      expect(result.consumedCapacity!.CapacityUnits).toBeGreaterThan(0);
      expect(result.consumedCapacity!.ReadCapacityUnits).toBeGreaterThan(0);
    });

    it('returns no ConsumedCapacity when mode is NONE', async () => {
      const result = await query(store, {
        tableName: 'test',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'user1' } },
        returnConsumedCapacity: 'NONE',
      });
      expect(result.consumedCapacity).toBeUndefined();
    });

    it('ConsumedCapacity scales with number of items', async () => {
      const result1 = await query(store, {
        tableName: 'test',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'user1' } },
        limit: 1,
        returnConsumedCapacity: 'TOTAL',
      });
      const result5 = await query(store, {
        tableName: 'test',
        keyConditionExpression: 'pk = :pk',
        expressionAttributeValues: { ':pk': { S: 'user1' } },
        returnConsumedCapacity: 'TOTAL',
      });
      // More items = more capacity consumed
      expect(result5.consumedCapacity!.CapacityUnits).toBeGreaterThanOrEqual(
        result1.consumedCapacity!.CapacityUnits,
      );
    });
  });

  describe('Scan returns real ConsumedCapacity', () => {
    beforeEach(async () => {
      for (let i = 0; i < 3; i++) {
        await putItem(store, {
          tableName: 'test',
          item: { pk: { S: `user${i}` }, sk: { S: 'a' }, data: { S: `data${i}` } },
        });
      }
    });

    it('returns ConsumedCapacity based on actual scanned item sizes', async () => {
      const result = await scan(store, {
        tableName: 'test',
        returnConsumedCapacity: 'TOTAL',
      });
      expect(result.consumedCapacity).toBeDefined();
      expect(result.consumedCapacity!.CapacityUnits).toBeGreaterThan(0);
      // 3 small items = 3 * 0.5 RCU (eventually consistent is default for scan)
      // Actually scan uses consistentRead parameter which defaults to false
      // So each small item costs 0.5 RCU
    });
  });

  describe('Write ConsumedCapacity with GSI propagation', () => {
    let gsiStore: ItemStore;

    beforeEach(async () => {
      gsiStore = new ItemStore();
      await createTable(gsiStore, {
        tableName: 'gsi-table',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        gsis: [
          {
            indexName: 'gsi-email',
            hashKey: { name: 'email', type: 'S' },
            projection: { type: 'ALL' },
          },
          {
            indexName: 'gsi-status',
            hashKey: { name: 'status', type: 'S' },
            sortKey: { name: 'sk', type: 'S' },
            projection: { type: 'KEYS_ONLY' },
          },
        ],
      });
    });

    describe('PutItem with INDEXES mode includes GSI breakdown', () => {
      it('returns GlobalSecondaryIndexes in ConsumedCapacity', async () => {
        const result = await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: {
            pk: { S: 'user1' },
            sk: { S: 'profile' },
            email: { S: 'user@example.com' },
            status: { S: 'active' },
            data: { S: 'some data' },
          },
          ReturnConsumedCapacity: 'INDEXES',
        });

        expect(result.status).toBe(200);
        const cc = (result.body as any).ConsumedCapacity;
        expect(cc).toBeDefined();
        expect(cc.TableName).toBe('gsi-table');

        // Table breakdown
        expect(cc.Table).toBeDefined();
        expect(cc.Table.CapacityUnits).toBeGreaterThan(0);
        expect(cc.Table.WriteCapacityUnits).toBeGreaterThan(0);

        // GSI breakdown
        expect(cc.GlobalSecondaryIndexes).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-email']).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-email'].CapacityUnits).toBeGreaterThan(0);
        expect(cc.GlobalSecondaryIndexes['gsi-status']).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-status'].CapacityUnits).toBeGreaterThan(0);

        // Top-level total = Table + all GSI costs
        const tableWCU = cc.Table.WriteCapacityUnits;
        const gsiEmailWCU = cc.GlobalSecondaryIndexes['gsi-email'].WriteCapacityUnits;
        const gsiStatusWCU = cc.GlobalSecondaryIndexes['gsi-status'].WriteCapacityUnits;
        expect(cc.CapacityUnits).toBe(tableWCU + gsiEmailWCU + gsiStatusWCU);
      });

      it('KEYS_ONLY GSI costs less than ALL projection GSI', async () => {
        const item = {
          pk: { S: 'user1' },
          sk: { S: 'profile' },
          email: { S: 'user@example.com' },
          status: { S: 'active' },
          data: { S: 'x'.repeat(500) },
        };

        const result = await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: item,
          ReturnConsumedCapacity: 'INDEXES',
        });

        const cc = (result.body as any).ConsumedCapacity;
        // gsi-email (ALL) should project more data than gsi-status (KEYS_ONLY)
        expect(cc.GlobalSecondaryIndexes['gsi-email'].CapacityUnits)
          .toBeGreaterThanOrEqual(cc.GlobalSecondaryIndexes['gsi-status'].CapacityUnits);
      });
    });

    describe('TOTAL mode shows aggregate without GSI breakdown', () => {
      it('includes GSI cost in top-level total but no GlobalSecondaryIndexes field', async () => {
        const result = await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: {
            pk: { S: 'user1' },
            sk: { S: 'profile' },
            email: { S: 'user@example.com' },
            status: { S: 'active' },
          },
          ReturnConsumedCapacity: 'TOTAL',
        });

        expect(result.status).toBe(200);
        const cc = (result.body as any).ConsumedCapacity;
        expect(cc).toBeDefined();
        expect(cc.TableName).toBe('gsi-table');
        // Total should include GSI costs
        expect(cc.CapacityUnits).toBeGreaterThan(0);
        // No breakdown fields in TOTAL mode
        expect(cc.Table).toBeUndefined();
        expect(cc.GlobalSecondaryIndexes).toBeUndefined();
      });

      it('TOTAL WCU is greater than table-only WCU when GSIs exist', async () => {
        const item = {
          pk: { S: 'user1' },
          sk: { S: 'profile' },
          email: { S: 'user@example.com' },
          status: { S: 'active' },
        };

        const resultTotal = await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: item,
          ReturnConsumedCapacity: 'TOTAL',
        });
        const ccTotal = (resultTotal.body as any).ConsumedCapacity;

        // Compare with a table that has no GSIs
        const resultNoGSI = await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'test',
          Item: { pk: { S: 'user1' }, sk: { S: 'profile' }, email: { S: 'user@example.com' }, status: { S: 'active' } },
          ReturnConsumedCapacity: 'TOTAL',
        });
        const ccNoGSI = (resultNoGSI.body as any).ConsumedCapacity;

        // With GSIs the total should be greater (table + GSI costs)
        expect(ccTotal.CapacityUnits).toBeGreaterThan(ccNoGSI.CapacityUnits);
      });
    });

    describe('UpdateItem includes GSI WCU', () => {
      it('returns GSI breakdown on INDEXES mode', async () => {
        // First insert an item
        await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: {
            pk: { S: 'user1' },
            sk: { S: 'profile' },
            email: { S: 'user@example.com' },
            status: { S: 'active' },
          },
        });

        // Update it
        const result = await dispatch(gsiStore, 'DynamoDB_20120810.UpdateItem', {
          TableName: 'gsi-table',
          Key: { pk: { S: 'user1' }, sk: { S: 'profile' } },
          UpdateExpression: 'SET #d = :d',
          ExpressionAttributeNames: { '#d': 'data' },
          ExpressionAttributeValues: { ':d': { S: 'updated data' } },
          ReturnConsumedCapacity: 'INDEXES',
        });

        expect(result.status).toBe(200);
        const cc = (result.body as any).ConsumedCapacity;
        expect(cc).toBeDefined();
        expect(cc.Table).toBeDefined();
        expect(cc.GlobalSecondaryIndexes).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-email']).toBeDefined();
        expect(cc.CapacityUnits).toBe(
          cc.Table.CapacityUnits +
          cc.GlobalSecondaryIndexes['gsi-email'].CapacityUnits +
          cc.GlobalSecondaryIndexes['gsi-status'].CapacityUnits
        );
      });
    });

    describe('DeleteItem includes GSI WCU', () => {
      it('returns GSI breakdown on INDEXES mode', async () => {
        // First insert an item
        await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: {
            pk: { S: 'user1' },
            sk: { S: 'profile' },
            email: { S: 'user@example.com' },
            status: { S: 'active' },
          },
        });

        // Delete it
        const result = await dispatch(gsiStore, 'DynamoDB_20120810.DeleteItem', {
          TableName: 'gsi-table',
          Key: { pk: { S: 'user1' }, sk: { S: 'profile' } },
          ReturnConsumedCapacity: 'INDEXES',
        });

        expect(result.status).toBe(200);
        const cc = (result.body as any).ConsumedCapacity;
        expect(cc).toBeDefined();
        expect(cc.Table).toBeDefined();
        expect(cc.GlobalSecondaryIndexes).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-email']).toBeDefined();
        expect(cc.CapacityUnits).toBeGreaterThan(cc.Table.CapacityUnits);
      });
    });

    describe('Item without GSI key skips that GSI cost', () => {
      it('does not charge for GSI when item lacks the GSI hash key', async () => {
        // Item has 'email' but NOT 'status' -> only gsi-email is charged
        const result = await dispatch(gsiStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'gsi-table',
          Item: {
            pk: { S: 'user1' },
            sk: { S: 'profile' },
            email: { S: 'user@example.com' },
            // no 'status' attribute
          },
          ReturnConsumedCapacity: 'INDEXES',
        });

        const cc = (result.body as any).ConsumedCapacity;
        expect(cc.GlobalSecondaryIndexes).toBeDefined();
        expect(cc.GlobalSecondaryIndexes['gsi-email']).toBeDefined();
        // gsi-status should NOT be present since item lacks the 'status' hash key
        expect(cc.GlobalSecondaryIndexes['gsi-status']).toBeUndefined();
      });
    });
  });
});
