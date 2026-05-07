import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import {
  buildReadCapacity,
  buildWriteCapacity,
} from '../src/operations/capacity';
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
});
