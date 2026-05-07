import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { CapacityManager } from '../src/capacity';
import { dispatch } from '../src/server/handlers';
import { Item } from '../src/types';

/**
 * Integration tests for capacity throttling across all data operations.
 * Verifies:
 * - ProvisionedThroughputExceededException when capacity exhausted
 * - ReturnConsumedCapacity on PutItem, GetItem, UpdateItem, DeleteItem,
 *   BatchGetItem, BatchWriteItem, TransactWriteItems, TransactGetItems
 * - ItemCollectionMetrics on write operations with LSIs
 */

describe('Capacity throttling integration', () => {
  let store: ItemStore;
  let clock: number;
  let capacityManager: CapacityManager;

  beforeEach(() => {
    store = new ItemStore();
    clock = 0;
    capacityManager = new CapacityManager({ nowFn: () => clock });

    // Create a test table
    store.createTable({
      tableName: 'TestTable',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });

    // Register with low provisioned throughput so we can exhaust it
    capacityManager.registerTable('TestTable', {
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
  });

  describe('PutItem throttling', () => {
    it('throws ProvisionedThroughputExceededException when WCU exhausted', async () => {
      // Burst capacity: 300 * 5 = 1500 WCU
      // Exhaust all burst capacity
      for (let i = 0; i < 1500; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: `key${i}` }, sk: { S: 'sort' }, data: { S: 'x' } },
        }, capacityManager);
        expect(result.status).toBe(200);
      }

      // Next write should be throttled
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'overflow' }, sk: { S: 'sort' }, data: { S: 'x' } },
      }, capacityManager);
      expect(result.status).toBe(400);
      expect((result.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });

    it('returns ConsumedCapacity when ReturnConsumedCapacity=TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'test' }, sk: { S: 'sort' }, data: { S: 'hello' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.TableName).toBe('TestTable');
      expect(body.ConsumedCapacity.CapacityUnits).toBeGreaterThanOrEqual(1);
      expect(body.ConsumedCapacity.WriteCapacityUnits).toBeGreaterThanOrEqual(1);
    });

    it('returns ConsumedCapacity with Table breakdown when INDEXES', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'test' }, sk: { S: 'sort' }, data: { S: 'hello' } },
        ReturnConsumedCapacity: 'INDEXES',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.Table).toBeDefined();
      expect(body.ConsumedCapacity.Table.CapacityUnits).toBeGreaterThanOrEqual(1);
    });

    it('does not return ConsumedCapacity when NONE or omitted', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'test' }, sk: { S: 'sort' } },
        ReturnConsumedCapacity: 'NONE',
      }, capacityManager);

      expect(result.status).toBe(200);
      expect((result.body as any).ConsumedCapacity).toBeUndefined();
    });
  });

  describe('GetItem throttling', () => {
    beforeEach(async () => {
      // Put an item to read
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'reader' }, sk: { S: 'sort' }, data: { S: 'value' } },
      }, capacityManager);
    });

    it('throws ProvisionedThroughputExceededException when RCU exhausted', async () => {
      // Burst capacity: 300 * 5 = 1500 RCU
      // Each strongly consistent read of a small item costs 1 RCU
      for (let i = 0; i < 1500; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.GetItem', {
          TableName: 'TestTable',
          Key: { pk: { S: 'reader' }, sk: { S: 'sort' } },
        }, capacityManager);
        expect(result.status).toBe(200);
      }

      // Next read should be throttled
      const result = await dispatch(store, 'DynamoDB_20120810.GetItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'reader' }, sk: { S: 'sort' } },
      }, capacityManager);
      expect(result.status).toBe(400);
      expect((result.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });

    it('returns ConsumedCapacity with ReadCapacityUnits when TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.GetItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'reader' }, sk: { S: 'sort' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.TableName).toBe('TestTable');
      expect(body.ConsumedCapacity.ReadCapacityUnits).toBeGreaterThanOrEqual(0.5);
    });

    it('returns ConsumedCapacity for non-existent item (minimum RCU)', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.GetItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'nonexistent' }, sk: { S: 'none' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      // Even a miss costs capacity
      expect(body.ConsumedCapacity.ReadCapacityUnits).toBeGreaterThanOrEqual(0.5);
    });
  });

  describe('UpdateItem throttling', () => {
    beforeEach(async () => {
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'update-target' }, sk: { S: 'sort' }, counter: { N: '0' } },
      }, capacityManager);
    });

    it('returns ConsumedCapacity with WriteCapacityUnits', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.UpdateItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'update-target' }, sk: { S: 'sort' } },
        UpdateExpression: 'SET counter = counter + :inc',
        ExpressionAttributeValues: { ':inc': { N: '1' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.TableName).toBe('TestTable');
      expect(body.ConsumedCapacity.WriteCapacityUnits).toBeGreaterThanOrEqual(1);
    });
  });

  describe('DeleteItem throttling', () => {
    beforeEach(async () => {
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'delete-target' }, sk: { S: 'sort' }, data: { S: 'to-delete' } },
      }, capacityManager);
    });

    it('returns ConsumedCapacity with WriteCapacityUnits', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.DeleteItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'delete-target' }, sk: { S: 'sort' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.TableName).toBe('TestTable');
      expect(body.ConsumedCapacity.WriteCapacityUnits).toBeGreaterThanOrEqual(1);
    });

    it('consumes capacity even for non-existent items (1 WCU minimum)', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.DeleteItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'not-here' }, sk: { S: 'nope' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.WriteCapacityUnits).toBe(1);
    });
  });

  describe('BatchGetItem throttling', () => {
    beforeEach(async () => {
      for (let i = 0; i < 5; i++) {
        await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: `batch-${i}` }, sk: { S: 'sort' }, data: { S: `value-${i}` } },
        }, capacityManager);
      }
    });

    it('returns ConsumedCapacity list when TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.BatchGetItem', {
        RequestItems: {
          TestTable: {
            Keys: [
              { pk: { S: 'batch-0' }, sk: { S: 'sort' } },
              { pk: { S: 'batch-1' }, sk: { S: 'sort' } },
            ],
          },
        },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(Array.isArray(body.ConsumedCapacity)).toBe(true);
      expect(body.ConsumedCapacity[0].TableName).toBe('TestTable');
      expect(body.ConsumedCapacity[0].ReadCapacityUnits).toBeGreaterThanOrEqual(1);
    });
  });

  describe('BatchWriteItem throttling', () => {
    it('returns ConsumedCapacity list when TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.BatchWriteItem', {
        RequestItems: {
          TestTable: [
            { PutRequest: { Item: { pk: { S: 'bw-1' }, sk: { S: 'sort' }, data: { S: 'a' } } } },
            { PutRequest: { Item: { pk: { S: 'bw-2' }, sk: { S: 'sort' }, data: { S: 'b' } } } },
          ],
        },
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(Array.isArray(body.ConsumedCapacity)).toBe(true);
      expect(body.ConsumedCapacity[0].TableName).toBe('TestTable');
      expect(body.ConsumedCapacity[0].WriteCapacityUnits).toBeGreaterThanOrEqual(2);
    });

    it('returns UnprocessedItems when WCU exhausted via batch (partial failure)', async () => {
      // Exhaust all burst capacity (1500 WCU)
      for (let i = 0; i < 60; i++) {
        const puts = [];
        for (let j = 0; j < 25; j++) {
          puts.push({ PutRequest: { Item: { pk: { S: `exhaust-${i}-${j}` }, sk: { S: 'sort' } } } });
        }
        await dispatch(store, 'DynamoDB_20120810.BatchWriteItem', {
          RequestItems: { TestTable: puts },
        }, capacityManager);
      }

      // Now a single batch write should return unprocessed items (DDB partial failure behavior)
      const result = await dispatch(store, 'DynamoDB_20120810.BatchWriteItem', {
        RequestItems: {
          TestTable: [
            { PutRequest: { Item: { pk: { S: 'overflow' }, sk: { S: 'sort' } } } },
          ],
        },
      }, capacityManager);
      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.UnprocessedItems).toBeDefined();
      expect(body.UnprocessedItems['TestTable']).toBeDefined();
      expect(body.UnprocessedItems['TestTable'].length).toBe(1);
      expect(body.UnprocessedItems['TestTable'][0].PutRequest.Item.pk.S).toBe('overflow');
    });
  });

  describe('TransactWriteItems throttling', () => {
    it('returns ConsumedCapacity list when TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.TransactWriteItems', {
        TransactItems: [
          { Put: { TableName: 'TestTable', Item: { pk: { S: 'tw-1' }, sk: { S: 'sort' } } } },
          { Put: { TableName: 'TestTable', Item: { pk: { S: 'tw-2' }, sk: { S: 'sort' } } } },
        ],
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(Array.isArray(body.ConsumedCapacity)).toBe(true);
      expect(body.ConsumedCapacity[0].TableName).toBe('TestTable');
      expect(body.ConsumedCapacity[0].WriteCapacityUnits).toBeGreaterThanOrEqual(2);
    });
  });

  describe('TransactGetItems throttling', () => {
    beforeEach(async () => {
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'tg-1' }, sk: { S: 'sort' }, data: { S: 'val1' } },
      }, capacityManager);
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'tg-2' }, sk: { S: 'sort' }, data: { S: 'val2' } },
      }, capacityManager);
    });

    it('returns ConsumedCapacity list when TOTAL', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.TransactGetItems', {
        TransactItems: [
          { Get: { TableName: 'TestTable', Key: { pk: { S: 'tg-1' }, sk: { S: 'sort' } } } },
          { Get: { TableName: 'TestTable', Key: { pk: { S: 'tg-2' }, sk: { S: 'sort' } } } },
        ],
        ReturnConsumedCapacity: 'TOTAL',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(Array.isArray(body.ConsumedCapacity)).toBe(true);
      expect(body.ConsumedCapacity[0].TableName).toBe('TestTable');
      expect(body.ConsumedCapacity[0].ReadCapacityUnits).toBeGreaterThanOrEqual(2);
    });
  });

  describe('ON_DEMAND tables never throttle', () => {
    let onDemandManager: CapacityManager;

    beforeEach(() => {
      onDemandManager = new CapacityManager({ nowFn: () => clock });
      onDemandManager.registerTable('TestTable', { billingMode: 'PAY_PER_REQUEST' });
    });

    it('PutItem never throttles in ON_DEMAND mode', async () => {
      // Write thousands of items - should never throw
      for (let i = 0; i < 2000; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: `ondemand-${i}` }, sk: { S: 'sort' }, data: { S: 'x' } },
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });

    it('still returns ConsumedCapacity when requested in ON_DEMAND', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'ondemand-cc' }, sk: { S: 'sort' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, onDemandManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.WriteCapacityUnits).toBeGreaterThanOrEqual(1);
    });
  });

  describe('Capacity refills over time', () => {
    it('allows operations again after capacity refills', async () => {
      // Use a single partition key so all writes go to same bucket
      // Burst capacity for a single partition: 300 * 5 = 1500 WCU
      for (let i = 0; i < 1500; i++) {
        await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'same-pk' }, sk: { S: `sk-${i}` } },
        }, capacityManager);
      }

      // Should be throttled now
      let result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'same-pk' }, sk: { S: 'throttled' } },
      }, capacityManager);
      expect(result.status).toBe(400);

      // Advance clock by 1 second (5 WCU refill for this partition)
      clock += 1000;

      // Should work again (we have 5 fresh tokens)
      result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'same-pk' }, sk: { S: 'unthrottled' } },
      }, capacityManager);
      expect(result.status).toBe(200);
    });
  });

  describe('ItemCollectionMetrics', () => {
    let lsiStore: ItemStore;

    beforeEach(() => {
      lsiStore = new ItemStore();
      lsiStore.createTable({
        tableName: 'LSITable',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        lsis: [{
          indexName: 'lsi-index',
          sortKey: { name: 'lsiSk', type: 'S' },
          projection: { type: 'ALL' },
        }],
      });
      capacityManager.registerTable('LSITable', { billingMode: 'PAY_PER_REQUEST' });
    });

    it('returns ItemCollectionMetrics on PutItem when table has LSI', async () => {
      const result = await dispatch(lsiStore, 'DynamoDB_20120810.PutItem', {
        TableName: 'LSITable',
        Item: { pk: { S: 'pk1' }, sk: { S: 'sort' }, lsiSk: { S: 'lsi-sort' } },
        ReturnItemCollectionMetrics: 'SIZE',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ItemCollectionMetrics).toBeDefined();
      expect(body.ItemCollectionMetrics.ItemCollectionKey).toEqual({ pk: { S: 'pk1' } });
      expect(body.ItemCollectionMetrics.SizeEstimateRangeGB).toEqual([0.0, 1.0]);
    });

    it('does not return ItemCollectionMetrics for table without LSI', async () => {
      const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'pk1' }, sk: { S: 'sort' } },
        ReturnItemCollectionMetrics: 'SIZE',
      }, capacityManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ItemCollectionMetrics).toBeUndefined();
    });
  });

  describe('UpdateItem throttling', () => {
    it('throws ProvisionedThroughputExceededException when WCU exhausted', async () => {
      // Use a single partition key so all writes go to the same bucket.
      // Burst capacity for this partition: 300 * 5 = 1500 WCU.
      // Seed the item to update first (costs 1 WCU from the bucket)
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'upd-throttle' }, sk: { S: 'sort' }, counter: { N: '0' } },
      }, capacityManager);

      // Exhaust the remaining 1499 WCU on the same partition key
      for (let i = 0; i < 1499; i++) {
        await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'upd-throttle' }, sk: { S: `sk-${i}` } },
        }, capacityManager);
      }

      // Next update on the same partition key should be throttled
      const result = await dispatch(store, 'DynamoDB_20120810.UpdateItem', {
        TableName: 'TestTable',
        Key: { pk: { S: 'upd-throttle' }, sk: { S: 'sort' } },
        UpdateExpression: 'SET counter = counter + :inc',
        ExpressionAttributeValues: { ':inc': { N: '1' } },
      }, capacityManager);
      expect(result.status).toBe(400);
      expect((result.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });
  });

  describe('Scan throttling', () => {
    let scanStore: ItemStore;
    let scanManager: CapacityManager;

    beforeEach(async () => {
      scanStore = new ItemStore();
      scanStore.createTable({
        tableName: 'ScanTable',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
      });

      scanManager = new CapacityManager({ nowFn: () => clock });
      scanManager.registerTable('ScanTable', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 100 },
      });

      // Seed items
      for (let i = 0; i < 5; i++) {
        await dispatch(scanStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'ScanTable',
          Item: { pk: { S: `scan-${i}` }, sk: { S: 'sort' }, data: { S: `val-${i}` } },
        }, scanManager);
      }
    });

    it('Scan is throttled when RCU exhausted', async () => {
      // Exhaust RCU burst: 300 * 5 = 1500 RCU
      for (let i = 0; i < 1500; i++) {
        await dispatch(scanStore, 'DynamoDB_20120810.GetItem', {
          TableName: 'ScanTable',
          Key: { pk: { S: 'scan-0' }, sk: { S: 'sort' } },
        }, scanManager);
      }

      // Scan should be throttled
      const result = await dispatch(scanStore, 'DynamoDB_20120810.Scan', {
        TableName: 'ScanTable',
      }, scanManager);
      expect(result.status).toBe(400);
      expect((result.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });
  });

  describe('Query and Scan throttling', () => {
    let queryStore: ItemStore;
    let queryManager: CapacityManager;

    beforeEach(async () => {
      queryStore = new ItemStore();
      queryStore.createTable({
        tableName: 'QueryTable',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
      });

      queryManager = new CapacityManager({ nowFn: () => clock });
      queryManager.registerTable('QueryTable', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 100 },
      });

      // Seed items (write capacity is generous so this won't throttle)
      for (let i = 0; i < 10; i++) {
        await dispatch(queryStore, 'DynamoDB_20120810.PutItem', {
          TableName: 'QueryTable',
          Item: { pk: { S: 'query-pk' }, sk: { S: `sk-${i.toString().padStart(3, '0')}` }, data: { S: `value-${i}` } },
        }, queryManager);
      }
    });

    it('Query consumes capacity through manager and can be throttled', async () => {
      // RCU burst: 300 * 5 = 1500 RCU
      // Exhaust RCU on the same partition key the query will use
      // Each GetItem with ConsistentRead (default=true) costs 1 RCU
      for (let i = 0; i < 1500; i++) {
        await dispatch(queryStore, 'DynamoDB_20120810.GetItem', {
          TableName: 'QueryTable',
          Key: { pk: { S: 'query-pk' }, sk: { S: 'sk-000' } },
        }, queryManager);
      }

      // Now a query on the same partition key should fail due to exhausted RCU
      const result = await dispatch(queryStore, 'DynamoDB_20120810.Query', {
        TableName: 'QueryTable',
        KeyConditionExpression: 'pk = :pk',
        ExpressionAttributeValues: { ':pk': { S: 'query-pk' } },
      }, queryManager);
      expect(result.status).toBe(400);
      expect((result.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });

    it('Query returns ConsumedCapacity from operation when ReturnConsumedCapacity=TOTAL', async () => {
      const result = await dispatch(queryStore, 'DynamoDB_20120810.Query', {
        TableName: 'QueryTable',
        KeyConditionExpression: 'pk = :pk',
        ExpressionAttributeValues: { ':pk': { S: 'query-pk' } },
        ReturnConsumedCapacity: 'TOTAL',
      }, queryManager);

      expect(result.status).toBe(200);
      const body = result.body as any;
      expect(body.ConsumedCapacity).toBeDefined();
      expect(body.ConsumedCapacity.TableName).toBe('QueryTable');
      expect(body.ConsumedCapacity.ReadCapacityUnits).toBeGreaterThanOrEqual(1);
    });
  });

  describe('PAY_PER_REQUEST tables never reject', () => {
    let onDemandManager: CapacityManager;

    beforeEach(() => {
      onDemandManager = new CapacityManager({ nowFn: () => clock });
      onDemandManager.registerTable('TestTable', { billingMode: 'PAY_PER_REQUEST' });
    });

    it('GetItem never throttles in PAY_PER_REQUEST mode', async () => {
      // Put an item to read
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'ondemand-read' }, sk: { S: 'sort' }, data: { S: 'value' } },
      }, onDemandManager);

      // Read it many times - should never fail
      for (let i = 0; i < 2000; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.GetItem', {
          TableName: 'TestTable',
          Key: { pk: { S: 'ondemand-read' }, sk: { S: 'sort' } },
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });

    it('UpdateItem never throttles in PAY_PER_REQUEST mode', async () => {
      await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'ondemand-upd' }, sk: { S: 'sort' }, counter: { N: '0' } },
      }, onDemandManager);

      for (let i = 0; i < 2000; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.UpdateItem', {
          TableName: 'TestTable',
          Key: { pk: { S: 'ondemand-upd' }, sk: { S: 'sort' } },
          UpdateExpression: 'SET counter = counter + :inc',
          ExpressionAttributeValues: { ':inc': { N: '1' } },
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });

    it('DeleteItem never throttles in PAY_PER_REQUEST mode', async () => {
      for (let i = 0; i < 2000; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.DeleteItem', {
          TableName: 'TestTable',
          Key: { pk: { S: `del-${i}` }, sk: { S: 'sort' } },
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });

    it('Query never throttles in PAY_PER_REQUEST mode', async () => {
      // Seed some items
      for (let i = 0; i < 10; i++) {
        await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'ondemand-query' }, sk: { S: `sk-${i}` } },
        }, onDemandManager);
      }

      for (let i = 0; i < 500; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.Query', {
          TableName: 'TestTable',
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': { S: 'ondemand-query' } },
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });

    it('Scan never throttles in PAY_PER_REQUEST mode', async () => {
      for (let i = 0; i < 500; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.Scan', {
          TableName: 'TestTable',
        }, onDemandManager);
        expect(result.status).toBe(200);
      }
    });
  });

  describe('Burst capacity (300s accumulation)', () => {
    it('table starts with 300s of accumulated burst capacity per partition', async () => {
      // A single partition gets 5 WCU with 300s burst = 1500 WCU available
      // All writes use the same partition key to target one bucket
      let successes = 0;
      for (let i = 0; i < 1500; i++) {
        const result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'burst-pk' }, sk: { S: `sk-${i}` } },
        }, capacityManager);
        if (result.status === 200) successes++;
        else break;
      }
      expect(successes).toBe(1500);

      // 1501st write on the same partition should fail
      const failResult = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'burst-pk' }, sk: { S: 'overflow' } },
      }, capacityManager);
      expect(failResult.status).toBe(400);
      expect((failResult.body as any).__type).toBe('ProvisionedThroughputExceededException');
    });

    it('burst capacity accumulates over idle time', async () => {
      // Exhaust all burst capacity on a single partition
      for (let i = 0; i < 1500; i++) {
        await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'burst-pk' }, sk: { S: `sk-${i}` } },
        }, capacityManager);
      }

      // Confirm throttled
      let result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'burst-pk' }, sk: { S: 'check-throttled' } },
      }, capacityManager);
      expect(result.status).toBe(400);

      // Advance clock by 10 seconds (should accumulate 50 WCU = 10s * 5 WCU/s)
      clock += 10000;

      // Now we should be able to write 50 items (one WCU each) on same partition
      let successCount = 0;
      for (let i = 0; i < 50; i++) {
        result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
          TableName: 'TestTable',
          Item: { pk: { S: 'burst-pk' }, sk: { S: `refill-${i}` } },
        }, capacityManager);
        if (result.status === 200) successCount++;
        else break;
      }
      expect(successCount).toBe(50);

      // 51st should fail (bucket exhausted again)
      result = await dispatch(store, 'DynamoDB_20120810.PutItem', {
        TableName: 'TestTable',
        Item: { pk: { S: 'burst-pk' }, sk: { S: 'refill-overflow' } },
      }, capacityManager);
      expect(result.status).toBe(400);
    });
  });
});
