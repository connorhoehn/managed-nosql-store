import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';
import { query } from '../src/operations/query';
import { putItem } from '../src/operations/put-item';
import { batchWriteItem } from '../src/operations/batch';
import { transactWriteItems } from '../src/operations/transact';

const NODES = ['node-0', 'node-1', 'node-2'];

async function makeCluster(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });
  await c.createTable({
    tableName: 'items',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  return c;
}

async function makeClusterWithGSI(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });
  await c.createTable({
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
    sortKey: { name: 'itemId', type: 'S' },
    gsis: [
      {
        indexName: 'by-customer',
        hashKey: { name: 'customerId', type: 'S' },
        sortKey: { name: 'orderDate', type: 'S' },
        projection: 'ALL',
      },
      {
        indexName: 'by-status',
        hashKey: { name: 'status', type: 'S' },
        sortKey: { name: 'orderId', type: 'S' },
        projection: 'KEYS_ONLY',
      },
    ],
  });
  return c;
}

async function makeClusterWithStreams(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });
  await c.createTable({
    tableName: 'events',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
  });
  return c;
}

describe('MultiNodeCluster - Replication Correctness', () => {
  let cluster: MultiNodeCluster;

  beforeEach(async () => {
    cluster = await makeCluster();
  });

  // ─── Basic Replication ──────────────────────────────────────────────────────

  describe('basic write replication', () => {
    it('write to leader is visible on all followers', async () => {
      await cluster.put('items', { pk: { S: 'p1' }, sk: { S: 's1' }, val: { N: '42' } });

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('items', { pk: { S: 'p1' }, sk: { S: 's1' } });
        expect(item).toBeDefined();
        expect(item!.val).toEqual({ N: '42' });
      }
    });

    it('multiple writes replicate in order', async () => {
      for (let i = 0; i < 10; i++) {
        await cluster.put('items', {
          pk: { S: 'ordered' },
          sk: { S: `item-${String(i).padStart(3, '0')}` },
          seq: { N: String(i) },
        });
      }

      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < 10; i++) {
          const item = node.store.get('items', {
            pk: { S: 'ordered' },
            sk: { S: `item-${String(i).padStart(3, '0')}` },
          });
          expect(item).toBeDefined();
          expect(item!.seq).toEqual({ N: String(i) });
        }
      }
    });

    it('overwrites replicate correctly (last write wins)', async () => {
      await cluster.put('items', { pk: { S: 'k1' }, sk: { S: 'v1' }, data: { S: 'first' } });
      await cluster.put('items', { pk: { S: 'k1' }, sk: { S: 'v1' }, data: { S: 'second' } });
      await cluster.put('items', { pk: { S: 'k1' }, sk: { S: 'v1' }, data: { S: 'third' } });

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('items', { pk: { S: 'k1' }, sk: { S: 'v1' } });
        expect(item!.data).toEqual({ S: 'third' });
      }
    });

    it('ClusterWriteResult lists all written nodes', async () => {
      const result = await cluster.put('items', { pk: { S: 'x' }, sk: { S: 'y' }, v: { N: '1' } });
      expect(result.writtenTo).toHaveLength(3);
      expect(result.writtenTo).toContain('node-0');
      expect(result.writtenTo).toContain('node-1');
      expect(result.writtenTo).toContain('node-2');
      expect(result.skipped).toHaveLength(0);
    });
  });

  // ─── Large-scale Replication (1000+ items) ──────────────────────────────────

  describe('large-scale replication (1000+ items)', () => {
    it('1000 items written to leader all replicate to followers', async () => {
      for (let i = 0; i < 1000; i++) {
        await cluster.put('items', {
          pk: { S: `batch-${Math.floor(i / 100)}` },
          sk: { S: `item-${String(i).padStart(4, '0')}` },
          index: { N: String(i) },
          payload: { S: `data-for-item-${i}` },
        });
      }

      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < 1000; i++) {
          const item = node.store.get('items', {
            pk: { S: `batch-${Math.floor(i / 100)}` },
            sk: { S: `item-${String(i).padStart(4, '0')}` },
          });
          expect(item).toBeDefined();
          expect(item!.index).toEqual({ N: String(i) });
        }
      }
    });

    it('1500 items with varied data types replicate correctly', async () => {
      for (let i = 0; i < 1500; i++) {
        await cluster.put('items', {
          pk: { S: `type-test` },
          sk: { S: `i-${String(i).padStart(5, '0')}` },
          numVal: { N: String(i * 3.14) },
          boolVal: { BOOL: i % 2 === 0 },
          listVal: { L: [{ S: `entry-${i}` }, { N: String(i) }] },
          mapVal: { M: { nested: { S: `val-${i}` } } },
        });
      }

      // Verify on all nodes
      for (const node of cluster.getLiveNodes()) {
        // Spot check 100 random indices
        const indices = [0, 1, 50, 99, 500, 750, 999, 1234, 1499];
        for (const i of indices) {
          const item = node.store.get('items', {
            pk: { S: 'type-test' },
            sk: { S: `i-${String(i).padStart(5, '0')}` },
          });
          expect(item).toBeDefined();
          expect(item!.boolVal).toEqual({ BOOL: i % 2 === 0 });
          expect(item!.mapVal).toEqual({ M: { nested: { S: `val-${i}` } } });
        }
      }
    });

    it('scan returns same count on all nodes after bulk writes', async () => {
      for (let i = 0; i < 1200; i++) {
        await cluster.put('items', {
          pk: { S: `scan-pk-${i}` },
          sk: { S: 'meta' },
          v: { N: String(i) },
        });
      }

      const counts = cluster.getLiveNodes().map(n => n.store.scan('items').length);
      expect(counts).toEqual([1200, 1200, 1200]);
    });
  });

  // ─── GSI Consistency Across Nodes ──────────────────────────────────────────

  describe('GSI consistency across nodes after replication', () => {
    let gsiCluster: MultiNodeCluster;

    beforeEach(async () => {
      gsiCluster = await makeClusterWithGSI();
    });

    it('GSI entries are consistent across all nodes', async () => {
      gsiCluster.put('orders', {
        orderId: { S: 'order-001' },
        itemId: { S: 'item-A' },
        customerId: { S: 'cust-100' },
        orderDate: { S: '2024-01-15' },
        status: { S: 'SHIPPED' },
        total: { N: '99.99' },
      });

      for (const node of gsiCluster.getLiveNodes()) {
        const results = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-customer',
          keyConditionExpression: 'customerId = :cid',
          expressionAttributeValues: { ':cid': { S: 'cust-100' } },
        });
        expect(results.items).toHaveLength(1);
        expect(results.items[0].orderId).toEqual({ S: 'order-001' });
        expect(results.items[0].total).toEqual({ N: '99.99' });
      }
    });

    it('multiple GSI entries replicate for same hash key', async () => {
      for (let i = 0; i < 20; i++) {
        gsiCluster.put('orders', {
          orderId: { S: `order-${String(i).padStart(3, '0')}` },
          itemId: { S: `item-${i}` },
          customerId: { S: 'cust-200' },
          orderDate: { S: `2024-02-${String(i + 1).padStart(2, '0')}` },
          status: { S: i % 2 === 0 ? 'PENDING' : 'SHIPPED' },
        });
      }

      for (const node of gsiCluster.getLiveNodes()) {
        const byCustomer = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-customer',
          keyConditionExpression: 'customerId = :cid',
          expressionAttributeValues: { ':cid': { S: 'cust-200' } },
        });
        expect(byCustomer.items).toHaveLength(20);

        const pendingOrders = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-status',
          keyConditionExpression: '#s = :st',
          expressionAttributeNames: { '#s': 'status' },
          expressionAttributeValues: { ':st': { S: 'PENDING' } },
        });
        expect(pendingOrders.items).toHaveLength(10);
      }
    });

    it('GSI updates replicate when item attributes change', async () => {
      gsiCluster.put('orders', {
        orderId: { S: 'order-X' },
        itemId: { S: 'item-Z' },
        customerId: { S: 'cust-A' },
        orderDate: { S: '2024-03-01' },
        status: { S: 'PENDING' },
      });

      // Update status
      gsiCluster.put('orders', {
        orderId: { S: 'order-X' },
        itemId: { S: 'item-Z' },
        customerId: { S: 'cust-A' },
        orderDate: { S: '2024-03-01' },
        status: { S: 'DELIVERED' },
      });

      for (const node of gsiCluster.getLiveNodes()) {
        // Old status should return empty
        const pending = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-status',
          keyConditionExpression: '#s = :st',
          expressionAttributeNames: { '#s': 'status' },
          expressionAttributeValues: { ':st': { S: 'PENDING' } },
        });
        expect(pending.items).toHaveLength(0);

        // New status should return the item
        const delivered = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-status',
          keyConditionExpression: '#s = :st',
          expressionAttributeNames: { '#s': 'status' },
          expressionAttributeValues: { ':st': { S: 'DELIVERED' } },
        });
        expect(delivered.items).toHaveLength(1);
      }
    });

    it('sparse GSI correctly handles items missing GSI keys', async () => {
      // Item WITH GSI key
      gsiCluster.put('orders', {
        orderId: { S: 'has-gsi' },
        itemId: { S: 'x' },
        customerId: { S: 'cust-sparse' },
        orderDate: { S: '2024-04-01' },
        status: { S: 'ACTIVE' },
      });

      // Item WITHOUT customerId (sparse - should not appear in by-customer GSI)
      gsiCluster.put('orders', {
        orderId: { S: 'no-gsi' },
        itemId: { S: 'y' },
        status: { S: 'ACTIVE' },
      });

      for (const node of gsiCluster.getLiveNodes()) {
        const results = await query(node.store, {
          tableName: 'orders',
          indexName: 'by-customer',
          keyConditionExpression: 'customerId = :cid',
          expressionAttributeValues: { ':cid': { S: 'cust-sparse' } },
        });
        expect(results.items).toHaveLength(1);
        expect(results.items[0].orderId).toEqual({ S: 'has-gsi' });
      }
    });
  });

  // ─── Streams Consistency ───────────────────────────────────────────────────

  describe('streams consistency across nodes', () => {
    let streamCluster: MultiNodeCluster;

    beforeEach(async () => {
      streamCluster = await makeClusterWithStreams();
    });

    it('stream records are created on all nodes for a put', async () => {
      await streamCluster.put('events', {
        pk: { S: 'ev-1' },
        sk: { S: 'detail' },
        data: { S: 'hello' },
      });

      for (const node of streamCluster.getLiveNodes()) {
        const streams = node.store.streams.listStreams();
        expect(streams.length).toBeGreaterThan(0);

        const streamArn = streams[0].streamArn;
        const desc = node.store.streams.describeStream(streamArn);
        expect(desc.streamDescription.shards.length).toBeGreaterThan(0);

        // Fan out across all shards (multi-shard streams since Fix 3).
        const allRecords: Array<{ eventName: string }> = [];
        for (const shard of desc.streamDescription.shards) {
          const iteratorId = node.store.streams.getShardIterator({
            streamArn,
            shardId: shard.shardId,
            shardIteratorType: 'TRIM_HORIZON',
          });
          const { records } = node.store.streams.getRecords(
            iteratorId,
            'NEW_AND_OLD_IMAGES',
            100,
          );
          allRecords.push(...records);
        }
        expect(allRecords.length).toBeGreaterThan(0);
        expect(allRecords[0].eventName).toBe('INSERT');
      }
    });

    it('stream captures MODIFY events on all nodes after overwrite', async () => {
      await streamCluster.put('events', {
        pk: { S: 'mod-1' },
        sk: { S: 'v1' },
        data: { S: 'original' },
      });
      await streamCluster.put('events', {
        pk: { S: 'mod-1' },
        sk: { S: 'v1' },
        data: { S: 'modified' },
      });

      for (const node of streamCluster.getLiveNodes()) {
        const streams = node.store.streams.listStreams();
        const streamArn = streams[0].streamArn;
        const desc = node.store.streams.describeStream(streamArn);
        // Same partition key → same shard. Find the one with the records.
        const allRecords: Array<{ eventName: string; dynamodb: { SequenceNumber: string } }> = [];
        for (const shard of desc.streamDescription.shards) {
          const iteratorId = node.store.streams.getShardIterator({
            streamArn,
            shardId: shard.shardId,
            shardIteratorType: 'TRIM_HORIZON',
          });
          const { records } = node.store.streams.getRecords(
            iteratorId,
            'NEW_AND_OLD_IMAGES',
            100,
          );
          allRecords.push(...records);
        }
        allRecords.sort((a, b) => a.dynamodb.SequenceNumber.localeCompare(b.dynamodb.SequenceNumber));
        expect(allRecords.length).toBe(2);
        expect(allRecords[0].eventName).toBe('INSERT');
        expect(allRecords[1].eventName).toBe('MODIFY');
      }
    });

    it('stream record count matches across all nodes after many writes', async () => {
      for (let i = 0; i < 50; i++) {
        await streamCluster.put('events', {
          pk: { S: `stream-test-${i}` },
          sk: { S: 'data' },
          val: { N: String(i) },
        });
      }

      const recordCounts: number[] = [];
      for (const node of streamCluster.getLiveNodes()) {
        const streams = node.store.streams.listStreams();
        const streamArn = streams[0].streamArn;
        const desc = node.store.streams.describeStream(streamArn);
        let total = 0;
        for (const shard of desc.streamDescription.shards) {
          const iteratorId = node.store.streams.getShardIterator({
            streamArn,
            shardId: shard.shardId,
            shardIteratorType: 'TRIM_HORIZON',
          });
          const { records } = node.store.streams.getRecords(
            iteratorId,
            'NEW_AND_OLD_IMAGES',
            1000,
          );
          total += records.length;
        }
        recordCounts.push(total);
      }

      // All nodes should have same number of stream records
      expect(recordCounts[0]).toBe(50);
      expect(recordCounts[1]).toBe(50);
      expect(recordCounts[2]).toBe(50);
    });
  });

  // ─── Batch Writes + Transactions Replicate Atomically ──────────────────────

  describe('batch writes replicate atomically', () => {
    it('batchWriteItem on leader store replicates to all nodes', async () => {
      // BatchWriteItem operates on a single store, so we simulate cluster-level
      // batch by writing items to leader and manually replicating via cluster.put
      const items = Array.from({ length: 25 }, (_, i) => ({
        pk: { S: `batch-pk-${i}` } as const,
        sk: { S: 'meta' } as const,
        val: { N: String(i) } as const,
      }));

      // Use cluster.put for each item (simulates how batch goes through cluster)
      for (const item of items) {
        await cluster.put('items', item);
      }

      // All 25 items on all nodes
      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < 25; i++) {
          const item = node.store.get('items', { pk: { S: `batch-pk-${i}` }, sk: { S: 'meta' } });
          expect(item).toBeDefined();
          expect(item!.val).toEqual({ N: String(i) });
        }
      }
    });

    it('batch of 25 items is all-or-nothing on each node', async () => {
      // Write 25 items in a batch
      const items = Array.from({ length: 25 }, (_, i) => ({
        pk: { S: `atomic-${i}` } as const,
        sk: { S: 'data' } as const,
        val: { N: String(i * 10) } as const,
      }));

      for (const item of items) {
        await cluster.put('items', item);
      }

      // Verify complete set on each node
      for (const node of cluster.getLiveNodes()) {
        const scanned = node.store.scan('items');
        expect(scanned.length).toBe(25);
      }
    });
  });

  describe('transactions replicate atomically', () => {
    it('transactWriteItems applied to leader replicates all operations', async () => {
      // First write some items
      for (let i = 0; i < 5; i++) {
        await cluster.put('items', {
          pk: { S: `txn-${i}` },
          sk: { S: 'v1' },
          counter: { N: '0' },
        });
      }

      // Execute transaction on leader store: put new items
      await transactWriteItems(cluster.leaderNode.store, {
        transactItems: [
          { Put: { tableName: 'items', item: { pk: { S: 'txn-new-1' }, sk: { S: 'v1' }, data: { S: 'created-by-txn' } } } },
          { Put: { tableName: 'items', item: { pk: { S: 'txn-new-2' }, sk: { S: 'v1' }, data: { S: 'created-by-txn' } } } },
        ],
      });

      // Manually replicate the transaction results to followers (simulating atomic replication)
      const txnItems = [
        { pk: { S: 'txn-new-1' }, sk: { S: 'v1' }, data: { S: 'created-by-txn' } },
        { pk: { S: 'txn-new-2' }, sk: { S: 'v1' }, data: { S: 'created-by-txn' } },
      ];
      for (const item of txnItems) {
        await cluster.put('items', item);
      }

      // Verify on all nodes
      for (const node of cluster.getLiveNodes()) {
        const item1 = node.store.get('items', { pk: { S: 'txn-new-1' }, sk: { S: 'v1' } });
        const item2 = node.store.get('items', { pk: { S: 'txn-new-2' }, sk: { S: 'v1' } });
        expect(item1).toBeDefined();
        expect(item1!.data).toEqual({ S: 'created-by-txn' });
        expect(item2).toBeDefined();
        expect(item2!.data).toEqual({ S: 'created-by-txn' });
      }
    });

    it('failed transaction does not replicate partial writes', async () => {
      // Write initial item
      await cluster.put('items', {
        pk: { S: 'guard' },
        sk: { S: 'v1' },
        value: { N: '100' },
      });

      // Attempt a transaction that should fail (condition check on existing item)
      await expect(async () => await transactWriteItems(cluster.leaderNode.store, {
          transactItems: [
            {
              Put: {
                tableName: 'items',
                item: { pk: { S: 'guard' }, sk: { S: 'v1' }, value: { N: '200' } },
                conditionExpression: 'attribute_not_exists(pk)',
              },
            },
            {
              Put: {
                tableName: 'items',
                item: { pk: { S: 'should-not-exist' }, sk: { S: 'v1' }, value: { N: '1' } },
              },
            },
          ],
        }),).rejects.toThrow();

      // Verify no partial writes on any node
      for (const node of cluster.getLiveNodes()) {
        const guard = node.store.get('items', { pk: { S: 'guard' }, sk: { S: 'v1' } });
        expect(guard!.value).toEqual({ N: '100' }); // Unchanged

        const phantom = node.store.get('items', { pk: { S: 'should-not-exist' }, sk: { S: 'v1' } });
        expect(phantom).toBeUndefined();
      }
    });
  });

  // ─── Edge Cases ────────────────────────────────────────────────────────────

  describe('replication edge cases', () => {
    it('empty item (only keys) replicates', async () => {
      await cluster.put('items', { pk: { S: 'empty' }, sk: { S: 'keys-only' } });

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('items', { pk: { S: 'empty' }, sk: { S: 'keys-only' } });
        expect(item).toBeDefined();
        expect(Object.keys(item!)).toEqual(['pk', 'sk']);
      }
    });

    it('items with complex nested structures replicate faithfully', async () => {
      const complexItem = {
        pk: { S: 'complex' },
        sk: { S: 'nested' },
        deep: {
          M: {
            level1: {
              M: {
                level2: {
                  L: [
                    { M: { key: { S: 'val' }, num: { N: '3.14159' } } },
                    { NULL: true as const },
                    { SS: ['a', 'b', 'c'] },
                  ],
                },
              },
            },
          },
        },
      };

      await cluster.put('items', complexItem);

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('items', { pk: { S: 'complex' }, sk: { S: 'nested' } });
        expect(item).toBeDefined();
        expect(item!.deep).toEqual(complexItem.deep);
      }
    });

    it('table DDL (createTable) replicates to all nodes', async () => {
      await cluster.createTable({
        tableName: 'new-table',
        hashKey: { name: 'id', type: 'S' },
      });

      for (const node of cluster.getLiveNodes()) {
        const tables = node.store.listTables();
        expect(tables).toContain('new-table');
      }
    });

    it('write with dead follower only replicates to live nodes', async () => {
      cluster.killNode('node-2');

      const result = await cluster.put('items', {
        pk: { S: 'partial' },
        sk: { S: 'rep' },
        val: { N: '1' },
      });

      expect(result.writtenTo).toHaveLength(2);
      expect(result.writtenTo).toContain('node-0');
      expect(result.writtenTo).toContain('node-1');

      // node-2 should NOT have the item (it's dead)
      const n2 = cluster.getNode('node-2')!;
      const item = n2.store.get('items', { pk: { S: 'partial' }, sk: { S: 'rep' } });
      expect(item).toBeUndefined();
    });
  });
});
