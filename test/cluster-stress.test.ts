import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';
import { query } from '../src/operations/query';

const NODES = ['node-0', 'node-1', 'node-2'];

async function makeCluster(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });
  await c.createTable({
    tableName: 'stress',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  return c;
}

async function makeClusterWithMultipleTablesAndGSIs(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });

  // Create 5 tables, each with GSIs
  for (let t = 0; t < 5; t++) {
    await c.createTable({
      tableName: `table-${t}`,
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      gsis: [
        {
          indexName: `gsi-category-${t}`,
          hashKey: { name: 'category', type: 'S' },
          sortKey: { name: 'createdAt', type: 'S' },
          projection: 'ALL',
        },
        {
          indexName: `gsi-status-${t}`,
          hashKey: { name: 'status', type: 'S' },
          projection: 'KEYS_ONLY',
        },
      ],
    });
  }

  return c;
}

describe('MultiNodeCluster - Stress Tests', () => {
  // ─── Concurrent Writes from Multiple Clients ──────────────────────────────

  describe('concurrent writes from multiple simulated clients', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('10 simulated clients each writing 100 items', async () => {
      const clientCount = 10;
      const itemsPerClient = 100;

      for (let client = 0; client < clientCount; client++) {
        for (let i = 0; i < itemsPerClient; i++) {
          await cluster.put('stress', {
            pk: { S: `client-${client}` },
            sk: { S: `item-${String(i).padStart(4, '0')}` },
            clientId: { N: String(client) },
            seq: { N: String(i) },
            payload: { S: `data-from-client-${client}-item-${i}` },
          });
        }
      }

      // Verify all items on all nodes
      for (const node of cluster.getLiveNodes()) {
        const total = node.store.scan('stress').length;
        expect(total).toBe(clientCount * itemsPerClient); // 1000 items
      }

      // Spot check per-client data
      for (const node of cluster.getLiveNodes()) {
        for (let client = 0; client < clientCount; client++) {
          const item = node.store.get('stress', {
            pk: { S: `client-${client}` },
            sk: { S: 'item-0050' },
          });
          expect(item).toBeDefined();
          expect(item!.clientId).toEqual({ N: String(client) });
          expect(item!.seq).toEqual({ N: '50' });
        }
      }
    });

    it('50 clients writing to same partition key (hot partition)', async () => {
      const clientCount = 50;

      for (let client = 0; client < clientCount; client++) {
        await cluster.put('stress', {
          pk: { S: 'hot-partition' },
          sk: { S: `client-${String(client).padStart(3, '0')}` },
          data: { S: `client-${client}-payload` },
        });
      }

      // All 50 items with same pk
      for (const node of cluster.getLiveNodes()) {
        const items = node.store.queryByHashKey('stress', 'pk', { S: 'hot-partition' });
        expect(items).toHaveLength(50);
      }
    });

    it('interleaved writes from clients to different keys', async () => {
      // Simulate interleaved access pattern
      const operations = 2000;

      for (let op = 0; op < operations; op++) {
        const client = op % 8;
        const key = Math.floor(op / 8);
        await cluster.put('stress', {
          pk: { S: `interleave-${key}` },
          sk: { S: `client-${client}` },
          op: { N: String(op) },
          ts: { N: String(Date.now()) },
        });
      }

      // All nodes should have same count
      const counts = cluster.getLiveNodes().map(n => n.store.scan('stress').length);
      expect(counts[0]).toBe(counts[1]);
      expect(counts[1]).toBe(counts[2]);
      expect(counts[0]).toBe(operations);
    });
  });

  // ─── Mix of Reads and Writes During Replication ────────────────────────────

  describe('reads and writes during replication', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('reads return data immediately after write (synchronous replication)', async () => {
      for (let i = 0; i < 500; i++) {
        await cluster.put('stress', {
          pk: { S: `read-after-write-${i}` },
          sk: { S: 'v' },
          val: { N: String(i) },
        });

        // Immediately read (should be available on all nodes)
        const result = await cluster.get(
          'stress',
          { pk: { S: `read-after-write-${i}` }, sk: { S: 'v' } },
          true,
        );
        expect(result).toBeDefined();
        expect(result!.val).toEqual({ N: String(i) });
      }
    });

    it('eventual reads after writes always find the data', async () => {
      // Write 1000 items
      for (let i = 0; i < 1000; i++) {
        await cluster.put('stress', {
          pk: { S: `eventual-${i}` },
          sk: { S: 'v' },
          val: { N: String(i) },
        });
      }

      // Read all 1000 with eventual consistency (random node)
      for (let i = 0; i < 1000; i++) {
        const result = await cluster.get(
          'stress',
          { pk: { S: `eventual-${i}` }, sk: { S: 'v' } },
          false,
        );
        expect(result).toBeDefined();
        expect(result!.val).toEqual({ N: String(i) });
      }
    });

    it('overwrite + immediate read returns latest value', async () => {
      // Write initial
      await cluster.put('stress', { pk: { S: 'ow' }, sk: { S: 'v' }, version: { N: '1' } });

      for (let version = 2; version <= 100; version++) {
        await cluster.put('stress', { pk: { S: 'ow' }, sk: { S: 'v' }, version: { N: String(version) } });

        const item = await cluster.get('stress', { pk: { S: 'ow' }, sk: { S: 'v' } }, true);
        expect(item!.version).toEqual({ N: String(version) });
      }
    });

    it('read-write pattern with failover mid-stream', async () => {
      // Write phase 1
      for (let i = 0; i < 200; i++) {
        await cluster.put('stress', { pk: { S: `rw-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      // Read all, then kill leader
      for (let i = 0; i < 200; i++) {
        const item = await cluster.get('stress', { pk: { S: `rw-${i}` }, sk: { S: 'v' } }, true);
        expect(item).toBeDefined();
      }

      cluster.killNode('node-0');

      // Write phase 2
      for (let i = 200; i < 400; i++) {
        await cluster.put('stress', { pk: { S: `rw-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      // Read all from new leader
      for (let i = 0; i < 400; i++) {
        const item = await cluster.get('stress', { pk: { S: `rw-${i}` }, sk: { S: 'v' } }, true);
        expect(item).toBeDefined();
        expect(item!.v).toEqual({ N: String(i) });
      }
    });
  });

  // ─── Large Items (Close to 400KB Limit) ────────────────────────────────────

  describe('large items replicating', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('item close to 400KB replicates to all nodes', async () => {
      // Generate a ~350KB string payload
      const largePayload = 'x'.repeat(350 * 1024);

      await cluster.put('stress', {
        pk: { S: 'large-item' },
        sk: { S: 'v' },
        payload: { S: largePayload },
      });

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('stress', { pk: { S: 'large-item' }, sk: { S: 'v' } });
        expect(item).toBeDefined();
        expect((item!.payload as { S: string }).S.length).toBe(350 * 1024);
      }
    });

    it('multiple large items replicate without corruption', async () => {
      const count = 10;
      for (let i = 0; i < count; i++) {
        const payload = `item-${i}-${'y'.repeat(50 * 1024)}`; // ~50KB each
        await cluster.put('stress', {
          pk: { S: `large-${i}` },
          sk: { S: 'v' },
          data: { S: payload },
        });
      }

      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < count; i++) {
          const item = node.store.get('stress', { pk: { S: `large-${i}` }, sk: { S: 'v' } });
          expect(item).toBeDefined();
          expect((item!.data as { S: string }).S.startsWith(`item-${i}-`)).toBe(true);
          expect((item!.data as { S: string }).S.length).toBeGreaterThan(50 * 1024);
        }
      }
    });

    it('large item with complex nested structure replicates', async () => {
      // Build a deeply nested structure close to size limit
      const nestedList: any[] = [];
      for (let i = 0; i < 100; i++) {
        nestedList.push({
          M: {
            id: { N: String(i) },
            name: { S: `entry-${i}-${'z'.repeat(2000)}` },
            tags: { SS: [`tag-${i}`, `category-${i}`, 'common'] },
          },
        });
      }

      await cluster.put('stress', {
        pk: { S: 'complex-large' },
        sk: { S: 'v' },
        entries: { L: nestedList },
      });

      for (const node of cluster.getLiveNodes()) {
        const item = node.store.get('stress', { pk: { S: 'complex-large' }, sk: { S: 'v' } });
        expect(item).toBeDefined();
        const list = (item!.entries as { L: any[] }).L;
        expect(list).toHaveLength(100);
        expect(list[50].M.id).toEqual({ N: '50' });
      }
    });

    it('large items survive failover', async () => {
      const payload = 'A'.repeat(300 * 1024); // 300KB
      await cluster.put('stress', {
        pk: { S: 'large-failover' },
        sk: { S: 'v' },
        data: { S: payload },
      });

      cluster.killNode('node-0');

      const item = await cluster.get('stress', { pk: { S: 'large-failover' }, sk: { S: 'v' } }, true);
      expect(item).toBeDefined();
      expect((item!.data as { S: string }).S.length).toBe(300 * 1024);
    });
  });

  // ─── Many Tables with GSIs Replicating Simultaneously ─────────────────────

  describe('many tables with GSIs replicating simultaneously', () => {
    it('5 tables x 2 GSIs: writes to all tables replicate', async () => {
      const cluster = await makeClusterWithMultipleTablesAndGSIs();

      // Write 100 items per table
      for (let t = 0; t < 5; t++) {
        for (let i = 0; i < 100; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: `cat-${i % 5}` },
            createdAt: { S: `2024-01-${String(i % 28 + 1).padStart(2, '0')}` },
            status: { S: i % 3 === 0 ? 'ACTIVE' : 'INACTIVE' },
            data: { S: `table-${t}-item-${i}` },
          });
        }
      }

      // Verify base table data on all nodes
      for (const node of cluster.getLiveNodes()) {
        for (let t = 0; t < 5; t++) {
          const scanResult = node.store.scan(`table-${t}`);
          expect(scanResult).toHaveLength(100);
        }
      }
    });

    it('GSI queries return consistent results across all nodes', async () => {
      const cluster = await makeClusterWithMultipleTablesAndGSIs();

      // Write items with category distribution
      for (let t = 0; t < 5; t++) {
        for (let i = 0; i < 50; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: `cat-A` },
            createdAt: { S: `2024-03-${String(i % 28 + 1).padStart(2, '0')}` },
            status: { S: 'ACTIVE' },
          });
        }
      }

      // Query GSI on each node for each table
      for (const node of cluster.getLiveNodes()) {
        for (let t = 0; t < 5; t++) {
          const results = await query(node.store, {
            tableName: `table-${t}`,
            indexName: `gsi-category-${t}`,
            keyConditionExpression: 'category = :cat',
            expressionAttributeValues: { ':cat': { S: 'cat-A' } },
          });
          expect(results.items).toHaveLength(50);
        }
      }
    });

    it('GSI updates across multiple tables after replication', async () => {
      const cluster = await makeClusterWithMultipleTablesAndGSIs();

      // Write initial items
      for (let t = 0; t < 5; t++) {
        for (let i = 0; i < 20; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: 'original' },
            createdAt: { S: '2024-01-01' },
            status: { S: 'PENDING' },
          });
        }
      }

      // Update status on all items (triggers GSI update)
      for (let t = 0; t < 5; t++) {
        for (let i = 0; i < 20; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: 'original' },
            createdAt: { S: '2024-01-01' },
            status: { S: 'COMPLETED' },
          });
        }
      }

      // Verify status GSI on all nodes
      for (const node of cluster.getLiveNodes()) {
        for (let t = 0; t < 5; t++) {
          const pending = await query(node.store, {
            tableName: `table-${t}`,
            indexName: `gsi-status-${t}`,
            keyConditionExpression: '#s = :st',
            expressionAttributeNames: { '#s': 'status' },
            expressionAttributeValues: { ':st': { S: 'PENDING' } },
          });
          expect(pending.items).toHaveLength(0);

          const completed = await query(node.store, {
            tableName: `table-${t}`,
            indexName: `gsi-status-${t}`,
            keyConditionExpression: '#s = :st',
            expressionAttributeNames: { '#s': 'status' },
            expressionAttributeValues: { ':st': { S: 'COMPLETED' } },
          });
          expect(completed.items).toHaveLength(20);
        }
      }
    });

    it('mixed writes to many tables during failover', async () => {
      const cluster = await makeClusterWithMultipleTablesAndGSIs();

      // Write some data
      for (let t = 0; t < 5; t++) {
        for (let i = 0; i < 30; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: `cat-${t}` },
            createdAt: { S: '2024-05-01' },
            status: { S: 'ACTIVE' },
            data: { S: `pre-failover-${t}-${i}` },
          });
        }
      }

      // Kill leader
      cluster.killNode('node-0');

      // Write more after failover
      for (let t = 0; t < 5; t++) {
        for (let i = 30; i < 60; i++) {
          await cluster.put(`table-${t}`, {
            pk: { S: `pk-${i}` },
            sk: { S: `sk-${i}` },
            category: { S: `cat-${t}` },
            createdAt: { S: '2024-05-02' },
            status: { S: 'ACTIVE' },
            data: { S: `post-failover-${t}-${i}` },
          });
        }
      }

      // All data present on surviving nodes
      for (const node of cluster.getLiveNodes()) {
        for (let t = 0; t < 5; t++) {
          const scanResult = node.store.scan(`table-${t}`);
          expect(scanResult).toHaveLength(60);
        }
      }
    });
  });

  // ─── Stress: High Volume with Churn ────────────────────────────────────────

  describe('high volume with node churn', () => {
    it('5000 writes with periodic node kills and revives', async () => {
      const cluster = new MultiNodeCluster({ nodes: ['n0', 'n1', 'n2', 'n3', 'n4'] });
      await cluster.createTable({
        tableName: 'churn',
        hashKey: { name: 'pk', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
      });

      const writtenKeys: Array<{ pk: string; sk: string }> = [];

      for (let i = 0; i < 5000; i++) {
        const pk = `pk-${i % 100}`;
        const sk = `sk-${i}`;
        await cluster.put('churn', { pk: { S: pk }, sk: { S: sk }, i: { N: String(i) } });
        writtenKeys.push({ pk, sk });

        // Churn: kill/revive follower nodes periodically
        if (i === 1000) cluster.killNode('n4');
        if (i === 2000) await cluster.reviveNode('n4');
        if (i === 2500) cluster.killNode('n3');
        if (i === 3500) await cluster.reviveNode('n3');
        if (i === 4000) cluster.killNode('n2');
        if (i === 4500) await cluster.reviveNode('n2');
      }

      // All nodes should have the latest state after final revive
      // Note: items from when a node was dead will only be there if revived later
      const leader = cluster.leaderNode;
      const leaderCount = leader.store.scan('churn').length;
      expect(leaderCount).toBe(5000);

      // Revived nodes have full state (reviveNode does full sync from leader)
      for (const nodeId of ['n2', 'n3', 'n4']) {
        const node = cluster.getNode(nodeId)!;
        expect(node.store.scan('churn').length).toBe(5000);
      }
    });

    it('2000 unique keys with random overwrites under churn', async () => {
      const cluster = new MultiNodeCluster({ nodes: ['n0', 'n1', 'n2'] });
      await cluster.createTable({
        tableName: 'ow-stress',
        hashKey: { name: 'pk', type: 'S' },
      });

      const latestVersions: Record<string, number> = {};

      for (let op = 0; op < 5000; op++) {
        const keyIndex = op % 2000;
        const pk = `key-${keyIndex}`;
        const version = (latestVersions[pk] ?? 0) + 1;
        latestVersions[pk] = version;

        await cluster.put('ow-stress', {
          pk: { S: pk },
          version: { N: String(version) },
        });

        // Kill/revive
        if (op === 1500) cluster.killNode('n2');
        if (op === 3000) await cluster.reviveNode('n2');
      }

      // Verify final versions on leader
      for (const [pk, expectedVersion] of Object.entries(latestVersions)) {
        const item = cluster.leaderNode.store.get('ow-stress', { pk: { S: pk } });
        expect(item).toBeDefined();
        expect(item!.version).toEqual({ N: String(expectedVersion) });
      }

      // After revive, node-2 should match
      const n2 = cluster.getNode('n2')!;
      for (const [pk, expectedVersion] of Object.entries(latestVersions)) {
        const item = n2.store.get('ow-stress', { pk: { S: pk } });
        expect(item).toBeDefined();
        expect(item!.version).toEqual({ N: String(expectedVersion) });
      }
    });
  });
});
