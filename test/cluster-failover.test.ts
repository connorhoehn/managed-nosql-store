import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';

const NODES = ['node-0', 'node-1', 'node-2', 'node-3', 'node-4'];

async function makeCluster(nodes: string[] = NODES.slice(0, 3)): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes });
  await c.createTable({
    tableName: 'data',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  return c;
}

async function make5NodeCluster(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: NODES });
  await c.createTable({
    tableName: 'data',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  return c;
}

describe('MultiNodeCluster - Leader Failover', () => {
  // ─── Kill/Stop Leader, Verify New Leader Elected ───────────────────────────

  describe('kill leader and verify new leader election', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('killing the leader elects a new leader', async () => {
      const originalLeader = cluster.leaderId;
      expect(originalLeader).toBe('node-0');

      cluster.killNode('node-0');

      expect(cluster.leaderId).not.toBe(originalLeader);
      expect(cluster.leaderId).toBe('node-1');
    });

    it('new leader is the lowest-index live node', async () => {
      cluster.killNode('node-0');
      expect(cluster.leaderId).toBe('node-1');

      cluster.killNode('node-1');
      expect(cluster.leaderId).toBe('node-2');
    });

    it('election happens within 5ms (in-process)', async () => {
      const start = Date.now();
      cluster.killNode('node-0');
      const elapsed = Date.now() - start;

      expect(elapsed).toBeLessThan(5);
      expect(cluster.leaderId).toBe('node-1');
    });

    it('election count increments on each leader change', async () => {
      const initial = cluster.electionCount();
      cluster.killNode('node-0');
      expect(cluster.electionCount()).toBe(initial + 1);

      cluster.killNode('node-1');
      expect(cluster.electionCount()).toBe(initial + 2);
    });

    it('becameLeaderAt timestamp is set on the new leader', async () => {
      const before = Date.now();
      cluster.killNode('node-0');
      const after = Date.now();

      const newLeader = cluster.getNode('node-1')!;
      expect(newLeader.becameLeaderAt).toBeDefined();
      expect(newLeader.becameLeaderAt!).toBeGreaterThanOrEqual(before);
      expect(newLeader.becameLeaderAt!).toBeLessThanOrEqual(after);
    });

    it('5-node cluster: leader kill leaves 4 live nodes', async () => {
      const c5 = await make5NodeCluster();
      c5.killNode('node-0');
      expect(c5.getLiveNodes()).toHaveLength(4);
      expect(c5.leaderId).toBe('node-1');
    });

    it('killing a non-leader node does not trigger election', async () => {
      const electionsBefore = cluster.electionCount();
      cluster.killNode('node-2');
      expect(cluster.electionCount()).toBe(electionsBefore);
      expect(cluster.leaderId).toBe('node-0');
    });
  });

  // ─── Writes to New Leader Replicate to Remaining Followers ─────────────────

  describe('writes to new leader replicate to remaining followers', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('write after failover replicates to surviving nodes', async () => {
      cluster.killNode('node-0');

      await cluster.put('data', { pk: { S: 'post-failover' }, sk: { S: 'a' }, v: { N: '1' } });

      const liveNodes = cluster.getLiveNodes();
      expect(liveNodes).toHaveLength(2);

      for (const node of liveNodes) {
        const item = node.store.get('data', { pk: { S: 'post-failover' }, sk: { S: 'a' } });
        expect(item).toBeDefined();
        expect(item!.v).toEqual({ N: '1' });
      }
    });

    it('many writes after failover all replicate', async () => {
      cluster.killNode('node-0');

      for (let i = 0; i < 500; i++) {
        await cluster.put('data', {
          pk: { S: `after-fail-${i}` },
          sk: { S: 'meta' },
          val: { N: String(i) },
        });
      }

      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < 500; i++) {
          const item = node.store.get('data', { pk: { S: `after-fail-${i}` }, sk: { S: 'meta' } });
          expect(item).toBeDefined();
          expect(item!.val).toEqual({ N: String(i) });
        }
      }
    });

    it('writes before and after failover are all preserved', async () => {
      // Write before failover
      for (let i = 0; i < 100; i++) {
        await cluster.put('data', { pk: { S: `pre-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      cluster.killNode('node-0');

      // Write after failover
      for (let i = 0; i < 100; i++) {
        await cluster.put('data', { pk: { S: `post-${i}` }, sk: { S: 'v' }, v: { N: String(i + 100) } });
      }

      // Verify all writes on live nodes
      for (const node of cluster.getLiveNodes()) {
        for (let i = 0; i < 100; i++) {
          expect(node.store.get('data', { pk: { S: `pre-${i}` }, sk: { S: 'v' } })).toBeDefined();
          expect(node.store.get('data', { pk: { S: `post-${i}` }, sk: { S: 'v' } })).toBeDefined();
        }
      }
    });

    it('consistent read works on new leader after failover', async () => {
      cluster.killNode('node-0');

      await cluster.put('data', { pk: { S: 'cr-test' }, sk: { S: 'x' }, v: { S: 'consistent' } });

      const result = await cluster.get('data', { pk: { S: 'cr-test' }, sk: { S: 'x' } }, true);
      expect(result).toBeDefined();
      expect(result!.v).toEqual({ S: 'consistent' });
    });
  });

  // ─── Old Leader Rejoins — State Transfer (Catch-up) ────────────────────────

  describe('old leader rejoins and catches up', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeCluster();
    });

    it('revived node catches up with all writes made during downtime', async () => {
      // Write before kill
      for (let i = 0; i < 50; i++) {
        await cluster.put('data', { pk: { S: `before-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      cluster.killNode('node-0');

      // Write during downtime
      for (let i = 0; i < 50; i++) {
        await cluster.put('data', { pk: { S: `during-${i}` }, sk: { S: 'v' }, v: { N: String(i + 50) } });
      }

      // Revive old leader
      await cluster.reviveNode('node-0');

      const revivedNode = cluster.getNode('node-0')!;

      // Should have all items (before + during downtime)
      for (let i = 0; i < 50; i++) {
        expect(revivedNode.store.get('data', { pk: { S: `before-${i}` }, sk: { S: 'v' } })).toBeDefined();
        expect(revivedNode.store.get('data', { pk: { S: `during-${i}` }, sk: { S: 'v' } })).toBeDefined();
      }
    });

    it('revived node has exactly the same data as leader', async () => {
      for (let i = 0; i < 200; i++) {
        await cluster.put('data', { pk: { S: `item-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      cluster.killNode('node-2');

      // More writes while node-2 is down
      for (let i = 200; i < 400; i++) {
        await cluster.put('data', { pk: { S: `item-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
      }

      await cluster.reviveNode('node-2');

      const leader = cluster.leaderNode;
      const revived = cluster.getNode('node-2')!;

      const leaderItems = leader.store.scan('data');
      const revivedItems = revived.store.scan('data');

      expect(revivedItems.length).toBe(leaderItems.length);
      expect(revivedItems.length).toBe(400);
    });

    it('revived node can serve eventual reads correctly', async () => {
      await cluster.put('data', { pk: { S: 'read-test' }, sk: { S: 'v' }, v: { S: 'hello' } });
      cluster.killNode('node-2');

      await cluster.put('data', { pk: { S: 'read-test' }, sk: { S: 'v' }, v: { S: 'updated-while-dead' } });

      await cluster.reviveNode('node-2');

      const revived = cluster.getNode('node-2')!;
      const item = revived.store.get('data', { pk: { S: 'read-test' }, sk: { S: 'v' } });
      expect(item!.v).toEqual({ S: 'updated-while-dead' });
    });

    it('multiple nodes revived all catch up fully', async () => {
      await cluster.put('data', { pk: { S: 'base' }, sk: { S: 'v' }, v: { N: '1' } });

      cluster.killNode('node-1');
      cluster.killNode('node-2');

      // Write with only leader alive
      await cluster.put('data', { pk: { S: 'solo-write' }, sk: { S: 'v' }, v: { N: '42' } });

      // Revive both
      await cluster.reviveNode('node-1');
      await cluster.reviveNode('node-2');

      for (const nodeId of ['node-1', 'node-2']) {
        const node = cluster.getNode(nodeId)!;
        expect(node.store.get('data', { pk: { S: 'base' }, sk: { S: 'v' } })).toBeDefined();
        expect(node.store.get('data', { pk: { S: 'solo-write' }, sk: { S: 'v' } })).toBeDefined();
      }
    });

    it('revived leader does not reclaim leadership', async () => {
      cluster.killNode('node-0');
      expect(cluster.leaderId).toBe('node-1');

      await cluster.reviveNode('node-0');

      // node-1 should remain leader (node-0 is just a follower now)
      expect(cluster.leaderId).toBe('node-1');
    });
  });

  // ─── Rapid Leader Changes ─────────────────────────────────────────────────

  describe('rapid leader changes', () => {
    it('three consecutive leader kills in 5-node cluster', async () => {
      const c5 = await make5NodeCluster();

      c5.killNode('node-0');
      expect(c5.leaderId).toBe('node-1');

      c5.killNode('node-1');
      expect(c5.leaderId).toBe('node-2');

      c5.killNode('node-2');
      expect(c5.leaderId).toBe('node-3');

      // Still operational
      await c5.put('data', { pk: { S: 'survived' }, sk: { S: 'v' }, v: { S: 'yes' } });

      for (const node of c5.getLiveNodes()) {
        const item = node.store.get('data', { pk: { S: 'survived' }, sk: { S: 'v' } });
        expect(item).toBeDefined();
      }
    });

    it('kill-revive-kill cycle: data integrity maintained', async () => {
      const cluster = await makeCluster();

      await cluster.put('data', { pk: { S: 'cycle-1' }, sk: { S: 'v' }, v: { N: '1' } });
      cluster.killNode('node-0');

      await cluster.put('data', { pk: { S: 'cycle-2' }, sk: { S: 'v' }, v: { N: '2' } });
      await cluster.reviveNode('node-0');

      await cluster.put('data', { pk: { S: 'cycle-3' }, sk: { S: 'v' }, v: { N: '3' } });
      cluster.killNode('node-1');

      await cluster.put('data', { pk: { S: 'cycle-4' }, sk: { S: 'v' }, v: { N: '4' } });

      // Verify on live nodes
      for (const node of cluster.getLiveNodes()) {
        for (let i = 1; i <= 4; i++) {
          const item = node.store.get('data', { pk: { S: `cycle-${i}` }, sk: { S: 'v' } });
          expect(item).toBeDefined();
          expect(item!.v).toEqual({ N: String(i) });
        }
      }
    });

    it('rapid failover with writes between each election', async () => {
      const c5 = await make5NodeCluster();

      for (let round = 0; round < 4; round++) {
        // Write some data
        for (let i = 0; i < 10; i++) {
          await c5.put('data', {
            pk: { S: `round-${round}-item-${i}` },
            sk: { S: 'v' },
            v: { N: String(round * 10 + i) },
          });
        }

        // Kill current leader
        c5.killNode(c5.leaderId);
      }

      // One node should still be alive (started with 5, killed 4 leaders: first was node-0)
      expect(c5.getLiveNodes()).toHaveLength(1);
      expect(c5.leaderId).toBe('node-4');

      // All data from all rounds should be on the surviving node
      const survivor = c5.getNode('node-4')!;
      for (let round = 0; round < 4; round++) {
        for (let i = 0; i < 10; i++) {
          const item = survivor.store.get('data', { pk: { S: `round-${round}-item-${i}` }, sk: { S: 'v' } });
          expect(item).toBeDefined();
        }
      }
    });
  });

  // ─── No Data Loss During Failover ─────────────────────────────────────────

  describe('no data loss during failover', () => {
    it('all acknowledged writes before failure are preserved', async () => {
      const cluster = await makeCluster();

      // Write 1000 items (all acknowledged)
      for (let i = 0; i < 1000; i++) {
        const result = await cluster.put('data', {
          pk: { S: `ack-${i}` },
          sk: { S: 'v' },
          val: { N: String(i) },
        });
        // Verify write was acknowledged to at least one node
        expect(result.writtenTo.length).toBeGreaterThan(0);
      }

      // Kill the leader
      cluster.killNode('node-0');

      // All 1000 items must be readable on the new leader
      for (let i = 0; i < 1000; i++) {
        const item = await cluster.get('data', { pk: { S: `ack-${i}` }, sk: { S: 'v' } }, true);
        expect(item).toBeDefined();
        expect(item!.val).toEqual({ N: String(i) });
      }
    });

    it('data written to multiple tables survives failover', async () => {
      const cluster = await makeCluster();
      await cluster.createTable({
        tableName: 'secondary',
        hashKey: { name: 'id', type: 'S' },
      });

      for (let i = 0; i < 100; i++) {
        await cluster.put('data', { pk: { S: `d-${i}` }, sk: { S: 'v' }, v: { N: String(i) } });
        await cluster.put('secondary', { id: { S: `s-${i}` }, val: { S: `data-${i}` } });
      }

      cluster.killNode('node-0');

      for (let i = 0; i < 100; i++) {
        expect(await cluster.get('data', { pk: { S: `d-${i}` }, sk: { S: 'v' } }, true)).toBeDefined();
        expect(await cluster.get('secondary', { id: { S: `s-${i}` } }, true)).toBeDefined();
      }
    });

    it('overwrites are preserved correctly after failover', async () => {
      const cluster = await makeCluster();

      // Write initial values
      for (let i = 0; i < 50; i++) {
        await cluster.put('data', { pk: { S: `ow-${i}` }, sk: { S: 'v' }, version: { N: '1' } });
      }

      // Overwrite with version 2
      for (let i = 0; i < 50; i++) {
        await cluster.put('data', { pk: { S: `ow-${i}` }, sk: { S: 'v' }, version: { N: '2' } });
      }

      cluster.killNode('node-0');

      // Should see version 2, not version 1
      for (let i = 0; i < 50; i++) {
        const item = await cluster.get('data', { pk: { S: `ow-${i}` }, sk: { S: 'v' } }, true);
        expect(item!.version).toEqual({ N: '2' });
      }
    });

    it('failover during sequential writes: all committed writes preserved', async () => {
      const c5 = await make5NodeCluster();
      const committedIds: string[] = [];

      for (let i = 0; i < 500; i++) {
        const id = `seq-${i}`;
        await c5.put('data', { pk: { S: id }, sk: { S: 'v' }, v: { N: String(i) } });
        committedIds.push(id);

        // Kill leader at item 250
        if (i === 250) {
          c5.killNode(c5.leaderId);
        }
      }

      // All committed writes should be readable
      for (const id of committedIds) {
        const item = await c5.get('data', { pk: { S: id }, sk: { S: 'v' } }, true);
        expect(item).toBeDefined();
      }
    });
  });
});
