import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';

const NODES = ['node-0', 'node-1', 'node-2'];

function makeCluster(): MultiNodeCluster {
  const c = new MultiNodeCluster({ nodes: NODES });
  c.createTable({ tableName: 'items', hashKey: { name: 'pk', type: 'S' }, sortKey: { name: 'sk', type: 'S' } });
  return c;
}

describe('MultiNodeCluster — replication', () => {
  let cluster: MultiNodeCluster;

  beforeEach(() => {
    cluster = makeCluster();
  });

  it('initial leader is node-0 (lowest index)', () => {
    expect(cluster.leaderId).toBe('node-0');
  });

  it('write is replicated to all live replicas', () => {
    cluster.put('items', { pk: { S: 'p1' }, sk: { S: 's1' }, v: { N: '1' } });

    for (const node of cluster.getLiveNodes()) {
      const item = node.store.get('items', { pk: { S: 'p1' }, sk: { S: 's1' } });
      expect(item).toBeDefined();
      expect(item!.v).toEqual({ N: '1' });
    }
  });

  it('ConsistentRead routes to leader', () => {
    cluster.put('items', { pk: { S: 'p2' }, sk: { S: 's1' }, v: { N: '42' } });
    const result = cluster.get('items', { pk: { S: 'p2' }, sk: { S: 's1' } }, /* consistentRead= */ true);
    expect(result?.v).toEqual({ N: '42' });
  });

  it('eventual read serves any live replica', () => {
    cluster.put('items', { pk: { S: 'p3' }, sk: { S: 's1' }, v: { N: '7' } });
    // Read 10 times to exercise round-robin
    for (let i = 0; i < 10; i++) {
      const result = cluster.get('items', { pk: { S: 'p3' }, sk: { S: 's1' } });
      expect(result?.v).toEqual({ N: '7' });
    }
  });

  it('100 writes before kill — no data loss after failover', () => {
    // Write 100 items
    for (let i = 0; i < 100; i++) {
      cluster.put('items', { pk: { S: `pk-${i}` }, sk: { S: 'meta' }, v: { N: String(i) } });
    }

    // Kill the leader (node-0)
    const oldLeader = cluster.leaderId;
    cluster.killNode(oldLeader);

    // New leader must differ from old one
    expect(cluster.leaderId).not.toBe(oldLeader);

    // All 100 items must be readable via ConsistentRead on new leader
    for (let i = 0; i < 100; i++) {
      const item = cluster.get('items', { pk: { S: `pk-${i}` }, sk: { S: 'meta' } }, true);
      expect(item).toBeDefined();
      expect(item!.v).toEqual({ N: String(i) });
    }
  });

  it('kill leader: new leader elected within 5s', () => {
    const initialElections = cluster.electionCount();
    const t0 = Date.now();

    cluster.killNode(cluster.leaderId);

    // New election should be near-instant in-process
    expect(cluster.electionCount()).toBe(initialElections + 1);
    expect(Date.now() - t0).toBeLessThan(5000);
  });

  it('leader id changes after kill', () => {
    const before = cluster.leaderId;
    cluster.killNode(before);
    expect(cluster.leaderId).not.toBe(before);
    expect(cluster.getLiveNodes().map(n => n.id)).not.toContain(before);
  });

  it('two consecutive kills still leaves one leader', () => {
    cluster.killNode('node-0'); // node-1 becomes leader
    cluster.killNode('node-1'); // node-2 becomes leader
    expect(cluster.leaderId).toBe('node-2');
    expect(cluster.getLiveNodes()).toHaveLength(1);
  });

  it('write after failover replicates to remaining live nodes', () => {
    cluster.killNode('node-2');
    cluster.put('items', { pk: { S: 'post-kill' }, sk: { S: 's1' }, v: { N: '99' } });

    for (const node of cluster.getLiveNodes()) {
      const item = node.store.get('items', { pk: { S: 'post-kill' }, sk: { S: 's1' } });
      expect(item).toBeDefined();
    }
  });

  it('revive node syncs state from leader', () => {
    // Write 5 items before killing node-2
    for (let i = 0; i < 5; i++) {
      cluster.put('items', { pk: { S: `sync-${i}` }, sk: { S: 's1' }, v: { N: String(i) } });
    }
    cluster.killNode('node-2');

    // Write 5 more while node-2 is dead
    for (let i = 5; i < 10; i++) {
      cluster.put('items', { pk: { S: `sync-${i}` }, sk: { S: 's1' }, v: { N: String(i) } });
    }

    // Revive node-2 — should catch up
    cluster.reviveNode('node-2');
    const n2 = cluster.getNode('node-2')!;
    for (let i = 0; i < 10; i++) {
      const item = n2.store.get('items', { pk: { S: `sync-${i}` }, sk: { S: 's1' } });
      expect(item).toBeDefined();
    }
  });

  it('killing the last live node throws — no quorum available', () => {
    cluster.killNode('node-0');
    cluster.killNode('node-1');
    // Killing the last node should throw because there's no node to elect as leader
    expect(() => cluster.killNode('node-2')).toThrow('All nodes dead');
  });

  it('conditional write is not replicated if condition fails', () => {
    // k1 does not exist — attribute_not_exists(pk) should succeed
    cluster.put('items', { pk: { S: 'cond-1' }, sk: { S: 's1' }, v: { N: '1' } });
    const count1 = cluster.getLiveNodes().filter(n => n.store.get('items', { pk: { S: 'cond-1' }, sk: { S: 's1' } })).length;
    expect(count1).toBe(3);

    // Overwrite with condition — attribute_not_exists(pk) on existing key should fail
    expect(() =>
      cluster.put('items', { pk: { S: 'cond-1' }, sk: { S: 's1' }, v: { N: '2' } }, 'attribute_not_exists(pk)')
    ).toThrow();

    // Original value unchanged everywhere
    for (const node of cluster.getLiveNodes()) {
      const item = node.store.get('items', { pk: { S: 'cond-1' }, sk: { S: 's1' } });
      expect(item?.v).toEqual({ N: '1' });
    }
  });
});
