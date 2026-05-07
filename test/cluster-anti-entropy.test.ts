/**
 * Anti-entropy / Merkle-sync acceptance tests.
 *
 * Strategy:
 *   - Stand up a 3-node MultiNodeCluster.
 *   - Inject divergence by mutating a follower's ItemStore directly,
 *     bypassing the cluster's replication path.
 *   - Run a manual sweep via `cluster.runAntiEntropySweep()`.
 *   - Assert all replicas converge to the leader's view.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';
import type { Item } from '../src/types';

const NODES = ['node-0', 'node-1', 'node-2'];

async function makeCluster(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({
    nodes: NODES,
    antiEntropy: { alertOnDivergence: false },
  });
  await c.createTable({
    tableName: 'items',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  return c;
}

function readEverywhere(cluster: MultiNodeCluster, pk: string, sk: string) {
  return cluster.getLiveNodes().map((n) => ({
    id: n.id,
    item: n.store.get('items', { pk: { S: pk }, sk: { S: sk } }),
  }));
}

describe('MultiNodeCluster - Anti-entropy / Merkle sync', () => {
  let cluster: MultiNodeCluster;

  beforeEach(async () => {
    cluster = await makeCluster();
  });

  it('quiescent cluster: sweep finds no divergence', async () => {
    for (let i = 0; i < 50; i++) {
      await cluster.put('items', {
        pk: { S: `quiet-${i}` },
        sk: { S: 'data' },
        v: { N: String(i) },
      });
    }
    await cluster.runAntiEntropySweep();
    const stats = cluster.antiEntropySweeper!.stats();
    expect(stats.sweeps).toBe(1);
    expect(stats.repairs).toBe(0);
  });

  it('repairs a follower that drifted (overwritten value)', async () => {
    await cluster.put('items', {
      pk: { S: 'drift' },
      sk: { S: 'k' },
      v: { N: '100' },
    });

    // Inject divergence on node-1 directly (bypass cluster.put).
    const n1 = cluster.getNode('node-1')!;
    n1.store.put('items', {
      pk: { S: 'drift' },
      sk: { S: 'k' },
      v: { N: '999' },
    });

    // Pre-sweep: node-1 disagrees.
    const pre = readEverywhere(cluster, 'drift', 'k');
    const preValues = pre.map((r) => (r.item as Item)?.v);
    expect(new Set(preValues.map((v) => JSON.stringify(v))).size).toBeGreaterThan(1);

    await cluster.runAntiEntropySweep();

    // Post-sweep: every replica matches the leader's value.
    const post = readEverywhere(cluster, 'drift', 'k');
    for (const r of post) {
      expect((r.item as Item)?.v).toEqual({ N: '100' });
    }

    expect(cluster.antiEntropySweeper!.stats().repairs).toBeGreaterThan(0);
  });

  it('repairs a follower that lost an item (missed write)', async () => {
    // Write 5 items normally.
    for (let i = 0; i < 5; i++) {
      await cluster.put('items', {
        pk: { S: `lost-${i}` },
        sk: { S: 'k' },
        v: { N: String(i) },
      });
    }

    // Drop item lost-2 from node-2 only — simulate a missed apply.
    const n2 = cluster.getNode('node-2')!;
    n2.store.delete('items', { pk: { S: 'lost-2' }, sk: { S: 'k' } });
    expect(n2.store.get('items', { pk: { S: 'lost-2' }, sk: { S: 'k' } })).toBeUndefined();

    await cluster.runAntiEntropySweep();

    const restored = n2.store.get('items', { pk: { S: 'lost-2' }, sk: { S: 'k' } });
    expect(restored).toBeDefined();
    expect((restored as Item).v).toEqual({ N: '2' });
  });

  it('removes a phantom item that exists only on a follower', async () => {
    // Write 3 legit items.
    for (let i = 0; i < 3; i++) {
      await cluster.put('items', {
        pk: { S: `legit-${i}` },
        sk: { S: 'k' },
        v: { N: String(i) },
      });
    }

    // Inject a phantom on node-1 that the leader never saw.
    const n1 = cluster.getNode('node-1')!;
    n1.store.put('items', {
      pk: { S: 'phantom' },
      sk: { S: 'k' },
      v: { S: 'should-not-survive' },
    });
    expect(n1.store.get('items', { pk: { S: 'phantom' }, sk: { S: 'k' } })).toBeDefined();

    await cluster.runAntiEntropySweep();

    // Phantom should be deleted from the follower (leader-wins resolver
    // returns the leader's `undefined` for that key).
    expect(
      n1.store.get('items', { pk: { S: 'phantom' }, sk: { S: 'k' } }),
    ).toBeUndefined();
  });

  it('handles many divergences in a single sweep', async () => {
    // Seed 100 items.
    for (let i = 0; i < 100; i++) {
      await cluster.put('items', {
        pk: { S: `bulk-${i}` },
        sk: { S: 'k' },
        v: { N: String(i) },
      });
    }

    // Corrupt every 10th item on node-2.
    const n2 = cluster.getNode('node-2')!;
    for (let i = 0; i < 100; i += 10) {
      n2.store.put('items', {
        pk: { S: `bulk-${i}` },
        sk: { S: 'k' },
        v: { N: '-1' },
      });
    }

    await cluster.runAntiEntropySweep();

    for (let i = 0; i < 100; i++) {
      const item = n2.store.get('items', { pk: { S: `bulk-${i}` }, sk: { S: 'k' } });
      expect((item as Item).v).toEqual({ N: String(i) });
    }
  });

  it('disabled mode: antiEntropy: false leaves no sweeper', () => {
    const c = new MultiNodeCluster({ nodes: NODES, antiEntropy: false });
    expect(c.antiEntropySweeper).toBeNull();
  });

  it('onDivergence hook fires for divergent pairs only', async () => {
    await cluster.put('items', { pk: { S: 'h' }, sk: { S: 'k' }, v: { N: '1' } });
    const n1 = cluster.getNode('node-1')!;
    n1.store.put('items', { pk: { S: 'h' }, sk: { S: 'k' }, v: { N: '2' } });

    let hookCalls = 0;
    const c2 = new MultiNodeCluster({
      nodes: NODES,
      antiEntropy: {
        alertOnDivergence: false,
        onDivergence: () => {
          hookCalls++;
        },
      },
    });
    await c2.createTable({
      tableName: 'items',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });
    await c2.put('items', { pk: { S: 'a' }, sk: { S: 'b' }, v: { N: '1' } });
    // Inject drift on c2's node-1 too.
    c2.getNode('node-1')!.store.put('items', {
      pk: { S: 'a' },
      sk: { S: 'b' },
      v: { N: '999' },
    });
    await c2.runAntiEntropySweep();
    expect(hookCalls).toBeGreaterThan(0);
  });

  it('start/stop: periodic sweep can be enabled and torn down cleanly', async () => {
    const c = new MultiNodeCluster({
      nodes: NODES,
      antiEntropy: { intervalMs: 5, alertOnDivergence: false },
    });
    await c.createTable({
      tableName: 'items',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
    });
    await c.put('items', { pk: { S: 'p' }, sk: { S: 's' }, v: { N: '1' } });
    c.getNode('node-1')!.store.put('items', {
      pk: { S: 'p' },
      sk: { S: 's' },
      v: { N: '2' },
    });

    c.startAntiEntropy();
    // Wait long enough for at least one sweep to fire.
    await new Promise((r) => setTimeout(r, 80));
    await c.stopAntiEntropy();

    const item = c.getNode('node-1')!.store.get('items', {
      pk: { S: 'p' },
      sk: { S: 's' },
    });
    expect((item as Item).v).toEqual({ N: '1' });
  });
});
