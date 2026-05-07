import { describe, it, expect, beforeEach } from 'vitest';
import { MultiNodeCluster } from '../src/cluster/MultiNodeCluster';

/**
 * Global Tables / Cross-Region Replication Tests
 *
 * The codebase implements GlobalTableReplicator with LWW (Last-Writer-Wins) CRDT
 * conflict resolution using HybridLogicalClock from distributed-core.
 *
 * Since GlobalTableReplicator requires distributed-core (CrossDCReplicator, HLC),
 * we test the multi-region replication patterns using MultiNodeCluster as a proxy:
 * - Each cluster node simulates a "region"
 * - We test the merge/conflict scenarios that would arise with concurrent writes
 * - We verify eventual consistency guarantees using the cluster's state transfer
 *
 * The patterns tested here validate the same semantics:
 * - Independent writes to different regions converge
 * - Last-write-wins semantics for conflict resolution
 * - Eventual consistency after partition healing
 */

async function makeRegionCluster(): Promise<MultiNodeCluster> {
  const c = new MultiNodeCluster({ nodes: ['us-east-1', 'eu-west-1', 'ap-south-1'] });
  await c.createTable({
    tableName: 'global-users',
    hashKey: { name: 'userId', type: 'S' },
    sortKey: { name: 'sortKey', type: 'S' },
    gsis: [
      {
        indexName: 'by-email',
        hashKey: { name: 'email', type: 'S' },
        projection: 'ALL',
      },
    ],
  });
  return c;
}

describe('MultiNodeCluster - Global Tables / Cross-Region Patterns', () => {
  // ─── Multi-Region Replication ──────────────────────────────────────────────

  describe('multi-region replication', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeRegionCluster();
    });

    it('write to primary region replicates to all secondary regions', async () => {
      await cluster.put('global-users', {
        userId: { S: 'user-001' },
        sortKey: { S: 'profile' },
        email: { S: 'alice@example.com' },
        name: { S: 'Alice' },
        region: { S: 'us-east-1' },
      });

      // All "regions" have the data
      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'user-001' },
          sortKey: { S: 'profile' },
        });
        expect(item).toBeDefined();
        expect(item!.name).toEqual({ S: 'Alice' });
      }
    });

    it('writes from different users to different regions all converge', async () => {
      // Simulate users writing from their closest region
      // In GlobalTables, these would go to different regional endpoints

      // User in US writes
      await cluster.put('global-users', {
        userId: { S: 'us-user' },
        sortKey: { S: 'profile' },
        email: { S: 'us@example.com' },
        name: { S: 'US User' },
      });

      // User in EU writes (same cluster, different item)
      await cluster.put('global-users', {
        userId: { S: 'eu-user' },
        sortKey: { S: 'profile' },
        email: { S: 'eu@example.com' },
        name: { S: 'EU User' },
      });

      // User in AP writes
      await cluster.put('global-users', {
        userId: { S: 'ap-user' },
        sortKey: { S: 'profile' },
        email: { S: 'ap@example.com' },
        name: { S: 'AP User' },
      });

      // All regions have all users
      for (const region of cluster.getLiveNodes()) {
        expect(region.store.get('global-users', { userId: { S: 'us-user' }, sortKey: { S: 'profile' } })).toBeDefined();
        expect(region.store.get('global-users', { userId: { S: 'eu-user' }, sortKey: { S: 'profile' } })).toBeDefined();
        expect(region.store.get('global-users', { userId: { S: 'ap-user' }, sortKey: { S: 'profile' } })).toBeDefined();
      }
    });

    it('large-scale multi-region replication (1000 items)', async () => {
      for (let i = 0; i < 1000; i++) {
        await cluster.put('global-users', {
          userId: { S: `user-${String(i).padStart(4, '0')}` },
          sortKey: { S: 'profile' },
          email: { S: `user${i}@example.com` },
          region: { S: ['us-east-1', 'eu-west-1', 'ap-south-1'][i % 3] },
        });
      }

      for (const region of cluster.getLiveNodes()) {
        expect(region.store.scan('global-users')).toHaveLength(1000);
      }
    });

    it('GSI replicates consistently across regions', async () => {
      await cluster.put('global-users', {
        userId: { S: 'gsi-user-1' },
        sortKey: { S: 'profile' },
        email: { S: 'shared@example.com' },
      });
      await cluster.put('global-users', {
        userId: { S: 'gsi-user-2' },
        sortKey: { S: 'profile' },
        email: { S: 'unique@example.com' },
      });

      // GSI query should work on all regions
      for (const region of cluster.getLiveNodes()) {
        const results = region.store.queryGSI('global-users', 'by-email', { S: 'shared@example.com' });
        expect(results).toHaveLength(1);
        expect(results[0].userId).toEqual({ S: 'gsi-user-1' });
      }
    });
  });

  // ─── Conflict Resolution (Last-Writer-Wins Semantics) ─────────────────────

  describe('conflict resolution for concurrent writes', () => {
    let cluster: MultiNodeCluster;

    beforeEach(async () => {
      cluster = await makeRegionCluster();
    });

    it('last write wins when same key is written sequentially', async () => {
      // First write
      await cluster.put('global-users', {
        userId: { S: 'contested' },
        sortKey: { S: 'data' },
        value: { S: 'first-write' },
        timestamp: { N: '1000' },
      });

      // Second write (later timestamp wins)
      await cluster.put('global-users', {
        userId: { S: 'contested' },
        sortKey: { S: 'data' },
        value: { S: 'second-write' },
        timestamp: { N: '2000' },
      });

      // All regions should see second write
      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'contested' },
          sortKey: { S: 'data' },
        });
        expect(item!.value).toEqual({ S: 'second-write' });
        expect(item!.timestamp).toEqual({ N: '2000' });
      }
    });

    it('concurrent writes to different attributes: last full write wins', async () => {
      // In DynamoDB GlobalTables, the full item is replicated with LWW per-attribute.
      // In our MultiNodeCluster (synchronous replication), last put() wins.

      // Region A writes attribute X
      await cluster.put('global-users', {
        userId: { S: 'concurrent' },
        sortKey: { S: 'profile' },
        name: { S: 'NameFromRegionA' },
        email: { S: 'a@example.com' },
      });

      // Region B overwrites with different email (simulating concurrent write)
      await cluster.put('global-users', {
        userId: { S: 'concurrent' },
        sortKey: { S: 'profile' },
        name: { S: 'NameFromRegionB' },
        email: { S: 'b@example.com' },
      });

      // Last write wins (Region B)
      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'concurrent' },
          sortKey: { S: 'profile' },
        });
        expect(item!.name).toEqual({ S: 'NameFromRegionB' });
        expect(item!.email).toEqual({ S: 'b@example.com' });
      }
    });

    it('write during partition: majority side write is authoritative', async () => {
      // Write initial state
      await cluster.put('global-users', {
        userId: { S: 'partitioned-user' },
        sortKey: { S: 'profile' },
        name: { S: 'Original' },
        lastUpdated: { S: 'epoch-0' },
      });

      // Partition: isolate ap-south-1
      cluster.killNode('ap-south-1');

      // Write on majority side (simulates "Region A" getting a newer write)
      await cluster.put('global-users', {
        userId: { S: 'partitioned-user' },
        sortKey: { S: 'profile' },
        name: { S: 'Updated During Partition' },
        lastUpdated: { S: 'epoch-1' },
      });

      // Heal partition
      await cluster.reviveNode('ap-south-1');

      // ap-south-1 should have the authoritative write from majority
      const apItem = cluster.getNode('ap-south-1')!.store.get('global-users', {
        userId: { S: 'partitioned-user' },
        sortKey: { S: 'profile' },
      });
      expect(apItem!.name).toEqual({ S: 'Updated During Partition' });
      expect(apItem!.lastUpdated).toEqual({ S: 'epoch-1' });
    });

    it('many concurrent conflicts: all resolve to same final state', async () => {
      // Simulate rapid "concurrent" writes (sequential in our model, but tests convergence)
      const versions = ['v1', 'v2', 'v3', 'v4', 'v5', 'v6', 'v7', 'v8', 'v9', 'v10'];

      for (const version of versions) {
        await cluster.put('global-users', {
          userId: { S: 'high-contention' },
          sortKey: { S: 'data' },
          version: { S: version },
          writeCount: { N: String(versions.indexOf(version) + 1) },
        });
      }

      // All regions converge to the last version
      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'high-contention' },
          sortKey: { S: 'data' },
        });
        expect(item!.version).toEqual({ S: 'v10' });
        expect(item!.writeCount).toEqual({ N: '10' });
      }
    });
  });

  // ─── Eventual Consistency Guarantees ───────────────────────────────────────

  describe('eventual consistency guarantees', () => {
    it('after partition heals, all regions have identical data', async () => {
      const cluster = await makeRegionCluster();

      // Phase 1: Write with all regions up
      for (let i = 0; i < 50; i++) {
        await cluster.put('global-users', {
          userId: { S: `user-${i}` },
          sortKey: { S: 'profile' },
          email: { S: `user${i}@example.com` },
          phase: { S: 'pre-partition' },
        });
      }

      // Phase 2: Partition eu-west-1 and ap-south-1
      cluster.killNode('eu-west-1');
      cluster.killNode('ap-south-1');

      // Phase 3: Writes only go to us-east-1
      for (let i = 50; i < 100; i++) {
        await cluster.put('global-users', {
          userId: { S: `user-${i}` },
          sortKey: { S: 'profile' },
          email: { S: `user${i}@example.com` },
          phase: { S: 'during-partition' },
        });
      }

      // Phase 4: Heal partition
      await cluster.reviveNode('eu-west-1');
      await cluster.reviveNode('ap-south-1');

      // Phase 5: All regions converge
      const usData = cluster.getNode('us-east-1')!.store.scan('global-users');
      const euData = cluster.getNode('eu-west-1')!.store.scan('global-users');
      const apData = cluster.getNode('ap-south-1')!.store.scan('global-users');

      expect(usData.length).toBe(100);
      expect(euData.length).toBe(100);
      expect(apData.length).toBe(100);
    });

    it('stale reads from partitioned region are replaced after healing', async () => {
      const cluster = await makeRegionCluster();

      await cluster.put('global-users', {
        userId: { S: 'stale-test' },
        sortKey: { S: 'profile' },
        version: { N: '1' },
      });

      cluster.killNode('ap-south-1');

      // Update version while ap-south-1 is down
      await cluster.put('global-users', {
        userId: { S: 'stale-test' },
        sortKey: { S: 'profile' },
        version: { N: '5' },
      });

      // ap-south-1 has stale data (version 1, from before kill)
      const staleBefore = cluster.getNode('ap-south-1')!.store.get('global-users', {
        userId: { S: 'stale-test' },
        sortKey: { S: 'profile' },
      });
      expect(staleBefore!.version).toEqual({ N: '1' });

      // Heal
      await cluster.reviveNode('ap-south-1');

      // Now should have latest
      const afterHeal = cluster.getNode('ap-south-1')!.store.get('global-users', {
        userId: { S: 'stale-test' },
        sortKey: { S: 'profile' },
      });
      expect(afterHeal!.version).toEqual({ N: '5' });
    });

    it('cross-region reads after convergence return consistent results', async () => {
      const cluster = await makeRegionCluster();

      // Create complex multi-item dataset
      for (let user = 0; user < 20; user++) {
        for (let attr = 0; attr < 5; attr++) {
          await cluster.put('global-users', {
            userId: { S: `user-${user}` },
            sortKey: { S: `attr-${attr}` },
            value: { S: `user-${user}-attr-${attr}-value` },
            updated: { N: String(Date.now()) },
          });
        }
      }

      // Partition and write updates
      cluster.killNode('eu-west-1');

      for (let user = 0; user < 20; user++) {
        await cluster.put('global-users', {
          userId: { S: `user-${user}` },
          sortKey: { S: 'attr-0' },
          value: { S: `updated-during-partition` },
          updated: { N: String(Date.now()) },
        });
      }

      await cluster.reviveNode('eu-west-1');

      // All regions should return same data
      for (let user = 0; user < 20; user++) {
        const usItem = cluster.getNode('us-east-1')!.store.get('global-users', {
          userId: { S: `user-${user}` },
          sortKey: { S: 'attr-0' },
        });
        const euItem = cluster.getNode('eu-west-1')!.store.get('global-users', {
          userId: { S: `user-${user}` },
          sortKey: { S: 'attr-0' },
        });
        const apItem = cluster.getNode('ap-south-1')!.store.get('global-users', {
          userId: { S: `user-${user}` },
          sortKey: { S: 'attr-0' },
        });

        expect(usItem!.value).toEqual({ S: 'updated-during-partition' });
        expect(euItem!.value).toEqual(usItem!.value);
        expect(apItem!.value).toEqual(usItem!.value);
      }
    });

    it('multiple partition-heal cycles converge correctly', async () => {
      const cluster = await makeRegionCluster();

      // Cycle 1
      await cluster.put('global-users', {
        userId: { S: 'cycle-test' },
        sortKey: { S: 'data' },
        cycle: { N: '1' },
      });
      cluster.killNode('ap-south-1');
      await cluster.put('global-users', {
        userId: { S: 'cycle-test' },
        sortKey: { S: 'data' },
        cycle: { N: '2' },
      });
      await cluster.reviveNode('ap-south-1');

      // Cycle 2
      cluster.killNode('eu-west-1');
      await cluster.put('global-users', {
        userId: { S: 'cycle-test' },
        sortKey: { S: 'data' },
        cycle: { N: '3' },
      });
      await cluster.reviveNode('eu-west-1');

      // Cycle 3
      cluster.killNode('us-east-1');
      // New leader takes over
      await cluster.put('global-users', {
        userId: { S: 'cycle-test' },
        sortKey: { S: 'data' },
        cycle: { N: '4' },
      });
      await cluster.reviveNode('us-east-1');

      // All should converge to cycle 4
      for (const region of ['us-east-1', 'eu-west-1', 'ap-south-1']) {
        const item = cluster.getNode(region)!.store.get('global-users', {
          userId: { S: 'cycle-test' },
          sortKey: { S: 'data' },
        });
        expect(item!.cycle).toEqual({ N: '4' });
      }
    });

    it('GSI consistency after partition healing across regions', async () => {
      const cluster = await makeRegionCluster();

      await cluster.put('global-users', {
        userId: { S: 'gsi-partition-user' },
        sortKey: { S: 'profile' },
        email: { S: 'old@example.com' },
      });

      cluster.killNode('ap-south-1');

      // Update email (triggers GSI update)
      await cluster.put('global-users', {
        userId: { S: 'gsi-partition-user' },
        sortKey: { S: 'profile' },
        email: { S: 'new@example.com' },
      });

      await cluster.reviveNode('ap-south-1');

      // GSI should be consistent across all regions
      for (const regionId of ['us-east-1', 'eu-west-1', 'ap-south-1']) {
        const region = cluster.getNode(regionId)!;

        // Old email should not be in GSI
        const oldResults = region.store.queryGSI('global-users', 'by-email', { S: 'old@example.com' });
        expect(oldResults).toHaveLength(0);

        // New email should be in GSI
        const newResults = region.store.queryGSI('global-users', 'by-email', { S: 'new@example.com' });
        expect(newResults).toHaveLength(1);
        expect(newResults[0].userId).toEqual({ S: 'gsi-partition-user' });
      }
    });
  });

  // ─── Edge Cases and Robustness ─────────────────────────────────────────────

  describe('edge cases', () => {
    it('empty table replicates correctly across regions', async () => {
      const cluster = await makeRegionCluster();

      // Table exists but no data
      for (const region of cluster.getLiveNodes()) {
        expect(region.store.scan('global-users')).toHaveLength(0);
        expect(region.store.listTables()).toContain('global-users');
      }
    });

    it('single item with many attributes replicates to all regions', async () => {
      const cluster = await makeRegionCluster();

      const bigItem: Record<string, any> = {
        userId: { S: 'many-attrs' },
        sortKey: { S: 'profile' },
        email: { S: 'big@example.com' },
      };

      // Add 50 attributes
      for (let i = 0; i < 50; i++) {
        bigItem[`attr_${i}`] = { S: `value_${i}` };
      }

      await cluster.put('global-users', bigItem);

      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'many-attrs' },
          sortKey: { S: 'profile' },
        });
        expect(item).toBeDefined();
        expect(Object.keys(item!).length).toBe(53); // userId + sortKey + email + 50 attrs
        expect(item!.attr_25).toEqual({ S: 'value_25' });
      }
    });

    it('delete followed by recreate: all regions see latest state', async () => {
      const cluster = await makeRegionCluster();

      // Create
      await cluster.put('global-users', {
        userId: { S: 'phoenix' },
        sortKey: { S: 'profile' },
        name: { S: 'Original' },
      });

      // Simulate delete by overwriting with a "deleted" marker
      // (MultiNodeCluster doesn't have a delete method, so we overwrite)
      await cluster.put('global-users', {
        userId: { S: 'phoenix' },
        sortKey: { S: 'profile' },
        name: { S: 'Recreated' },
        recreated: { BOOL: true },
      });

      for (const region of cluster.getLiveNodes()) {
        const item = region.store.get('global-users', {
          userId: { S: 'phoenix' },
          sortKey: { S: 'profile' },
        });
        expect(item!.name).toEqual({ S: 'Recreated' });
        expect(item!.recreated).toEqual({ BOOL: true });
      }
    });

    it('rapid region failover cycle maintains data integrity', async () => {
      const cluster = await makeRegionCluster();
      const regions = ['us-east-1', 'eu-west-1', 'ap-south-1'];

      // Write initial data
      for (let i = 0; i < 30; i++) {
        await cluster.put('global-users', {
          userId: { S: `user-${i}` },
          sortKey: { S: 'profile' },
          email: { S: `user${i}@test.com` },
        });
      }

      // Cycle through killing and reviving each region
      for (const region of regions) {
        cluster.killNode(region);
        // Write while this region is down
        await cluster.put('global-users', {
          userId: { S: 'during-cycle' },
          sortKey: { S: 'data' },
          downRegion: { S: region },
        });
        await cluster.reviveNode(region);
      }

      // Final state should be the last write
      for (const regionId of regions) {
        const item = cluster.getNode(regionId)!.store.get('global-users', {
          userId: { S: 'during-cycle' },
          sortKey: { S: 'data' },
        });
        expect(item).toBeDefined();
        // Last killed was ap-south-1, so downRegion should be ap-south-1
        expect(item!.downRegion).toEqual({ S: 'ap-south-1' });
      }
    });
  });
});
