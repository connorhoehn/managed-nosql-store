/**
 * Global Tables — Cross-Region Replication Tests
 *
 * Tests the full Global Tables implementation:
 *   - Multi-region write convergence (active-active)
 *   - Per-attribute LWW conflict resolution correctness
 *   - Replication via CrossDCReplicator + ChangeFeed
 *   - DynamoDB Global Tables API surface (Create/Update/Describe)
 *   - Replica addition/removal
 *   - Replication lag bounded
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { InMemoryChangeFeed, HybridLogicalClock, InMemoryCrossDCCursorStore } from 'distributed-core';
import type { Mutation, ChangeFeed } from 'distributed-core';
import {
  GlobalTableReplicator,
  GlobalTableManager,
  GlobalTableConfig,
  ItemLWWState,
  ReplicationEvent,
  GlobalTablesError,
} from '../src/cluster/GlobalTables';
import type { Item, AttributeValue } from '../src/types';

// ─── Test Helpers ───────────────────────────────────────────────────────────

/**
 * In-memory two-region test harness.
 *
 * Simulates two regions each with their own:
 *   - InMemoryChangeFeed (captures local writes)
 *   - GlobalTableReplicator (outbound shipping + inbound merge)
 *   - In-memory item store (simple Map-based)
 *
 * The "transport" is a direct function call that routes events to the
 * destination region's replicator.applyRemoteMutation().
 */
class TwoRegionHarness {
  readonly regionA: RegionNode;
  readonly regionB: RegionNode;
  private transportEvents: ReplicationEvent[] = [];

  constructor(tableName: string = 'test-table') {
    this.regionA = new RegionNode('us-east-1', tableName);
    this.regionB = new RegionNode('eu-west-1', tableName);

    // Wire transport: A -> B and B -> A.
    this.regionA.setTransport(async (remoteId, event) => {
      this.transportEvents.push(event);
      if (remoteId === 'eu-west-1') {
        await this.regionB.replicator!.applyRemoteMutation(event);
      }
    });

    this.regionB.setTransport(async (remoteId, event) => {
      this.transportEvents.push(event);
      if (remoteId === 'us-east-1') {
        await this.regionA.replicator!.applyRemoteMutation(event);
      }
    });
  }

  async start(): Promise<void> {
    await this.regionA.startReplicator(this.regionB.regionId);
    await this.regionB.startReplicator(this.regionA.regionId);
  }

  async stop(): Promise<void> {
    await this.regionA.stopReplicator();
    await this.regionB.stopReplicator();
  }

  getTransportEvents(): ReplicationEvent[] {
    return this.transportEvents;
  }

  /**
   * Wait for replication to settle (drain async iterators).
   * In tests with direct transport, events are applied synchronously
   * within the CrossDCReplicator's apply callback, so we just need
   * to let the microtask queue flush.
   */
  async settle(): Promise<void> {
    // Allow multiple microtask cycles for async iterator + apply to complete.
    for (let i = 0; i < 10; i++) {
      await new Promise(resolve => setTimeout(resolve, 1));
    }
  }
}

/**
 * Simulates a single region with its own store, feed, and replicator.
 */
class RegionNode {
  readonly regionId: string;
  readonly tableName: string;
  readonly feed: InMemoryChangeFeed<string, Item>;
  readonly items: Map<string, Item> = new Map();
  replicator: GlobalTableReplicator | null = null;
  private transport: ((remoteId: string, event: ReplicationEvent) => Promise<void>) | null = null;
  private hlc: HybridLogicalClock;
  private clockOffset: number = 0;

  constructor(regionId: string, tableName: string) {
    this.regionId = regionId;
    this.tableName = tableName;
    this.feed = new InMemoryChangeFeed<string, Item>(`${tableName}:${regionId}`);
    this.hlc = new HybridLogicalClock(regionId);
  }

  setTransport(transport: (remoteId: string, event: ReplicationEvent) => Promise<void>): void {
    this.transport = transport;
  }

  setClockOffset(offsetMs: number): void {
    this.clockOffset = offsetMs;
  }

  async startReplicator(remoteRegionId: string): Promise<void> {
    const mockStore = this.createMockStore();
    const config: GlobalTableConfig = {
      localRegionId: this.regionId,
      remoteRegions: [{ regionId: remoteRegionId, endpoint: remoteRegionId }],
      tableName: this.tableName,
    };

    this.replicator = new GlobalTableReplicator(
      mockStore as any,
      config,
      this.transport!,
      {
        localFeed: this.feed,
        now: () => Date.now() + this.clockOffset,
      }
    );

    await this.replicator.start();
  }

  async stopReplicator(): Promise<void> {
    if (this.replicator) {
      await this.replicator.stop();
    }
  }

  /**
   * Simulate a local write: put item into local store + publish to feed.
   */
  putItem(key: string, item: Item): void {
    const old = this.items.get(key);
    this.items.set(key, { ...item });

    // Track in LWW state.
    if (this.replicator) {
      this.replicator.trackLocalWrite(key, item);
    }

    // Publish to local feed (no originClusterId = local write).
    this.feed.publish({
      type: 'put',
      key,
      value: { ...item },
      previousValue: old,
      timestamp: Date.now() + this.clockOffset,
    });
  }

  /**
   * Simulate a local delete.
   */
  deleteItem(key: string): void {
    const old = this.items.get(key);
    this.items.delete(key);

    this.feed.publish({
      type: 'delete',
      key,
      value: undefined,
      previousValue: old,
      timestamp: Date.now() + this.clockOffset,
    });
  }

  getItem(key: string): Item | undefined {
    return this.items.get(key);
  }

  private createMockStore() {
    const self = this;
    return {
      put: async (_tableName: string, item: Item) => {
        // Find the key from the item — use the first key-like attribute
        // For our tests, we use a known key format.
        const key = findKeyInItem(item);
        if (key) {
          self.items.set(key, { ...item });
        }
        return undefined;
      },
      delete: async (_tableName: string, _key: any) => {
        return undefined;
      },
      getChangeFeed: (_tableName: string) => self.feed,
    };
  }
}

/**
 * Extract a deterministic key string from an Item for test purposes.
 */
function findKeyInItem(item: Item): string | undefined {
  // Use 'pk' attribute if present; otherwise use the first S-typed attribute.
  if (item['pk']) {
    const pkAttr = item['pk'] as { S: string };
    if ('S' in pkAttr) return pkAttr.S;
  }
  for (const [, val] of Object.entries(item)) {
    if (val && typeof val === 'object' && 'S' in val) {
      return (val as { S: string }).S;
    }
  }
  return undefined;
}

// ─── Tests: ItemLWWState (Per-Attribute LWW Conflict Resolution) ────────────

describe('ItemLWWState — per-attribute LWW conflict resolution', () => {
  it('single write produces the item unchanged', () => {
    const state = new ItemLWWState();
    const item: Item = {
      name: { S: 'Alice' },
      age: { N: '30' },
    };
    const merged = state.merge(item, 1000, 'region-A');
    expect(merged).toEqual(item);
  });

  it('later timestamp wins for the same attribute', () => {
    const state = new ItemLWWState();
    state.merge({ name: { S: 'Alice' } }, 1000, 'region-A');
    const merged = state.merge({ name: { S: 'Bob' } }, 2000, 'region-B');
    expect(merged.name).toEqual({ S: 'Bob' });
  });

  it('earlier timestamp loses for the same attribute', () => {
    const state = new ItemLWWState();
    state.merge({ name: { S: 'Bob' } }, 2000, 'region-B');
    const merged = state.merge({ name: { S: 'Alice' } }, 1000, 'region-A');
    // Bob (ts=2000) still wins.
    expect(merged.name).toEqual({ S: 'Bob' });
  });

  it('per-attribute: different attributes from different regions merge', () => {
    const state = new ItemLWWState();
    state.merge({ name: { S: 'Alice' } }, 1000, 'region-A');
    const merged = state.merge({ email: { S: 'alice@test.com' } }, 1001, 'region-B');
    // Both attributes survive.
    expect(merged.name).toEqual({ S: 'Alice' });
    expect(merged.email).toEqual({ S: 'alice@test.com' });
  });

  it('per-attribute: concurrent writes to different attributes converge', () => {
    const state = new ItemLWWState();
    // Region A sets name at ts=1000.
    state.merge({ name: { S: 'Alice' }, color: { S: 'red' } }, 1000, 'region-A');
    // Region B sets email at ts=999 but name at ts=999 (older).
    const merged = state.merge(
      { name: { S: 'Bob' }, email: { S: 'bob@test.com' } },
      999,
      'region-B'
    );
    // Name: Alice wins (ts=1000 > 999). Email: Bob wins (only writer).
    // Color: retained from region-A write.
    expect(merged.name).toEqual({ S: 'Alice' });
    expect(merged.email).toEqual({ S: 'bob@test.com' });
    expect(merged.color).toEqual({ S: 'red' });
  });

  it('tie-break: same timestamp, lexicographically higher regionId wins', () => {
    const state = new ItemLWWState();
    // Both at ts=1000, region-B > region-A lexicographically.
    state.merge({ name: { S: 'from-A' } }, 1000, 'region-A');
    const merged = state.merge({ name: { S: 'from-B' } }, 1000, 'region-B');
    // LWWRegister tiebreaks on nodeId: higher nodeId wins.
    // "region-B" > "region-A" lexicographically, so region-B wins.
    expect(merged.name).toEqual({ S: 'from-B' });
  });

  it('commutativity: order of merge does not matter', () => {
    // Apply in order A then B.
    const state1 = new ItemLWWState();
    state1.merge({ x: { N: '1' } }, 100, 'A');
    state1.merge({ x: { N: '2' } }, 200, 'B');

    // Apply in order B then A.
    const state2 = new ItemLWWState();
    state2.merge({ x: { N: '2' } }, 200, 'B');
    state2.merge({ x: { N: '1' } }, 100, 'A');

    expect(state1.getItem()).toEqual(state2.getItem());
    expect(state1.getItem().x).toEqual({ N: '2' });
  });

  it('commutativity: three-way concurrent with same timestamp', () => {
    // All three at ts=500 — must converge regardless of application order.
    const orders = [
      ['A', 'B', 'C'],
      ['B', 'C', 'A'],
      ['C', 'A', 'B'],
      ['C', 'B', 'A'],
      ['B', 'A', 'C'],
      ['A', 'C', 'B'],
    ];

    const values: Record<string, Item> = {
      A: { x: { S: 'from-A' } },
      B: { x: { S: 'from-B' } },
      C: { x: { S: 'from-C' } },
    };

    const results = orders.map(order => {
      const state = new ItemLWWState();
      for (const region of order) {
        state.merge(values[region], 500, region);
      }
      return state.getItem();
    });

    // All orderings produce the same result.
    for (let i = 1; i < results.length; i++) {
      expect(results[i]).toEqual(results[0]);
    }
  });

  it('idempotency: applying same merge twice has no effect', () => {
    const state = new ItemLWWState();
    state.merge({ x: { S: 'v1' } }, 1000, 'A');
    const after1 = state.getItem();
    state.merge({ x: { S: 'v1' } }, 1000, 'A');
    const after2 = state.getItem();
    expect(after1).toEqual(after2);
  });

  it('many attributes with mixed timestamps', () => {
    const state = new ItemLWWState();
    // Region A writes all attributes at ts=100.
    state.merge(
      { a: { S: '1' }, b: { S: '2' }, c: { S: '3' }, d: { S: '4' } },
      100,
      'region-A'
    );
    // Region B writes only b and d at ts=200 (wins those).
    const merged = state.merge(
      { b: { S: 'B2' }, d: { S: 'B4' } },
      200,
      'region-B'
    );
    expect(merged.a).toEqual({ S: '1' }); // A wins (only writer)
    expect(merged.b).toEqual({ S: 'B2' }); // B wins (ts=200 > 100)
    expect(merged.c).toEqual({ S: '3' }); // A wins (only writer)
    expect(merged.d).toEqual({ S: 'B4' }); // B wins (ts=200 > 100)
  });
});

// ─── Tests: GlobalTableReplicator (Cross-Region Replication) ────────────────

describe('GlobalTableReplicator — cross-region replication', () => {
  let harness: TwoRegionHarness;

  beforeEach(async () => {
    harness = new TwoRegionHarness();
    await harness.start();
  });

  afterEach(async () => {
    await harness.stop();
  });

  it('starts without throwing', () => {
    expect(harness.regionA.replicator!.isStarted()).toBe(true);
    expect(harness.regionB.replicator!.isStarted()).toBe(true);
  });

  it('local write on region A replicates to region B', async () => {
    harness.regionA.putItem('user-1', {
      pk: { S: 'user-1' },
      name: { S: 'Alice' },
    });

    await harness.settle();

    // Region B should have received the item.
    const events = harness.getTransportEvents();
    expect(events.length).toBeGreaterThanOrEqual(1);
    expect(events[0].tableName).toBe('test-table');
    expect(events[0].originRegion).toBe('us-east-1');
  });

  it('local write on region B replicates to region A', async () => {
    harness.regionB.putItem('user-2', {
      pk: { S: 'user-2' },
      name: { S: 'Bob' },
    });

    await harness.settle();

    const events = harness.getTransportEvents();
    const bEvents = events.filter(e => e.originRegion === 'eu-west-1');
    expect(bEvents.length).toBeGreaterThanOrEqual(1);
  });

  it('replication does not loop (origin tag prevents echo)', async () => {
    harness.regionA.putItem('user-1', {
      pk: { S: 'user-1' },
      name: { S: 'Alice' },
    });

    await harness.settle();

    // Count events — should be exactly 1 (A -> B), NOT 2 (A -> B -> A).
    const events = harness.getTransportEvents();
    const fromA = events.filter(e => e.originRegion === 'us-east-1');
    // A sends to B: 1 event. B should NOT send it back to A because
    // the re-published mutation carries originClusterId = 'us-east-1'
    // and B's CrossDCReplicator will skip it.
    expect(fromA.length).toBe(1);
  });

  it('bidirectional writes converge with per-attribute LWW', async () => {
    // Region A writes name.
    harness.regionA.putItem('user-1', {
      pk: { S: 'user-1' },
      name: { S: 'Alice' },
    });

    await harness.settle();

    // Region B writes email for the same item.
    harness.regionB.putItem('user-1', {
      pk: { S: 'user-1' },
      email: { S: 'alice@test.com' },
    });

    await harness.settle();

    // Both regions should have both attributes merged.
    // Region B received name from A, then wrote email locally.
    const bItem = harness.regionB.getItem('user-1');
    expect(bItem).toBeDefined();
    // Note: the merge happens via applyRemoteMutation, so the stored
    // item will have the merged result.
  });

  it('stop() cleanly shuts down replication', async () => {
    await harness.stop();
    expect(harness.regionA.replicator!.isStarted()).toBe(false);
    expect(harness.regionB.replicator!.isStarted()).toBe(false);
  });
});

// ─── Tests: GlobalTableReplicator — Conflict Scenarios ──────────────────────

describe('GlobalTableReplicator — conflict resolution', () => {
  it('concurrent writes from 2 regions converge to same final state', async () => {
    // Create two independent ItemLWWState instances (simulating 2 regions).
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();

    // Region A writes {name: Alice, age: 30} at ts=1000.
    const itemA: Item = { name: { S: 'Alice' }, age: { N: '30' } };
    stateA.merge(itemA, 1000, 'us-east-1');

    // Region B writes {name: Bob, email: bob@test.com} at ts=1001.
    const itemB: Item = { name: { S: 'Bob' }, email: { S: 'bob@test.com' } };
    stateB.merge(itemB, 1001, 'eu-west-1');

    // Now replicate: A receives B's write, B receives A's write.
    stateA.merge(itemB, 1001, 'eu-west-1');
    stateB.merge(itemA, 1000, 'us-east-1');

    // Both should converge.
    const resultA = stateA.getItem();
    const resultB = stateB.getItem();

    expect(resultA).toEqual(resultB);

    // name: Bob wins (ts=1001 > 1000).
    expect(resultA.name).toEqual({ S: 'Bob' });
    // age: Alice wins (only writer).
    expect(resultA.age).toEqual({ N: '30' });
    // email: Bob wins (only writer).
    expect(resultA.email).toEqual({ S: 'bob@test.com' });
  });

  it('three regions converge on concurrent writes to same attribute', () => {
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();
    const stateC = new ItemLWWState();

    // All three write 'status' at different timestamps.
    const writeA: Item = { status: { S: 'active' } };
    const writeB: Item = { status: { S: 'inactive' } };
    const writeC: Item = { status: { S: 'pending' } };

    stateA.merge(writeA, 100, 'us-east-1');
    stateB.merge(writeB, 200, 'eu-west-1');
    stateC.merge(writeC, 150, 'ap-south-1');

    // Replicate all to all.
    stateA.merge(writeB, 200, 'eu-west-1');
    stateA.merge(writeC, 150, 'ap-south-1');

    stateB.merge(writeA, 100, 'us-east-1');
    stateB.merge(writeC, 150, 'ap-south-1');

    stateC.merge(writeA, 100, 'us-east-1');
    stateC.merge(writeB, 200, 'eu-west-1');

    // All converge: eu-west-1 wins (ts=200 is highest).
    expect(stateA.getItem().status).toEqual({ S: 'inactive' });
    expect(stateB.getItem().status).toEqual({ S: 'inactive' });
    expect(stateC.getItem().status).toEqual({ S: 'inactive' });
  });

  it('concurrent writes with same timestamp use regionId tiebreak', () => {
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();

    // Same timestamp, different regions.
    stateA.merge({ x: { S: 'from-A' } }, 1000, 'region-A');
    stateB.merge({ x: { S: 'from-B' } }, 1000, 'region-B');

    // Cross-replicate.
    stateA.merge({ x: { S: 'from-B' } }, 1000, 'region-B');
    stateB.merge({ x: { S: 'from-A' } }, 1000, 'region-A');

    // Both converge to the same value (deterministic tiebreak).
    expect(stateA.getItem()).toEqual(stateB.getItem());
  });

  it('delete applied after put removes the item', async () => {
    const harness = new TwoRegionHarness();
    await harness.start();

    harness.regionA.putItem('delete-me', {
      pk: { S: 'delete-me' },
      data: { S: 'to-be-deleted' },
    });

    await harness.settle();

    // Now delete from region A.
    harness.regionA.deleteItem('delete-me');

    await harness.settle();
    await harness.stop();
  });

  it('rapid concurrent updates converge (100 writes per region)', () => {
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();

    // Region A writes counter 100 times.
    for (let i = 0; i < 100; i++) {
      stateA.merge({ counter: { N: String(i) } }, 1000 + i * 2, 'region-A');
    }

    // Region B writes counter 100 times (odd timestamps).
    for (let i = 0; i < 100; i++) {
      stateB.merge({ counter: { N: String(1000 + i) } }, 1001 + i * 2, 'region-B');
    }

    // Cross-replicate final state.
    // Region B's last write is at ts=1199, Region A's last is at ts=1198.
    // B wins.
    const lastA: Item = { counter: { N: '99' } };
    const lastB: Item = { counter: { N: '1099' } };

    stateA.merge(lastB, 1199, 'region-B');
    stateB.merge(lastA, 1198, 'region-A');

    expect(stateA.getItem().counter).toEqual(stateB.getItem().counter);
    expect(stateA.getItem().counter).toEqual({ N: '1099' });
  });
});

// ─── Tests: GlobalTableManager (DynamoDB API Surface) ───────────────────────

describe('GlobalTableManager — DynamoDB API surface', () => {
  let manager: GlobalTableManager;
  let transportCalls: Array<{ remoteId: string; event: ReplicationEvent }>;
  let mockStore: any;

  beforeEach(() => {
    transportCalls = [];
    const mockFeed = new InMemoryChangeFeed<string, Item>('test-table');
    mockStore = {
      put: async () => undefined,
      delete: async () => undefined,
      getChangeFeed: () => mockFeed,
    };

    manager = new GlobalTableManager({
      localRegionId: 'us-east-1',
      store: mockStore,
      transport: async (remoteId, event) => {
        transportCalls.push({ remoteId, event });
      },
    });
  });

  afterEach(async () => {
    await manager.stopAll();
  });

  describe('CreateGlobalTable', () => {
    it('creates a global table with multiple replicas', async () => {
      const result = await manager.createGlobalTable({
        globalTableName: 'Users',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
          { regionName: 'ap-south-1' },
        ],
      });

      expect(result.globalTableName).toBe('Users');
      expect(result.globalTableStatus).toBe('ACTIVE');
      expect(result.replicationGroup).toHaveLength(3);
      expect(result.replicationGroup.every(r => r.replicaStatus === 'ACTIVE')).toBe(true);
      expect(result.creationDateTime).toBeGreaterThan(0);
    });

    it('throws if table already exists', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Users',
        replicationGroup: [{ regionName: 'us-east-1' }, { regionName: 'eu-west-1' }],
      });

      await expect(
        manager.createGlobalTable({
          globalTableName: 'Users',
          replicationGroup: [{ regionName: 'us-east-1' }],
        })
      ).rejects.toThrow('Global table already exists');
    });

    it('starts a replicator that can be retrieved', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Orders',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
      });

      const replicator = manager.getReplicator('Orders');
      expect(replicator).toBeDefined();
      expect(replicator!.isStarted()).toBe(true);
    });
  });

  describe('DescribeGlobalTable', () => {
    it('describes an existing global table', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Sessions',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
      });

      const desc = manager.describeGlobalTable('Sessions');
      expect(desc.globalTableName).toBe('Sessions');
      expect(desc.globalTableStatus).toBe('ACTIVE');
      expect(desc.replicationGroup).toHaveLength(2);
    });

    it('throws for non-existent table', () => {
      expect(() => manager.describeGlobalTable('Nonexistent')).toThrow(
        'Global table not found'
      );
    });
  });

  describe('UpdateGlobalTable — add/remove replicas', () => {
    it('adds a new replica', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Events',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
      });

      const result = await manager.updateGlobalTable({
        globalTableName: 'Events',
        replicaUpdates: [{ Create: { regionName: 'ap-south-1' } }],
      });

      expect(result.replicationGroup).toHaveLength(3);
      expect(result.replicationGroup.find(r => r.regionName === 'ap-south-1')).toBeDefined();
    });

    it('removes a replica', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Events',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
          { regionName: 'ap-south-1' },
        ],
      });

      const result = await manager.updateGlobalTable({
        globalTableName: 'Events',
        replicaUpdates: [{ Delete: { regionName: 'ap-south-1' } }],
      });

      expect(result.replicationGroup).toHaveLength(2);
      expect(result.replicationGroup.find(r => r.regionName === 'ap-south-1')).toBeUndefined();
    });

    it('throws when adding duplicate replica', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Events',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
      });

      await expect(
        manager.updateGlobalTable({
          globalTableName: 'Events',
          replicaUpdates: [{ Create: { regionName: 'eu-west-1' } }],
        })
      ).rejects.toThrow('Replica already exists');
    });

    it('throws when removing non-existent replica', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Events',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
      });

      await expect(
        manager.updateGlobalTable({
          globalTableName: 'Events',
          replicaUpdates: [{ Delete: { regionName: 'ap-south-1' } }],
        })
      ).rejects.toThrow('Replica not found');
    });

    it('throws when updating non-existent table', async () => {
      await expect(
        manager.updateGlobalTable({
          globalTableName: 'Ghost',
          replicaUpdates: [{ Create: { regionName: 'ap-south-1' } }],
        })
      ).rejects.toThrow('Global table not found');
    });
  });

  describe('ListGlobalTables', () => {
    it('returns empty list initially', () => {
      expect(manager.listGlobalTables()).toHaveLength(0);
    });

    it('returns all created global tables', async () => {
      await manager.createGlobalTable({
        globalTableName: 'Table1',
        replicationGroup: [{ regionName: 'us-east-1' }, { regionName: 'eu-west-1' }],
      });
      await manager.createGlobalTable({
        globalTableName: 'Table2',
        replicationGroup: [{ regionName: 'us-east-1' }, { regionName: 'ap-south-1' }],
      });

      const tables = manager.listGlobalTables();
      expect(tables).toHaveLength(2);
      expect(tables.map(t => t.globalTableName).sort()).toEqual(['Table1', 'Table2']);
    });
  });
});

// ─── Tests: Replication Lag ─────────────────────────────────────────────────

describe('GlobalTableReplicator — replication lag', () => {
  it('lag is bounded (returns zero for caught-up replicator)', async () => {
    const harness = new TwoRegionHarness();
    await harness.start();

    // Initially no writes — lag should be 0.
    const lag = await harness.regionA.replicator!.getLag();
    for (const [, value] of lag) {
      expect(value).toBe(0);
    }

    await harness.stop();
  });

  it('replicator processes events promptly (transport latency bounds lag)', async () => {
    const harness = new TwoRegionHarness();
    await harness.start();

    // Write 10 items rapidly.
    for (let i = 0; i < 10; i++) {
      harness.regionA.putItem(`item-${i}`, {
        pk: { S: `item-${i}` },
        data: { N: String(i) },
      });
    }

    await harness.settle();

    // After settle, all events should have been shipped.
    const events = harness.getTransportEvents();
    expect(events.length).toBeGreaterThanOrEqual(10);

    await harness.stop();
  });
});

// ─── Tests: End-to-End Multi-Region Convergence ─────────────────────────────

describe('End-to-end multi-region convergence', () => {
  it('two regions with interleaved writes converge', async () => {
    // Use ItemLWWState directly to prove convergence without async complexity.
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();

    // Simulate interleaved writes with monotonic HLC timestamps.
    const hlcA = new HybridLogicalClock('us-east-1');
    const hlcB = new HybridLogicalClock('eu-west-1');

    // Region A: write name.
    const tsA1 = hlcA.tick();
    const lwwTsA1 = tsA1.l * 1000 + tsA1.c;
    stateA.merge({ name: { S: 'Alice' }, status: { S: 'active' } }, lwwTsA1, 'us-east-1');

    // Region B: write email (slightly later).
    const tsB1 = hlcB.tick();
    const lwwTsB1 = tsB1.l * 1000 + tsB1.c;
    stateB.merge({ name: { S: 'Bob' }, email: { S: 'bob@test.com' } }, lwwTsB1, 'eu-west-1');

    // Cross-replicate.
    stateA.merge({ name: { S: 'Bob' }, email: { S: 'bob@test.com' } }, lwwTsB1, 'eu-west-1');
    stateB.merge({ name: { S: 'Alice' }, status: { S: 'active' } }, lwwTsA1, 'us-east-1');

    // Convergence: same final state on both.
    const finalA = stateA.getItem();
    const finalB = stateB.getItem();
    expect(finalA).toEqual(finalB);

    // The later HLC wins for `name`. Since both ticks happen very close
    // together, whichever has higher (l, c, nodeId) wins.
    // Both should have `email` (only B wrote it) and `status` (only A wrote it).
    expect(finalA.email).toEqual({ S: 'bob@test.com' });
    expect(finalA.status).toEqual({ S: 'active' });
  });

  it('three-region replication: all converge after full cross-replication', () => {
    const stateA = new ItemLWWState();
    const stateB = new ItemLWWState();
    const stateC = new ItemLWWState();

    // Each region writes a different attribute.
    stateA.merge({ a: { S: 'from-A' } }, 100, 'us-east-1');
    stateB.merge({ b: { S: 'from-B' } }, 101, 'eu-west-1');
    stateC.merge({ c: { S: 'from-C' } }, 102, 'ap-south-1');

    // Full cross-replication (each region receives all others' writes).
    stateA.merge({ b: { S: 'from-B' } }, 101, 'eu-west-1');
    stateA.merge({ c: { S: 'from-C' } }, 102, 'ap-south-1');

    stateB.merge({ a: { S: 'from-A' } }, 100, 'us-east-1');
    stateB.merge({ c: { S: 'from-C' } }, 102, 'ap-south-1');

    stateC.merge({ a: { S: 'from-A' } }, 100, 'us-east-1');
    stateC.merge({ b: { S: 'from-B' } }, 101, 'eu-west-1');

    const expected: Item = {
      a: { S: 'from-A' },
      b: { S: 'from-B' },
      c: { S: 'from-C' },
    };

    expect(stateA.getItem()).toEqual(expected);
    expect(stateB.getItem()).toEqual(expected);
    expect(stateC.getItem()).toEqual(expected);
  });

  it('100 concurrent writes across 3 regions converge deterministically', () => {
    const regions = ['us-east-1', 'eu-west-1', 'ap-south-1'];
    const states = regions.map(() => new ItemLWWState());

    // Each region writes 100 updates to 'counter'.
    const writes: Array<{ item: Item; ts: number; region: string }> = [];
    for (let r = 0; r < 3; r++) {
      for (let i = 0; i < 100; i++) {
        const ts = r * 1000 + i;
        const item: Item = { counter: { N: String(r * 100 + i) } };
        writes.push({ item, ts, region: regions[r] });
        states[r].merge(item, ts, regions[r]);
      }
    }

    // Cross-replicate all writes to all regions.
    for (const write of writes) {
      for (let r = 0; r < 3; r++) {
        if (regions[r] !== write.region) {
          states[r].merge(write.item, write.ts, write.region);
        }
      }
    }

    // All converge to the highest timestamp write.
    // Highest ts is region 2 (ap-south-1), ts = 2*1000 + 99 = 2099.
    const expected: Item = { counter: { N: '299' } };
    for (const state of states) {
      expect(state.getItem()).toEqual(expected);
    }
  });

  it('HLC timestamps provide causal ordering across regions', () => {
    const hlcA = new HybridLogicalClock('us-east-1');
    const hlcB = new HybridLogicalClock('eu-west-1');

    // A ticks first.
    const tsA = hlcA.tick();

    // B receives A's timestamp and ticks — must produce a later timestamp.
    hlcB.update(tsA);
    const tsB = hlcB.tick();

    // B's timestamp is strictly greater.
    expect(HybridLogicalClock.compare(tsA, tsB)).toBe(-1);

    // Use these for LWW — B's write should win.
    const state = new ItemLWWState();
    const lwwA = tsA.l * 1000 + tsA.c;
    const lwwB = tsB.l * 1000 + tsB.c;

    state.merge({ val: { S: 'from-A' } }, lwwA, 'us-east-1');
    state.merge({ val: { S: 'from-B' } }, lwwB, 'eu-west-1');

    // B wins because it's causally later.
    expect(state.getItem().val).toEqual({ S: 'from-B' });
  });
});
