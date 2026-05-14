/**
 * Global Tables — programmatic primitives for cross-region replication.
 *
 * This module ships two **library** building blocks:
 *
 *   - `ItemLWWState` — per-attribute last-writer-wins conflict resolution
 *     on top of distributed-core's `LWWRegister`. Deterministic convergence
 *     under concurrent writes from 2+ regions; verified by `test/global-tables-replication.test.ts`.
 *
 *   - `GlobalTableReplicator` — wires distributed-core's `CrossDCReplicator`
 *     + `InMemoryChangeFeed` + `HybridLogicalClock` for one table. The
 *     caller supplies a `ReplicationTransport` (HTTP, gRPC, WebSocket, …);
 *     this module does not ship one.
 *
 * **No DynamoDB Global Tables admin wire surface is exposed.** The DDB
 * `CreateGlobalTable` / `UpdateGlobalTable` / `DescribeGlobalTable` /
 * `ListGlobalTables` ops are out of scope per ROADMAP — operators wiring a
 * real cross-DC deployment plug these primitives into their own control
 * plane. See `docs/cluster-replication-design.md` and the cluster README
 * for the consumer pattern.
 *
 * Conflict resolution uses the upstream `(HLC timestamp, regionId)` tiebreak.
 * The replication is asynchronous (active-active): each region independently
 * accepts writes, stamps them with an HLC, publishes to the local ChangeFeed,
 * and the `CrossDCReplicator` streams those mutations to all peer regions.
 */

import { HybridLogicalClock } from 'distributed-core/dist/crdt/HybridLogicalClock';
import type { HLCTimestamp } from 'distributed-core/dist/crdt/HybridLogicalClock';
import { CrossDCReplicator } from 'distributed-core/dist/cluster/replication/CrossDCReplicator';
import { InMemoryCrossDCCursorStore } from 'distributed-core/dist/cluster/replication/CrossDCCursorStore';
import type { CrossDCCursorStore } from 'distributed-core/dist/cluster/replication/CrossDCCursorStore';
import { InMemoryChangeFeed } from 'distributed-core/dist/cluster/changefeed/InMemoryChangeFeed';
import type { ChangeFeed, Mutation } from 'distributed-core/dist/cluster/changefeed/ChangeFeed';
import { LWWRegister } from 'distributed-core/dist/crdt/LWWRegister';
import type { LWWRegisterState } from 'distributed-core/dist/crdt/LWWRegister';
import type { DurableItemStore } from '../store/DurableItemStore';
import type { Item, Key, AttributeValue } from '../types';

// ─── Per-Attribute LWW Conflict Resolution ──────────────────────────────────

/**
 * Per-attribute LWW conflict resolution for DynamoDB items.
 *
 * Wraps one upstream LWWRegister per attribute so that we get the upstream
 * (ts, nodeId) tie-break, deterministic convergence, and commutativity.
 */
export class ItemLWWState {
  private attributes: Map<string, LWWRegister<AttributeValue>>;

  constructor() {
    this.attributes = new Map();
  }

  /**
   * Merge incoming item with local state using per-attribute LWW.
   * Returns the merged item with all attributes resolved.
   */
  merge(item: Item, timestamp: number, sourceNode: string): Item {
    const merged: Item = {};

    // Merge incoming attributes
    for (const [attrName, attrValue] of Object.entries(item)) {
      let register = this.attributes.get(attrName);
      if (!register) {
        register = new LWWRegister<AttributeValue>(sourceNode);
        this.attributes.set(attrName, register);
      }
      // Use state-merge so the writer's nodeId (sourceNode) participates
      // in the (ts, nodeId) tiebreak.
      register.merge({ v: attrValue, ts: timestamp, node: sourceNode });
      const winner = register.get();
      if (winner !== null) {
        merged[attrName] = winner;
      }
    }

    // Include local attributes not in incoming item
    for (const [attrName, register] of this.attributes.entries()) {
      if (!(attrName in merged)) {
        const v = register.get();
        if (v !== null) {
          merged[attrName] = v;
        }
      }
    }

    return merged;
  }

  getItem(): Item {
    const item: Item = {};
    for (const [attrName, register] of this.attributes.entries()) {
      const v = register.get();
      if (v !== null) {
        item[attrName] = v;
      }
    }
    return item;
  }

  /** Snapshot the internal state for testing/debugging. */
  getState(): Map<string, LWWRegisterState<AttributeValue>> {
    const state = new Map<string, LWWRegisterState<AttributeValue>>();
    for (const [attrName, register] of this.attributes.entries()) {
      state.set(attrName, register.state());
    }
    return state;
  }
}

// ─── Configuration & Types ──────────────────────────────────────────────────

export interface RegionEndpoint {
  regionId: string;
  endpoint: string;
}

export interface GlobalTableConfig {
  localRegionId: string;
  remoteRegions: RegionEndpoint[];
  tableName: string;
}

/**
 * Replication event sent between regions.
 */
export interface ReplicationEvent {
  tableName: string;
  mutation: Mutation<string, Item>;
  hlcTimestamp: HLCTimestamp;
  originRegion: string;
}

/**
 * Transport callback for sending mutations to a remote region.
 * Consumers wire their own transport (HTTP, gRPC, etc.).
 */
export type ReplicationTransport = (
  remoteRegionId: string,
  event: ReplicationEvent
) => Promise<void>;

// ─── GlobalTableReplicator ──────────────────────────────────────────────────

/**
 * Global Table replicator for a single table.
 *
 * Handles:
 *   - Outbound: subscribes to local ChangeFeed, ships mutations to all peer regions.
 *   - Inbound: accepts remote mutations, applies with per-attribute LWW merge.
 *   - Loop prevention: via CrossDCReplicator's originClusterId tagging.
 */
export class GlobalTableReplicator {
  private store: DurableItemStore;
  private config: GlobalTableConfig;
  private hlc: HybridLogicalClock;
  private itemStates: Map<string, ItemLWWState>; // itemKey -> LWW state
  private replicators: Map<string, CrossDCReplicator<string, Item>>; // remoteId -> replicator
  private cursorStores: Map<string, CrossDCCursorStore>; // remoteId -> cursor store
  private started = false;
  private transport: ReplicationTransport;
  private localFeed: ChangeFeed<string, Item>;

  constructor(
    store: DurableItemStore,
    config: GlobalTableConfig,
    transport: ReplicationTransport,
    options?: {
      /** Override the local ChangeFeed (for testing). */
      localFeed?: ChangeFeed<string, Item>;
      /** Override cursor stores (for testing). */
      cursorStores?: Map<string, CrossDCCursorStore>;
      /** Custom clock source (for testing). */
      now?: () => number;
    }
  ) {
    this.store = store;
    this.config = config;
    this.itemStates = new Map();
    this.replicators = new Map();
    this.transport = transport;

    // Initialize HLC for conflict-free timestamps.
    this.hlc = new HybridLogicalClock(config.localRegionId, 60_000, options?.now);

    // Use provided feed or get from store.
    this.localFeed = options?.localFeed ?? store.getChangeFeed(config.tableName);

    // Initialize cursor stores (one per remote region).
    this.cursorStores = options?.cursorStores ?? new Map();
    for (const remote of config.remoteRegions) {
      if (!this.cursorStores.has(remote.regionId)) {
        this.cursorStores.set(remote.regionId, new InMemoryCrossDCCursorStore());
      }
    }
  }

  /**
   * Start cross-region replication.
   * Creates a CrossDCReplicator per remote region that subscribes to
   * the local ChangeFeed and calls the transport to ship mutations.
   */
  async start(): Promise<void> {
    if (this.started) return;

    for (const remote of this.config.remoteRegions) {
      const cursorStore = this.cursorStores.get(remote.regionId)!;

      const replicator = new CrossDCReplicator<string, Item>({
        localClusterId: this.config.localRegionId,
        remoteClusterId: remote.regionId,
        sourceFeeds: [this.localFeed],
        cursorStore,
        apply: async (_remoteId: string, mutation: Mutation<string, Item>) => {
          // Ship the mutation to the remote region via the transport.
          const hlcTs = this.hlc.tick();
          const event: ReplicationEvent = {
            tableName: this.config.tableName,
            mutation,
            hlcTimestamp: hlcTs,
            originRegion: this.config.localRegionId,
          };
          await this.transport(remote.regionId, event);
        },
      });

      await replicator.start();
      this.replicators.set(remote.regionId, replicator);
    }

    this.started = true;
  }

  async stop(): Promise<void> {
    if (!this.started) return;

    const stops = Array.from(this.replicators.values()).map(r => r.stop());
    await Promise.all(stops);
    this.replicators.clear();
    this.started = false;
  }

  /**
   * Apply a remote mutation with per-attribute LWW merge.
   * Called when an inbound replication event arrives from a peer region.
   */
  async applyRemoteMutation(event: ReplicationEvent): Promise<void> {
    const { mutation, hlcTimestamp, originRegion } = event;

    // Update local HLC to maintain causal ordering.
    this.hlc.update(hlcTimestamp);

    if (mutation.type === 'put' && mutation.value) {
      const itemKey = mutation.key;
      let itemState = this.itemStates.get(itemKey);
      if (!itemState) {
        itemState = new ItemLWWState();
        this.itemStates.set(itemKey, itemState);
      }

      // Convert HLC to a numeric timestamp for LWW.
      // Use (l * 1000 + c) to preserve total ordering within same ms.
      // l * 1000 + c stays within Number.MAX_SAFE_INTEGER (l ~ 1.7e12, result ~ 1.7e15 < 9e15).
      const lwwTs = hlcTimestamp.l * 1000 + hlcTimestamp.c;

      // Merge with per-attribute LWW using originRegion as the nodeId tiebreaker.
      const mergedItem = itemState.merge(mutation.value, lwwTs, originRegion);

      // Apply to local store (suppressing replication of this write back by
      // publishing with originClusterId set — the CrossDCReplicator's loop
      // prevention will filter it).
      await this.store.put(this.config.tableName, mergedItem);

      // Publish to local ChangeFeed with originClusterId so the outbound
      // replicator skips it (loop prevention).
      this.localFeed.publish({
        type: 'put',
        key: itemKey,
        value: mergedItem,
        previousValue: mutation.previousValue,
        timestamp: Date.now(),
        originClusterId: originRegion,
      });
    } else if (mutation.type === 'delete') {
      // Delete wins — apply tombstone. The store.delete call needs a schema-
      // aware `Key` object, but the inbound mutation only carries an opaque
      // string key. Reconstruct via `previousValue`: a delete mutation MUST
      // carry the prior item, and the store's schema lets us pluck the key
      // attributes off it. Without `previousValue` we can't safely apply
      // the delete — log loudly and skip rather than silently no-op.
      const prev = mutation.previousValue;
      if (prev) {
        const schema = this.store.getSchema(this.config.tableName);
        const key: Key = { [schema.hashKey.name]: prev[schema.hashKey.name] };
        if (schema.sortKey) key[schema.sortKey.name] = prev[schema.sortKey.name];
        await this.store.delete(this.config.tableName, key);
      } else {
        process.stderr.write(
          `[GlobalTableReplicator] WARN: skipped cross-region delete for ` +
          `${this.config.tableName}/${mutation.key} — mutation lacked previousValue; ` +
          `the source region's ChangeFeed must include the deleted item for ` +
          `cross-region tombstones to apply.\n`
        );
      }
      this.itemStates.delete(mutation.key);

      // Publish delete to local feed with origin tag for loop prevention.
      this.localFeed.publish({
        type: 'delete',
        key: mutation.key,
        value: undefined,
        previousValue: mutation.previousValue,
        timestamp: Date.now(),
        originClusterId: originRegion,
      });
    }
  }

  /**
   * Register a local write in the LWW state tracker so that when a remote
   * write arrives for the same item, the merge is correct.
   */
  trackLocalWrite(itemKey: string, item: Item): void {
    let itemState = this.itemStates.get(itemKey);
    if (!itemState) {
      itemState = new ItemLWWState();
      this.itemStates.set(itemKey, itemState);
    }
    const hlcTs = this.hlc.tick();
    const lwwTs = hlcTs.l * 1000 + hlcTs.c;
    itemState.merge(item, lwwTs, this.config.localRegionId);
  }

  /** Generate a fresh local HLC timestamp for an outgoing mutation. */
  tickClock(): HLCTimestamp {
    return this.hlc.tick();
  }

  /** Update HLC with an inbound remote timestamp. */
  updateClock(remote: HLCTimestamp): HLCTimestamp {
    return this.hlc.update(remote);
  }

  /** Get replication lag for all remote regions. */
  async getLag(): Promise<Map<string, number>> {
    const result = new Map<string, number>();
    for (const [regionId, replicator] of this.replicators) {
      const samples = await replicator.lag();
      const totalLag = samples.reduce((sum, s) => sum + s.lag, 0);
      result.set(regionId, totalLag);
    }
    return result;
  }

  isStarted(): boolean {
    return this.started;
  }
}

