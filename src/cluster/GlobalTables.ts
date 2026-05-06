/**
 * Global Tables via multi-region replication + CRDT conflict resolution (F1 requirement).
 *
 * Enables active-active replication across regions with last-writer-wins conflict resolution.
 *
 * NOTE: This module is scaffolding. The current `distributed-core`
 * `CrossDCReplicator` API has a different surface (`apply` callback,
 * `cursorStore`, `sourceFeeds` per-partition) than the `send`/`subscribe`
 * shape this file was written against. `HybridLogicalClock` is also a pure
 * value object now (no `start`/`stop`; emit-time helper is `tick()`).
 *
 * The class shells preserve the public surface so that follow-up work can
 * implement the bodies without changing call-site signatures. `start()`
 * throws an explicit "not implemented" error rather than crashing with a
 * confusing TypeError when constructing `CrossDCReplicator`.
 *
 * The local LWW data structures (LWWRegister, ItemLWWState) are kept
 * intact — they're correct and will be reused by the real implementation.
 */

import { HybridLogicalClock } from 'distributed-core';
import type { HLCTimestamp } from 'distributed-core';
import type { DurableItemStore } from '../store/DurableItemStore';
import type { Item, Key, AttributeValue } from '../types';

/**
 * Simple LWW (Last-Write-Wins) Register for conflict resolution.
 * Uses HybridLogicalClock for total ordering of concurrent writes.
 */
class LWWRegister<T> {
  private value: T;
  private timestamp: bigint;
  private nodeId: string;

  constructor(initialValue: T, timestamp: bigint, nodeId: string) {
    this.value = initialValue;
    this.timestamp = timestamp;
    this.nodeId = nodeId;
  }

  /**
   * Update with new value and timestamp.
   * Returns true if update was accepted (newer timestamp wins).
   */
  update(newValue: T, newTimestamp: bigint, sourceNode: string): boolean {
    if (newTimestamp > this.timestamp) {
      this.value = newValue;
      this.timestamp = newTimestamp;
      this.nodeId = sourceNode;
      return true;
    } else if (newTimestamp === this.timestamp) {
      // Tie-break by node ID (lexicographic)
      if (sourceNode > this.nodeId) {
        this.value = newValue;
        this.nodeId = sourceNode;
        return true;
      }
    }
    return false;
  }

  getValue(): T {
    return this.value;
  }

  getTimestamp(): bigint {
    return this.timestamp;
  }
}

/**
 * Per-attribute LWW conflict resolution for DynamoDB items.
 */
class ItemLWWState {
  private attributes: Map<string, LWWRegister<AttributeValue>>;

  constructor() {
    this.attributes = new Map();
  }

  /**
   * Merge incoming item with local state using per-attribute LWW.
   */
  merge(item: Item, timestamp: bigint, sourceNode: string): Item {
    const merged: Item = {};

    // Merge incoming attributes
    for (const [attrName, attrValue] of Object.entries(item)) {
      let register = this.attributes.get(attrName);
      if (!register) {
        register = new LWWRegister(attrValue, timestamp, sourceNode);
        this.attributes.set(attrName, register);
      } else {
        register.update(attrValue, timestamp, sourceNode);
      }
      merged[attrName] = register.getValue();
    }

    // Include local attributes not in incoming item
    for (const [attrName, register] of this.attributes.entries()) {
      if (!(attrName in merged)) {
        merged[attrName] = register.getValue();
      }
    }

    return merged;
  }

  getItem(): Item {
    const item: Item = {};
    for (const [attrName, register] of this.attributes.entries()) {
      item[attrName] = register.getValue();
    }
    return item;
  }
}

export interface GlobalTableConfig {
  localRegionId: string;
  remoteRegions: Array<{ regionId: string; endpoint: string }>;
  tableName: string;
}

/**
 * Global Table replication manager.
 * Streams ChangeFeed mutations to remote regions, applies remote mutations with CRDT merge.
 */
export class GlobalTableReplicator {
  private store: DurableItemStore;
  private config: GlobalTableConfig;
  private hlc: HybridLogicalClock;
  private itemStates: Map<string, ItemLWWState>; // itemKey -> LWW state
  private started = false;

  constructor(store: DurableItemStore, config: GlobalTableConfig) {
    this.store = store;
    this.config = config;
    this.itemStates = new Map();

    // Initialize HLC for conflict-free timestamps. `HybridLogicalClock`
    // constructor takes `(nodeId, maxClockDriftMs?, now?)`.
    this.hlc = new HybridLogicalClock(config.localRegionId);
  }

  async start(): Promise<void> {
    // distributed-core's CrossDCReplicator requires per-partition source
    // ChangeFeeds, a CrossDCCursorStore, and an `apply` callback that does
    // the actual remote RPC — wiring belongs to a follow-up task.
    throw new Error(
      `GlobalTableReplicator.start: not implemented for table ${this.config.tableName} (local=${this.config.localRegionId}, remote=${this.config.remoteRegions.length}) — pending real CrossDCReplicator wiring`
    );
  }

  async stop(): Promise<void> {
    this.started = false;
  }

  /**
   * Apply remote mutation with per-attribute LWW merge. Exposed for tests
   * and future call sites; the real wiring will subscribe to the remote
   * region stream and call this on each inbound event.
   */
  async applyRemoteMutation(event: {
    mutation: { type: 'put'; key: string; value: Item } | { type: 'delete'; key: Key };
    timestamp: bigint;
    originRegion: string;
  }): Promise<void> {
    const { mutation, timestamp, originRegion } = event;

    if (mutation.type === 'put') {
      const itemKey = mutation.key;
      let itemState = this.itemStates.get(itemKey);
      if (!itemState) {
        itemState = new ItemLWWState();
        this.itemStates.set(itemKey, itemState);
      }

      // Merge with per-attribute LWW
      const mergedItem = itemState.merge(mutation.value, timestamp, originRegion);

      // Apply to local store
      await this.store.put(this.config.tableName, mergedItem);

      console.log(`[GlobalTables] Merged remote write from ${originRegion}`);
    } else if (mutation.type === 'delete') {
      // Delete wins (tombstone)
      await this.store.delete(this.config.tableName, mutation.key);
      this.itemStates.delete(JSON.stringify(mutation.key));

      console.log(`[GlobalTables] Applied remote delete from ${originRegion}`);
    }
  }

  /**
   * Generate a fresh local HLC timestamp for an outgoing mutation.
   */
  tickClock(): HLCTimestamp {
    return this.hlc.tick();
  }

  /**
   * Update HLC with an inbound remote timestamp.
   */
  updateClock(remote: HLCTimestamp): HLCTimestamp {
    return this.hlc.update(remote);
  }
}
