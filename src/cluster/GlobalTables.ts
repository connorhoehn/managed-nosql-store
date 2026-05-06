/**
 * Global Tables via multi-region replication + CRDT conflict resolution (F1 requirement).
 *
 * Enables active-active replication across regions with last-writer-wins conflict resolution.
 */

import { CrossDCReplicator, HybridLogicalClock } from 'distributed-core';
import type { DurableItemStore } from '../store/DurableItemStore';
import type { Item, AttributeValue } from '../types';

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
  private replicator: CrossDCReplicator;
  private itemStates: Map<string, ItemLWWState>; // itemKey -> LWW state

  constructor(store: DurableItemStore, config: GlobalTableConfig) {
    this.store = store;
    this.config = config;
    this.itemStates = new Map();

    // Initialize HLC for conflict-free timestamps
    this.hlc = new HybridLogicalClock({
      nodeId: config.localRegionId,
    });

    // Initialize cross-DC replicator
    this.replicator = new CrossDCReplicator({
      localDC: config.localRegionId,
      remoteDCs: config.remoteRegions.map(r => r.regionId),
    });
  }

  async start(): Promise<void> {
    await this.hlc.start();
    await this.replicator.start();

    // Subscribe to local ChangeFeed and stream to remote regions
    this.streamLocalChanges();

    // Subscribe to remote region streams
    this.subscribeToRemoteRegions();

    console.log(`[GlobalTables] Started replication for ${this.config.tableName}`);
  }

  async stop(): Promise<void> {
    await this.replicator.stop();
    await this.hlc.stop();
  }

  /**
   * Stream local mutations to remote regions.
   */
  private streamLocalChanges(): void {
    const changeFeed = this.store.getChangeFeed(this.config.tableName);
    const subscription = changeFeed.subscribe(null);

    (async () => {
      for await (const mutation of subscription) {
        // Tag with origin to prevent loops
        const replicationEvent = {
          originRegion: this.config.localRegionId,
          timestamp: this.hlc.now(),
          mutation,
        };

        // Replicate to all remote regions
        for (const remote of this.config.remoteRegions) {
          await this.replicator.send(remote.regionId, replicationEvent);
        }

        console.log(`[GlobalTables] Replicated ${mutation.type} to ${this.config.remoteRegions.length} regions`);
      }
    })();
  }

  /**
   * Subscribe to remote region streams and apply with CRDT merge.
   */
  private subscribeToRemoteRegions(): void {
    for (const remote of this.config.remoteRegions) {
      const stream = this.replicator.subscribe(remote.regionId);

      (async () => {
        for await (const event of stream) {
          // Skip if this event originated from us (loop prevention)
          if (event.originRegion === this.config.localRegionId) {
            continue;
          }

          // Update HLC with remote timestamp
          this.hlc.update(event.timestamp);

          // Apply with CRDT merge
          await this.applyRemoteMutation(event);
        }
      })();
    }
  }

  /**
   * Apply remote mutation with per-attribute LWW merge.
   */
  private async applyRemoteMutation(event: any): Promise<void> {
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
      this.itemStates.delete(mutation.key);

      console.log(`[GlobalTables] Applied remote delete from ${originRegion}`);
    }
  }
}
