/**
 * GlobalTablesRegistry — node-local control plane for DynamoDB Global Tables.
 *
 * Tracks the set of tables registered as global, the regions they replicate
 * to, and the per-table replication state. Wires into the user-facing
 * `ItemStore` so:
 *
 *   - Outbound: local writes flow through ItemStore.put / .delete, which
 *     trigger the registered `WriteObserver`. The observer ships each
 *     mutation to all peer regions via the configured transport. Skips
 *     writes carrying an `originRegion` tag (loop prevention — those
 *     mutations came from a peer and have already been shipped).
 *   - Inbound: `applyInbound(event)` calls store.put / store.delete with
 *     `originRegion=<source region>` so the local apply doesn't re-ship,
 *     AND the receiving region's user-facing stream fires (consumers in
 *     region B see region A's writes as INSERT/MODIFY/REMOVE events).
 *   - Conflict resolution: per-attribute LWW via `ItemLWWState` (the
 *     library primitive from `src/cluster/GlobalTables.ts`).
 *
 * Per-attribute LWW guarantees deterministic convergence: with `(HLC, region)`
 * tie-break, every region eventually agrees on every attribute value
 * regardless of arrival order.
 *
 * In-memory per node in this implementation; Raft-coordinated membership
 * is a follow-up.
 */
import type { ItemStore, WriteObserver } from '../store/ItemStore';
import { HybridLogicalClock } from 'distributed-core/dist/crdt/HybridLogicalClock';
import type { HLCTimestamp } from 'distributed-core/dist/crdt/HybridLogicalClock';
import type { Mutation } from 'distributed-core/dist/cluster/changefeed/ChangeFeed';
import { ItemLWWState, ReplicationEvent, ReplicationTransport } from '../cluster/GlobalTables';
import { ResourceInUseException, ResourceNotFoundException, ValidationException } from '../errors';
import type { Item, Key } from '../types';

export type ReplicaStatus = 'CREATING' | 'UPDATING' | 'DELETING' | 'ACTIVE';

export interface ReplicaInfo {
  /** AWS-shape region identifier (e.g. "us-east-1"). */
  regionId: string;
  /** Replication endpoint URL (e.g. "https://node2.example.com"). */
  endpoint: string;
  status: ReplicaStatus;
  createdAt: number;
  /** Epoch-ms when the replica was last detected unreachable. Populated by transport-heartbeat failure hooks. */
  lastUnreachableAt?: number;
}

export interface GlobalTableEntry {
  globalTableName: string;
  globalTableStatus: 'CREATING' | 'UPDATING' | 'DELETING' | 'ACTIVE';
  globalTableArn: string;
  createdAt: number;
  replicas: Map<string, ReplicaInfo>;
  settings: { replicationGroupUpdatesPending: boolean };
  /** Per-key LWW state used to deterministically merge concurrent writes. */
  lwwStates: Map<string, ItemLWWState>;
}

export interface RegisterGlobalTableInput {
  globalTableName: string;
  replicationGroup: Array<{ regionName: string; endpoint?: string }>;
  localRegionId: string;
}

export interface AddReplicaInput {
  globalTableName: string;
  regionName: string;
  endpoint?: string;
}

export interface RemoveReplicaInput {
  globalTableName: string;
  regionName: string;
}

export type TransportFactory = (regionId: string, endpoint: string) => ReplicationTransport;

export class GlobalTablesRegistry {
  /** globalTableName → entry */
  private tables = new Map<string, GlobalTableEntry>();
  /** One write-observer registration per (table, install) — disposed on stop(). */
  private observerUnregister: (() => void) | undefined;
  private hlc: HybridLogicalClock;

  /**
   * Optional gate that decides whether THIS node should ship outbound
   * replications. In a multi-node Raft cluster every node observes the
   * same writes (they all apply the same log), but only ONE node should
   * ship to peer regions to avoid duplicate cross-region deliveries.
   * Wire `isLeader()` here in clustered mode; leave undefined for single-
   * node deployments (always ship).
   */
  private shouldShip: () => boolean = () => true;

  constructor(
    private store: ItemStore,
    private localRegionId: string,
    private transportFactory: TransportFactory,
  ) {
    this.hlc = new HybridLogicalClock(localRegionId, 60_000);
  }

  /**
   * Set the leader-only-shipping gate. Call with `() => raftNode.isLeader()`
   * in clustered deployments to ensure only one node per cluster ships
   * outbound replications.
   */
  setShipGate(fn: () => boolean): void {
    this.shouldShip = fn;
  }

  setLocalRegionId(regionId: string): void {
    this.localRegionId = regionId;
  }
  getLocalRegionId(): string {
    return this.localRegionId;
  }

  /**
   * Install the write observer on the underlying ItemStore. Idempotent.
   * Called automatically on first createGlobalTable; safe to call again.
   */
  private installObserverIfNeeded(): void {
    if (this.observerUnregister) return;
    const observer: WriteObserver = {
      onPut: (tableName, _keyString, item, _old, originRegion) => {
        const entry = this.tables.get(tableName);
        if (!entry) return; // not a global table — no-op
        if (originRegion && originRegion !== this.localRegionId) {
          // Inbound replication; do not re-ship.
          return;
        }
        if (!this.shouldShip()) return; // leader-only gate in clustered mode
        // Local write — ship to all peer regions. Fire-and-forget; failures
        // are surfaced by the transport (no retries here — the transport
        // is responsible for at-least-once if it cares). Use the local key
        // string for routing on the receiving side.
        const itemKey = this.itemKey(tableName, item);
        const hlcTs = this.hlc.tick();
        // Track this local write in lwwStates so subsequent inbound events
        // from peer regions merge correctly against the current local value.
        // Without this update, a remote write arriving after a local write
        // would always overwrite (merge sees empty state) even if the local
        // write has a higher HLC timestamp.
        let state = entry.lwwStates.get(itemKey);
        if (!state) {
          state = new ItemLWWState();
          entry.lwwStates.set(itemKey, state);
        }
        const lwwTs = hlcTs.l * 1000 + hlcTs.c;
        state.merge(item, lwwTs, this.localRegionId);
        const mutation: Mutation<string, Item> = {
          type: 'put',
          key: itemKey,
          value: item,
          previousValue: undefined,
          timestamp: Date.now(),
        };
        void this.shipMutation(entry, mutation, hlcTs);
      },
      onDelete: (tableName, _keyString, old, originRegion) => {
        const entry = this.tables.get(tableName);
        if (!entry) return;
        if (originRegion && originRegion !== this.localRegionId) return;
        if (!this.shouldShip()) return;
        if (!old) return; // best-effort: nothing to ship without prior state
        const itemKey = this.itemKey(tableName, old);
        const hlcTs = this.hlc.tick();
        const mutation: Mutation<string, Item> = {
          type: 'delete',
          key: itemKey,
          value: undefined,
          previousValue: old,
          timestamp: Date.now(),
        };
        void this.shipMutation(entry, mutation, hlcTs);
      },
    };
    this.observerUnregister = this.store.addWriteObserver(observer);
  }

  private itemKey(tableName: string, item: Item): string {
    // Use the same encoding the store uses internally — opaque to callers,
    // but stable for round-trip apply on the receiving side.
    const schema = this.store.describeTable(tableName);
    const parts: unknown[] = [item[schema.hashKey.name]];
    if (schema.sortKey) parts.push(item[schema.sortKey.name]);
    return JSON.stringify(parts);
  }

  private async shipMutation(
    entry: GlobalTableEntry,
    mutation: Mutation<string, Item>,
    hlcTs: HLCTimestamp,
  ): Promise<void> {
    const event: ReplicationEvent = {
      tableName: entry.globalTableName,
      mutation,
      hlcTimestamp: hlcTs,
      originRegion: this.localRegionId,
    };
    // Ship to every peer in parallel. Catches per-target errors so a single
    // unreachable replica doesn't block the others.
    const sends: Array<Promise<void>> = [];
    for (const replica of entry.replicas.values()) {
      if (replica.regionId === this.localRegionId) continue;
      if (replica.status === 'DELETING') continue;
      const send = this.transportFactory(replica.regionId, replica.endpoint);
      sends.push(send(replica.regionId, event).catch(() => { /* logged at transport */ }));
    }
    await Promise.allSettled(sends);
  }

  async createGlobalTable(input: RegisterGlobalTableInput): Promise<GlobalTableEntry> {
    if (this.tables.has(input.globalTableName)) {
      throw new ResourceInUseException(`Global table already exists: ${input.globalTableName}`);
    }
    try {
      this.store.describeTable(input.globalTableName);
    } catch {
      throw new ResourceNotFoundException(`Table not found: ${input.globalTableName}`);
    }
    if (!input.replicationGroup.find(r => r.regionName === input.localRegionId)) {
      throw new ValidationException(
        `ReplicationGroup must include the local region "${input.localRegionId}"`,
      );
    }

    const now = Date.now();
    const replicas = new Map<string, ReplicaInfo>();
    for (const r of input.replicationGroup) {
      replicas.set(r.regionName, {
        regionId: r.regionName,
        endpoint: r.endpoint ?? '',
        status: 'ACTIVE',
        createdAt: now,
      });
    }
    const entry: GlobalTableEntry = {
      globalTableName: input.globalTableName,
      globalTableStatus: 'ACTIVE',
      globalTableArn: `arn:aws:dynamodb::000000000000:global-table/${input.globalTableName}`,
      createdAt: now,
      replicas,
      settings: { replicationGroupUpdatesPending: false },
      lwwStates: new Map(),
    };
    this.tables.set(input.globalTableName, entry);
    this.installObserverIfNeeded();
    return entry;
  }

  describeGlobalTable(globalTableName: string): GlobalTableEntry {
    const entry = this.tables.get(globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${globalTableName}`);
    return entry;
  }

  /** Non-throwing variant of describeGlobalTable. Returns undefined when the table is not a global table. */
  tryDescribe(globalTableName: string): GlobalTableEntry | undefined {
    return this.tables.get(globalTableName);
  }

  listGlobalTables(): GlobalTableEntry[] {
    return Array.from(this.tables.values());
  }

  async addReplica(input: AddReplicaInput): Promise<GlobalTableEntry> {
    const entry = this.tables.get(input.globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${input.globalTableName}`);
    if (entry.replicas.has(input.regionName)) {
      throw new ResourceInUseException(`Replica ${input.regionName} already exists for ${input.globalTableName}`);
    }
    entry.replicas.set(input.regionName, {
      regionId: input.regionName,
      endpoint: input.endpoint ?? '',
      status: 'ACTIVE',
      createdAt: Date.now(),
    });
    return entry;
  }

  async removeReplica(input: RemoveReplicaInput): Promise<GlobalTableEntry> {
    const entry = this.tables.get(input.globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${input.globalTableName}`);
    if (!entry.replicas.has(input.regionName)) {
      throw new ResourceNotFoundException(`Replica ${input.regionName} not in ${input.globalTableName}`);
    }
    if (input.regionName === this.localRegionId) {
      throw new ValidationException('Cannot remove the local region from a global table');
    }
    entry.replicas.delete(input.regionName);
    return entry;
  }

  /**
   * Apply an inbound replication event from a peer region. Routes the
   * mutation through ItemStore.put / ItemStore.delete with
   * `originRegion=<source>` so:
   *   1. The user-facing stream on this node fires (downstream consumers
   *      see the replicated mutation as INSERT/MODIFY/REMOVE).
   *   2. The write observer registered above SKIPS re-shipping because
   *      originRegion !== localRegionId (loop prevention).
   *
   * Conflict resolution: per-attribute LWW via `ItemLWWState`. Each
   * inbound mutation's HLC + originRegion forms the LWW tuple; the merged
   * item is what we actually write. Local-only writes also update LWW
   * state so subsequent peer mutations merge against the latest local
   * view.
   */
  async applyInbound(event: ReplicationEvent): Promise<void> {
    const entry = this.tables.get(event.tableName);
    if (!entry) {
      throw new ResourceNotFoundException(`No global table for: ${event.tableName}`);
    }
    this.hlc.update(event.hlcTimestamp);
    const lwwTs = event.hlcTimestamp.l * 1000 + event.hlcTimestamp.c;

    if (event.mutation.type === 'put' && event.mutation.value) {
      const itemKey = event.mutation.key;
      let state = entry.lwwStates.get(itemKey);
      if (!state) {
        state = new ItemLWWState();
        entry.lwwStates.set(itemKey, state);
      }
      const merged = state.merge(event.mutation.value, lwwTs, event.originRegion);
      this.store.put(event.tableName, merged, { originRegion: event.originRegion });
    } else if (event.mutation.type === 'delete') {
      const prev = event.mutation.previousValue;
      if (!prev) {
        // Cross-region tombstones need a previousValue so we can derive
        // the key; the source region's ChangeFeed should always emit one.
        // Drop silently rather than corrupt local state.
        return;
      }
      const schema = this.store.describeTable(event.tableName);
      const key: Key = { [schema.hashKey.name]: prev[schema.hashKey.name] };
      if (schema.sortKey) key[schema.sortKey.name] = prev[schema.sortKey.name];
      this.store.delete(event.tableName, key, { originRegion: event.originRegion });
      entry.lwwStates.delete(event.mutation.key);
    }
  }

  /** Stop the registry: tear down write observer, clear state. */
  async stop(): Promise<void> {
    if (this.observerUnregister) {
      this.observerUnregister();
      this.observerUnregister = undefined;
    }
    this.tables.clear();
  }
}
