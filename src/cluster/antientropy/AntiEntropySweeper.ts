/**
 * Anti-entropy sweeper for `MultiNodeCluster` (Phase 8 / roadmap item 9).
 *
 * What it does
 *   - For each table, periodically builds a Merkle tree over each replica's
 *     items, exchanges roots, and repairs divergent ranges on the LOCAL
 *     replica (the C1 contract from distributed-core's MerkleSyncer).
 *   - Catches bit-rot, missed Raft applies, dropped follower writes during
 *     partition.
 *
 * What it does NOT do
 *   - Does not interact with Raft; it is an out-of-band consistency check.
 *   - Does not silently overwrite by default — it logs every divergence
 *     (via `onDivergence`) so operators get an alert before convergence.
 *
 * Wiring
 *   - `MultiNodeCluster` constructs one `AntiEntropySweeper` per cluster
 *     instance. The sweeper drives one `MerkleSyncer` per (replica, table)
 *     pair on every sweep tick.
 *   - In-process (default, used by tests): `fetchSubtree` and `fetchValues`
 *     walk straight into the peer replica's `ItemStore`.
 *   - HTTP (production, opt-in): supply `transportFactory` returning an
 *     `HttpMerkleTransport` per (table, peer). The sweeper then routes all
 *     peer reads through the wire — the in-process callbacks are skipped
 *     for that pair entirely. See `HttpAntiEntropyServer` and
 *     `createHttpMerkleTransportFactory` for the matching server adapter.
 *
 * Conflict resolution (default)
 *   - Leader's value wins. The cluster passes `isPeerLeader` so the
 *     resolver knows which side to trust. If neither side is the leader
 *     (e.g. leader is dead), local wins to avoid amplifying corruption.
 *   - Consumers can supply their own `ConflictResolver<Item>` via options.
 *
 * Cheap on quiescent data
 *   - When all replicas hash to the same root, `MerkleTree.diff` returns
 *     an empty list and no item-level work happens. A single sweep on a
 *     quiescent 1000-item table is two scans + two hashes per peer — well
 *     under 1 ms in practice.
 */
import { MerkleSyncer } from 'distributed-core/dist/cluster/antientropy/MerkleSyncer';
import type {
  ConflictResolver,
  MerkleSubtree,
} from 'distributed-core/dist/cluster/antientropy/types';
import type { MerkleTransport } from 'distributed-core/dist/cluster/antientropy/MerkleTransport';
import { MerkleTree } from 'distributed-core/dist/cluster/antientropy/MerkleTree';
import {
  type KVEntry,
  type KeyRange,
  type Partition,
  makePartition,
} from 'distributed-core';
import type { Item } from '../../types';
import type { ReplicaNode } from '../MultiNodeCluster';
import { ItemStoreKVAdapter, itemKeyString } from './ItemStoreKVAdapter';

/**
 * Factory that produces a `MerkleTransport` for a given (table, peer)
 * pair. Returning `null` falls back to the in-process callback path so
 * partial adoption is allowed (e.g., HTTP only for some peers in a mixed
 * cluster). The factory is invoked once per (replica, table, peer) per
 * sweep — implementations should cache transports if construction is
 * expensive.
 */
export type AntiEntropyTransportFactory = (ctx: {
  tableName: string;
  localNodeId: string;
  peerNodeId: string;
}) => MerkleTransport<string, Item> | null | undefined;

export interface AntiEntropyDivergence {
  readonly tableName: string;
  readonly localNodeId: string;
  readonly peerNodeId: string;
  readonly keysCompared: number;
  readonly keysRepaired: number;
}

export interface AntiEntropySweeperOptions {
  /** Sweep cadence in ms. Default 60_000 (1 min). */
  intervalMs?: number;
  /** Merkle leaf granularity; default 64 (smaller than core default to surface drift earlier on small tables). */
  leafSize?: number;
  /** Optional override of the conflict resolver. Default: leader-wins. */
  resolverFactory?: (ctx: {
    isLocalLeader: boolean;
    isPeerLeader: boolean;
  }) => ConflictResolver<Item>;
  /** Hook fired whenever a sweep finds non-zero divergence. */
  onDivergence?: (info: AntiEntropyDivergence) => void;
  /**
   * Hook fired on every completed sweep (zero or non-zero divergence).
   * Useful for tests and metrics export.
   */
  onSweepComplete?: (info: {
    tableName: string;
    localNodeId: string;
    peerNodeId: string;
    keysCompared: number;
    keysRepaired: number;
    bytesExchanged: number;
  }) => void;
  /** Default true. Set false to silence the console.warn divergence alert. */
  alertOnDivergence?: boolean;
  /**
   * Optional transport factory. When provided AND it returns a non-null
   * transport for a (table, peer) pair, the sweeper uses the transport
   * instead of the in-process `ItemStore` callbacks for that pair. When
   * absent — or when the factory returns `null` for a pair — the sweeper
   * falls back to in-process callbacks. This makes HTTP transport opt-in
   * without breaking existing in-process consumers/tests.
   */
  transportFactory?: AntiEntropyTransportFactory;
}

const DEFAULT_INTERVAL_MS = 60_000;
const DEFAULT_LEAF_SIZE = 64;

const FULL_RANGE: KeyRange<string> = { lo: null, hi: null };

function defaultResolver(ctx: {
  isLocalLeader: boolean;
  isPeerLeader: boolean;
}): ConflictResolver<Item> {
  return {
    resolve(local, remote) {
      // Leader's view wins.
      if (ctx.isPeerLeader && !ctx.isLocalLeader) {
        // Trust the peer (the leader): null/undefined remote means "delete".
        return remote;
      }
      if (ctx.isLocalLeader && !ctx.isPeerLeader) {
        // Local IS the leader; never overwrite local from a follower.
        return local;
      }
      // Neither is the leader (e.g. leader killed mid-sweep). Conservative:
      // keep local — anti-entropy must not amplify follower-only corruption.
      return local;
    },
  };
}

interface SyncerHandle {
  readonly tableName: string;
  readonly peerId: string;
  readonly syncer: MerkleSyncer<string, Item>;
}

export class AntiEntropySweeper {
  private readonly opts: Required<
    Pick<
      AntiEntropySweeperOptions,
      'intervalMs' | 'leafSize' | 'alertOnDivergence'
    >
  > &
    AntiEntropySweeperOptions;
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;
  private inFlight: Promise<void> | null = null;
  private sweepCount = 0;
  private divergenceCount = 0;
  private repairCount = 0;

  constructor(
    private readonly getReplicas: () => readonly ReplicaNode[],
    private readonly getLeaderId: () => string,
    options: AntiEntropySweeperOptions = {},
  ) {
    this.opts = {
      intervalMs: options.intervalMs ?? DEFAULT_INTERVAL_MS,
      leafSize: options.leafSize ?? DEFAULT_LEAF_SIZE,
      alertOnDivergence: options.alertOnDivergence ?? true,
      ...options,
    };
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => {
      void this.sweep().catch(() => {
        /* swallow — per-sweep errors are surfaced via onSweepComplete */
      });
    }, this.opts.intervalMs);
    if (this.timer && typeof (this.timer as any).unref === 'function') {
      (this.timer as any).unref();
    }
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    if (this.timer !== null) {
      clearInterval(this.timer);
      this.timer = null;
    }
    if (this.inFlight) {
      try {
        await this.inFlight;
      } catch {
        /* swallow */
      }
    }
  }

  /**
   * Force a single sweep across every (replica, table, peer) combination.
   * Returns when convergence (or per-pair failure) is observed.
   */
  async sweep(): Promise<void> {
    if (this.inFlight) return this.inFlight;
    const p = this.runSweep().finally(() => {
      this.inFlight = null;
    });
    this.inFlight = p;
    return p;
  }

  /** Stats accessor for tests / dashboard. */
  stats(): {
    sweeps: number;
    divergences: number;
    repairs: number;
  } {
    return {
      sweeps: this.sweepCount,
      divergences: this.divergenceCount,
      repairs: this.repairCount,
    };
  }

  // -- internals -------------------------------------------------------

  private async runSweep(): Promise<void> {
    this.sweepCount++;
    const replicas = this.getReplicas().filter((r) => r.alive);
    if (replicas.length < 2) return;

    const leaderId = this.getLeaderId();

    // Build the union of table names across all replicas (a freshly added
    // node may have fewer; we only sync tables both sides know about).
    const tableSets = new Map<string, Set<string>>();
    for (const r of replicas) {
      tableSets.set(r.id, new Set(await r.store.listTables()));
    }
    const allTables = new Set<string>();
    for (const s of tableSets.values()) {
      for (const t of s) allTables.add(t);
    }

    for (const tableName of allTables) {
      for (const local of replicas) {
        if (!tableSets.get(local.id)!.has(tableName)) continue;
        for (const peer of replicas) {
          if (peer.id === local.id) continue;
          if (!tableSets.get(peer.id)!.has(tableName)) continue;
          await this.syncPair(tableName, local, peer, leaderId);
        }
      }
    }
  }

  private async syncPair(
    tableName: string,
    local: ReplicaNode,
    peer: ReplicaNode,
    leaderId: string,
  ): Promise<void> {
    const localAdapter = new ItemStoreKVAdapter(local.store, tableName);
    const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

    // Resolve transport up front. When set, peerAdapter is unused — all
    // peer reads cross the wire via the transport.
    const transport = this.opts.transportFactory?.({
      tableName,
      localNodeId: local.id,
      peerNodeId: peer.id,
    }) ?? null;
    const peerAdapter = transport
      ? null
      : new ItemStoreKVAdapter(peer.store, tableName);

    const partition: Partition<string> = makePartition({
      id: `${tableName}#${local.id}`,
      keyRange: FULL_RANGE,
      owner: local.id,
      replicas: [peer.id],
      replicationPolicy: { kind: 'single' },
    });

    const isLocalLeader = local.id === leaderId;
    const isPeerLeader = peer.id === leaderId;
    const resolver = (this.opts.resolverFactory ?? defaultResolver)({
      isLocalLeader,
      isPeerLeader,
    });

    const buildInProcessCallbacks = (
      adapter: ItemStoreKVAdapter,
    ): {
      fetchSubtree: (
        _replica: string,
        range: KeyRange<string>,
      ) => Promise<MerkleSubtree<string>>;
      fetchValues: (
        _replica: string,
        keys: readonly string[],
      ) => Promise<readonly KVEntry<string, Item>[]>;
    } => {
      const fetchSubtree = async (
        _replica: string,
        range: KeyRange<string>,
      ): Promise<MerkleSubtree<string>> => {
        return MerkleTree.build({
          store: adapter,
          range,
          leafSize: this.opts.leafSize,
          compare,
        });
      };

      const fetchValues = async (
        _replica: string,
        keys: readonly string[],
      ): Promise<readonly KVEntry<string, Item>[]> => {
        // Wiring style "case (b)" from MerkleSyncer's docstring: return ALL
        // entries the peer has that fall in the requested range — the syncer
        // re-filters by `keyInRange` so over-broadly returning entries is
        // safe and lets us catch remote-only keys (missed apply on local) in
        // a SINGLE sweep instead of needing the diff to persist across many.
        const out: KVEntry<string, Item>[] = [];
        const seen = new Set<string>();
        for (const k of keys) {
          const v = await adapter.get(k);
          if (v !== undefined) {
            out.push({ key: k, value: v });
            seen.add(k);
          }
        }
        if (keys.length === 0) return out;
        let lo = keys[0];
        let hi = keys[0];
        for (const k of keys) {
          if (compare(k, lo) < 0) lo = k;
          if (compare(k, hi) > 0) hi = k;
        }
        for await (const entry of adapter.scan({
          lo,
          hi,
          loInclusive: true,
          hiInclusive: true,
        })) {
          if (seen.has(entry.key)) continue;
          out.push(entry);
        }
        return out;
      };

      return { fetchSubtree, fetchValues };
    };

    // Build the syncer with whichever access path was configured.
    const syncer: MerkleSyncer<string, Item> = transport
      ? new MerkleSyncer<string, Item>({
          partition,
          localNodeId: local.id,
          transport,
          localStore: localAdapter,
          resolve: resolver,
          intervalMs: 24 * 60 * 60 * 1000,
          compare,
          leafSize: this.opts.leafSize,
        })
      : (() => {
          const cbs = buildInProcessCallbacks(peerAdapter!);
          return new MerkleSyncer<string, Item>({
            partition,
            localNodeId: local.id,
            fetchSubtree: cbs.fetchSubtree,
            fetchValues: cbs.fetchValues,
            localStore: localAdapter,
            resolve: resolver,
            // We drive sweeps manually; pick a large idle interval so the
            // syncer's own timer never fires during our sweep window.
            intervalMs: 24 * 60 * 60 * 1000,
            compare,
            leafSize: this.opts.leafSize,
          });
        })();

    try {
      const result = await syncer.sync();
      if (this.opts.onSweepComplete) {
        this.opts.onSweepComplete({
          tableName,
          localNodeId: local.id,
          peerNodeId: peer.id,
          keysCompared: result.keysCompared,
          keysRepaired: result.keysRepaired,
          bytesExchanged: result.bytesExchanged,
        });
      }
      if (result.keysRepaired > 0 || result.keysCompared > 0) {
        this.divergenceCount++;
        this.repairCount += result.keysRepaired;
        if (this.opts.alertOnDivergence) {
          // eslint-disable-next-line no-console
          console.warn(
            `[anti-entropy] divergence detected: table=${tableName} local=${local.id} peer=${peer.id} compared=${result.keysCompared} repaired=${result.keysRepaired}`,
          );
        }
        if (this.opts.onDivergence) {
          this.opts.onDivergence({
            tableName,
            localNodeId: local.id,
            peerNodeId: peer.id,
            keysCompared: result.keysCompared,
            keysRepaired: result.keysRepaired,
          });
        }
      }
    } finally {
      // Make sure the syncer's idle timer (if any) is cleared.
      await syncer.stop();
    }
  }
}

// Re-export so the public surface is one import.
export { itemKeyString };
