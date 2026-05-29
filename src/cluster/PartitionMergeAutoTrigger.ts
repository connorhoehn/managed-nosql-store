/**
 * PartitionMergeAutoTrigger — automatically merges adjacent partitions
 * when both are underutilized for a sustained period.
 *
 * Trigger conditions:
 *   - Two adjacent partitions both below 20% utilization
 *   - Condition sustained for 15+ minutes
 *
 * When triggered, the two partitions are merged into one that covers the
 * combined key range and is assigned to the owner of the first partition.
 *
 * Integration:
 *   - Uses the CapacityManager's PartitionLoadTracker for utilization data
 *   - Operates on distributed-core's InMemoryPartitionMap
 *   - Runs as a background check on a configurable interval
 *   - Hook into cluster startup path via `start()` / `stop()`
 */

import { InMemoryPartitionMap, makePartition } from 'distributed-core';
import type { Partition } from 'distributed-core';
import type { PartitionId } from 'distributed-core/persistence';
import { CapacityManager } from '../capacity/CapacityManager';

// ─── Types ──────────────────────────────────────────────────────────────────

export interface PartitionMergeAutoTriggerConfig {
  /**
   * Utilization threshold below which a partition is considered underutilized.
   * Default: 0.20 (20%).
   */
  utilizationThreshold?: number;

  /**
   * Duration (ms) that both adjacent partitions must remain below the
   * threshold before a merge is triggered. Default: 15 minutes.
   */
  sustainedDurationMs?: number;

  /**
   * How often (ms) the background check runs. Default: 60 seconds.
   */
  checkIntervalMs?: number;

  /**
   * Name of the table whose partitions are being managed.
   * Required for looking up utilization in the CapacityManager.
   */
  tableName: string;

  /**
   * Provisioned capacity per second (RCU+WCU combined) per partition.
   * Used to compute utilization ratio from the CapacityManager stats.
   * Default: 100.
   */
  provisionedCapacityPerPartition?: number;
}

export interface MergeCandidate {
  partitionA: Partition;
  partitionB: Partition;
  utilizationA: number;
  utilizationB: number;
  /** Timestamp when both first became underutilized. */
  firstDetectedAt: number;
}

export interface MergeEvent {
  mergedPartitionId: PartitionId;
  sourcePartitionA: PartitionId;
  sourcePartitionB: PartitionId;
  timestamp: number;
}

// ─── PartitionMergeAutoTrigger ──────────────────────────────────────────────

export class PartitionMergeAutoTrigger {
  private readonly partitionMap: InMemoryPartitionMap<string>;
  private readonly capacityManager: CapacityManager;
  private readonly config: Required<PartitionMergeAutoTriggerConfig>;
  private readonly pendingMerges = new Map<string, number>(); // pairKey -> firstDetectedAt
  private readonly mergeHistory: MergeEvent[] = [];
  private checkInterval: ReturnType<typeof setInterval> | null = null;
  private started = false;
  /** Clock override for testing. */
  private nowFn: () => number;

  constructor(
    partitionMap: InMemoryPartitionMap<string>,
    capacityManager: CapacityManager,
    config: PartitionMergeAutoTriggerConfig,
    options?: { nowFn?: () => number },
  ) {
    this.partitionMap = partitionMap;
    this.capacityManager = capacityManager;
    this.config = {
      utilizationThreshold: config.utilizationThreshold ?? 0.20,
      sustainedDurationMs: config.sustainedDurationMs ?? 15 * 60 * 1000,
      checkIntervalMs: config.checkIntervalMs ?? 60_000,
      tableName: config.tableName,
      provisionedCapacityPerPartition: config.provisionedCapacityPerPartition ?? 100,
    };
    this.nowFn = options?.nowFn ?? (() => Date.now());
  }

  /**
   * Start the background check. Runs `evaluateAndMerge()` on the configured
   * interval.
   */
  start(): void {
    if (this.started) return;
    this.started = true;
    this.checkInterval = setInterval(
      () => this.evaluateAndMerge(),
      this.config.checkIntervalMs,
    );
  }

  /**
   * Stop the background check and release timers.
   */
  stop(): void {
    if (!this.started) return;
    if (this.checkInterval) {
      clearInterval(this.checkInterval);
      this.checkInterval = null;
    }
    this.started = false;
  }

  /**
   * Manually run a single evaluation cycle. Useful for testing without
   * waiting for the interval.
   *
   * Returns the list of merges that were executed in this cycle.
   */
  evaluateAndMerge(): MergeEvent[] {
    const partitions = this.partitionMap.list();
    if (partitions.length < 2) return [];

    const now = this.nowFn();
    const executedMerges: MergeEvent[] = [];
    const currentPairKeys = new Set<string>();

    // Check all adjacent pairs
    for (let i = 0; i < partitions.length - 1; i++) {
      const a = partitions[i];
      const b = partitions[i + 1];

      const utilA = this.getPartitionUtilization(a.id);
      const utilB = this.getPartitionUtilization(b.id);

      const pairKey = `${a.id}|${b.id}`;
      currentPairKeys.add(pairKey);

      if (utilA < this.config.utilizationThreshold && utilB < this.config.utilizationThreshold) {
        // Both underutilized — track or check sustained duration
        if (!this.pendingMerges.has(pairKey)) {
          this.pendingMerges.set(pairKey, now);
        } else {
          const firstDetected = this.pendingMerges.get(pairKey)!;
          const elapsed = now - firstDetected;

          if (elapsed >= this.config.sustainedDurationMs) {
            // Sustained long enough — execute merge
            const mergeEvent = this.executeMerge(a, b, now);
            if (mergeEvent) {
              executedMerges.push(mergeEvent);
              this.pendingMerges.delete(pairKey);
              // After merging, the partition list has changed; break and
              // let the next cycle pick up further merges.
              break;
            }
          }
        }
      } else {
        // One or both recovered — remove from pending
        this.pendingMerges.delete(pairKey);
      }
    }

    // Clean up stale pending entries for pairs that no longer exist
    for (const key of this.pendingMerges.keys()) {
      if (!currentPairKeys.has(key)) {
        this.pendingMerges.delete(key);
      }
    }

    return executedMerges;
  }

  /**
   * Get history of all merges that have been executed.
   */
  getMergeHistory(): readonly MergeEvent[] {
    return this.mergeHistory;
  }

  /**
   * Get currently pending merge candidates (pairs being tracked but not yet
   * past the sustained duration threshold).
   */
  getPendingCandidates(): MergeCandidate[] {
    const partitions = this.partitionMap.list();
    const candidates: MergeCandidate[] = [];

    for (const [pairKey, firstDetectedAt] of this.pendingMerges) {
      const [idA, idB] = pairKey.split('|');
      const a = partitions.find(p => p.id === idA);
      const b = partitions.find(p => p.id === idB);
      if (a && b) {
        candidates.push({
          partitionA: a,
          partitionB: b,
          utilizationA: this.getPartitionUtilization(a.id),
          utilizationB: this.getPartitionUtilization(b.id),
          firstDetectedAt,
        });
      }
    }

    return candidates;
  }

  /**
   * Check if the trigger is currently running.
   */
  isRunning(): boolean {
    return this.started;
  }

  // ─── Private ──────────────────────────────────────────────────────────────

  /**
   * Get utilization for a partition from the CapacityManager.
   * Returns a number between 0.0 and 1.0+.
   */
  private getPartitionUtilization(partitionId: string): number {
    const stats = this.capacityManager.getPartitionStats(this.config.tableName);
    const stat = stats.get(partitionId);
    if (!stat) return 0; // No traffic = 0% utilization
    return Math.max(stat.readUtil, stat.writeUtil);
  }

  /**
   * Execute the merge of two adjacent partitions.
   *
   * Creates a new merged partition with:
   *   - Combined key range (A.lo to B.hi)
   *   - Owner from partition A
   *   - Combined replica set (deduplicated)
   *   - Bumped version
   *
   * Removes the two source partitions from the map and inserts the merged one.
   */
  private executeMerge(a: Partition<string>, b: Partition<string>, now: number): MergeEvent | null {
    const mergedId = `${a.id}+${b.id}` as PartitionId;

    // Combine replicas (deduplicated)
    const replicaSet = new Set<string>([...a.replicas, ...b.replicas]);
    // Remove the owner from replicas if present
    replicaSet.delete(a.owner);

    const mergedPartition = makePartition<string>({
      id: mergedId,
      keyRange: { lo: a.keyRange.lo, hi: b.keyRange.hi },
      owner: a.owner,
      replicas: Array.from(replicaSet),
      replicationPolicy: a.replicationPolicy,
      version: Math.max(a.version, b.version) + 1,
    });

    // Remove originals, insert merged
    this.partitionMap.remove(a.id);
    this.partitionMap.remove(b.id);
    this.partitionMap.upsert(mergedPartition);

    const event: MergeEvent = {
      mergedPartitionId: mergedId,
      sourcePartitionA: a.id,
      sourcePartitionB: b.id,
      timestamp: now,
    };
    this.mergeHistory.push(event);

    return event;
  }
}
