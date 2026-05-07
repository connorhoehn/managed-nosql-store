/**
 * ReadRepairManager — inline read repair for quorum reads.
 *
 * After a quorum read selects the freshest response (LWW), this manager
 * asynchronously writes the fresh value back to any replica that returned
 * a stale version. This is fire-and-forget: the read response is not
 * blocked by the repair writes.
 *
 * Design:
 *   - A `CapturingAggregator` wraps the real aggregator and records the
 *     individual responses from each replica during aggregation.
 *   - After `QuorumProtocol.execute()` returns, the layer inspects the
 *     captured responses to identify stale replicas.
 *   - For each stale replica, an async write of the freshest value is
 *     dispatched via the replica transport (fire-and-forget).
 *   - Repair failures are silently swallowed (they'll be corrected on
 *     the next read or by anti-entropy).
 */

import type { ResponseAggregator } from 'distributed-core';
import type { QuorumOp, QuorumOpResponse, ReplicaTransport } from './QuorumIntegration';

// ─── Capturing Aggregator ───────────────────────────────────────────────────

/**
 * Wraps a ResponseAggregator and captures all individual responses that
 * were passed to `aggregate()`. After aggregation, consumers can inspect
 * `lastResponses` to determine which replicas were stale.
 */
export class CapturingAggregator implements ResponseAggregator<QuorumOpResponse> {
  private readonly inner: ResponseAggregator<QuorumOpResponse>;
  private _lastResponses: readonly QuorumOpResponse[] = [];

  constructor(inner: ResponseAggregator<QuorumOpResponse>) {
    this.inner = inner;
  }

  aggregate(responses: readonly QuorumOpResponse[]): QuorumOpResponse {
    this._lastResponses = responses;
    return this.inner.aggregate(responses);
  }

  /**
   * The responses from the most recent aggregation call.
   * Resets on each new `aggregate()` invocation.
   */
  get lastResponses(): readonly QuorumOpResponse[] {
    return this._lastResponses;
  }

  /**
   * Clear captured responses (to avoid holding references longer than needed).
   */
  clear(): void {
    this._lastResponses = [];
  }
}

// ─── Read Repair Manager ────────────────────────────────────────────────────

export interface ReadRepairStats {
  repairsAttempted: number;
  repairsSucceeded: number;
  repairsFailed: number;
}

export interface ReadRepairManagerConfig {
  /** Enable/disable read repair. Default: true. */
  enabled?: boolean;
}

/**
 * Manages asynchronous read repair for stale replicas detected during
 * quorum reads.
 */
export class ReadRepairManager {
  private readonly transport: ReplicaTransport;
  private readonly localNodeId: string;
  private readonly enabled: boolean;
  private stats: ReadRepairStats = {
    repairsAttempted: 0,
    repairsSucceeded: 0,
    repairsFailed: 0,
  };

  constructor(
    transport: ReplicaTransport,
    localNodeId: string,
    config?: ReadRepairManagerConfig,
  ) {
    this.transport = transport;
    this.localNodeId = localNodeId;
    this.enabled = config?.enabled ?? true;
  }

  /**
   * Inspect quorum read responses and trigger async repair for stale replicas.
   *
   * Staleness detection uses two signals:
   *   1. Timestamp divergence: a replica returned a lower timestamp than the winner.
   *   2. Content divergence: a replica returned a different item than the winner.
   *
   * Any replica that is stale by either signal receives an async write-back
   * of the winner's item.
   *
   * This method is fire-and-forget: it returns immediately and does not
   * block on the repair writes completing.
   *
   * @param winner - The aggregated (freshest) response.
   * @param allResponses - All individual replica responses from the quorum read.
   * @param tableName - The table being read from.
   * @param key - The key being read (for constructing the repair op).
   */
  maybeRepair(
    winner: QuorumOpResponse,
    allResponses: readonly QuorumOpResponse[],
    tableName: string,
    key: Record<string, any>,
  ): void {
    if (!this.enabled) return;
    if (!winner.item) return; // Nothing to repair if the freshest value is empty
    if (allResponses.length <= 1) return; // Single replica, no repair needed

    const winnerJson = JSON.stringify(winner.item);
    const staleReplicas: string[] = [];

    for (const resp of allResponses) {
      if (resp.nodeId === winner.nodeId) continue;

      // A replica is stale if:
      //   - Its timestamp is lower than the winner's (timestamp divergence), OR
      //   - Its item content differs from the winner's (content divergence)
      const isTimestampStale = resp.timestamp < winner.timestamp;
      const isContentStale = JSON.stringify(resp.item) !== winnerJson;

      if (isTimestampStale || isContentStale) {
        staleReplicas.push(resp.nodeId);
      }
    }

    if (staleReplicas.length === 0) return;

    // Fire-and-forget: dispatch repairs asynchronously
    this.dispatchRepairs(staleReplicas, tableName, winner.item, winner.timestamp);
  }

  /**
   * Get read repair statistics.
   */
  getStats(): ReadRepairStats {
    return { ...this.stats };
  }

  /**
   * Reset statistics (for testing).
   */
  resetStats(): void {
    this.stats = { repairsAttempted: 0, repairsSucceeded: 0, repairsFailed: 0 };
  }

  // ─── Private ──────────────────────────────────────────────────────────────

  private dispatchRepairs(
    staleReplicas: string[],
    tableName: string,
    item: Record<string, any>,
    timestamp: number,
  ): void {
    for (const replicaId of staleReplicas) {
      this.stats.repairsAttempted++;

      const repairOp: QuorumOp = {
        kind: 'put',
        tableName,
        item,
        timestamp,
      };

      const abortController = new AbortController();

      // Fire-and-forget — do not await
      this.transport.send(replicaId, repairOp, abortController.signal)
        .then(() => {
          this.stats.repairsSucceeded++;
        })
        .catch(() => {
          this.stats.repairsFailed++;
          // Silently swallowed — anti-entropy or next read will fix it
        });
    }
  }
}
