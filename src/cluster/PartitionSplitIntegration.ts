/**
 * PartitionSplitIntegration — wires distributed-core's PartitionSplitAutoTrigger
 * into the server so hot partitions are automatically detected and split.
 *
 * Dependencies:
 *   - PartitionRouter: provides the set of active partition nodes and the
 *     ability to add new nodes (the "split" action).
 *   - CapacityManager: provides per-partition utilization metrics.
 *
 * The split executor is intentionally simple: it logs the split decision and
 * adds a new virtual node to the PartitionRouter covering half the keyspace.
 * A more sophisticated implementation would coordinate data migration, but
 * that is out of scope for this trigger layer.
 */

import {
  PartitionSplitAutoTrigger,
  type PartitionSplitAutoTriggerConfig,
} from 'distributed-core';
import { PartitionRouter } from './PartitionRouter';
import { CapacityManager } from '../capacity/CapacityManager';

export interface PartitionSplitIntegrationConfig {
  /**
   * Table name to monitor. The CapacityManager tracks per-partition stats
   * keyed by table name.
   */
  tableName: string;

  /**
   * Trigger configuration forwarded to PartitionSplitAutoTrigger.
   */
  trigger?: PartitionSplitAutoTriggerConfig;
}

export class PartitionSplitIntegration {
  private readonly trigger: PartitionSplitAutoTrigger;
  private readonly router: PartitionRouter;
  private readonly capacityManager: CapacityManager;
  private readonly tableName: string;
  /** Counter for generating unique split-node IDs. */
  private splitCounter = 0;

  constructor(
    router: PartitionRouter,
    capacityManager: CapacityManager,
    config: PartitionSplitIntegrationConfig,
    options?: { nowFn?: () => number },
  ) {
    this.router = router;
    this.capacityManager = capacityManager;
    this.tableName = config.tableName;

    this.trigger = new PartitionSplitAutoTrigger(
      config.trigger ?? {},
      () => this.getPartitions(),
      (partId) => this.getUtilization(partId),
      (partId) => this.executeSplit(partId),
      options,
    );
  }

  // ─── Lifecycle ─────────────────────────────────────────────────────────────

  /** Start the background auto-split evaluation loop. */
  start(): void {
    this.trigger.start();
  }

  /** Stop the background auto-split evaluation loop. */
  stop(): void {
    this.trigger.stop();
  }

  /** Whether the trigger is currently running. */
  isRunning(): boolean {
    return this.trigger.isRunning();
  }

  /**
   * Manually run a single evaluation cycle. Returns the list of partition IDs
   * that were split. Useful for testing without waiting for the interval timer.
   */
  evaluate(): Promise<string[]> {
    return this.trigger.evaluate();
  }

  /** Get the number of partitions currently tracked as hot. */
  getHotCount(): number {
    return this.trigger.getHotCount();
  }

  // ─── Callbacks ─────────────────────────────────────────────────────────────

  /**
   * Return the IDs of all active partitions. We use router node IDs as
   * partition IDs since each node "owns" a partition in the consistent hash
   * ring.
   */
  private getPartitions(): string[] {
    return this.router.getAllNodes().map(n => n.nodeId);
  }

  /**
   * Get the utilization for a given partition (node) as max(readUtil, writeUtil).
   * Returns 0 if no stats are available for the partition.
   */
  private getUtilization(partitionId: string): number {
    const stats = this.capacityManager.getPartitionStats(this.tableName);
    const stat = stats.get(partitionId);
    if (!stat) return 0;
    return Math.max(stat.readUtil, stat.writeUtil);
  }

  /**
   * Execute a partition split. For now this is a simple operation:
   *   1. Log the split event
   *   2. Add a new node to the router (representing the new partition)
   *
   * In a production system this would coordinate data migration, update the
   * partition map, and notify affected clients. The PartitionSplitAutoTrigger
   * handles the detection logic; this executor handles the action.
   */
  private async executeSplit(partitionId: string): Promise<void> {
    this.splitCounter++;
    const newNodeId = `${partitionId}-split-${this.splitCounter}`;

    // Derive address from the original node (use same host, ephemeral port marker)
    const allNodes = this.router.getAllNodes();
    const originalNode = allNodes.find(n => n.nodeId === partitionId);
    const baseAddress = originalNode?.address ?? '127.0.0.1:0';
    const [host] = baseAddress.split(':');
    const newAddress = `${host}:${9000 + this.splitCounter}`;

    // eslint-disable-next-line no-console
    console.log(
      `[PartitionSplitIntegration] Splitting hot partition "${partitionId}" → new node "${newNodeId}" at ${newAddress}`,
    );

    this.router.addNode({ nodeId: newNodeId, address: newAddress });
  }
}
