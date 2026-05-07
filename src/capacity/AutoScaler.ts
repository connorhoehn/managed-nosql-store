/**
 * AutoScaler — target-tracking auto-scaling for provisioned DynamoDB-style tables.
 *
 * Monitors consumed capacity over a sliding window and adjusts provisioned
 * throughput to maintain a target utilization percentage. Mimics AWS Application
 * Auto Scaling for DynamoDB provisioned tables.
 *
 * Behavior:
 * - Scale-up: Fast (within 1 check interval) when utilization exceeds target
 * - Scale-down: Slow (multiple consecutive checks below threshold) to avoid thrashing
 * - Cooldown periods: Configurable after scale-up and scale-down events
 * - Min/max bounds: Never scales below min or above max
 */

import { CapacityManager, TableCapacityConfig } from './CapacityManager';

// ─── Types ─────────────────────────────────────────────────────────────────────

export interface AutoScalerConfig {
  /** Target utilization fraction (0.0-1.0). Default 0.70. */
  targetUtilization?: number;
  /** Cooldown after a scale-up event in ms. Default 60_000. */
  scaleUpCooldownMs?: number;
  /** Cooldown after a scale-down event in ms. Default 300_000. */
  scaleDownCooldownMs?: number;
  /** Number of consecutive checks below threshold before scaling down. Default 15. */
  scaleDownConsecutiveChecks?: number;
  /** Interval between scaling checks in ms. Default 60_000. */
  checkIntervalMs?: number;
  /** Minimum read capacity units. Default 5. */
  minReadCapacity?: number;
  /** Maximum read capacity units. Default 40_000. */
  maxReadCapacity?: number;
  /** Minimum write capacity units. Default 5. */
  minWriteCapacity?: number;
  /** Maximum write capacity units. Default 40_000. */
  maxWriteCapacity?: number;
}

interface ResolvedConfig {
  targetUtilization: number;
  scaleUpCooldownMs: number;
  scaleDownCooldownMs: number;
  scaleDownConsecutiveChecks: number;
  checkIntervalMs: number;
  minReadCapacity: number;
  maxReadCapacity: number;
  minWriteCapacity: number;
  maxWriteCapacity: number;
}

export interface ScalingEvent {
  tableName: string;
  timestamp: number;
  direction: 'up' | 'down';
  dimension: 'read' | 'write';
  previousValue: number;
  newValue: number;
  utilization: number;
}

/** Internal state per tracked table. */
interface TableScalingState {
  /** Snapshot of totalRead consumed at last check. */
  lastReadConsumed: number;
  /** Snapshot of totalWrite consumed at last check. */
  lastWriteConsumed: number;
  /** Timestamp of last check. */
  lastCheckTime: number;
  /** Consecutive checks where read utilization was below scale-down threshold. */
  readLowCount: number;
  /** Consecutive checks where write utilization was below scale-down threshold. */
  writeLowCount: number;
  /** Timestamp of last read scale-up event. */
  lastReadScaleUp: number;
  /** Timestamp of last read scale-down event. */
  lastReadScaleDown: number;
  /** Timestamp of last write scale-up event. */
  lastWriteScaleUp: number;
  /** Timestamp of last write scale-down event. */
  lastWriteScaleDown: number;
}

// ─── AutoScaler ────────────────────────────────────────────────────────────────

export class AutoScaler {
  private readonly config: ResolvedConfig;
  private readonly capacityManager: CapacityManager;
  private readonly tableStates = new Map<string, TableScalingState>();
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;
  private readonly events: ScalingEvent[] = [];
  /** Clock override for testing. */
  private readonly nowFn: () => number;

  constructor(
    capacityManager: CapacityManager,
    config?: AutoScalerConfig,
    options?: { nowFn?: () => number },
  ) {
    this.capacityManager = capacityManager;
    this.nowFn = options?.nowFn ?? (() => Date.now());
    this.config = {
      targetUtilization: config?.targetUtilization ?? 0.70,
      scaleUpCooldownMs: config?.scaleUpCooldownMs ?? 60_000,
      scaleDownCooldownMs: config?.scaleDownCooldownMs ?? 300_000,
      scaleDownConsecutiveChecks: config?.scaleDownConsecutiveChecks ?? 15,
      checkIntervalMs: config?.checkIntervalMs ?? 60_000,
      minReadCapacity: config?.minReadCapacity ?? 5,
      maxReadCapacity: config?.maxReadCapacity ?? 40_000,
      minWriteCapacity: config?.minWriteCapacity ?? 5,
      maxWriteCapacity: config?.maxWriteCapacity ?? 40_000,
    };
  }

  /**
   * Register a table for auto-scaling. The table must already be registered
   * with the CapacityManager in PROVISIONED mode.
   */
  registerTable(tableName: string): void {
    const now = this.nowFn();
    const consumed = this.capacityManager.getConsumedCapacity(tableName);
    this.tableStates.set(tableName, {
      lastReadConsumed: consumed.totalRead,
      lastWriteConsumed: consumed.totalWrite,
      lastCheckTime: now,
      readLowCount: 0,
      writeLowCount: 0,
      lastReadScaleUp: -Infinity,
      lastReadScaleDown: -Infinity,
      lastWriteScaleUp: -Infinity,
      lastWriteScaleDown: -Infinity,
    });
  }

  /** Unregister a table from auto-scaling. */
  unregisterTable(tableName: string): void {
    this.tableStates.delete(tableName);
  }

  /** Start the periodic scaling check loop. */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => {
      this.check();
    }, this.config.checkIntervalMs);
  }

  /** Stop the periodic scaling check loop. */
  stop(): void {
    if (!this.running) return;
    this.running = false;
    if (this.timer !== null) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  /** Whether the auto-scaler is currently running. */
  isRunning(): boolean {
    return this.running;
  }

  /** Get all scaling events that have occurred. */
  getScalingEvents(): ScalingEvent[] {
    return [...this.events];
  }

  /**
   * Run a single scaling check. Can be called manually for testing
   * or is called automatically on the interval.
   */
  check(): void {
    const now = this.nowFn();

    for (const [tableName, state] of this.tableStates) {
      const tableConfig = this.capacityManager.getTableConfig(tableName);
      if (!tableConfig || tableConfig.billingMode !== 'PROVISIONED') {
        continue;
      }

      const throughput = tableConfig.provisionedThroughput;
      if (!throughput) continue;

      const consumed = this.capacityManager.getConsumedCapacity(tableName);
      const elapsedMs = now - state.lastCheckTime;

      if (elapsedMs <= 0) continue;

      const elapsedSec = elapsedMs / 1000;

      // Compute consumption rate (units/sec) during this interval
      const readRate = (consumed.totalRead - state.lastReadConsumed) / elapsedSec;
      const writeRate = (consumed.totalWrite - state.lastWriteConsumed) / elapsedSec;

      // Compute utilization as fraction of provisioned
      const readUtilization = throughput.ReadCapacityUnits > 0
        ? readRate / throughput.ReadCapacityUnits
        : 0;
      const writeUtilization = throughput.WriteCapacityUnits > 0
        ? writeRate / throughput.WriteCapacityUnits
        : 0;

      // Update snapshots
      state.lastReadConsumed = consumed.totalRead;
      state.lastWriteConsumed = consumed.totalWrite;
      state.lastCheckTime = now;

      // --- Scale read dimension ---
      this.scaleDimension(
        tableName,
        'read',
        readUtilization,
        throughput.ReadCapacityUnits,
        state,
        now,
        throughput,
      );

      // --- Scale write dimension ---
      this.scaleDimension(
        tableName,
        'write',
        writeUtilization,
        throughput.WriteCapacityUnits,
        state,
        now,
        throughput,
      );
    }
  }

  private scaleDimension(
    tableName: string,
    dimension: 'read' | 'write',
    utilization: number,
    currentCapacity: number,
    state: TableScalingState,
    now: number,
    throughput: { ReadCapacityUnits: number; WriteCapacityUnits: number },
  ): void {
    const {
      targetUtilization,
      scaleUpCooldownMs,
      scaleDownCooldownMs,
      scaleDownConsecutiveChecks,
      minReadCapacity,
      maxReadCapacity,
      minWriteCapacity,
      maxWriteCapacity,
    } = this.config;

    const minCapacity = dimension === 'read' ? minReadCapacity : minWriteCapacity;
    const maxCapacity = dimension === 'read' ? maxReadCapacity : maxWriteCapacity;
    const lastScaleUp = dimension === 'read' ? state.lastReadScaleUp : state.lastWriteScaleUp;
    const lastScaleDown = dimension === 'read' ? state.lastReadScaleDown : state.lastWriteScaleDown;

    if (utilization > targetUtilization) {
      // Reset low-count since we are above target
      if (dimension === 'read') state.readLowCount = 0;
      else state.writeLowCount = 0;

      // Check scale-up cooldown
      if (now - lastScaleUp < scaleUpCooldownMs) return;

      // Calculate new capacity to bring utilization to target
      // desired = consumedRate / targetUtilization
      const consumedRate = utilization * currentCapacity;
      let newCapacity = Math.ceil(consumedRate / targetUtilization);
      newCapacity = Math.max(minCapacity, Math.min(maxCapacity, newCapacity));

      if (newCapacity <= currentCapacity) return;

      // Apply scaling
      this.applyScaling(tableName, dimension, currentCapacity, newCapacity, throughput);

      // Record event
      if (dimension === 'read') state.lastReadScaleUp = now;
      else state.lastWriteScaleUp = now;

      this.events.push({
        tableName,
        timestamp: now,
        direction: 'up',
        dimension,
        previousValue: currentCapacity,
        newValue: newCapacity,
        utilization,
      });
    } else if (utilization < targetUtilization * 0.5) {
      // Low utilization — candidate for scale-down (below 50% of target)
      if (dimension === 'read') state.readLowCount++;
      else state.writeLowCount++;

      const lowCount = dimension === 'read' ? state.readLowCount : state.writeLowCount;

      if (lowCount < scaleDownConsecutiveChecks) return;

      // Check scale-down cooldown
      if (now - lastScaleDown < scaleDownCooldownMs) return;

      // Calculate new capacity
      const consumedRate = utilization * currentCapacity;
      let newCapacity = Math.max(
        minCapacity,
        Math.ceil(consumedRate / targetUtilization),
      );
      // Ensure we don't scale below minimum
      newCapacity = Math.max(minCapacity, Math.min(maxCapacity, newCapacity));

      if (newCapacity >= currentCapacity) return;

      // Apply scaling
      this.applyScaling(tableName, dimension, currentCapacity, newCapacity, throughput);

      // Record event and reset counter
      if (dimension === 'read') {
        state.lastReadScaleDown = now;
        state.readLowCount = 0;
      } else {
        state.lastWriteScaleDown = now;
        state.writeLowCount = 0;
      }

      this.events.push({
        tableName,
        timestamp: now,
        direction: 'down',
        dimension,
        previousValue: currentCapacity,
        newValue: newCapacity,
        utilization,
      });
    } else {
      // Utilization is within acceptable range — reset low count
      if (dimension === 'read') state.readLowCount = 0;
      else state.writeLowCount = 0;
    }
  }

  private applyScaling(
    tableName: string,
    dimension: 'read' | 'write',
    _currentCapacity: number,
    newCapacity: number,
    throughput: { ReadCapacityUnits: number; WriteCapacityUnits: number },
  ): void {
    const newThroughput = { ...throughput };
    if (dimension === 'read') {
      newThroughput.ReadCapacityUnits = newCapacity;
    } else {
      newThroughput.WriteCapacityUnits = newCapacity;
    }

    this.capacityManager.updateTableConfig(tableName, {
      billingMode: 'PROVISIONED',
      provisionedThroughput: newThroughput,
    });
  }
}
