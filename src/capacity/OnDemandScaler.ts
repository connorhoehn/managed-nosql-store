/**
 * OnDemandScaler — adaptive capacity scaling for PAY_PER_REQUEST tables.
 *
 * Mimics DynamoDB on-demand scaling behavior:
 * - Initial throughput: 4,000 WCU / 12,000 RCU
 * - Doubles previous peak every 30 minutes when sustained load approaches current cap
 * - Never rejects requests (on-demand never throttles)
 * - After low traffic, scales back down but retains previous peak for instant re-scaling
 */

import { CapacityManager, TableCapacityConfig } from './CapacityManager';

// ─── Constants ────────────────────────────────────────────────────────────────

/** Default initial on-demand write capacity (matches DDB). */
export const ON_DEMAND_INITIAL_WCU = 4_000;
/** Default initial on-demand read capacity (matches DDB). */
export const ON_DEMAND_INITIAL_RCU = 12_000;
/** Maximum on-demand capacity (DDB limit). */
export const ON_DEMAND_MAX_CAPACITY = 40_000;
/** Threshold fraction: when consumption rate reaches this fraction of budget, scale up. */
const SCALE_UP_THRESHOLD = 0.75;
/** Scale-down threshold: scale down when consumption rate is below this fraction. */
const SCALE_DOWN_THRESHOLD = 0.20;
/** Minimum interval between scale-up doublings (30 minutes in DDB). */
const SCALE_UP_INTERVAL_MS = 30 * 60 * 1000;
/** Minimum interval between scale-down events (longer to avoid thrashing). */
const SCALE_DOWN_INTERVAL_MS = 60 * 60 * 1000;
/** Number of consecutive low checks before scaling down. */
const SCALE_DOWN_CHECKS = 5;

// ─── Types ────────────────────────────────────────────────────────────────────

export interface OnDemandScalerConfig {
  /** Check interval in ms. Default 60_000. */
  checkIntervalMs?: number;
  /** Initial RCU budget. Default ON_DEMAND_INITIAL_RCU (12,000). */
  initialReadCapacity?: number;
  /** Initial WCU budget. Default ON_DEMAND_INITIAL_WCU (4,000). */
  initialWriteCapacity?: number;
  /** Scale-up threshold fraction. Default 0.75. */
  scaleUpThreshold?: number;
  /** Minimum ms between doublings. Default 30 min. */
  scaleUpIntervalMs?: number;
  /** Scale-down threshold fraction. Default 0.20. */
  scaleDownThreshold?: number;
  /** Minimum ms between scale-down events. Default 60 min. */
  scaleDownIntervalMs?: number;
  /** Consecutive low-utilization checks before scale-down. Default 5. */
  scaleDownChecks?: number;
}

export interface OnDemandScalingEvent {
  tableName: string;
  timestamp: number;
  direction: 'up' | 'down';
  dimension: 'read' | 'write';
  previousValue: number;
  newValue: number;
  peakRate: number;
}

interface TableOnDemandState {
  /** Snapshot of totalRead consumed at last check. */
  lastReadConsumed: number;
  /** Snapshot of totalWrite consumed at last check. */
  lastWriteConsumed: number;
  /** Timestamp of last check. */
  lastCheckTime: number;
  /** Peak read rate observed (units/sec). */
  peakReadRate: number;
  /** Peak write rate observed (units/sec). */
  peakWriteRate: number;
  /** Historical peak read capacity (retained for fast re-scaling). */
  historicalPeakReadCapacity: number;
  /** Historical peak write capacity (retained for fast re-scaling). */
  historicalPeakWriteCapacity: number;
  /** Current read capacity budget. */
  currentReadCapacity: number;
  /** Current write capacity budget. */
  currentWriteCapacity: number;
  /** Timestamp of last read scale-up. */
  lastReadScaleUp: number;
  /** Timestamp of last write scale-up. */
  lastWriteScaleUp: number;
  /** Timestamp of last read scale-down. */
  lastReadScaleDown: number;
  /** Timestamp of last write scale-down. */
  lastWriteScaleDown: number;
  /** Consecutive checks with low read utilization. */
  readLowCount: number;
  /** Consecutive checks with low write utilization. */
  writeLowCount: number;
}

// ─── OnDemandScaler ───────────────────────────────────────────────────────────

export class OnDemandScaler {
  private readonly capacityManager: CapacityManager;
  private readonly tableStates = new Map<string, TableOnDemandState>();
  private readonly events: OnDemandScalingEvent[] = [];
  private readonly nowFn: () => number;
  private readonly config: Required<OnDemandScalerConfig>;
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;

  constructor(
    capacityManager: CapacityManager,
    config?: OnDemandScalerConfig,
    options?: { nowFn?: () => number },
  ) {
    this.capacityManager = capacityManager;
    this.nowFn = options?.nowFn ?? (() => Date.now());
    this.config = {
      checkIntervalMs: config?.checkIntervalMs ?? 60_000,
      initialReadCapacity: config?.initialReadCapacity ?? ON_DEMAND_INITIAL_RCU,
      initialWriteCapacity: config?.initialWriteCapacity ?? ON_DEMAND_INITIAL_WCU,
      scaleUpThreshold: config?.scaleUpThreshold ?? SCALE_UP_THRESHOLD,
      scaleUpIntervalMs: config?.scaleUpIntervalMs ?? SCALE_UP_INTERVAL_MS,
      scaleDownThreshold: config?.scaleDownThreshold ?? SCALE_DOWN_THRESHOLD,
      scaleDownIntervalMs: config?.scaleDownIntervalMs ?? SCALE_DOWN_INTERVAL_MS,
      scaleDownChecks: config?.scaleDownChecks ?? SCALE_DOWN_CHECKS,
    };
  }

  /**
   * Register a PAY_PER_REQUEST table for on-demand scaling.
   * Sets the initial capacity budget on the CapacityManager.
   */
  registerTable(tableName: string): void {
    const now = this.nowFn();
    const consumed = this.capacityManager.getConsumedCapacity(tableName);

    const readCap = this.config.initialReadCapacity;
    const writeCap = this.config.initialWriteCapacity;

    // Set initial budget on the capacity manager
    this.capacityManager.updateTableConfig(tableName, {
      billingMode: 'PAY_PER_REQUEST',
      onDemandReadCapacity: readCap,
      onDemandWriteCapacity: writeCap,
    });

    this.tableStates.set(tableName, {
      lastReadConsumed: consumed.totalRead,
      lastWriteConsumed: consumed.totalWrite,
      lastCheckTime: now,
      peakReadRate: 0,
      peakWriteRate: 0,
      historicalPeakReadCapacity: readCap,
      historicalPeakWriteCapacity: writeCap,
      currentReadCapacity: readCap,
      currentWriteCapacity: writeCap,
      lastReadScaleUp: -Infinity,
      lastWriteScaleUp: -Infinity,
      lastReadScaleDown: -Infinity,
      lastWriteScaleDown: -Infinity,
      readLowCount: 0,
      writeLowCount: 0,
    });
  }

  /** Unregister a table from on-demand scaling. */
  unregisterTable(tableName: string): void {
    this.tableStates.delete(tableName);
  }

  /** Start the periodic check loop. */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => {
      this.check();
    }, this.config.checkIntervalMs);
  }

  /** Stop the periodic check loop. */
  stop(): void {
    if (!this.running) return;
    this.running = false;
    if (this.timer !== null) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  /** Whether the scaler is currently running. */
  isRunning(): boolean {
    return this.running;
  }

  /** Get all scaling events. */
  getScalingEvents(): OnDemandScalingEvent[] {
    return [...this.events];
  }

  /** Get current capacity budget for a table. */
  getCapacity(tableName: string): { read: number; write: number } | undefined {
    const state = this.tableStates.get(tableName);
    if (!state) return undefined;
    return { read: state.currentReadCapacity, write: state.currentWriteCapacity };
  }

  /**
   * Run a single scaling check. Can be called manually for testing.
   */
  check(): void {
    const now = this.nowFn();

    for (const [tableName, state] of this.tableStates) {
      const tableConfig = this.capacityManager.getTableConfig(tableName);
      if (!tableConfig || tableConfig.billingMode !== 'PAY_PER_REQUEST') {
        continue;
      }

      const consumed = this.capacityManager.getConsumedCapacity(tableName);
      const elapsedMs = now - state.lastCheckTime;
      if (elapsedMs <= 0) continue;

      const elapsedSec = elapsedMs / 1000;

      // Compute consumption rate (units/sec) during this interval
      const readRate = (consumed.totalRead - state.lastReadConsumed) / elapsedSec;
      const writeRate = (consumed.totalWrite - state.lastWriteConsumed) / elapsedSec;

      // Update peak rates
      state.peakReadRate = Math.max(state.peakReadRate, readRate);
      state.peakWriteRate = Math.max(state.peakWriteRate, writeRate);

      // Update snapshots
      state.lastReadConsumed = consumed.totalRead;
      state.lastWriteConsumed = consumed.totalWrite;
      state.lastCheckTime = now;

      // Check read dimension
      this.checkDimension(tableName, 'read', readRate, state, now);

      // Check write dimension
      this.checkDimension(tableName, 'write', writeRate, state, now);
    }
  }

  private checkDimension(
    tableName: string,
    dimension: 'read' | 'write',
    currentRate: number,
    state: TableOnDemandState,
    now: number,
  ): void {
    const currentCapacity = dimension === 'read'
      ? state.currentReadCapacity
      : state.currentWriteCapacity;
    const lastScaleUp = dimension === 'read'
      ? state.lastReadScaleUp
      : state.lastWriteScaleUp;
    const lastScaleDown = dimension === 'read'
      ? state.lastReadScaleDown
      : state.lastWriteScaleDown;
    const historicalPeak = dimension === 'read'
      ? state.historicalPeakReadCapacity
      : state.historicalPeakWriteCapacity;

    const utilization = currentCapacity > 0 ? currentRate / currentCapacity : 0;

    if (utilization >= this.config.scaleUpThreshold) {
      // Reset low count
      if (dimension === 'read') state.readLowCount = 0;
      else state.writeLowCount = 0;

      // Check cooldown
      if (now - lastScaleUp < this.config.scaleUpIntervalMs) return;

      // Double capacity (DDB behavior: doubles previous peak)
      let newCapacity = Math.min(currentCapacity * 2, ON_DEMAND_MAX_CAPACITY);

      // If we have a higher historical peak, jump to that immediately
      if (historicalPeak > newCapacity) {
        newCapacity = historicalPeak;
      }

      if (newCapacity <= currentCapacity) return;

      // Apply
      const previousValue = currentCapacity;
      if (dimension === 'read') {
        state.currentReadCapacity = newCapacity;
        state.historicalPeakReadCapacity = Math.max(state.historicalPeakReadCapacity, newCapacity);
        state.lastReadScaleUp = now;
        state.readLowCount = 0;
      } else {
        state.currentWriteCapacity = newCapacity;
        state.historicalPeakWriteCapacity = Math.max(state.historicalPeakWriteCapacity, newCapacity);
        state.lastWriteScaleUp = now;
        state.writeLowCount = 0;
      }

      this.applyCapacity(tableName, state);

      this.events.push({
        tableName,
        timestamp: now,
        direction: 'up',
        dimension,
        previousValue,
        newValue: newCapacity,
        peakRate: currentRate,
      });
    } else if (utilization < this.config.scaleDownThreshold) {
      // Low utilization
      if (dimension === 'read') state.readLowCount++;
      else state.writeLowCount++;

      const lowCount = dimension === 'read' ? state.readLowCount : state.writeLowCount;
      if (lowCount < this.config.scaleDownChecks) return;

      // Check cooldown
      if (now - lastScaleDown < this.config.scaleDownIntervalMs) return;

      // Scale down by halving (but never below initial)
      const minCapacity = dimension === 'read'
        ? this.config.initialReadCapacity
        : this.config.initialWriteCapacity;
      let newCapacity = Math.max(minCapacity, Math.floor(currentCapacity / 2));

      if (newCapacity >= currentCapacity) return;

      const previousValue = currentCapacity;
      if (dimension === 'read') {
        state.currentReadCapacity = newCapacity;
        state.lastReadScaleDown = now;
        state.readLowCount = 0;
      } else {
        state.currentWriteCapacity = newCapacity;
        state.lastWriteScaleDown = now;
        state.writeLowCount = 0;
      }

      this.applyCapacity(tableName, state);

      this.events.push({
        tableName,
        timestamp: now,
        direction: 'down',
        dimension,
        previousValue,
        newValue: newCapacity,
        peakRate: currentRate,
      });
    } else {
      // Within acceptable range - reset low count
      if (dimension === 'read') state.readLowCount = 0;
      else state.writeLowCount = 0;
    }
  }

  private applyCapacity(tableName: string, state: TableOnDemandState): void {
    this.capacityManager.updateTableConfig(tableName, {
      billingMode: 'PAY_PER_REQUEST',
      onDemandReadCapacity: state.currentReadCapacity,
      onDemandWriteCapacity: state.currentWriteCapacity,
    });
  }
}
