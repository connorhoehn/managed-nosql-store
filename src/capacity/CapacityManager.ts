/**
 * CapacityManager — real RCU/WCU capacity modeling matching DynamoDB behavior.
 *
 * Implements:
 * - Token bucket per (table, partition) with correct size-based accounting
 * - PROVISIONED mode: hard cap with ProvisionedThroughputExceededException
 * - PAY_PER_REQUEST (ON_DEMAND) mode: no hard cap, honest tracking
 * - Burst capacity: unused tokens accumulate up to 300 seconds of capacity
 * - Adaptive capacity: hot-partition reallocation from cold partitions
 */

import { Item } from '../types';
import { ProvisionedThroughputExceededException } from '../errors';

// ─── Types ─────────────────────────────────────────────────────────────────────

export type BillingMode = 'PROVISIONED' | 'PAY_PER_REQUEST';

export interface ProvisionedThroughput {
  ReadCapacityUnits: number;
  WriteCapacityUnits: number;
}

export interface TableCapacityConfig {
  billingMode: BillingMode;
  provisionedThroughput?: ProvisionedThroughput;
  /** On-demand read capacity budget (used by OnDemandScaler). */
  onDemandReadCapacity?: number;
  /** On-demand write capacity budget (used by OnDemandScaler). */
  onDemandWriteCapacity?: number;
}

export interface ConsumedCapacityResult {
  tableName: string;
  capacityUnits: number;
  readCapacityUnits?: number;
  writeCapacityUnits?: number;
}

export interface CapacityConsumption {
  rcuConsumed: number;
  wcuConsumed: number;
}

// ─── Token Bucket ──────────────────────────────────────────────────────────────

/**
 * Token bucket that refills at a constant rate per second.
 * Supports burst capacity: up to 300 seconds of unused capacity can accumulate.
 */
export class TokenBucket {
  private tokens: number;
  private lastRefillTime: number;
  private readonly maxBurstSeconds = 300;

  constructor(
    private readonly refillRate: number,
    now?: number,
  ) {
    // Start with burst capacity (300 seconds worth)
    this.tokens = refillRate * this.maxBurstSeconds;
    this.lastRefillTime = now ?? Date.now();
  }

  /**
   * Refill tokens based on elapsed time since last refill.
   * Caps at maxBurstSeconds * refillRate.
   */
  private refill(now: number): void {
    const elapsedMs = now - this.lastRefillTime;
    if (elapsedMs <= 0) return;

    const elapsedSeconds = elapsedMs / 1000;
    const newTokens = elapsedSeconds * this.refillRate;
    const maxTokens = this.refillRate * this.maxBurstSeconds;
    this.tokens = Math.min(this.tokens + newTokens, maxTokens);
    this.lastRefillTime = now;
  }

  /**
   * Try to consume `amount` tokens. Returns true if successful (tokens available),
   * false if insufficient tokens (request should be throttled).
   */
  tryConsume(amount: number, now?: number): boolean {
    const t = now ?? Date.now();
    this.refill(t);
    if (this.tokens >= amount) {
      this.tokens -= amount;
      return true;
    }
    return false;
  }

  /**
   * Consume tokens unconditionally (for ON_DEMAND mode tracking).
   */
  consume(amount: number, now?: number): void {
    const t = now ?? Date.now();
    this.refill(t);
    this.tokens -= amount;
  }

  /** Current token count (for diagnostics / adaptive capacity). */
  getTokens(now?: number): number {
    const t = now ?? Date.now();
    this.refill(t);
    return this.tokens;
  }

  /** The provisioned rate (tokens/sec). */
  getRefillRate(): number {
    return this.refillRate;
  }

  /** Update the refill rate (used by adaptive capacity reallocation). */
  setRefillRate(rate: number): void {
    (this as any).refillRate = rate;
  }
}

// ─── Partition Load Tracker (sliding window) ───────────────────────────────────

interface LoadSample {
  timestamp: number;
  rcu: number;
  wcu: number;
}

/**
 * Tracks per-partition load over a sliding window.
 */
export class PartitionLoadTracker {
  private samples: LoadSample[] = [];
  private readonly windowMs: number;

  constructor(windowMs: number = 60_000) {
    this.windowMs = windowMs;
  }

  record(rcu: number, wcu: number, now?: number): void {
    const t = now ?? Date.now();
    this.samples.push({ timestamp: t, rcu, wcu });
    this.prune(t);
  }

  /** Get total RCU consumed in the current window. */
  getRcuLoad(now?: number): number {
    const t = now ?? Date.now();
    this.prune(t);
    return this.samples.reduce((sum, s) => sum + s.rcu, 0);
  }

  /** Get total WCU consumed in the current window. */
  getWcuLoad(now?: number): number {
    const t = now ?? Date.now();
    this.prune(t);
    return this.samples.reduce((sum, s) => sum + s.wcu, 0);
  }

  /** Get utilization as a fraction of provisioned capacity over the window. */
  getUtilization(provisionedPerSec: number, now?: number): number {
    const t = now ?? Date.now();
    this.prune(t);
    const totalConsumed = this.samples.reduce((sum, s) => sum + s.rcu + s.wcu, 0);
    const totalProvisionedInWindow = provisionedPerSec * (this.windowMs / 1000);
    if (totalProvisionedInWindow === 0) return 0;
    return totalConsumed / totalProvisionedInWindow;
  }

  private prune(now: number): void {
    const cutoff = now - this.windowMs;
    this.samples = this.samples.filter(s => s.timestamp >= cutoff);
  }
}

// ─── Size Calculations ─────────────────────────────────────────────────────────

/**
 * Calculate the size of a single DynamoDB AttributeValue in bytes.
 * Does NOT include the attribute name — that is added by the caller.
 */
export function calculateAttributeValueSizeBytes(value: import('../types').AttributeValue): number {
  if ('S' in value) {
    // String: UTF-8 byte length
    return Buffer.byteLength(value.S, 'utf8');
  }
  if ('N' in value) {
    // Number: approximately (significant digits / 2) + 1, minimum 1
    const numStr = value.N;
    // Strip leading zeros, minus sign, decimal point to count significant digits
    const stripped = numStr.replace(/^-/, '').replace(/^0+/, '').replace('.', '');
    // Remove trailing zeros after decimal point
    const sigDigits = stripped.replace(/0+$/, '').length || 1;
    return Math.max(1, Math.ceil(sigDigits / 2) + 1);
  }
  if ('B' in value) {
    // Binary: raw byte length
    return (value.B as Uint8Array).byteLength;
  }
  if ('BOOL' in value) {
    return 1;
  }
  if ('NULL' in value) {
    return 1;
  }
  if ('L' in value) {
    // List: 3 bytes overhead + sum of (element size + 1 byte for type descriptor) per element
    let size = 3; // list overhead
    for (const element of value.L) {
      size += calculateAttributeValueSizeBytes(element) + 1;
    }
    return size;
  }
  if ('M' in value) {
    // Map: 3 bytes overhead + sum of each entry (name length + value size + 1 byte type descriptor)
    let size = 3; // map overhead
    for (const [key, val] of Object.entries(value.M)) {
      size += Buffer.byteLength(key, 'utf8') + calculateAttributeValueSizeBytes(val) + 1;
    }
    return size;
  }
  if ('SS' in value) {
    // String Set: sum of UTF-8 lengths of each string + 1 byte per element
    let size = 0;
    for (const s of value.SS) {
      size += Buffer.byteLength(s, 'utf8') + 1;
    }
    return size;
  }
  if ('NS' in value) {
    // Number Set: sum of number sizes + 1 byte per element
    let size = 0;
    for (const n of value.NS) {
      const stripped = n.replace(/^-/, '').replace(/^0+/, '').replace('.', '');
      const sigDigits = stripped.replace(/0+$/, '').length || 1;
      size += Math.max(1, Math.ceil(sigDigits / 2) + 1) + 1;
    }
    return size;
  }
  if ('BS' in value) {
    // Binary Set: sum of raw byte lengths + 1 byte per element
    let size = 0;
    for (const b of value.BS) {
      size += (b as Uint8Array).byteLength + 1;
    }
    return size;
  }
  return 0;
}

/**
 * Calculate the size of a DynamoDB item in bytes using DynamoDB's binary encoding rules.
 * Size = sum of (attribute name UTF-8 byte length + value size) for all top-level attributes.
 */
export function calculateItemSizeBytes(item: Item | undefined): number {
  if (!item) return 0;
  let totalSize = 0;
  for (const [attrName, attrValue] of Object.entries(item)) {
    totalSize += Buffer.byteLength(attrName, 'utf8');
    totalSize += calculateAttributeValueSizeBytes(attrValue);
  }
  return totalSize;
}

/**
 * Calculate RCU for a read operation.
 * 1 RCU = one strongly consistent read up to 4 KB.
 * 0.5 RCU = one eventually consistent read up to 4 KB.
 */
export function calculateReadRCU(itemSizeBytes: number, stronglyConsistent: boolean): number {
  const units = Math.ceil(itemSizeBytes / 4096);
  // Minimum 1 RCU even for empty reads (DDB charges at least 0.5/1.0 for a read attempt)
  const rcu = Math.max(1, units);
  return stronglyConsistent ? rcu : rcu * 0.5;
}

/**
 * Calculate WCU for a write operation.
 * 1 WCU = one write up to 1 KB.
 */
export function calculateWriteWCU(itemSizeBytes: number): number {
  return Math.max(1, Math.ceil(itemSizeBytes / 1024));
}

// ─── CapacityManager ───────────────────────────────────────────────────────────

interface PartitionState {
  readBucket: TokenBucket;
  writeBucket: TokenBucket;
  loadTracker: PartitionLoadTracker;
  /** Effective read rate (may be adjusted by adaptive capacity). */
  effectiveReadRate: number;
  /** Effective write rate (may be adjusted by adaptive capacity). */
  effectiveWriteRate: number;
}

interface TableState {
  config: TableCapacityConfig;
  partitions: Map<string, PartitionState>;
  /** Total consumed RCU (all-time). */
  totalReadConsumed: number;
  /** Total consumed WCU (all-time). */
  totalWriteConsumed: number;
}

export class CapacityManager {
  private tables = new Map<string, TableState>();
  /** Clock override for testing. */
  private nowFn: () => number;
  /**
   * Cardinality cap for the per-partition `PartitionState` map. When set
   * to a positive integer N, hash keys are bucketed into [0, N) so the
   * per-table partition map has at most N entries regardless of how many
   * unique hash keys arrive. Default: 0 (disabled, one PartitionState
   * per unique hash key — matches the historical behavior that existing
   * unit tests rely on).
   *
   * Production should set this — without a cap, a workload with random
   * hash keys (UUIDs, hashes) allocates one token bucket + load tracker
   * per unique key, growing memory unbounded. Real DynamoDB has a small
   * fixed number of physical partitions per table; bucketing here is the
   * local equivalent.
   *
   * Bucketing uses the first byte of SHA-1 mod `partitionBuckets`. With
   * bucketCount=256 and the SHA-1 first byte already uniform, collisions
   * are P(N²/(2·256)) per pair — fine for production workloads, but two
   * specific test keys (`pk1`, `pk2`) can occasionally collide and break
   * tests that assume per-key isolation. Tests that need that assumption
   * leave the cap disabled (default).
   */
  private readonly partitionBuckets: number;
  /**
   * AWS DescribeLimits values. Defaults match the real per-region account
   * limits and per-table limits AWS publishes (80,000 RCU/WCU per account,
   * 40,000 per table). These are only surfaced by DescribeLimits — they
   * are NOT enforced anywhere else in the codebase. Override via the
   * constructor when running multi-tenant fleets that want a different
   * advertised ceiling.
   */
  private readonly accountLimit: number;
  private readonly tableLimit: number;

  constructor(options?: { nowFn?: () => number; partitionBuckets?: number; accountLimit?: number; tableLimit?: number }) {
    this.nowFn = options?.nowFn ?? (() => Date.now());
    this.partitionBuckets = options?.partitionBuckets ?? 0;
    if (this.partitionBuckets < 0) {
      throw new RangeError(`partitionBuckets must be >= 0, got ${this.partitionBuckets}`);
    }
    this.accountLimit = options?.accountLimit ?? 80000;
    this.tableLimit = options?.tableLimit ?? 40000;
  }

  /** Advertised per-account read/write capacity ceiling (DescribeLimits). */
  getAccountLimit(): number {
    return this.accountLimit;
  }

  /** Advertised per-table read/write capacity ceiling (DescribeLimits). */
  getTableLimit(): number {
    return this.tableLimit;
  }

  /**
   * Hash a raw partition key into a bucket id when bucketing is enabled.
   * Returns the input unchanged when disabled — so existing tests that
   * pass `pk1` / `pk2` and expect distinct partitions keep working.
   */
  private bucketize(rawKey: string): string {
    if (this.partitionBuckets === 0) return rawKey;
    // SHA-1 first byte mod buckets. Avoids importing a heavy crypto API
    // hot-path: createHash('sha1') is in node:crypto, available without
    // extra deps. Cost is ~µs per call which is negligible vs the
    // capacity-bookkeeping work that follows.
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const crypto = require('crypto') as typeof import('crypto');
    const hash = crypto.createHash('sha1').update(rawKey).digest();
    return `bkt-${hash[0] % this.partitionBuckets}`;
  }

  /**
   * Register a table with its capacity configuration.
   * Tables without explicit config default to PAY_PER_REQUEST.
   */
  registerTable(tableName: string, config?: TableCapacityConfig): void {
    const finalConfig = config ?? { billingMode: 'PAY_PER_REQUEST' };
    this.tables.set(tableName, {
      config: finalConfig,
      partitions: new Map(),
      totalReadConsumed: 0,
      totalWriteConsumed: 0,
    });
  }

  /** Remove table tracking (on table deletion). */
  unregisterTable(tableName: string): void {
    this.tables.delete(tableName);
  }

  /** Get or update a table's capacity configuration. */
  getTableConfig(tableName: string): TableCapacityConfig | undefined {
    return this.tables.get(tableName)?.config;
  }

  /** Update a table's billing mode / provisioned throughput. */
  updateTableConfig(tableName: string, config: TableCapacityConfig): void {
    const state = this.tables.get(tableName);
    if (state) {
      const wasOnDemand = state.config.billingMode === 'PAY_PER_REQUEST';
      const isOnDemand = config.billingMode === 'PAY_PER_REQUEST';

      state.config = config;

      if (wasOnDemand && isOnDemand && config.onDemandReadCapacity != null) {
        // For on-demand capacity budget changes, update existing partition rates
        // without clearing state (preserves consumption tracking)
        for (const partition of state.partitions.values()) {
          partition.effectiveReadRate = config.onDemandReadCapacity!;
          partition.effectiveWriteRate = config.onDemandWriteCapacity ?? partition.effectiveWriteRate;
          partition.readBucket.setRefillRate(partition.effectiveReadRate);
          partition.writeBucket.setRefillRate(partition.effectiveWriteRate);
        }
      } else {
        // Reset partition buckets to reflect new provisioning
        state.partitions.clear();
      }
    }
  }

  /**
   * Consume read capacity for an operation.
   * In PROVISIONED mode, throws ProvisionedThroughputExceededException if over limit.
   * Returns the actual RCU consumed.
   */
  consumeRead(
    tableName: string,
    partitionKey: string,
    itemSizeBytes: number,
    stronglyConsistent: boolean,
  ): number {
    const rcu = calculateReadRCU(itemSizeBytes, stronglyConsistent);
    const state = this.getOrCreateTableState(tableName);
    const partition = this.getOrCreatePartition(state, partitionKey);
    const now = this.nowFn();

    if (state.config.billingMode === 'PROVISIONED') {
      if (!partition.readBucket.tryConsume(rcu, now)) {
        throw new ProvisionedThroughputExceededException();
      }
    } else {
      // ON_DEMAND: track consumption but don't throttle
      partition.readBucket.consume(rcu, now);
    }

    partition.loadTracker.record(rcu, 0, now);
    state.totalReadConsumed += rcu;
    return rcu;
  }

  /**
   * Consume write capacity for an operation.
   * In PROVISIONED mode, throws ProvisionedThroughputExceededException if over limit.
   * Returns the actual WCU consumed.
   */
  consumeWrite(
    tableName: string,
    partitionKey: string,
    itemSizeBytes: number,
  ): number {
    const wcu = calculateWriteWCU(itemSizeBytes);
    const state = this.getOrCreateTableState(tableName);
    const partition = this.getOrCreatePartition(state, partitionKey);
    const now = this.nowFn();

    if (state.config.billingMode === 'PROVISIONED') {
      if (!partition.writeBucket.tryConsume(wcu, now)) {
        throw new ProvisionedThroughputExceededException();
      }
    } else {
      // ON_DEMAND: track consumption but don't throttle
      partition.writeBucket.consume(wcu, now);
    }

    partition.loadTracker.record(0, wcu, now);
    state.totalWriteConsumed += wcu;
    return wcu;
  }

  /**
   * Consume read capacity for a multi-item read (Query/Scan).
   * Sums up RCU across all scanned items.
   */
  consumeMultiRead(
    tableName: string,
    partitionKey: string,
    items: Item[],
    stronglyConsistent: boolean,
  ): number {
    if (items.length === 0) {
      // Even an empty read costs at least 0.5/1 RCU
      return this.consumeRead(tableName, partitionKey, 0, stronglyConsistent);
    }

    let totalRcu = 0;
    for (const item of items) {
      const size = calculateItemSizeBytes(item);
      const rcu = calculateReadRCU(size, stronglyConsistent);
      totalRcu += rcu;
    }

    const state = this.getOrCreateTableState(tableName);
    const partition = this.getOrCreatePartition(state, partitionKey);
    const now = this.nowFn();

    if (state.config.billingMode === 'PROVISIONED') {
      if (!partition.readBucket.tryConsume(totalRcu, now)) {
        throw new ProvisionedThroughputExceededException();
      }
    } else {
      partition.readBucket.consume(totalRcu, now);
    }

    partition.loadTracker.record(totalRcu, 0, now);
    state.totalReadConsumed += totalRcu;
    return totalRcu;
  }

  /**
   * Get total consumed capacity stats for a table.
   */
  getConsumedCapacity(tableName: string): { totalRead: number; totalWrite: number } {
    const state = this.tables.get(tableName);
    if (!state) return { totalRead: 0, totalWrite: 0 };
    return { totalRead: state.totalReadConsumed, totalWrite: state.totalWriteConsumed };
  }

  /**
   * Run adaptive capacity reallocation for a table.
   * If one partition is at 100% and others are under 30%, reallocate from cold to hot.
   * Only applies to PROVISIONED mode tables.
   */
  runAdaptiveCapacity(tableName: string): void {
    const state = this.tables.get(tableName);
    if (!state || state.config.billingMode !== 'PROVISIONED') return;
    if (state.partitions.size < 2) return;

    const throughput = state.config.provisionedThroughput;
    if (!throughput) return;

    const now = this.nowFn();
    const partitionCount = state.partitions.size;
    const baseReadPerPartition = throughput.ReadCapacityUnits / partitionCount;
    const baseWritePerPartition = throughput.WriteCapacityUnits / partitionCount;

    // Gather utilization data
    const partitionUtils: Array<{
      key: string;
      partition: PartitionState;
      readUtil: number;
      writeUtil: number;
    }> = [];

    for (const [key, partition] of state.partitions) {
      const readUtil = partition.loadTracker.getUtilization(partition.effectiveReadRate, now);
      const writeUtil = partition.loadTracker.getUtilization(partition.effectiveWriteRate, now);
      partitionUtils.push({ key, partition, readUtil, writeUtil });
    }

    // Find hot partitions (>= 100% utilization) and cold partitions (< 30%)
    const hotPartitions = partitionUtils.filter(p => p.readUtil >= 1.0 || p.writeUtil >= 1.0);
    const coldPartitions = partitionUtils.filter(p => p.readUtil < 0.3 && p.writeUtil < 0.3);

    if (hotPartitions.length === 0 || coldPartitions.length === 0) return;

    // Calculate surplus from cold partitions
    const totalSurplusRead = coldPartitions.reduce((sum, p) => {
      return sum + (p.partition.effectiveReadRate * 0.7); // take up to 70% of cold capacity
    }, 0);
    const totalSurplusWrite = coldPartitions.reduce((sum, p) => {
      return sum + (p.partition.effectiveWriteRate * 0.7);
    }, 0);

    // Distribute surplus to hot partitions (evenly)
    const readBoostPerHot = totalSurplusRead / hotPartitions.length;
    const writeBoostPerHot = totalSurplusWrite / hotPartitions.length;

    for (const hot of hotPartitions) {
      hot.partition.effectiveReadRate = baseReadPerPartition + readBoostPerHot;
      hot.partition.effectiveWriteRate = baseWritePerPartition + writeBoostPerHot;
      hot.partition.readBucket.setRefillRate(hot.partition.effectiveReadRate);
      hot.partition.writeBucket.setRefillRate(hot.partition.effectiveWriteRate);
    }

    // Reduce cold partition rates
    const readReductionPerCold = totalSurplusRead / coldPartitions.length;
    const writeReductionPerCold = totalSurplusWrite / coldPartitions.length;

    for (const cold of coldPartitions) {
      cold.partition.effectiveReadRate = Math.max(
        baseReadPerPartition * 0.3,
        cold.partition.effectiveReadRate - readReductionPerCold,
      );
      cold.partition.effectiveWriteRate = Math.max(
        baseWritePerPartition * 0.3,
        cold.partition.effectiveWriteRate - writeReductionPerCold,
      );
      cold.partition.readBucket.setRefillRate(cold.partition.effectiveReadRate);
      cold.partition.writeBucket.setRefillRate(cold.partition.effectiveWriteRate);
    }
  }

  /** Enumerate every registered table name (used by the periodic adaptive-capacity sweeper). */
  listTables(): string[] {
    return Array.from(this.tables.keys());
  }

  /** Get partition load info (for diagnostics). */
  getPartitionStats(tableName: string): Map<string, { readUtil: number; writeUtil: number }> {
    const state = this.tables.get(tableName);
    const result = new Map<string, { readUtil: number; writeUtil: number }>();
    if (!state) return result;

    const now = this.nowFn();
    for (const [key, partition] of state.partitions) {
      result.set(key, {
        readUtil: partition.loadTracker.getUtilization(partition.effectiveReadRate, now),
        writeUtil: partition.loadTracker.getUtilization(partition.effectiveWriteRate, now),
      });
    }
    return result;
  }

  // ─── Private helpers ─────────────────────────────────────────────────────────

  private getOrCreateTableState(tableName: string): TableState {
    let state = this.tables.get(tableName);
    if (!state) {
      // Default to PAY_PER_REQUEST for tables that weren't explicitly registered
      state = {
        config: { billingMode: 'PAY_PER_REQUEST' },
        partitions: new Map(),
        totalReadConsumed: 0,
        totalWriteConsumed: 0,
      };
      this.tables.set(tableName, state);
    }
    return state;
  }

  private getOrCreatePartition(state: TableState, partitionKey: string): PartitionState {
    // Bucket the partition key when cardinality-capping is enabled. The
    // bucket id becomes the actual map key, so each table has at most
    // `partitionBuckets` entries regardless of unique hash-key count.
    const mapKey = this.bucketize(partitionKey);
    let partition = state.partitions.get(mapKey);
    if (!partition) {
      const throughput = state.config.provisionedThroughput;
      const partitionCount = Math.max(1, state.partitions.size + 1);

      // In PROVISIONED mode, split throughput evenly across partitions
      // In ON_DEMAND mode, use a large default for tracking (no enforcement)
      let readRate: number;
      let writeRate: number;

      if (state.config.billingMode === 'PROVISIONED' && throughput) {
        readRate = throughput.ReadCapacityUnits / partitionCount;
        writeRate = throughput.WriteCapacityUnits / partitionCount;
      } else {
        // ON_DEMAND: use configured budget or default to 40,000
        readRate = state.config.onDemandReadCapacity ?? 40000;
        writeRate = state.config.onDemandWriteCapacity ?? 40000;
      }

      const now = this.nowFn();
      partition = {
        readBucket: new TokenBucket(readRate, now),
        writeBucket: new TokenBucket(writeRate, now),
        loadTracker: new PartitionLoadTracker(),
        effectiveReadRate: readRate,
        effectiveWriteRate: writeRate,
      };
      state.partitions.set(mapKey, partition);
    }
    return partition;
  }
}
