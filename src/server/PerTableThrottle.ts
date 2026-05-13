/**
 * PerTableThrottle — post-parse, per-table in-flight ceiling.
 *
 * Composes with the existing global `RequestThrottle` / `AdmissionHttpServer`
 * gating:
 *   - Global admission runs first (pre-parse) and protects against body-size
 *     DoS and slot exhaustion.
 *   - After body parse, the dispatcher extracts `TableName` (or per-table
 *     keys for Batch / Transact requests) and asks this throttle for a slot.
 *   - Over-quota returns `ProvisionedThroughputExceededException` + HTTP 429
 *     (matches DDB; AWS SDKs auto-retry).
 *
 * Why this exists: a single-bucket global throttle lets one table's hot
 * loop starve every other table. Per-table quotas decouple noisy neighbors.
 *
 * Configuration precedence (highest wins):
 *   1. Explicit `setQuota(tableName, n)` calls (runtime overrides).
 *   2. Env vars `BACKPRESSURE_TABLE_<NAME>` (uppercase table name).
 *   3. `BACKPRESSURE_TABLE_DEFAULT` (default applied to first-seen tables).
 *   4. `defaultMaxInFlight` from the throttle config.
 *
 * The "unknown" bucket is shared by all requests that haven't named a
 * table yet (e.g., `ListTables`, or unparseable bodies). It defaults to a
 * smaller ceiling than `defaultMaxInFlight` so an attacker spamming
 * unparseable requests can't exhaust per-table headroom.
 */

import { THROTTLE_ERROR_TYPE, buildThrottleErrorBody } from './glue';

export interface PerTableThrottleConfig {
  /** Master switch. When false, `tryAcquire` always returns `admitted: true`. */
  enabled: boolean;
  /** Ceiling applied to tables that don't have an explicit quota. */
  defaultMaxInFlight: number;
  /**
   * Ceiling for requests not yet associated with a table (parsing the body
   * failed, or the op is table-less like `ListTables`).
   */
  unknownTableMaxInFlight: number;
  /** Explicit per-table overrides (case-sensitive). */
  perTable?: Map<string, number>;
}

export interface SlotStats {
  /** Currently in-flight count. */
  inFlight: number;
  /** Cumulative accepted requests since startup. */
  totalAccepted: number;
  /** Cumulative rejections since startup. */
  totalRejected: number;
  /** Configured ceiling. */
  maxInFlight: number;
}

export interface PerTableThrottleSnapshot {
  enabled: boolean;
  unknown: SlotStats;
  perTable: Record<string, SlotStats>;
}

export interface AcquireResult {
  /** True when admitted. Caller MUST invoke `release()` exactly once. */
  admitted: boolean;
  /**
   * Release the held slot. Safe to call exactly once even when `admitted`
   * is false — in that case it's a no-op (so callers can always invoke it
   * in a `finally` block without conditional logic).
   */
  release(): void;
}

interface InternalSlot {
  inFlight: number;
  totalAccepted: number;
  totalRejected: number;
  maxInFlight: number;
}

/** Reserved key for the "unknown table" shared bucket. Not a valid DDB table name. */
const UNKNOWN_KEY = '__unknown__';

const NOOP_RELEASE = (): void => undefined;

export class PerTableThrottle {
  private readonly enabled: boolean;
  private readonly defaultMaxInFlight: number;
  private readonly unknownMaxInFlight: number;
  private readonly slots = new Map<string, InternalSlot>();
  private readonly explicitQuotas = new Map<string, number>();

  constructor(cfg: PerTableThrottleConfig) {
    this.enabled = cfg.enabled !== false;
    this.defaultMaxInFlight = cfg.defaultMaxInFlight;
    this.unknownMaxInFlight = cfg.unknownTableMaxInFlight;
    if (cfg.perTable) {
      for (const [k, v] of cfg.perTable) this.explicitQuotas.set(k, v);
    }
  }

  /**
   * Attempt to admit one in-flight slot against `tableName`. Pass `null`
   * for table-less / pre-parse paths — those land in the shared "unknown"
   * bucket.
   *
   * The returned `release` is a closure capturing the chosen slot, so
   * callers can't mismatch the table name on release.
   */
  tryAcquire(tableName: string | null): AcquireResult {
    if (!this.enabled) {
      return { admitted: true, release: NOOP_RELEASE };
    }
    const key = tableName ?? UNKNOWN_KEY;
    const slot = this.getOrCreateSlot(key);
    if (slot.inFlight >= slot.maxInFlight) {
      slot.totalRejected++;
      return { admitted: false, release: NOOP_RELEASE };
    }
    slot.inFlight++;
    slot.totalAccepted++;
    let released = false;
    return {
      admitted: true,
      release: (): void => {
        if (released) return;
        released = true;
        slot.inFlight = Math.max(0, slot.inFlight - 1);
      },
    };
  }

  /**
   * Acquire one slot per table for multi-table requests (BatchGetItem /
   * BatchWriteItem / TransactWriteItems / TransactGetItems). Returns an
   * all-or-nothing result: if any per-table acquire fails, every prior
   * one is released and `admitted` is false.
   */
  tryAcquireMulti(tableNames: readonly string[]): AcquireResult {
    if (!this.enabled || tableNames.length === 0) {
      return this.tryAcquire(null);
    }
    const held: Array<{ release: () => void }> = [];
    for (const name of tableNames) {
      const r = this.tryAcquire(name);
      if (!r.admitted) {
        for (const h of held) h.release();
        return { admitted: false, release: NOOP_RELEASE };
      }
      held.push(r);
    }
    let released = false;
    return {
      admitted: true,
      release: (): void => {
        if (released) return;
        released = true;
        for (const h of held) h.release();
      },
    };
  }

  /**
   * Override the ceiling for a specific table. Persists across calls.
   * Eagerly materializes the slot so `stats()` reflects the override even
   * before any traffic has hit the table.
   */
  setQuota(tableName: string, max: number): void {
    if (max < 1) throw new RangeError(`Quota must be >= 1, got ${max}`);
    this.explicitQuotas.set(tableName, max);
    const slot = this.slots.get(tableName);
    if (slot) {
      slot.maxInFlight = max;
    } else {
      this.slots.set(tableName, {
        inFlight: 0,
        totalAccepted: 0,
        totalRejected: 0,
        maxInFlight: max,
      });
    }
  }

  /** Drop an explicit per-table override; the table falls back to default. */
  removeQuota(tableName: string): void {
    this.explicitQuotas.delete(tableName);
    const slot = this.slots.get(tableName);
    if (slot) slot.maxInFlight = this.defaultMaxInFlight;
  }

  stats(): PerTableThrottleSnapshot {
    const perTable: Record<string, SlotStats> = {};
    let unknown: SlotStats = {
      inFlight: 0,
      totalAccepted: 0,
      totalRejected: 0,
      maxInFlight: this.unknownMaxInFlight,
    };
    for (const [k, s] of this.slots) {
      const snap: SlotStats = {
        inFlight: s.inFlight,
        totalAccepted: s.totalAccepted,
        totalRejected: s.totalRejected,
        maxInFlight: s.maxInFlight,
      };
      if (k === UNKNOWN_KEY) unknown = snap;
      else perTable[k] = snap;
    }
    return { enabled: this.enabled, unknown, perTable };
  }

  private getOrCreateSlot(key: string): InternalSlot {
    let slot = this.slots.get(key);
    if (!slot) {
      const max =
        key === UNKNOWN_KEY
          ? this.unknownMaxInFlight
          : this.explicitQuotas.get(key) ?? this.defaultMaxInFlight;
      slot = { inFlight: 0, totalAccepted: 0, totalRejected: 0, maxInFlight: max };
      this.slots.set(key, slot);
    }
    return slot;
  }
}

/**
 * Build a `PerTableThrottleConfig` from environment variables.
 *
 * Env vars:
 *   BACKPRESSURE_PER_TABLE_ENABLED   — 'true' (default) | 'false' | '0'
 *   BACKPRESSURE_TABLE_DEFAULT       — ceiling for first-seen tables (default 256)
 *   BACKPRESSURE_TABLE_UNKNOWN       — ceiling for the shared unknown bucket (default 64)
 *   BACKPRESSURE_TABLE_<NAME>=<n>    — explicit per-table override
 *
 * Notes:
 *   - Table name extraction is case-sensitive on the wire; the env var key
 *     after the `BACKPRESSURE_TABLE_` prefix is used verbatim — pick names
 *     that survive your shell's case-folding.
 */
export function loadPerTableThrottleConfigFromEnv(
  env: NodeJS.ProcessEnv = process.env,
): PerTableThrottleConfig {
  const enabledFlag = env.BACKPRESSURE_PER_TABLE_ENABLED;
  const enabled = enabledFlag === undefined
    ? true
    : !(enabledFlag === '0' || enabledFlag.toLowerCase() === 'false');

  const defaultMaxInFlight = parsePositive(env.BACKPRESSURE_TABLE_DEFAULT, 256);
  const unknownTableMaxInFlight = parsePositive(env.BACKPRESSURE_TABLE_UNKNOWN, 64);

  const perTable = new Map<string, number>();
  const PREFIX = 'BACKPRESSURE_TABLE_';
  const RESERVED = new Set(['BACKPRESSURE_TABLE_DEFAULT', 'BACKPRESSURE_TABLE_UNKNOWN']);
  for (const key of Object.keys(env)) {
    if (!key.startsWith(PREFIX) || RESERVED.has(key)) continue;
    const tableName = key.slice(PREFIX.length);
    if (tableName.length === 0) continue;
    const n = parsePositive(env[key], NaN);
    if (Number.isFinite(n)) perTable.set(tableName, n);
  }

  return { enabled, defaultMaxInFlight, unknownTableMaxInFlight, perTable };
}

function parsePositive(s: string | undefined, fallback: number): number {
  if (!s) return fallback;
  const n = Number.parseInt(s, 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

/** Re-export for callers wiring the wire envelope. */
export { THROTTLE_ERROR_TYPE, buildThrottleErrorBody };

/**
 * Derive a per-table in-flight ceiling from DynamoDB-style WCU.
 *
 * Heuristic: roughly one in-flight slot per 10 WCU, with a 64-slot floor so
 * low-provisioned tables still get reasonable concurrency. Caps at the
 * `defaultMaxInFlight` × 10 to prevent a misconfigured 1B-WCU table from
 * fully overwhelming the server.
 *
 * This is approximate by design — DDB's relationship between WCU and
 * concurrency depends on item size, partition count, and adaptive
 * capacity, none of which apply locally. The ceiling is a starvation
 * guard, not a capacity contract.
 */
export function deriveCeilingFromWCU(
  wcu: number,
  defaultMaxInFlight: number,
): number {
  if (!Number.isFinite(wcu) || wcu <= 0) return defaultMaxInFlight;
  const floor = 64;
  const ceiling = defaultMaxInFlight * 10;
  return Math.min(ceiling, Math.max(floor, Math.ceil(wcu / 10)));
}

/**
 * Extract every table name a request body touches, in deterministic order.
 *
 * - Single-table ops have `TableName` at the top level (`PutItem`,
 *   `GetItem`, `Query`, `Scan`, `CreateTable`, etc.).
 * - Multi-table ops use `RequestItems: { [tableName]: ... }` for Batch*,
 *   `TransactItems: [{ Put|Update|Delete|Get: { TableName, ... } }]` for
 *   Transact*.
 *
 * Returns an empty array for table-less ops (`ListTables`,
 * `DescribeEndpoints`, etc.) — callers should treat that as the shared
 * "unknown" bucket via `tryAcquire(null)`.
 *
 * Defensive: every field is type-checked before use; a malformed body
 * just yields an empty list rather than throwing (the dispatch path
 * surfaces the validation error with proper DDB error shaping).
 */
export function extractTableNames(body: Record<string, unknown>): string[] {
  const out = new Set<string>();
  if (typeof body.TableName === 'string') out.add(body.TableName);

  const requestItems = body.RequestItems;
  if (requestItems && typeof requestItems === 'object' && !Array.isArray(requestItems)) {
    for (const k of Object.keys(requestItems)) {
      if (k.length > 0) out.add(k);
    }
  }

  const txn = body.TransactItems;
  if (Array.isArray(txn)) {
    for (const op of txn) {
      if (!op || typeof op !== 'object') continue;
      const inner = (Object.values(op) as unknown[]).find(
        v => v && typeof v === 'object' && typeof (v as { TableName?: unknown }).TableName === 'string',
      ) as { TableName: string } | undefined;
      if (inner) out.add(inner.TableName);
    }
  }

  return Array.from(out);
}
