/**
 * glue.ts — small adapters between the AdmissionHttpServer primitive (from
 * distributed-core) and managed-nosql-store's DDB wire-protocol surface.
 *
 * After the upstream `AdmissionHttpServer` shipped (handoff #373), the bulk of
 * the bespoke admission infrastructure (`HttpServer.ts` body of work, plus
 * `RequestThrottle.ts` and `RequestBodyReader.ts`) collapses into this thin
 * layer:
 *   - DDB-shaped error envelopes (errorMapper for handler errors)
 *   - X-Amz-Target → operation name parsing
 *   - JSON body parse + dispatch into our existing handlers
 *   - Env-var loaders preserved for back-compat (BACKPRESSURE_*, MAX_REQUEST_BODY_BYTES,
 *     REQUEST_READ_TIMEOUT_MS) so existing deployments keep working.
 *
 * The DDB envelope shape from the legacy stack is preserved for handler
 * errors via `ddbErrorEnvelope`. AdmissionHttpServer's hardcoded envelopes
 * for body-too-large / admission-throttle / read-timeout responses
 * (`error: 'PayloadTooLarge'`, etc.) are surfaced verbatim — that was the
 * upstream design choice (they are transport-level concerns, the AWS SDK
 * keys off HTTP status, not body __type, for retry decisions). See the
 * test-migration notes in test/backpressure.test.ts for the wire-shape
 * change consequences.
 */

import {
  ConditionalCheckFailedException,
  ResourceNotFoundException,
  ResourceInUseException,
  ValidationException,
  TransactionCanceledException,
  ProvisionedThroughputExceededException,
} from '../errors';
import { currentTraceId } from './trace';

// ─── env-var loaders (preserved from RequestThrottle.ts / RequestBodyReader.ts) ─

/** Hard ceiling on concurrent in-flight requests (default). */
export const DEFAULT_MAX_INFLIGHT = 1024;
/** DDB BatchWrite/Transact aggregate limit (16 MiB). Default body cap. */
export const DEFAULT_MAX_BODY_BYTES = 16 * 1024 * 1024;
/** Default slow-client timeout. 30s gives slow legitimate uploads room. */
export const DEFAULT_READ_TIMEOUT_MS = 30_000;

/** Throttle/backpressure config sourced from env vars. */
export interface ThrottleEnvConfig {
  enabled: boolean;
  maxInFlight: number;
  maxQueueSize: number;
}

/**
 * Default throttle configuration sourced from environment variables.
 *
 * - `BACKPRESSURE_ENABLED`     — '0'|'false' to disable. Default: enabled.
 * - `BACKPRESSURE_MAX_INFLIGHT` — max concurrent in-flight requests.
 * - `BACKPRESSURE_MAX_QUEUE`    — admission queue cap. Default: same as max-inflight.
 */
export function loadThrottleConfigFromEnv(): ThrottleEnvConfig {
  const env = process.env;
  const enabledFlag = env.BACKPRESSURE_ENABLED;
  const enabled = enabledFlag === undefined
    ? true
    : !(enabledFlag === '0' || enabledFlag.toLowerCase() === 'false');
  const maxInFlight = parsePositive(env.BACKPRESSURE_MAX_INFLIGHT, DEFAULT_MAX_INFLIGHT);
  const maxQueueSize = parsePositive(env.BACKPRESSURE_MAX_QUEUE, maxInFlight);
  return { enabled, maxInFlight, maxQueueSize };
}

/** Body-size + read-timeout limits passed to the server. */
export interface BodyLimitsEnvConfig {
  maxBodyBytes: number;
  readTimeoutMs: number;
}

/**
 * Load body-size + read-timeout limits from environment, with sane defaults.
 *
 * - `MAX_REQUEST_BODY_BYTES`  — integer bytes. Default 16 * 1024 * 1024.
 * - `REQUEST_READ_TIMEOUT_MS` — integer ms. Default 30_000.
 */
export function loadBodyLimitsFromEnv(): BodyLimitsEnvConfig {
  const env = process.env;
  return {
    maxBodyBytes: parsePositive(env.MAX_REQUEST_BODY_BYTES, DEFAULT_MAX_BODY_BYTES),
    readTimeoutMs: parsePositive(env.REQUEST_READ_TIMEOUT_MS, DEFAULT_READ_TIMEOUT_MS),
  };
}

function parsePositive(s: string | undefined, fallback: number): number {
  if (!s) return fallback;
  const n = Number.parseInt(s, 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

/** Operator config for tiered cold storage. */
export interface ColdStorageEnvConfig {
  /** Master switch. When false, cold storage is never wired even if a dataDir is set. */
  enabled: boolean;
  /** Filesystem root for per-table cold-tier directories. */
  dataDir: string;
  /** Per-table hot-tier budget (bytes); LRU evicts to cold above this. */
  hotBudgetBytes: number;
  /** Sweep interval for the eviction sweeper, in ms. */
  sweepIntervalMs: number;
  /**
   * Promotion threshold — when a single key is faulted from cold this
   * many times, promote it back to hot. 0 (default) disables promotion.
   * Tune up from observed `coldFaultsTotal`: if a workload re-reads
   * cold keys frequently, threshold=2 or 3 amortizes the disk reads.
   */
  promotionThreshold: number;
}

export const DEFAULT_COLD_HOT_BUDGET_BYTES = 128 * 1024 * 1024;  // 128 MB
export const DEFAULT_COLD_SWEEP_INTERVAL_MS = 10_000;

/**
 * Load cold-storage configuration from environment variables.
 *
 * - `COLD_STORAGE_ENABLED`            — '0'|'false' disables. Default: disabled
 *                                       unless `COLD_STORAGE_DATA_DIR` is set.
 * - `COLD_STORAGE_DATA_DIR`           — root path for per-table cold tier dirs.
 *                                       Required to enable. No default.
 * - `COLD_STORAGE_HOT_BUDGET_BYTES`   — per-table hot budget (default 128 MB).
 * - `COLD_STORAGE_SWEEP_INTERVAL_MS`  — eviction sweep interval (default 10 s).
 */
export function loadColdStorageConfigFromEnv(
  env: NodeJS.ProcessEnv = process.env,
): ColdStorageEnvConfig {
  const dataDir = env.COLD_STORAGE_DATA_DIR ?? '';
  const enabledFlag = env.COLD_STORAGE_ENABLED;
  // Default: enabled iff a dataDir is supplied. Operators can force off via
  // COLD_STORAGE_ENABLED=0 even when a dataDir is present.
  const enabled = dataDir.length > 0 && (
    enabledFlag === undefined
      ? true
      : !(enabledFlag === '0' || enabledFlag.toLowerCase() === 'false')
  );
  return {
    enabled,
    dataDir,
    hotBudgetBytes: parsePositive(env.COLD_STORAGE_HOT_BUDGET_BYTES, DEFAULT_COLD_HOT_BUDGET_BYTES),
    sweepIntervalMs: parsePositive(env.COLD_STORAGE_SWEEP_INTERVAL_MS, DEFAULT_COLD_SWEEP_INTERVAL_MS),
    // Default: 0 (no promotion). Operators with repeat-read workloads
    // enable by setting `COLD_STORAGE_PROMOTION_THRESHOLD=N` (typically 2-3).
    promotionThreshold: parseNonNegative(env.COLD_STORAGE_PROMOTION_THRESHOLD, 0),
  };
}

function parseNonNegative(s: string | undefined, fallback: number): number {
  if (!s) return fallback;
  const n = Number.parseInt(s, 10);
  return Number.isFinite(n) && n >= 0 ? n : fallback;
}

// ─── DDB error envelope ─────────────────────────────────────────────────────

/**
 * Map an unhandled handler error into the DDB-shaped error envelope used by
 * the AWS SDK. Wired into AdmissionHttpServer via `errorMapper`. Mirrors the
 * legacy `mapError` in `handlers.ts` for handler-level errors.
 */
export function ddbErrorEnvelope(err: Error): { status: number; body: object } {
  // Transport-level rejections (BodyTooLarge / ReadTimeout / Throttled) are
  // handled by `AdmissionHttpServer` directly and never reach this mapper.
  // If an upstream version surfaces them again, match on `err.name` here.
  if (err instanceof ProvisionedThroughputExceededException) {
    return { status: 400, body: { __type: 'ProvisionedThroughputExceededException', message: err.message } };
  }
  if (err instanceof ConditionalCheckFailedException) {
    return { status: 400, body: { __type: 'ConditionalCheckFailedException', message: err.message } };
  }
  if (err instanceof TransactionCanceledException) {
    return {
      status: 400,
      body: {
        __type: 'TransactionCanceledException',
        message: err.message,
        CancellationReasons: (err as unknown as { reasons?: unknown }).reasons,
      },
    };
  }
  if (err instanceof ResourceNotFoundException) {
    return { status: 400, body: { __type: 'ResourceNotFoundException', message: err.message } };
  }
  if (err instanceof ResourceInUseException) {
    return { status: 400, body: { __type: 'ResourceInUseException', message: err.message } };
  }
  if (err instanceof ValidationException) {
    return { status: 400, body: { __type: 'ValidationException', message: err.message } };
  }
  // L-1: log details server-side; return a generic message to the client.
  const traceId = currentTraceId();
  const traceTag = traceId ? `traceId=${traceId} ` : '';
  process.stderr.write(
    `[InternalServerError] ${traceTag}${err.stack ?? err.message ?? String(err)}\n`
  );
  return { status: 500, body: { __type: 'InternalServerError', message: 'Internal server error' } };
}

// ─── Throttle wire envelope (for use outside AdmissionHttpServer) ───────────

/**
 * The DDB error type returned for sustained-overload admission rejections.
 *
 * `ProvisionedThroughputExceededException` is the data-plane throughput-
 * overload error shape recognized by the AWS SDK retry middleware. We
 * preserve this shape for callers that synthesize throttle errors directly
 * (e.g. test/stress-combined-chaos.test.ts) — AdmissionHttpServer itself
 * uses its own simpler envelope for the on-the-wire 429 response.
 */
export const THROTTLE_ERROR_TYPE = 'ProvisionedThroughputExceededException';

export function buildThrottleErrorBody(message?: string): {
  __type: string;
  message: string;
} {
  return {
    __type: THROTTLE_ERROR_TYPE,
    message: message ?? 'Rate of requests exceeds the allowed throughput.',
  };
}
