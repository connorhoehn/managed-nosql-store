/**
 * RequestThrottle — admission-control wrapper for the HTTP request path.
 *
 * Wraps distributed-core's BackpressureController to provide semaphore-style
 * gating: when sustained load drives in-flight count or queue depth past
 * configured thresholds, new requests are rejected with the DDB
 * `ProvisionedThroughputExceededException` error shape.
 *
 * Design notes:
 *   - The HTTP dispatch path is synchronous and fast. We do not actually
 *     queue requests for batched flushing; instead we use BackpressureController
 *     as a cheap admission counter ("queue depth == in-flight requests").
 *   - When `tryAcquire()` returns false the caller must respond with a
 *     throttling error and MUST NOT call `release()`.
 *   - When it returns true the caller MUST call `release()` exactly once
 *     after the request completes (success or failure).
 *
 * Why ProvisionedThroughputExceededException?
 *   AWS DDB returns this for sustained data-plane throughput overload
 *   (provisioned WCU/RCU exhausted, partition heat). It is the precise
 *   match for "server is overloaded by request volume". `ThrottlingException`
 *   is a more generic AWS-wide signal used for control-plane / API rate
 *   limits. The AWS SDK retry middleware treats both as retryable with
 *   exponential backoff, so client behavior is identical.
 *
 * Configuration via env vars (consistent with existing CLUSTER_*, DATA_DIR
 * conventions):
 *   BACKPRESSURE_ENABLED       — '0'|'false' to disable. Default: enabled.
 *   BACKPRESSURE_MAX_INFLIGHT  — max concurrent in-flight requests. Default: 1024.
 *   BACKPRESSURE_MAX_QUEUE     — admission queue cap. Default: same as max-inflight.
 */

import { BackpressureController } from 'distributed-core';

export interface RequestThrottleConfig {
  /** Hard ceiling on concurrent in-flight requests. */
  maxInFlight: number;
  /** Soft admission queue depth. Equals maxInFlight by default. */
  maxQueueSize?: number;
  /** Disable throttling entirely (fast path for tests / single-tenant). */
  enabled?: boolean;
}

export interface RequestThrottleStats {
  inFlight: number;
  totalAccepted: number;
  totalRejected: number;
  maxInFlight: number;
  enabled: boolean;
}

/** Default configuration sourced from environment variables. */
export function loadThrottleConfigFromEnv(): RequestThrottleConfig {
  const env = process.env;
  const enabledFlag = env.BACKPRESSURE_ENABLED;
  const enabled = enabledFlag === undefined
    ? true
    : !(enabledFlag === '0' || enabledFlag.toLowerCase() === 'false');

  const parsePositive = (s: string | undefined, fallback: number): number => {
    if (!s) return fallback;
    const n = Number.parseInt(s, 10);
    return Number.isFinite(n) && n > 0 ? n : fallback;
  };

  const maxInFlight = parsePositive(env.BACKPRESSURE_MAX_INFLIGHT, 1024);
  const maxQueueSize = parsePositive(env.BACKPRESSURE_MAX_QUEUE, maxInFlight);
  return { maxInFlight, maxQueueSize, enabled };
}

/**
 * Admission-control gate for the HTTP request path. Backed by
 * distributed-core's BackpressureController for queue-depth accounting and
 * a local counter for in-flight tracking.
 */
export class RequestThrottle {
  private readonly enabled: boolean;
  private readonly maxInFlight: number;
  private readonly controller: BackpressureController<symbol> | null;
  private inFlight = 0;
  private totalAccepted = 0;
  private totalRejected = 0;

  constructor(cfg: RequestThrottleConfig) {
    this.enabled = cfg.enabled !== false;
    this.maxInFlight = cfg.maxInFlight;

    if (!this.enabled) {
      this.controller = null;
      return;
    }

    // We use the controller in 'reject' mode purely as an admission counter
    // / metrics surface. We never call flush() because the request path is
    // synchronous — we drain via release() instead.
    this.controller = new BackpressureController<symbol>(
      async () => { /* no-op: we consume slots via release() */ },
      {
        maxQueueSize: cfg.maxQueueSize ?? cfg.maxInFlight,
        strategy: 'reject',
      },
    );
  }

  /**
   * Attempt to admit a new request. Returns true when admitted (caller MUST
   * eventually call `release()`). Returns false when overloaded — caller
   * must respond with throttling error and MUST NOT call release().
   */
  tryAcquire(): boolean {
    if (!this.enabled || !this.controller) {
      this.inFlight++;
      this.totalAccepted++;
      return true;
    }

    if (this.inFlight >= this.maxInFlight) {
      // Hard semaphore ceiling — record reject for stats parity.
      this.controller.enqueue('requests', SLOT);
      this.totalRejected++;
      return false;
    }

    const result = this.controller.enqueue('requests', SLOT);
    if (!result.accepted) {
      this.totalRejected++;
      return false;
    }

    this.inFlight++;
    this.totalAccepted++;
    return true;
  }

  /** Release a previously acquired slot. Safe to call after tryAcquire()===true. */
  release(): void {
    if (!this.enabled) {
      this.inFlight = Math.max(0, this.inFlight - 1);
      return;
    }
    this.inFlight = Math.max(0, this.inFlight - 1);
    if (this.controller) {
      // Drain one slot from the controller's bookkeeping queue.
      const queue = (this.controller as unknown as { queues: Map<string, symbol[]> }).queues;
      const q = queue.get('requests');
      if (q && q.length > 0) q.shift();
    }
  }

  stats(): RequestThrottleStats {
    return {
      inFlight: this.inFlight,
      totalAccepted: this.totalAccepted,
      totalRejected: this.totalRejected,
      maxInFlight: this.maxInFlight,
      enabled: this.enabled,
    };
  }

  /** True iff acquire() will reject right now (in-flight at ceiling). */
  isOverloaded(): boolean {
    return this.enabled && this.inFlight >= this.maxInFlight;
  }
}

/** Internal sentinel slot — the controller queues "something" but the value
 *  is irrelevant since we never flush. Reusing one symbol avoids allocation. */
const SLOT: symbol = Symbol('request-slot');

/**
 * The DDB error body returned when a request is rejected by the throttle.
 *
 * We choose `ProvisionedThroughputExceededException` over `ThrottlingException`
 * because this is data-plane request overload — the closest semantic match
 * to AWS DDB's behavior when WCU/RCU are saturated. Both are retryable in
 * the AWS SDK retry middleware so client behavior is unchanged.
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
