/**
 * RequestThrottle — admission-control wrapper exposed for diagnostics + tests.
 *
 * After the migration to `AdmissionHttpServer` (handoff #373), the actual
 * admission gating in the HTTP path lives inside the upstream primitive.
 * This file is kept as a thin, free-standing surface for two callers:
 *
 *   1. `HttpServer.requestThrottle` / `RaftClusterServer.requestThrottle`
 *      — tests reach in to pre-saturate the in-flight counter so they can
 *      observe throttle behavior. We mirror those operations onto the
 *      AdmissionHttpServer's underlying counter via the bridge in
 *      `HttpServer.ts` so tests keep working without exposing the upstream
 *      primitive directly.
 *
 *   2. `test/stress-combined-chaos.test.ts` — uses RequestThrottle as a
 *      stand-alone admission counter to drive its synthetic-load harness.
 *      Behavior preserved verbatim from the pre-migration version.
 *
 * Also re-exports the env-var loader + DDB throttle-envelope helpers from
 * `glue.ts` so existing callers don't break.
 *
 * BackpressureController.release() is now a public API on distributed-core
 * (v0.14+), so the previous `(controller as unknown as ...).queues` reach-
 * around is gone.
 */

import { BackpressureController } from 'distributed-core';
import {
  loadThrottleConfigFromEnv as loadEnvCfg,
  buildThrottleErrorBody,
  THROTTLE_ERROR_TYPE,
  DEFAULT_MAX_INFLIGHT,
} from './glue';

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
  return loadEnvCfg();
}

/**
 * Free-standing admission-control counter. Mirrors the in-flight semantics
 * AdmissionHttpServer applies internally so tests + diagnostics can drive
 * the same admission logic without binding an HTTP server.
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
    this.maxInFlight = cfg.maxInFlight ?? DEFAULT_MAX_INFLIGHT;

    if (!this.enabled) {
      this.controller = null;
      return;
    }

    // Used purely as an admission counter / metrics surface. We never call
    // flush() because the request path is synchronous — release() drains.
    this.controller = new BackpressureController<symbol>(
      async () => { /* no-op */ },
      {
        maxQueueSize: cfg.maxQueueSize ?? this.maxInFlight,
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

  /** Release a previously acquired slot. */
  release(): void {
    if (!this.enabled) {
      this.inFlight = Math.max(0, this.inFlight - 1);
      return;
    }
    this.inFlight = Math.max(0, this.inFlight - 1);
    // distributed-core v0.14+ exposes release() publicly — closes the prior
    // `(controller as unknown as ...).queues` reach-around at line 144.
    this.controller?.release('requests');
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

/** Internal sentinel slot — controller queues "something" but value is irrelevant. */
const SLOT: symbol = Symbol('request-slot');

export { THROTTLE_ERROR_TYPE, buildThrottleErrorBody };
