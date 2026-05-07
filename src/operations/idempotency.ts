/**
 * Idempotency cache for client-token-based operation deduplication.
 *
 * Mirrors DynamoDB's TransactWriteItems ClientRequestToken semantics:
 *  - The same token presented within a configurable window (default 10 min)
 *    returns the cached result of the first invocation; the underlying mutation
 *    is NOT re-applied.
 *  - Concurrent retries presenting the same token coalesce on a single
 *    in-flight Promise so that even synchronous-or-overlapping retries see
 *    exactly one apply.
 *  - Tokens are bounded by an LRU cap (default 10,000, configurable via the
 *    `IDEMPOTENCY_MAX_ENTRIES` environment variable). Expired entries are
 *    proactively pruned on each insert; otherwise the oldest entry is evicted.
 *
 * The cache stores arbitrary `unknown` results so it can be reused for any
 * operation that needs an idempotency key (TransactWriteItems today; PutItem
 * with ClientRequestToken in future).
 */

export const DEFAULT_IDEMPOTENCY_WINDOW_MS = 10 * 60 * 1000; // 10 minutes
export const DEFAULT_IDEMPOTENCY_MAX_ENTRIES = 10_000;

interface CachedEntry {
  result: unknown;
  /** Result of the first invocation; stored verbatim. May be `undefined`. */
  expiresAt: number;
  /** Sentinel indicating an exception was thrown; `result` then holds it. */
  threw: boolean;
}

export interface IdempotencyCacheOptions {
  /** Replay window in milliseconds. Defaults to 10 minutes (DDB parity). */
  windowMs?: number;
  /** Maximum number of completed entries kept in memory. */
  maxEntries?: number;
  /** Override `Date.now` for tests. */
  now?: () => number;
}

/**
 * Thread-safe (single-threaded JS) idempotency cache. Separates completed
 * results from in-flight promises to support concurrent-retry coalescing.
 */
export class IdempotencyCache {
  private readonly windowMs: number;
  private readonly maxEntries: number;
  private readonly now: () => number;

  /**
   * Completed entries. `Map` preserves insertion order, which we use as LRU:
   * on each successful insert we delete-then-set so the most recent token
   * sits at the tail; eviction removes the head (oldest).
   */
  private readonly completed = new Map<string, CachedEntry>();

  /**
   * Currently-executing operations, keyed by token. Multiple callers presenting
   * the same token while one is in flight all await the same promise — this is
   * how we ensure exactly-once apply for overlapping retries.
   */
  private readonly inFlight = new Map<string, Promise<unknown>>();

  constructor(options: IdempotencyCacheOptions = {}) {
    this.windowMs = options.windowMs ?? DEFAULT_IDEMPOTENCY_WINDOW_MS;
    this.maxEntries = options.maxEntries ?? DEFAULT_IDEMPOTENCY_MAX_ENTRIES;
    this.now = options.now ?? Date.now;
  }

  /**
   * Returns the cached result for `token` if one exists and has not expired,
   * otherwise `undefined`. Re-throws the cached exception if the original
   * invocation failed.
   *
   * Calling this also touches the entry as most-recently-used.
   */
  getCompleted(token: string): { hit: true; result: unknown } | { hit: false } {
    const entry = this.completed.get(token);
    if (!entry) return { hit: false };
    if (entry.expiresAt <= this.now()) {
      this.completed.delete(token);
      return { hit: false };
    }
    // Refresh LRU position.
    this.completed.delete(token);
    this.completed.set(token, entry);
    if (entry.threw) {
      throw entry.result;
    }
    return { hit: true, result: entry.result };
  }

  /** Returns the in-flight Promise for `token`, or `undefined` if none. */
  getInFlight(token: string): Promise<unknown> | undefined {
    return this.inFlight.get(token);
  }

  /**
   * Run `fn` under the idempotency contract for `token`:
   *   1. If a completed entry exists and is fresh → return it (no re-apply).
   *   2. If another caller is mid-flight for `token` → await their result.
   *   3. Otherwise, register an in-flight promise, execute, cache, and return.
   *
   * Both successful results and thrown errors are cached; subsequent calls
   * within the window observe the same outcome.
   */
  async run<T>(token: string, fn: () => T | Promise<T>): Promise<T> {
    const cached = this.peekCompleted(token);
    if (cached.hit) {
      if (cached.threw) throw cached.result;
      return cached.result as T;
    }
    const existing = this.inFlight.get(token);
    if (existing) {
      // Coalesce: return the same promise the original caller is awaiting.
      return existing as Promise<T>;
    }

    const promise = (async () => {
      try {
        const result = await fn();
        this.recordSuccess(token, result);
        return result;
      } catch (err) {
        this.recordFailure(token, err);
        throw err;
      } finally {
        this.inFlight.delete(token);
      }
    })();
    this.inFlight.set(token, promise as Promise<unknown>);
    return promise;
  }

  /**
   * Synchronous variant for callers that operate purely synchronously and
   * cannot await. Coalescing of concurrent retries is N/A in pure-sync mode
   * (a sync caller cannot be interrupted), so we only consult/populate the
   * completed cache.
   *
   * If `fn` throws, the exception is cached and re-thrown on subsequent
   * replays within the window — matching the success-cached path.
   */
  runSync<T>(token: string, fn: () => T): T {
    const cached = this.peekCompleted(token);
    if (cached.hit) {
      if (cached.threw) throw cached.result;
      return cached.result as T;
    }
    try {
      const result = fn();
      this.recordSuccess(token, result);
      return result;
    } catch (err) {
      this.recordFailure(token, err);
      throw err;
    }
  }

  /** Clears all cached state. Test helper. */
  clear(): void {
    this.completed.clear();
    this.inFlight.clear();
  }

  /** Returns the number of completed entries (test/observability helper). */
  size(): number {
    return this.completed.size;
  }

  // ── internals ─────────────────────────────────────────────────────────────

  /**
   * Like `getCompleted` but does not throw on cached errors — returns a
   * discriminated union so the caller can decide. Also refreshes LRU.
   */
  private peekCompleted(
    token: string
  ): { hit: true; result: unknown; threw: boolean } | { hit: false } {
    const entry = this.completed.get(token);
    if (!entry) return { hit: false };
    if (entry.expiresAt <= this.now()) {
      this.completed.delete(token);
      return { hit: false };
    }
    this.completed.delete(token);
    this.completed.set(token, entry);
    return { hit: true, result: entry.result, threw: entry.threw };
  }

  private recordSuccess(token: string, result: unknown): void {
    this.evictExpired();
    this.completed.set(token, {
      result,
      expiresAt: this.now() + this.windowMs,
      threw: false,
    });
    this.enforceCap();
  }

  private recordFailure(token: string, err: unknown): void {
    this.evictExpired();
    this.completed.set(token, {
      result: err,
      expiresAt: this.now() + this.windowMs,
      threw: true,
    });
    this.enforceCap();
  }

  /** Drop expired entries opportunistically on insert (cheap amortized). */
  private evictExpired(): void {
    const now = this.now();
    for (const [token, entry] of this.completed) {
      if (entry.expiresAt <= now) {
        this.completed.delete(token);
      } else {
        // Map iteration is insertion-ordered; once we hit a fresh-enough entry
        // we *cannot* short-circuit because LRU touches reorder, so an old
        // entry may sit deeper. But ages are not strictly monotonic with LRU
        // touches, so we walk the whole map. Cap is small (10k) → O(n) is fine.
      }
    }
  }

  /** Evict oldest entries until under cap. */
  private enforceCap(): void {
    while (this.completed.size > this.maxEntries) {
      const oldestKey = this.completed.keys().next().value;
      if (oldestKey === undefined) break;
      this.completed.delete(oldestKey);
    }
  }
}

/**
 * Read the configured max entries from env, falling back to the default. We
 * read lazily (per `getDefaultIdempotencyCache` call) so tests can mutate the
 * env before cache construction.
 */
function readMaxEntriesFromEnv(): number {
  const raw = process.env.IDEMPOTENCY_MAX_ENTRIES;
  if (!raw) return DEFAULT_IDEMPOTENCY_MAX_ENTRIES;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    return DEFAULT_IDEMPOTENCY_MAX_ENTRIES;
  }
  return parsed;
}

let defaultCache: IdempotencyCache | undefined;

/**
 * Process-wide default cache used by `transactWriteItems`. Lazily constructed
 * so env vars set before first use are honoured. Tests can call
 * `resetDefaultIdempotencyCache()` to start fresh.
 */
export function getDefaultIdempotencyCache(): IdempotencyCache {
  if (!defaultCache) {
    defaultCache = new IdempotencyCache({ maxEntries: readMaxEntriesFromEnv() });
  }
  return defaultCache;
}

export function resetDefaultIdempotencyCache(): void {
  defaultCache = undefined;
}
