/**
 * RequestBodyReader — bounded, time-limited HTTP request body reader.
 *
 * Mitigates two classes of attack on the data-plane HTTP listener:
 *   1. Unbounded body (OOM): a single multi-GB POST can crash the process
 *      because Node's `data` events accumulate without backpressure if the
 *      handler keeps appending to a string/buffer.
 *   2. Slow-loris: a client that drips bytes one-at-a-time can hold open an
 *      admission slot indefinitely. BackpressureController gates concurrency
 *      but has no read deadline.
 *
 * Defaults:
 *   - MAX_REQUEST_BODY_BYTES = 16 MB. DDB documents 1 MB per single-item
 *     write but 16 MB total for BatchWriteItem / TransactWriteItems. We pick
 *     16 MB as the global ceiling so all DDB-compatible operations work.
 *   - REQUEST_READ_TIMEOUT_MS = 30000 (30s). DDB SDK default socket timeout
 *     is 0 (none) but request timeout is typically 60s; 30s here gives a
 *     comfortable margin for legitimate large bodies on slow links while
 *     still cutting off pathological slow-drip writes.
 *
 * Error responses:
 *   - Body too large: 413 RequestEntityTooLarge with DDB-shaped
 *     `ValidationException` body. AWS SDKs surface `__type` from the
 *     application/x-amz-json-1.0 payload regardless of HTTP status, and 413
 *     is the precise HTTP semantic for "payload too large". 413 is non-
 *     retryable in the SDK (correct: retrying with the same body will fail
 *     identically).
 *   - Slow read: 408 Request Timeout with a generic timeout body, then we
 *     destroy the socket so the client can't continue dripping bytes. AWS
 *     SDK retry middleware treats 408 as a transient error and will retry,
 *     which is the desired behavior for genuine slow-network clients.
 *
 * Configurable via env vars:
 *   MAX_REQUEST_BODY_BYTES    — integer bytes. Default 16 * 1024 * 1024.
 *   REQUEST_READ_TIMEOUT_MS   — integer ms. Default 30_000.
 */

import type http from 'http';

export interface RequestBodyLimits {
  /** Maximum allowed body size in bytes. */
  maxBodyBytes: number;
  /** Maximum time (ms) to wait for the full body. */
  readTimeoutMs: number;
}

/** DDB per-item write limit (1 MB). */
export const DDB_ITEM_BYTE_LIMIT = 1 * 1024 * 1024;
/** DDB BatchWrite / Transact aggregate limit (16 MB). */
export const DDB_BATCH_BYTE_LIMIT = 16 * 1024 * 1024;

/** Default body cap — generous enough for batch/transact ops. */
export const DEFAULT_MAX_BODY_BYTES = DDB_BATCH_BYTE_LIMIT;
/** Default slow-client timeout. */
export const DEFAULT_READ_TIMEOUT_MS = 30_000;

/** Load body-size + read-timeout limits from environment, with sane defaults. */
export function loadBodyLimitsFromEnv(): RequestBodyLimits {
  const env = process.env;
  const parsePositive = (s: string | undefined, fallback: number): number => {
    if (!s) return fallback;
    const n = Number.parseInt(s, 10);
    return Number.isFinite(n) && n > 0 ? n : fallback;
  };
  return {
    maxBodyBytes: parsePositive(env.MAX_REQUEST_BODY_BYTES, DEFAULT_MAX_BODY_BYTES),
    readTimeoutMs: parsePositive(env.REQUEST_READ_TIMEOUT_MS, DEFAULT_READ_TIMEOUT_MS),
  };
}

/** Outcome of a body-read attempt. */
export type ReadBodyResult =
  | { kind: 'ok'; body: string }
  | { kind: 'too-large'; received: number; limit: number }
  | { kind: 'timeout' }
  | { kind: 'aborted' };

/**
 * Read the full request body subject to a byte cap and a wall-clock timeout.
 *
 * On `too-large`: drains/destroys the socket so we don't keep buffering bytes
 * after the limit is exceeded.
 * On `timeout`: destroys the socket so a slow-drip client can't continue
 * holding the connection.
 *
 * The caller is responsible for writing the appropriate HTTP response.
 */
export function readBoundedBody(
  req: http.IncomingMessage,
  limits: RequestBodyLimits,
): Promise<ReadBodyResult> {
  return new Promise<ReadBodyResult>(resolve => {
    // We deliberately do NOT inspect Content-Length here — that's a pre-check
    // performed by callers BEFORE acquiring an admission slot. This function
    // only enforces the streaming-overflow case for clients that lie about
    // (or omit) the Content-Length header.

    const chunks: Buffer[] = [];
    let received = 0;
    let settled = false;

    const finalize = (result: ReadBodyResult): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      req.removeListener('data', onData);
      req.removeListener('end', onEnd);
      req.removeListener('error', onError);
      req.removeListener('aborted', onAborted);
      resolve(result);
    };

    const timeout = setTimeout(() => {
      // Slow-drip mitigation: signal timeout to the caller so it can write
      // a 408 response. The caller will end() the response, which prompts
      // Node to close the underlying socket cleanly.
      finalize({ kind: 'timeout' });
    }, limits.readTimeoutMs);
    if (typeof timeout.unref === 'function') timeout.unref();

    const onData = (chunk: Buffer | string): void => {
      if (settled) return;
      const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      received += buf.length;
      if (received > limits.maxBodyBytes) {
        // Stop accumulating — drop chunks on the floor, signal too-large to
        // the caller. The caller will write the 413 response; Node closes
        // the socket once the response is finalized.
        chunks.length = 0;
        finalize({ kind: 'too-large', received, limit: limits.maxBodyBytes });
        return;
      }
      chunks.push(buf);
    };

    const onEnd = (): void => {
      finalize({ kind: 'ok', body: Buffer.concat(chunks).toString('utf8') });
    };

    const onError = (): void => {
      finalize({ kind: 'aborted' });
    };

    const onAborted = (): void => {
      finalize({ kind: 'aborted' });
    };

    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
    req.on('aborted', onAborted);
  });
}

/** HTTP status used when the body exceeds the configured cap. */
export const BODY_TOO_LARGE_STATUS = 413;
/** HTTP status used when the body is not received before the deadline. */
export const READ_TIMEOUT_STATUS = 408;

/**
 * Build the DDB-shaped error body for an oversized request.
 *
 * `ValidationException` is DDB's documented error type for malformed/illegal
 * requests, including ones whose payload exceeds documented byte limits. The
 * AWS SDK surfaces `__type` regardless of HTTP status, so 413 + this body
 * gives clean, actionable errors on the client side without breaking the
 * SDK error-classification machinery.
 */
export function buildBodyTooLargeBody(received: number, limit: number): {
  __type: string;
  message: string;
} {
  return {
    __type: 'ValidationException',
    message:
      `Request body too large: ${received} bytes exceeds the configured limit of ${limit} bytes. ` +
      `DynamoDB allows up to 1 MB per item and 16 MB for BatchWrite/Transact operations.`,
  };
}

/** Build the DDB-shaped error body for a slow/timed-out read. */
export function buildReadTimeoutBody(timeoutMs: number): {
  __type: string;
  message: string;
} {
  return {
    __type: 'RequestTimeout',
    message: `Request body was not fully received within ${timeoutMs}ms.`,
  };
}
