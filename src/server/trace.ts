/**
 * Trace context propagation.
 *
 * Honors two trace-id conventions, echoes them on the response, and exposes
 * them to error-logging paths so an operator triaging a 5xx can correlate
 * against an upstream trace.
 *
 *   - `X-Amzn-Trace-Id` — AWS X-Ray format (`Root=1-abc-def;Parent=...`).
 *     The AWS SDK injects this when X-Ray is enabled on the client.
 *   - `traceparent` (+ optional `tracestate`) — W3C Trace Context.
 *     The OpenTelemetry SDKs and most service meshes use this.
 *
 * We don't *generate* a trace id when none is present — that's the caller's
 * job (otherwise we'd fabricate sampling decisions). We only echo back what
 * came in, plus expose the same headers to the dispatch path so they can
 * be included in structured logs.
 *
 * This is intentionally smaller than a full distributed-tracing setup: no
 * span emission, no exporter wiring. The goal is to make this server a
 * cooperative participant in someone else's trace — not to become a tracer.
 */

import type { IncomingHttpHeaders } from 'http';
import { AsyncLocalStorage } from 'async_hooks';

/**
 * Request-scoped trace storage. Set by the HTTP dispatcher at request
 * entry; read by deeper layers (error mappers, stderr logs) without
 * having to thread `traceHeaders` through every signature.
 *
 * Why AsyncLocalStorage: error-logging paths live many call frames below
 * the HTTP boundary (`mapError` in `handlers.ts`, `ddbErrorEnvelope` in
 * `glue.ts`). Threading trace context as an explicit parameter to every
 * one of them — plus all the operation functions in between — was the
 * alternative and would have added a parameter to ~40 call sites for
 * the sake of a single stderr log line. AsyncLocalStorage scopes the
 * context to the request's async chain, so this is invisible to the
 * call sites that don't care.
 *
 * Note: there is no fallback to globals if AsyncLocalStorage isn't
 * available — Node 12+ ships it; the project targets Node 22.
 */
const traceStorage = new AsyncLocalStorage<TraceContext>();

/**
 * Run `fn` with the given trace context bound to the async chain.
 * Inner code can read it via `currentTraceId()` without an explicit
 * parameter.
 */
export function runWithTrace<T>(ctx: TraceContext, fn: () => T): T {
  return traceStorage.run(ctx, fn);
}

/**
 * Best-effort trace identifier for the in-flight request. Returns the
 * first present of:
 *   - `X-Amzn-Trace-Id` (AWS X-Ray, full string),
 *   - the trace-id portion of W3C `traceparent` (16 hex chars after the
 *     version + `-`),
 *   - `undefined` if neither was sent.
 *
 * The returned value is the **id**, not the full header — suitable for
 * log lines (`[InternalServerError] traceId=Root=1-abc... message=...`).
 */
export function currentTraceId(): string | undefined {
  const ctx = traceStorage.getStore();
  if (!ctx) return undefined;
  const xray = ctx.meta['X-Amzn-Trace-Id'];
  if (xray) return xray;
  const tp = ctx.meta.traceparent;
  if (tp) {
    // `00-<32 hex>-<16 hex>-<flags>` → return the 32-hex trace-id chunk.
    const parts = tp.split('-');
    if (parts.length >= 2 && parts[1]) return parts[1];
  }
  return undefined;
}

/**
 * Headers we honor on incoming requests and echo on responses, mapped to
 * the canonical casing each spec defines:
 *   - X-Ray uses `X-Amzn-Trace-Id`.
 *   - W3C Trace Context uses lowercase `traceparent` / `tracestate`.
 */
const TRACE_HEADER_NAMES: ReadonlyArray<[string, string]> = [
  ['x-amzn-trace-id', 'X-Amzn-Trace-Id'],
  ['traceparent', 'traceparent'],
  ['tracestate', 'tracestate'],
];

export interface TraceContext {
  /** Echo-back headers to attach to the response, keyed by canonical name. */
  headers: Record<string, string>;
  /**
   * Same headers as a plain object suitable for log lines / metadata. Empty
   * when no trace headers were present on the request.
   */
  meta: Record<string, string>;
}

const EMPTY: TraceContext = Object.freeze({
  headers: {},
  meta: {},
}) as TraceContext;

/**
 * Extract incoming trace headers (if any) into an echo-able form.
 *
 * Returns a shared empty object when no trace headers are present, so the
 * fast path allocates nothing per request.
 */
export function extractTraceContext(headers: IncomingHttpHeaders): TraceContext {
  let found = false;
  const out: Record<string, string> = {};
  for (const [lower, canonical] of TRACE_HEADER_NAMES) {
    const raw = headers[lower];
    if (raw === undefined) continue;
    // Node delivers duplicate non-Set-Cookie headers as a comma-joined string,
    // not as an array. Be defensive against proxies that send arrays anyway.
    const value = Array.isArray(raw) ? raw[0] : raw;
    if (typeof value !== 'string' || value.length === 0) continue;
    out[canonical] = value;
    found = true;
  }
  if (!found) return EMPTY;
  return { headers: { ...out }, meta: { ...out } };
}
