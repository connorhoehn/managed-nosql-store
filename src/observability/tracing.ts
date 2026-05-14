/**
 * OpenTelemetry tracing bootstrap.
 *
 * Opt-in via environment variable — tracing is OFF by default so existing
 * tests and dev environments are unaffected. To enable, set:
 *
 *   OTEL_TRACING_ENABLED=1          – turn on span emission
 *   OTEL_SERVICE_NAME=my-store      – service name in traces (default: managed-nosql-store)
 *   OTEL_EXPORTER_OTLP_ENDPOINT=... – OTLP/HTTP receiver (default: http://localhost:4318/v1/traces)
 *   OTEL_SDK_DISABLED=1             – explicit kill switch (overrides OTEL_TRACING_ENABLED)
 *
 * When disabled, a no-op TracerProvider is registered. All instrumented call
 * sites (trace.getTracer / tracer.startActiveSpan) compile to no-ops with
 * negligible overhead — callers don't need conditional guards.
 *
 * Exporter choice: OTLP/HTTP is the most portable collector protocol.
 * Jaeger 1.35+, Grafana Tempo, Honeycomb, and Datadog all accept it natively.
 * The default endpoint matches the official OTEL Collector default.
 *
 * Span granularity: one span per DynamoDB operation at the dispatch boundary.
 * Sub-spans (store, WAL, Raft) can be added later if a real performance
 * investigation needs them — for now the dispatch span gives operators enough
 * signal to correlate errors and latency against upstream traces.
 */

import { trace } from '@opentelemetry/api';
import { NodeTracerProvider, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { resourceFromAttributes, defaultResource } from '@opentelemetry/resources';
import { SEMRESATTRS_SERVICE_NAME } from '@opentelemetry/semantic-conventions';

// Track whether we've already initialised so calling initTracing() twice
// (e.g., from test helpers and from main) is harmless.
let _provider: NodeTracerProvider | null = null;

export interface TracingOptions {
  serviceName?: string;
  otlpEndpoint?: string;
  /** Explicit opt-in override — if omitted, OTEL_TRACING_ENABLED env is used. */
  enabled?: boolean;
}

/**
 * Initialise the OTEL SDK and register the global TracerProvider once.
 *
 * Must be called before any `trace.getTracer(...)` calls emit spans.
 * Safe to call multiple times — subsequent calls are ignored.
 */
export function initTracing(opts: TracingOptions = {}): void {
  // Already initialised — idempotent.
  if (_provider !== null || _noop) return;

  const sdkDisabled = process.env['OTEL_SDK_DISABLED'] === '1';
  const tracingEnabled =
    opts.enabled !== undefined
      ? opts.enabled
      : process.env['OTEL_TRACING_ENABLED'] === '1';

  if (sdkDisabled || !tracingEnabled) {
    // No-op path: the default OTEL ProxyTracerProvider (no delegate) is already
    // equivalent to a no-op. Just mark ourselves as initialised so we don't
    // try to register again on the next call. We intentionally do NOT call
    // trace.setGlobalTracerProvider() here — that would consume the one
    // "first-registration" slot and prevent test helpers from installing
    // a real provider later in the same process.
    _noop = true;
    return;
  }

  const serviceName =
    opts.serviceName ??
    process.env['OTEL_SERVICE_NAME'] ??
    'managed-nosql-store';

  const otlpEndpoint =
    opts.otlpEndpoint ??
    process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ??
    'http://localhost:4318/v1/traces';

  const exporter = new OTLPTraceExporter({ url: otlpEndpoint });

  // SimpleSpanProcessor sends each span synchronously to the exporter.
  // For production, BatchSpanProcessor would be more efficient, but
  // SimpleSpanProcessor's flush-on-shutdown semantics are more reliable
  // for short-lived processes and easier to test. Operators who need
  // batching can swap this out.
  // Build the resource: start from the SDK default (process.*, host.*, etc.)
  // and overlay the service name. resourceFromAttributes is the v2 API that
  // replaced the Resource class in @opentelemetry/resources v2+.
  const resource = defaultResource().merge(
    resourceFromAttributes({ [SEMRESATTRS_SERVICE_NAME]: serviceName }),
  );

  const provider = new NodeTracerProvider({
    resource,
    spanProcessors: [new SimpleSpanProcessor(exporter)],
  });

  provider.register();
  _provider = provider;

  // Flush pending spans before the process exits so we don't lose the
  // tail of a workload. Handles both graceful (SIGTERM/SIGINT) and
  // explicit process.exit() calls — the 'exit' event fires for both.
  process.once('exit', () => {
    // provider.shutdown() returns a Promise but 'exit' can't await.
    // Force-flush instead — it's synchronous-compatible and ships
    // buffered spans before the fd is closed.
    _provider?.forceFlush().catch(() => { /* best-effort */ });
  });
}

// Set to true when we initialised the no-op path (so re-entry guard works
// without storing a fake NodeTracerProvider).
let _noop = false;

// Re-export for tests that need to verify the provider was registered.
export function isTracingInitialised(): boolean {
  return _provider !== null || _noop;
}

/** Return the active NodeTracerProvider, or null if tracing is disabled. Test-visible. */
export function getTracingProvider(): NodeTracerProvider | null {
  return _provider;
}

/**
 * Reset tracing state — test-only. Not exported from the public index.
 *
 * Clears both our module-level init guard AND the OTEL global so that a
 * subsequent `initTracing()` or `provider.register()` call in the next test
 * group can register a fresh provider. Without this, `registerGlobal` would
 * return false (duplicate registration) and the test's in-memory provider
 * would not be used.
 */
export function _resetTracingForTest(): void {
  _provider = null;
  _noop = false;
  // Remove the OTEL trace global so the next provider.register() succeeds.
  trace.disable();
}
