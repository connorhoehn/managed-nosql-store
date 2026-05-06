# HTTP / Observability Layer — distributed-core Adoption Audit

**Date:** 2026-05-06
**Branch:** `parallel/audit-http-obs`
**Scope:** `src/server/`, `src/metrics/`, `src/dashboard/` — read-only audit against `node_modules/distributed-core/dist/`.
**Reference:** distributed-core `gateway/`, `frontdoor/`, `monitoring/`, `diagnostics/`, `controlplane/` (see `node_modules/distributed-core/dist/index.d.ts:1-224`).

---

## Summary

The HTTP/observability stack has **already partially adopted** distributed-core (`MetricsRegistry`, `PrometheusHttpExporter`, `BackpressureController`). The remaining bespoke code falls into three buckets: (1) duplicate observability infrastructure that should be deleted in favor of the already-imported primitives (`LocalMetrics`, `DashboardServer`), (2) HTTP plumbing that distributed-core does not currently ship as a reusable unit (body limits, admission-controlled HTTP server) — strong upstream-signal candidates, and (3) DDB-domain logic that must stay bespoke (`handlers.ts`).

---

## Findings

### (adopt) — drop bespoke code, use distributed-core today

**1. `LocalMetrics` → `MetricsRegistry` + `PrometheusHttpExporter`. Effort: M.**
`src/metrics/LocalMetrics.ts:104-167` is a parallel metrics system: ring-buffer percentiles (`LatencyBuffer`, line 26), 60s RPS tracker (`RpsTracker`, line 53), bespoke JSON snapshot (line 141). The repo *already* uses `MetricsRegistry` in `src/metrics/StoreMetrics.ts:1-201` (counters/gauges/histograms with labels) and `PrometheusHttpExporter` in `src/metrics/MetricsServer.ts:2-19`. `MetricsRegistry.histogram()` (`monitoring/metrics/MetricsRegistry.d.ts:154`) returns `HistogramSnapshot` with `count/sum/min/max/mean/p50/p90/p99` — strict superset of `LocalMetrics`'s p50/p95/p99. Migration: rewrite `HttpServer.handleRequest` (`src/server/HttpServer.ts:217-235`) to call `StoreMetrics.recordPutItem(latencyMs)` etc. instead of `this.metrics.record(op, …)`, drop `LocalMetrics` entirely. The `setBackpressureProvider` plumbing (`HttpServer.ts:79`, `LocalMetrics.ts:137`) becomes three gauges on the registry.

**2. `DashboardServer` → `controlplane/ui/serveStatic` + `ControlPlaneServer`. Effort: S.**
`src/dashboard/DashboardServer.ts:1-50` is a 50-line static-HTML server. distributed-core ships `serveStatic(req, res)` (`controlplane/ui/serveStatic.d.ts:2`) plus a full operator UI bundle (`controlplane/ui/static/index.html`, `assets/`, `favicon.svg`). `ControlPlaneServer` (`controlplane/ControlPlaneServer.d.ts:28-84`) already wires `serveStatic`, `/health`, `/metrics`, topology, alerts, chaos, runbook routes through `ApiRouter` (`controlplane/api/ApiRouter.d.ts:8-16`). Adopt by mounting `ControlPlaneServer` on a sidecar port; remove `DashboardServer` and the `/dashboard*` branches in `HttpServer.handleRequest` (`HttpServer.ts:108-117`, `253-277`).

**3. Diagnostics endpoints we don't expose → `DiagnosticTool` + control-plane health route. Effort: S.**
We expose nothing for heap/CPU/disk introspection. `DiagnosticTool` (`diagnostics/DiagnosticTool.d.ts:119-182`) ships `checkMemoryUsage`, `checkCpuUsage`, `checkDiskSpace`, `profileSystemPerformance(duration)`, `getMetricsHistory()`, `calculateTrends()`, `detectAnomalies()`, plus a `registerHealthCheck` hook for app-defined probes. Wire one `DiagnosticTool` instance, register a `storeHealthy` check that probes `ItemStore`, mount via `ControlPlaneServer`. Closes the operator-visibility gap noted in the security audit and removes the temptation to grow more bespoke `/dashboard/*` routes.

### (adopt with adapter) — viable but needs glue

**4. `RequestThrottle` semaphore semantics. Effort: M.**
`src/server/RequestThrottle.ts:76-164` already wraps `BackpressureController` (`gateway/backpressure/BackpressureController.d.ts:23-43`) but visibly fights it: `RequestThrottle.release()` reaches into private `controller.queues` via `as unknown as` (line 144) because `BackpressureController` has no `dequeue` API — it is a batch-flush primitive, not a semaphore. The bespoke `inFlight` counter (line 80) and `maxInFlight` ceiling (line 117) re-implement what a `Semaphore` primitive would provide natively. Adapter today is fine; long-term see signal #1.

### (signal upstream) — file these to distributed-core

**5. SIGNAL: `gateway/` should ship an admission-controlled HTTP server.**
`HttpServer.ts:106-242` is 136 lines of glue: pre-flight `Content-Length` rejection (line 141), admission via `RequestThrottle.tryAcquire()` (line 158), bounded-body read (line 176), guaranteed `release()` on `res.close` (line 174), 429 with `Retry-After` (line 162), drain on reject (line 168). Every consumer of `BackpressureController` for an HTTP path will rebuild this. Ask: ship a `gateway/AdmissionHttpServer` accepting a `RouteHandler` (mirroring `controlplane/api/ApiRouter`), with built-in `BackpressureController` integration, body limits, configurable error shapes (DDB / generic 429 / SQS). Would replace `HttpServer.ts` + `RequestThrottle.ts` + `RequestBodyReader.ts` outright. The existing `SqsHttpServer` (`controlplane/services/sqs/SqsHttpServer.d.ts:9-34`) and `LockHttpServer` are evidence the same pattern is being open-coded multiple times inside distributed-core itself.

**6. SIGNAL: `RequestBodyReader` belongs in `common/` or `gateway/`.**
`src/server/RequestBodyReader.ts:88-153` (bounded read with byte cap + wall-clock timeout, slow-loris mitigation, structured `ReadBodyResult`) is generic Node HTTP plumbing — no DDB specifics except the error-body builder at line 169. distributed-core's `controlplane/api/ApiRouter.readBody` (`ApiRouter.d.ts:18`) returns `Promise<string>` with **no** size cap or read timeout — same OOM/slow-loris exposure we just patched. File a signal: `readBody` should accept `{ maxBytes, timeoutMs }` and return a discriminated union, OR ship `readBoundedBody` alongside it. Consumers across `ControlPlaneServer`, `SqsHttpServer`, `LockHttpServer`, `RedisServer` all benefit.

**7. SIGNAL: `BackpressureController` needs semaphore mode (or extract `Semaphore`).**
See #4. `RequestThrottle.release()` poking `(controller as unknown as { queues }).queues` (`RequestThrottle.ts:144`) is a smell. Either (a) add `BackpressureController.acquire()/release()` that doesn't enqueue work, or (b) extract a `common/Semaphore` primitive and let `BackpressureController` compose it.

**8. SIGNAL: `frontdoor` does NOT replace `HttpServer`.**
`frontdoor/createNode` (`frontdoor/createNode.d.ts:18`, `frontdoor/types.d.ts:25-75`) is for cluster transport bootstrap (gossip, Raft, peer messaging), not application HTTP. Even with `transport: 'http'` (`types.d.ts:40`) the HTTP adapter is for inter-node RPC, not user-facing DDB requests. **`frontdoor` cannot replace `HttpServer.ts`.** This is exactly the gap signal #5 fills.

### (keep bespoke)

**9. `handlers.ts` — DDB dispatch table. Keep.**
`src/server/handlers.ts:1-411` is pure DDB wire-format translation: `X-Amz-Target` → operation handler → `Item/Key/AttributeValue` shape. `mapError` (line 22) maps domain exceptions to DDB error types. Generic routers like `ApiRouter` (`controlplane/api/ApiRouter.d.ts:8-16`) cannot replace this — they are path-based, not header-based, and have no notion of DDB error codes. Keep.

**10. `TARGET_TO_OP` mapping & `refreshTableStats`. Keep.**
`HttpServer.ts:41-61` and `HttpServer.ts:244-251` are DDB-specific. After signal #5 lands, this code moves into our `RouteHandler` callback for `gateway/AdmissionHttpServer`.

---

## Ranked adoption list

| Rank | Action | Category | Effort | File:line |
|------|--------|----------|--------|-----------|
| 1 | Replace `LocalMetrics` with `MetricsRegistry` (already imported via `StoreMetrics`) | adopt | M | `src/metrics/LocalMetrics.ts:104` |
| 2 | Mount `ControlPlaneServer`; delete `DashboardServer` | adopt | S | `src/dashboard/DashboardServer.ts:8` |
| 3 | Wire `DiagnosticTool` for heap/CPU/disk + health checks | adopt | S | (new) |
| 4 | File signal: `gateway/AdmissionHttpServer` | signal | — | `src/server/HttpServer.ts:106` |
| 5 | File signal: bounded `readBody` in `controlplane/api` | signal | — | `src/server/RequestBodyReader.ts:88` |
| 6 | File signal: semaphore mode for `BackpressureController` | signal | — | `src/server/RequestThrottle.ts:144` |
| 7 | Once #4 ships: collapse `HttpServer` + `RequestThrottle` + `RequestBodyReader` (~664 lines) | adopt with adapter | L | three files |

**Net delete-able LOC after signals land:** ~835 lines (`HttpServer.ts` 286 + `RequestThrottle.ts` 188 + `RequestBodyReader.ts` 190 + `LocalMetrics.ts` 167 + `DashboardServer.ts` 50, minus ~50 lines of `RouteHandler` glue we keep for DDB dispatch).
