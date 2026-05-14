# Roadmap

## Operational baseline (verified on Colima, 2026-05-13)

The 3-node Raft cluster has been benchmarked end-to-end via real TCP transport
(`test/stress-3node-cluster.test.ts`, opt-in via `STRESS_TEST=1`):

- **Sustained mixed load:** 1975 ops/s, p50=3ms, p99=15ms, 0 errors across 30k operations (8 concurrent workers, 15s window).
- **Leader failover:** kill the leader container mid-load; cluster elects a new leader and resumes writes within ~1s. ≥21 successful writes complete during/after the cut with 0 unrecoverable errors (the test harness includes the leader-hint + connection-failure retry an SDK would need).
- **Resilience guard:** `main.ts` registers `unhandledRejection` + `uncaughtException` handlers so peer TCP disconnects (the common Raft heartbeat case) don't crash surviving nodes. Discovered + fixed via the stress test — previously, **one peer outage killed every other node** because `ECONNREFUSED` escaped the transport layer as an uncaught rejection.

---

Remaining work to close the gap between `managed-nosql-store` and real DynamoDB, **excluding** by design:

- DAX
- Backup/Restore family (`CreateBackup`, `RestoreTableFromBackup`, PITR, etc.)
- AWS-integration ops (Export-to-S3, Kinesis Streams export, Contributor Insights, Account-level limits)

These categories aren't on the path for this project — anyone wanting them should use real DynamoDB. Everything below *is* in scope.

Roughly ordered by priority (top items unblock real users; bottom items are nice-to-have).

---

## P0 — Correctness gaps in shipped features

### Open

#### Compute `ConsumedCapacity`
- **Status: substantially closed.** `ReturnConsumedCapacity` is plumbed through every op including PartiQL. Single-item ops, BatchWriteItem, TransactWriteItems, and TransactGetItems all charge GSI cost. Transact ops apply the 2× DDB multiplier (`scaleConsumedCapacity` + `TRANSACTION_MULTIPLIER`). UpdateItem charges on `max(pre, post)`. Query/Scan charge on pre-FilterExpression scanned bytes. PartiQL Execute / BatchExecute / ExecuteTransaction emit `ConsumedCapacity` matching DDB shape. `HttpServer.refreshTableStats` uses the same `calculateItemSizeBytes` as the capacity path. 12 wire-level assertions in `test/consumed-capacity-fixes.test.ts`.
- **Still open:**
  1. **TransactWriteItems `Update` leg** charges a flat 1 WCU placeholder (Put goes through `buildWriteCapacityWithGSIs` correctly, but Update doesn't yet plumb its own pre/post image into the capacity calculation). Lower impact than the others because txns of pure-Update items are rare.
  2. **Validation:** golden-file tests against AWS SDK + dynamodb-local fixture would catch off-by-one rounding bugs in the WCU/RCU edge cases.
- **Effort to fully close:** ~½ day for the Update leg, ~1 day for the golden-file suite.

#### Honest `TransactWriteItems` rollback semantics
- **Today:** two-phase condition-check-then-apply. Condition failures roll the whole txn back (pre-flight phase). There's no rollback once phase-2 begins; a mid-write throw leaves writes partially applied.
- **Wording softened (wave1-mns-3):** README + `docs/api-reference.md` + `.planning/DYNAMODB_PAPER_PARITY.md` + the `transactWriteItems` JSDoc now describe the actual semantics: *pre-flight condition check rolls back the whole transaction; mid-phase-2 errors are not rolled back. The current implementation does not journal phase-2 writes; phase-2 writes are synchronous `Map` ops that do not throw under normal operation.* The previous "all-or-nothing ACID" framing overstated the contract.
- **Future work — journaled undo path:** to deliver true ACID rollback, journal each phase-2 write (capture pre-image, append to an in-memory undo log) and replay the log in reverse on a mid-write throw. Estimated 2–3 days. Pick up when a real consumer needs the stronger contract (no consumer needs it today because phase-2 writes don't throw in practice).

### Closed

| Item | Resolution |
|------|------------|
| TransactWriteItems 4 MB cap | Already enforced at `transact.ts:106-110` (was on the audit list pre-emptively). |
| TransactGetItems snapshot isolation | De-facto isolation already holds via synchronous `ItemStore.get` + no `await` inside the read loop. Formalized with JSDoc invariants on `ItemStore` and `transactGetItems`, plus regression test (`test/transact-snapshot-isolation.test.ts`) including a negative canary that proves the test catches an async-`get` regression. |
| GSIUpdate.Update silent no-op | Now throws `ValidationException` instead of being silently dropped. |

---

## P0 — Security audit closure

**All closed.** Items from `docs/audits/2026-05-06-security-input-validation.md`:

| ID | Resolution |
|----|------------|
| M-1 | X-Amz-Target array header coerced to first value in both `HttpServer` + `RaftClusterServer`. Wire test + unit test added. |
| M-2 | Unknown X-Amz-Target now bumps `unknownTargetCount` metric, surfaced in `dashboardSnapshot.unknownTarget` + Prometheus `requests.unknown_target.total`. |
| M-3 | JSON parse errors include sanitized cause (200-char cap) in `SerializationException.message`. |
| M-4 | Dead `<>` branch in condition tokenizer removed (the second clause was unreachable). |
| M-5 | Note-only invariant pinned with JSDoc on `applySet` — current safety depends on DDB requiring `:placeholders` for all values; flagged for future grammar extensions. |
| M-7 | Dashboard candidate paths hoisted to a frozen, module-resolved constant. Unit test asserts only the two expected paths exist with no `..` segments. |
| L-1 | `mapError` 500 returns generic `"Internal server error"`; full stack goes to stderr. Mirrored in `glue.ts` `ddbErrorEnvelope`. |
| L-2 | `ClientRequestToken` validated against `^[!-~]{1,36}$`. Tests for over-length, whitespace, and 36-char alnum+hyphen. |
| L-3 | Note-only per the audit (`process.env.X` always returns `string | undefined` — no actual crash path). |
| L-4 | `RaftClusterServer` default `httpHost` changed from `0.0.0.0` to `127.0.0.1`. `main.ts` (operator entry) still defaults to `0.0.0.0` for Docker reachability but now emits a startup `WARN` when binding all interfaces. |

---

## P1 — Cluster / replication maturity

### Closed

#### `distributed-core` pin cleanup
- **Was:** ~78 cascading test failures + 20 typecheck errors from missing upstream exports (`LogReplicator`, `ContinuousBackupsManager`, `PartitionSplitAutoTrigger`, `LRUCache`, etc.).
- **Resolution:** stayed pinned at `v0.17.1` per agent recommendation. Deleted aspirational consumers (`src/operations/backup.ts`, `src/cluster/LogReplicator.ts`, `src/cluster/LogReplicaReceiver.ts`, `src/cluster/PartitionSplitIntegration.ts`, `src/store/TieredItemStore.ts`) and the wire handlers / test files that depended on them. Dropped dead transport-level error imports (`BodyTooLargeError`, `ReadTimeoutError`, `ThrottledError`) — `AdmissionHttpServer` handles those inline today.
- **Effect:** typecheck clean, 78 → 0 functional failures. Three remaining test fails are environment-dependent flakes (`e2e-docker` needs Docker, `gsi-performance` and `raft-partition-scenarios` pass in isolation).

### Open

#### ~~Decide the Global Tables story~~ ✅ **De-scoped**
The four DDB wire handlers (`CreateGlobalTable` / `UpdateGlobalTable` / `DescribeGlobalTable` / `ListGlobalTables`) always returned `"Global Tables not configured"` because `main.ts` never instantiated a manager and `distributed-core` v0.17.1 ships no cross-DC HTTP/gRPC transport. The dishonest surface is removed. `ItemLWWState` and `GlobalTableReplicator` are retained as **programmatic library primitives** for operators who bring their own transport (see `src/cluster/README.md`). Bonus: fixed the silently-broken `parseItemKey` — cross-region deletes now reconstruct the `Key` from the mutation's `previousValue` via schema lookup, or log a loud warning if the source region's ChangeFeed omitted it (no more silent no-ops).

#### Quorum-mode replication surface mismatch
- **Today:** `QuorumReplicationLayer` (`src/cluster/QuorumIntegration.ts`) is a real, tested library construct (43 passing tests across `quorum-replication.test.ts` + `read-repair.test.ts`). But **nothing in `main.ts` instantiates it** — the runtime always starts in Raft mode. `REPLICATION_MODE=quorum` as an env var is a silent no-op for operators.
- **`replicationConfigFromEnv()` now carries a docstring** that flags it as library-only; not yet a runtime knob. Pinning the surface as honest.
- **Should:** either wire `main.ts` to instantiate `QuorumReplicationLayer` when `REPLICATION_MODE=quorum` (~2-3 days, includes routing HTTP through the quorum layer instead of `ItemStore`) and document it in the README, **or** drop the env-var loader entirely. Pick when there's a concrete deployment that wants eventual consistency.

---

## P1 — Durability & scaling beyond a single node's RAM

The hard ceiling today: every item lives in `MemoryKVStore`. WAL + snapshots survive process restart, but a single instance still can't outgrow its memory budget.

### Tiered / disk-backed cold storage
- **Status: Weeks 1–4 shipped.** Operators set `COLD_STORAGE_DATA_DIR` and every new table automatically gets an LSM-backed cold tier (`src/store/lsm/DiskKVStore.ts` wrapped by `JsonColdStore` for Item↔Buffer codec) with an LRU bytes-bounded hot budget. A 10s sweeper evicts overflow hot items to disk; `TransactGetItems` faults cold items in via the prefetch boundary so the snapshot-isolation contract is preserved across the async tier. Dashboard exposes `coldStorage: { evictionsTotal, perTable: { <name>: { enabled } } }`.
- **Promotion-on-read shipped.** `FaultThresholdPolicy<K>` in `TieredKVStore.ts` — a key faulted N times from cold gets promoted back to hot, reset counter. Wired into `getAllTiers` (single-key) and `prefetch` (multi-key TransactGetItems) paths; bulk scans/queries don't promote (would defeat eviction). Operator opts in via `COLD_STORAGE_PROMOTION_THRESHOLD=N` (typical: 2-3). Default 0 = never promote.
- **Distributed-core sync path kept clean:**
  - `TieredKVStore<K,V>` (src/store/TieredKVStore.ts) implements upstream's `KVStore<K,V>` interface. When distributed-core ships its own tiered KV, ours becomes a drop-in alternative.
  - `EvictionPolicy<K>` strategy interface (NeverEvictPolicy / LRUBytesPolicy) — pluggable for the day upstream ships an `LRUCache`.
  - No deep imports from `distributed-core/dist/*`; only root re-exports (`KVStore`, `MemoryKVStore`, etc.).
- **Still open:**
  1. **GSI cold-tiering.** GSI keyspaces stay hot-only — cold-tiering them changes Query semantics (no longer O(log n) ordered scan). Defer to v2.
  2. **GetItem / Scan / Query across cold tier:** ✅ shipped (base table only). `ItemStore.getAllTiers` / `scanAllTiers` / `queryByHashKeyAllTiers` are the cold-aware siblings; the corresponding ops route through them when the table has a cold tier configured. Hot-only paths stay on the fast sync surface (no allocation cost). Scan/Query iteration is linear over the cold tier — fine for moderate sizes, slow for big cold sets. `ColdItemStore.scan?()` is optional — backends without iteration fall through to hot-only via feature-detect. **GSI cold-tiering remains open** — GSI Query stays hot-only because the GSI keyspaces are sorted RAM stores and making them cold-aware changes Query semantics (no longer O(log n + k)). BatchGetItem is async-aware (each key routes through `getItem` so it gets cold faulting for free).
  3. **Eviction throughput:** ✅ partial. Reactive (threshold-triggered) eviction now fires from `ItemStore.put` whenever the LRU policy reports over-budget, microtask-deferred so the sync put path stays fast. Bounded concurrency via `evictionInProgress` set: at most one in-flight eviction per table regardless of trigger source (reactive on-put + periodic 10s sweeper converge cleanly). Open: actual disk-write throughput is still serial within a sweep (one cold.put at a time); a worker pool with concurrent writes could improve tail latency further but adds complexity.
  4. **`ColdStorageUnavailableException`** specific error envelope (today disk failures get swallowed into a generic InternalServerError via L-1 stderr logging).
  5. **Multi-region cold replication.** Cold-tier durability is single-node; Raft replicates the hot tier only. Cross-DC + cold = open design.

### Partition splitting / adaptive capacity
- **Status (Phase A): partial.** `CapacityManager.runAdaptiveCapacity()` was implemented but never invoked — the periodic sweeper that re-balances WCU/RCU across hot/cold partitions on PROVISIONED tables now runs every 30s from `HttpServer.start()`. `DashboardSnapshot.hotPartitions` surfaces the top-10 partitions by `max(read,write)` utilisation, filtering out partitions below 10% on both axes. 4 wire-level tests in `test/hot-partitions-dashboard.test.ts`.
- **Still open:**
  1. ✅ **Cardinality cap on `getOrCreatePartition`.** Shipped via opt-in `CapacityManager({ partitionBuckets: 256 })` — SHA-1-first-byte mod N hashing means at most N `PartitionState` entries per table regardless of hash-key cardinality. `HttpServer` defaults to 256 buckets in production; operator overrides via `CAPACITY_PARTITION_BUCKETS` (set to `0` for unlimited per-key isolation). Direct `new CapacityManager()` (no options) keeps the historical per-key behavior so existing tests work unchanged.
  2. **Cross-node split (Phase B) and tiered split (Phase C).** Both blocked on the tiered-storage roadmap item — splitting an in-memory partition buys zero scalability today because every node has the full state. ROADMAP order: tiered → split.
  3. **`PartitionMergeAutoTrigger`** ships but has no symmetric split partner, so it has nothing to merge. Either feature-flag (`CLUSTER_PARTITION_MAP_ENABLED`) or delete pending Phase B.

### Per-table backpressure
- **Status: shipped for both `HttpServer` and `RaftClusterServer`.** `src/server/PerTableThrottle.ts` implements a post-parse per-table in-flight ceiling. Saturating one table no longer blocks any other. Over-quota returns HTTP 429 `ProvisionedThroughputExceededException` (matches DDB; AWS SDKs auto-retry).
- **Cluster mode is role-aware:** followers skip the per-table throttle for write ops (they'd bounce to the leader with NotLeaderException anyway) and apply it to read ops. Leaders gate both.
- **Configuration:** `BACKPRESSURE_PER_TABLE_ENABLED`, `BACKPRESSURE_TABLE_DEFAULT`, `BACKPRESSURE_TABLE_UNKNOWN`, `BACKPRESSURE_TABLE_<NAME>` env vars. Programmatic API via `HttpServer.perTableBackpressure.setQuota` / `removeQuota` (mirrored on `RaftClusterServer`).
- **Dashboard:** `GET /dashboard/metrics` returns `perTableBackpressure: { enabled, unknown, perTable }` with per-table inFlight / totalAccepted / totalRejected / maxInFlight.
- **Tests:** 14 unit tests (`test/per-table-throttle.test.ts`), 4 wire-level integration tests (`test/per-table-throttle-integration.test.ts`), 2 Raft role-aware tests (`test/raft-per-table-throttle.test.ts`).
- **Status update:** `CreateTable` / `UpdateTable` with `BillingMode: PROVISIONED` + `ProvisionedThroughput` now auto-derive the per-table ceiling via `deriveCeilingFromWCU(wcu, default)` (heuristic: `max(64, ceil(WCU/10))` with a `default × 10` runaway cap). Fires via a `WriteObserver` on the store so both `HttpServer` (direct path) and `RaftClusterServer` (post-apply on every node) stay in sync without separate plumbing. `DeleteTable` drops the override. 8 unit + wire tests in `test/per-table-quota-derivation.test.ts`.
- **Still open:**
  1. Admin API for runtime quota changes (`PUT /admin/quota/:table`), Raft-replicated on cluster mode.

---

## P2 — Test surface & observability

### Bring shadow runners back to green
- `test/shadow/run-*.ts` (websocket-gateway, videonowandlater, vnl-ads) are the only end-to-end correctness signal we have against real workload shapes. Today they live as optional `npm` scripts; operators run them by hand before releases. No CI pipeline gates them automatically — this project ships without a CI/CD setup by design.

### Per-op latency histograms in the dashboard
- **Status: shipped.** `DashboardSnapshot.latency[op]` now includes `min` / `max` / `mean` / `sum` alongside `p50` / `p95` / `p99` / `count`. A worsening `max` is the earliest signal of long-tail regression before a percentile shifts visibly. Bucket-array exposure would require a custom client-side histogram (upstream `HistogramSnapshot` only exposes summary stats); the summary fields cover most operator needs.

### Trace context propagation
- **Status: shipped.** `src/server/trace.ts` extracts `X-Amzn-Trace-Id` (X-Ray) and W3C `traceparent` / `tracestate` from incoming requests. The headers are echoed on all success-path and throttle-429 responses across both `HttpServer` and `RaftClusterServer`. The server does not *generate* a trace id when none is present — caller-driven only. 9 wire-level assertions in `test/trace-propagation.test.ts`.
- **Status:** ✅ fully closed. The L-1 stderr error paths now include `traceId=<id>` in their log lines (both `mapError` in `handlers.ts` and `ddbErrorEnvelope` in `glue.ts`, plus the Raft cluster path's InternalServerError fallback). Threaded via `AsyncLocalStorage` so the call sites deep in the stack don't need an extra parameter. `currentTraceId()` prefers X-Amzn-Trace-Id, falls back to the 32-hex portion of W3C `traceparent`.

### Stabilize flaky tests
- `test/gsi-performance.test.ts` and `test/raft-partition-scenarios.test.ts` pass in isolation but flake under full-suite load. Likely timing-sensitive thresholds; either widen the bound or move to a dedicated test pool.

---

## P3 — Smaller polish

| Item | Notes |
|------|-------|
| `DescribeEndpoints` / `DescribeLimits` | Currently wired but return static stubs. Should reflect actual configured limits (`MAX_REQUEST_BODY_BYTES`, throttle ceilings, etc.). |
| PartiQL coverage audit | `ExecuteStatement` / `BatchExecuteStatement` / `ExecuteTransaction` are wired, but no parity test against real DDB. Add a shadow run that drives the same workload through PartiQL and verifies parity with the Document API. |
| ~~Multi-arch image~~ | ✅ README documents the local `docker buildx --platform linux/amd64,linux/arm64` invocation. No CI publishes the image automatically — operators build locally and push to their own registry. |
| ~~Compose example with persistence~~ | ✅ Shipped: `docker-compose-cluster.example.yml` brings up a 3-node Raft cluster with persistent volumes (ddb-0/ddb-1/ddb-2 on ports 8000/8001/8002). |

---

## Out of scope (forever, not just for now)

To set expectations: these will **not** be added.

- DAX (in-memory accelerator) — the whole server is in-memory; there's nothing to accelerate.
- Backup / Restore / PITR public surface — operational WAL+snapshots stay internal; AWS Backup APIs were removed in the distributed-core cleanup pass.
- Export-to-S3, Kinesis Streams export.
- Contributor Insights, Account-level limits.
- Global Tables admin v2 control plane.

If you need any of the above, run real DynamoDB. This project is for the case where you want DDB semantics on your own infra.
