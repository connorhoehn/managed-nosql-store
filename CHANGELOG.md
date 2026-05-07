# Changelog

All notable changes to `managed-nosql-store` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-05-06

First semver release. Wire-protocol DDB compatibility, in-process and
Raft-clustered modes, durable WAL + snapshots, streams, TTL, transactions,
GSI/LSI, handler-boundary validation, admission control, distributed-core
adoption across storage / streams / cluster / HTTP / metrics / WAL, and a
built-in operational dashboard. Targeted as a drop-in replacement for
`amazon/dynamodb-local` plus a clusterable production path.

**Parity (honest):** 78% by op count, 96% by shadow-workload weight. See
[docs/parity-assessment-2026-05-06.md](docs/parity-assessment-2026-05-06.md).

---

### Added — Phase B1 + Production Raft (baseline of v0.1.0)

- **GSI performance refactor (Phase B1).** Each GSI gets its own keyspace
  with composite keys `[gsiHashKey, gsiSortKey, basePK]`. Queries are
  binary-search range scans (O(log n)). Measured 0.02 ms on 100k items
  (~815-1092x speedup vs full-table scan).
- **Production Raft consensus** (`src/cluster/raft/`):
  - `DistributedRaftNode` — leader election, log replication, consensus
    proposals.
  - `DynamoStateMachine` — applies DDB ops deterministically; snapshot
    export/import.
  - `RaftClusterServer` — HTTP server; writes go through consensus,
    followers reject with leader hint.
  - `RaftNetworkTransport` — TCP transport, K8s StatefulSet discovery.
  - Start clustered:
    `NODE_ID=node-0 CLUSTER_NODES=node-1,node-2 CLUSTER_PORT=9000 npm start`.
- **Heavy single-process tests** (148 tests): concurrency, large datasets,
  expression coverage, transactions, streams, TTL.
- **Heavy cluster tests** (95 tests): replication, failover, partition
  tolerance, stress, global tables.
- **Shadow-write parity infrastructure** (`test/shadow/`): dual-endpoint
  interceptor, JSONL divergence reporter, three runner harnesses
  (websocket-gateway, videonowandlater, vnl-ads).

### Added — 8-Branch Distributed-Core Push

- **Wire-handler closeout** (`parallel/wire-handlers`). HTTP dispatch
  for ops whose business logic existed but were not reachable over the
  wire:
  - Streams: `ListStreams`, `DescribeStream`, `GetShardIterator`,
    `GetRecords` under both `DynamoDB_20120810.*` and
    `DynamoDBStreams_20120810.*` `X-Amz-Target` prefixes.
  - TTL: `UpdateTimeToLive` wired + new `DescribeTimeToLive` handler.
  - `DeleteTable` — drops items, GSI keyspaces, stream/TTL state.
  - `UpdateTable` — `GlobalSecondaryIndexUpdates` (Create/Delete) with
    20-GSI cap, synchronous backfill via `ItemStore.addGSI`.
- **`ItemStore` on `MemoryKVStore`** (`parallel/itemstore-kv`).
  In-file `SortedMap` and items `Map` replaced with distributed-core's
  `MemoryKVStore` for both base-table items and per-GSI keyspaces. Sync
  facade (`SyncKV`) preserves the synchronous `ItemStore` API. GSI Phase
  B1 composite keys + synchronous GSI writes preserved. Bench: 0.03 ms
  GSI lookup; 1k→50k size scaling 0.77x (sub-linear).
- **TTL sweeper O(log N + k)** (`parallel/ttl-sweeper`). Full-table scan
  replaced with sorted-by-expiry index from distributed-core's
  `InMemoryTTLStore`. `WriteObserver` keeps the index incrementally
  consistent. Bench (100 expired items): steady-state ~0.003 ms
  independent of N.
- **`StreamManager` on `InMemoryChangeFeed`** (`parallel/streams-changefeed`).
  Per-table `ChangeFeedEntry[]` + global `seqCounter` replaced with one
  `InMemoryChangeFeed<string, ChangeFeedEntry>` per streamed table.
  Iterator positions use the feed's monotonic per-table seq. Trimmed
  cursors detected via `_oldestSeq()` and surfaced as
  `ValidationException` (DDB-style `TrimmedDataAccessException`).
- **`PartitionRouter` on `HashPlacement`** (`parallel/router-swap`).
  Hand-rolled FNV-1a ring replaced with distributed-core's
  `HashPlacement` (backed by `ConsistentHashRing`). Default
  `virtualNodes=150` retained. `addNode`/`removeNode` now O(1).
  New `placement?: PlacementStrategy` knob exposes `LocalPlacement` /
  `LeastLoadedPlacement` / future `ZoneSpread`.
- **Backpressure on the HTTP path** (`parallel/backpressure`).
  `RequestThrottle` admission gate wraps distributed-core's
  `BackpressureController` in `reject` mode + an in-flight semaphore.
  Sustained overload returns HTTP 429 +
  `ProvisionedThroughputExceededException` shape.
  `/dashboard/metrics` exposes `throttled` counter +
  `backpressure { inflight, accepted, rejected }`.
  Env: `BACKPRESSURE_ENABLED`, `BACKPRESSURE_MAX_INFLIGHT` (default 1024),
  `BACKPRESSURE_MAX_QUEUE` (default = max-inflight).
- **Anti-entropy / Merkle sync** (`parallel/anti-entropy`).
  `ItemStoreKVAdapter` exposes a table as a `KVStore<string, Item>` for
  `MerkleTree` hashing. `AntiEntropySweeper` drives a `MerkleSyncer` per
  (replica, table, peer). Leader-wins resolver default; logs +
  `onDivergence` hook. Wired into `MultiNodeCluster` behind
  `opts.antiEntropy`.
- **Snapshot expansion to v2** (`parallel/snapshot-expand-v2`). Raft
  snapshots now include full item data + streams (was schemas only).
  Streaming chunk export on `InMemoryChangeFeed`.

### Added — Wave-3 Adoption + Hardening

- **`ClusterManager` facade over `DistributedRaftNode`**
  (`parallel/cluster-manager-real`, item 11). Legacy in-process
  `ClusterManager` skeleton replaced with a thin facade over
  `DistributedRaftNode` so single-API code paths get production Raft
  underneath.
- **Fix-ts-errors** (`parallel/fix-ts-errors`). 31 → 0 TypeScript
  errors. `RaftBackedStore` / `QuorumBackedStore` /
  `GlobalTableReplicator` removed as dead code; documents 6
  distributed-core API gaps for follow-up.
- **Streams API test rewrite** — aligned to actual DDB-wire-format
  PascalCase API (10 baseline failures → 0).
- **e2e-docker setup** (`parallel/e2e-docker-setup`). Skip-when-no-daemon
  guard so the suite no longer hard-fails on machines without Docker;
  Colima setup notes added to README.
- **Stress-combined chaos test** (`parallel/stress-combined`).
  `test/stress-combined-chaos.test.ts` exercises GSI + TTL + streams +
  backpressure under load.
- **Memory baseline harness** (`parallel/memory-baseline`).
  `bench/memory-baseline.ts` + `npm run bench:memory` for v0.1.0
  regression detection.
- **Docs refresh** (`parallel/docs-refresh`). `docs/api-reference.md`,
  cluster, metrics, streams pages brought into line with the wire
  surface; README accuracy pass.
- **Pre-v0.1.0 security audit** (`parallel/security-audit`). 22 findings
  documented in
  [`docs/audits/2026-05-06-security-input-validation.md`](docs/audits/2026-05-06-security-input-validation.md)
  (2 critical, 6 high, 7 medium, 4 low, 3 info).
- **CI workflows** (`parallel/ci-setup`). Initial GitHub Actions
  `ci.yml` / `release.yml` / `pr-checks.yml`. Workflows were later
  removed for operator review before re-landing — they are not part of
  the v0.1.0 tag's `.github/` tree. The proposal lives at
  `.planning/ci/github-actions-proposal.yml`.

### Fixed — Wave-4 Bug Fixes (from shadow-workload recon)

- **LEK pagination** (`parallel/fix-lek-residual`). `LastEvaluatedKey`
  now emitted whenever `Limit` truncates candidates — not only when
  results were emitted.
- **`ScannedCount`** (`parallel/fix-scanned-count`). Capped at `Limit`
  per DDB semantics.
- **BatchWriteItem / BatchGetItem shape** (`parallel/fix-batch-shape`).
  `UnprocessedItems` / `UnprocessedKeys` always emitted (even empty).
- **UpdateExpression arithmetic crash** (`parallel/fix-update-expression`).
  Paren-aware split fixes the `if_not_exists(x, :a) + :inc` case that
  previously crashed because the `+` inside the function-call parens was
  treated as a top-level arithmetic operator.
- **Query pagination round-trip** (`parallel/fix-query-pagination`).
  Limit applied pre-filter; LEK now contains both base + GSI keys so
  follow-up queries resume correctly.
- **Security C-1** (`parallel/fix-security-c1`). 16 MB body size limit +
  30 s read timeout on the HTTP path. Closes the trivial-OOM single-POST
  vector flagged in the security audit.

### Changed — Wave-5 Audit-Driven Adoptions

- **`LWWRegister` adopted from distributed-core** (`parallel/adopt-crdt`).
  `GlobalTables` per-attribute conflict resolution swapped to upstream
  `LWWRegister<T>` so we get the upstream `(ts, nodeId)` tie-break, the
  `Crdt<S,V>` interface conformance, and versioned wire encode/decode for
  free.
- **WAL adopted from distributed-core** (`parallel/wal-adopt`).
  `WalManager` internals swapped to distributed-core's WAL implementation;
  public API preserved.
- **MetricsRegistry adopted, bespoke `LocalMetrics` deleted**
  (`parallel/adopt-metrics`).
- **Dashboard cleanup** (`parallel/replace-dashboard`). Bespoke
  `DashboardServer` removed; `/dashboard` and `/dashboard/metrics` now
  served from the main `HttpServer`.
- **TTLSweeper wiring** (`parallel/cleanup-sweep-expired`). Legacy
  `ItemStore.sweepExpired` removed in favor of `TTLSweeper`.
- **`RaftIntegration` / `QuorumIntegration` stubs deleted** as dead code.

### Changed — Wave-6 Distributed-Core Shipped APIs

- **`peek` / `peekRange` / `peekEntries` / `peekSize`** adopted on
  `MemoryKVStore` consumers. **`drain` / `latestCursor` /
  `oldestCursor`** adopted on `InMemoryChangeFeed`. Cluster TLS env vars
  wired (`parallel/adopt-shipped-apis`, recovery merge `6867ed0` after
  bumping `distributed-core` to commit `d75f75c`).
- GSI hot-path measured at **278x → 554x** speedup on the new
  `peek*` pathways (no per-call array allocation; range iteration via
  `peekRange`).

### Fixed — Wave-7 Parity + Security

- **Scan handler bypass** (`parallel/fix-scan-handler-bypass`, parity
  gap #1). Server now wires `Scan` through `operations/scan.ts` rather
  than a stale shortcut path.
- **Handler-boundary input validation**
  (`parallel/handler-validation`, parity #2 + audit H-5/M-6). TableName
  regex (`[a-zA-Z0-9_.-]{3,255}`), expression length (4 KB),
  ExpressionAttributeNames count (100), document path nesting (32),
  attribute name length (64 KB), Query/Scan `Limit` validated (positive
  32-bit int). Negative `Limit` now rejected with `ValidationException`
  instead of being accepted.
- **GSI / LSI projection enforcement on read**
  (`parallel/fix-gsi-projection`). Defense-in-depth: enforce
  KEYS_ONLY / INCLUDE / ALL projection on the read path even if a
  caller bypasses the writer.
- **TransactWriteItems `ClientRequestToken` idempotency**
  (`parallel/transact-idempotency`, parity gap #3, audit L-2).
  Token honored with an idempotency window; replays return the original
  result.
- **H-3 prototype pollution** (`parallel/security-h3-proto-pollution`).
  `__proto__` / `constructor` / `prototype` rejected as attribute names
  in expression placeholder / name resolution.
- **`AdmissionHttpServer` extraction** (upstream contribution to
  distributed-core). The bounded-body + read-timeout + admission-gated
  HTTP wrapper was extracted and shipped upstream so we could re-adopt
  it (see wave-8).
- **`ConsistentRead` / `Select` / `ReturnConsumedCapacity` wiring**
  (parity gap #39). Request-side knobs now flow through Query and Scan.
  `ConsumedCapacity` is plumbed to the response shape but **not yet
  computed** — always returned as 0 / empty.

### Changed — Wave-8 Adoption Closeouts

- **`AdmissionHttpServer` adopted from distributed-core**
  (`parallel/adopt-admission-http-server`, handoff #373). Replaces the
  bespoke body-bounding / admission-gated HTTP wrapper with the upstream
  one (now that we shipped it). **-179 LOC.**
- **HTTP `MerkleTransport` adopted from distributed-core**
  (`parallel/adopt-http-merkle-transport`, handoff #361). Anti-entropy
  now uses distributed-core's HTTP `MerkleTransport` (also retains
  in-process mode for tests).
- **Metrics dot-form alignment** (`parallel/metrics-dot-form`).
  Internal metric names aligned to distributed-core's dot-form house
  style (e.g., `requests.received` vs `requests_received`).
- **Testing-harness adoption audit** (`parallel/dist-core-testing-harness-audit`).
  Reviewed distributed-core's testing harness against our
  `MultiNodeCluster`; **kept ours** — see
  [`docs/audits/2026-05-07-testing-harness-adoption.md`](docs/audits/2026-05-07-testing-harness-adoption.md).

---

### Known Issues

These are explicitly accepted for `0.1.0` and tracked for follow-ups:

- **`distributed-core` pin blocked at commit `1682d1c`.** Newer commits
  fail `postinstall` (tracked in `package.json`'s `"distributed-core":
  "github:connorhoehn/distributed-core#1682d1c"`). Bumping requires
  upstream postinstall fix.
- **`test/e2e-docker.test.ts` requires Docker.** Suite skips
  automatically (`Colima/Docker not available — skipping e2e tests`)
  when no daemon is reachable; never produces a hard failure on
  Docker-less machines. macOS uses Colima — see README.
- **5 medium / low security audit items still open.** From
  [`docs/audits/2026-05-06-security-input-validation.md`](docs/audits/2026-05-06-security-input-validation.md):
  M-1 (X-Amz-Target array-header crash), M-2 (unknown target metrics
  miss), M-3 (JSON.parse error swallow), M-4 (`<>` parse always-undef),
  M-5 (`applyUpdateExpression` regex matches across SET clauses),
  M-7 (dashboard route path traversal), L-1 (mapError 500 leaks stack
  via `String(err)`), L-3 (`BACKPRESSURE_ENABLED.toLowerCase()` crash
  on non-string), L-4 (cluster `httpHost` defaults to `0.0.0.0`).
  Sibling agent B is preparing a fix bundle; tag may be deferred until
  it lands.
- **`GlobalTables` is aspirational / experimental.**
  `src/cluster/GlobalTables.ts` is self-documented as scaffolding;
  `start()` raises an explicit "not implemented" error rather than
  crashing. The per-attribute `LWWRegister` conflict resolution is real
  and tested. The cross-DC replication wiring depends on a
  `distributed-core` `CrossDCReplicator` API surface that diverged
  from what was scaffolded against (see audit item B-2 in
  [`docs/audits/2026-05-06-cluster-distributed-core-audit.md`](docs/audits/2026-05-06-cluster-distributed-core-audit.md)).
- **`ConsumedCapacity` request-side wired, response-side not computed.**
  `ReturnConsumedCapacity` accepted on Query / Scan / Get / Put / Update /
  Delete / Batch / Transact; the response shape is plumbed; the actual
  WCU/RCU computation is deferred.
- **TransactWriteItems 4 MB payload limit** — not enforced (audit H-6).

[0.1.0]: https://github.com/connorhoehn/managed-nosql-store/releases/tag/v0.1.0
