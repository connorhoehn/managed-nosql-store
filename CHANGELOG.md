# Changelog

All notable changes to `managed-nosql-store` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-05-06

First semver release. Wire-protocol DDB compatibility, in-process and
Raft-clustered modes, durable WAL + snapshots, streams, TTL, transactions,
GSI/LSI, and a built-in operational dashboard. Targeted as a drop-in
replacement for `amazon/dynamodb-local` plus a clusterable production path.

### Added — Wire-Handler Coverage Closeout (`parallel/wire-handlers`)

- HTTP dispatch for the four ops whose business logic existed but were not
  reachable over the wire:
  - Streams: `ListStreams`, `DescribeStream`, `GetShardIterator`, `GetRecords`
    (served under both `DynamoDB_20120810.*` and `DynamoDBStreams_20120810.*`
    `X-Amz-Target` prefixes).
  - TTL: `UpdateTimeToLive` (existing op now wired) and a new
    `DescribeTimeToLive` handler.
- `DeleteTable` — drops items, GSI keyspaces, stream state, and TTL state via
  `ItemStore.deleteTable` + `StreamManager.removeStream`.
- `UpdateTable` — `GlobalSecondaryIndexUpdates` with `Create` / `Delete`
  actions; validates exactly-one-action-per-update and the 20-GSI cap;
  backfills via `ItemStore.addGSI`.

### Changed — distributed-core Adoption

- **ItemStore now backed by `MemoryKVStore`** (`parallel/itemstore-kv`).
  In-file `SortedMap` and the items `Map` replaced with distributed-core's
  `MemoryKVStore` for both base-table items and per-GSI keyspaces. A thin
  sync facade (`SyncKV`) preserves the synchronous `ItemStore` API consumed
  by every `src/operations/*` callsite. GSI Phase B1 composite keys
  (`[gsiHashKey, gsiSortKey, basePK]`) and synchronous GSI writes are
  preserved. Measured GSI lookup ~0.03 ms with 1k→50k size scaling ratio
  0.77x (sub-linear, confirms O(log n)).
- **TTL sweeper now O(log N + k)** (`parallel/ttl-sweeper`). The full-table
  scan in `TTLSweeper` is replaced with the sorted-by-expiry index from
  distributed-core's `InMemoryTTLStore`. A `WriteObserver` hook on
  `ItemStore.put`/`delete`/`createTable`/`deleteTable` keeps the index
  incrementally consistent. Sweep re-validates each candidate against the
  live item before deletion so concurrent TTL extensions cannot lose data.
  Public API (`sweepNow`, `start`, `stop`, `onItemExpired`) preserved
  verbatim. Bench (100 expired items): steady-state sweep cost ~0.003 ms
  independent of N (1k / 10k / 50k).
- **StreamManager backed by `InMemoryChangeFeed`** (`parallel/streams-changefeed`).
  Per-table `ChangeFeedEntry[]` + global `seqCounter` replaced with one
  `InMemoryChangeFeed<string, ChangeFeedEntry>` per streamed table. Iterator
  positions use the change feed's monotonic per-table seq, surfaced on the
  wire as the existing 21-digit zero-padded `SequenceNumber`. Trimmed-cursor
  detection uses the feed's `_oldestSeq()` and surfaces as
  `ValidationException` (DDB-style `TrimmedDataAccessException`).
  `appendToChangeFeed` preserved as a public surface.
- **PartitionRouter on `HashPlacement`** (`parallel/router-swap`). The
  hand-rolled FNV-1a consistent hash ring is replaced with distributed-core's
  `HashPlacement` (backed by `ConsistentHashRing`). Public surface
  (`getNodeForKey`, `isLocal`, `getLocalNode`, `addNode`, `removeNode`,
  `getAllNodes`, `RequestCoordinator`) preserved. Default `virtualNodes` kept
  at 150 to match prior distribution variance. `addNode`/`removeNode` no
  longer rebuild a ring eagerly — `HashPlacement` rebuilds per call from the
  candidate list, so mutation is now O(1). New `placement?: PlacementStrategy`
  option lets callers swap in `LocalPlacement` / `LeastLoadedPlacement` /
  future `ZoneSpread` without forking.

### Added — Production Hardening

- **Backpressure on the HTTP path** (`parallel/backpressure`,
  roadmap item 10). Admission gate (`src/server/RequestThrottle.ts`) wraps
  distributed-core's `BackpressureController` in `reject` mode plus an
  in-flight semaphore. Both the standalone `HttpServer` and the clustered
  `RaftClusterServer` `tryAcquire()` before reading the body and `release()`
  on `end`/`error`/`close`. When sustained overload pushes in-flight past the
  configured ceiling, requests are rejected with HTTP 429 and the DDB
  `ProvisionedThroughputExceededException` shape (chosen over
  `ThrottlingException` because real consumer code already special-cases PTE
  for data-plane saturation; SDK retry behavior is identical for both).
  Surfaced through `/dashboard/metrics` as a `throttled` counter and an
  optional `backpressure` snapshot (live `inflight` / `accepted` / `rejected`).
  Configurable via env: `BACKPRESSURE_ENABLED`,
  `BACKPRESSURE_MAX_INFLIGHT` (default 1024),
  `BACKPRESSURE_MAX_QUEUE` (default = max-inflight).
- **Anti-entropy / replica repair** (`parallel/anti-entropy`,
  roadmap item 9). Background Merkle-tree sync over each table catches
  bit-rot and missed Raft applies that the main replication path cannot
  detect. Out-of-band — a consistency check + repair, not a replacement for
  Raft.
  - `ItemStoreKVAdapter` wraps an `ItemStore` table as a
    `KVStore<string, Item>` so distributed-core's `MerkleTree` can hash item
    state.
  - `AntiEntropySweeper` drives a `MerkleSyncer` per (replica, table, peer);
    leader-wins resolver by default; logs + `onDivergence` hook so operators
    see drift before convergence; cheap on quiescent data (single Merkle
    root comparison per pair).
  - `MultiNodeCluster` wiring gated behind `opts.antiEntropy`
    (constructed-but-not-auto-started so existing tests stay deterministic);
    `start` / `stop` / `runAntiEntropySweep` exposed for operators and tests.

### Added — From the Phase B1 Push (commits before the seven merges)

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

### Known Issues

These are explicitly accepted for `0.1.0` and tracked for follow-ups:

- **31 pre-existing TypeScript errors** under `npm run typecheck`. Present
  on `main` before this push and unchanged by the seven merges. None block
  build or runtime.
- **10 pre-existing test failures**, all unrelated to the seven merges and
  reproducible on `main`:
  - `test/durability/streams-api.test.ts` — PascalCase vs camelCase +
    sync-vs-async handler mismatch in the streams API surface.
  - `test/e2e-docker.test.ts` — requires a running Docker daemon (Colima or
    Docker Desktop). Skipped automatically in environments without a daemon.
- **`parallel/snapshot-expand` deferred to v0.1.1.** Raft snapshots
  currently capture schemas only, not full table data. Tracked as roadmap
  item 12.

[0.1.0]: https://github.com/connorhoehn/managed-nosql-store/releases/tag/v0.1.0
