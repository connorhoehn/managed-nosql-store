# Handoff: managed-nosql-store

> 2026-05-06 — Post v0.1.0 Release Prep (seven parallel merges + release commit)

---

## What Was Delivered (this session)

Seven parallel branches merged into `main` on top of the Phase B1 + Raft
push (commits `2fab933`..`7fa7803`), followed by `v0.1.0` release prep.

### Wire-Handler Coverage Closeout (`parallel/wire-handlers`, 2fab933)
- HTTP dispatch wired for `ListStreams`, `DescribeStream`,
  `GetShardIterator`, `GetRecords` (under both `DynamoDB_20120810.*` and
  `DynamoDBStreams_20120810.*`).
- TTL: `UpdateTimeToLive` wired + new `DescribeTimeToLive` handler.
- `DeleteTable` — drops items, GSI keyspaces, stream/TTL state.
- `UpdateTable` — `GlobalSecondaryIndexUpdates [{Create|Delete}]`,
  validates exactly-one-action and 20-GSI cap; backfills via
  `ItemStore.addGSI`.

### ItemStore on MemoryKVStore (`parallel/itemstore-kv`, 3097b17)
- `SortedMap` + items `Map` swapped for distributed-core's `MemoryKVStore`,
  base table + per-GSI keyspaces.
- Sync facade (`SyncKV`) preserves the synchronous `ItemStore` API.
- GSI Phase B1 composite keys + synchronous GSI writes preserved.
- Bench: 0.03 ms GSI lookup; 1k→50k size scaling 0.77x (sub-linear,
  confirms O(log n)).

### O(log N + k) TTL Sweeper (`parallel/ttl-sweeper`, f586bc9)
- Full-table scan replaced with `InMemoryTTLStore`'s sorted-by-expiry
  index. `WriteObserver` keeps the index incrementally consistent.
- Sweep re-validates each candidate vs the live item before delete to
  protect concurrent TTL extensions.
- Public API (`sweepNow`, `start`, `stop`, `onItemExpired`) preserved.
- Bench (100 expired items): steady-state ~0.003 ms independent of N.

### StreamManager on InMemoryChangeFeed (`parallel/streams-changefeed`, 0fda610)
- Per-table `ChangeFeedEntry[]` + global `seqCounter` replaced with one
  `InMemoryChangeFeed<string, ChangeFeedEntry>` per streamed table.
- Iterator positions use the feed's monotonic per-table seq, surfaced as
  the existing 21-digit zero-padded `SequenceNumber`.
- Trimmed cursors detected via `_oldestSeq()` and surfaced as
  `ValidationException` (DDB-style `TrimmedDataAccessException`).

### PartitionRouter on HashPlacement (`parallel/router-swap`, 12104a2)
- Hand-rolled FNV-1a ring replaced with distributed-core's `HashPlacement`
  (backed by `ConsistentHashRing`). Public surface preserved.
- Default `virtualNodes=150` retained to match prior distribution variance.
- `addNode`/`removeNode` are now O(1) (no eager ring rebuild).
- New `placement?: PlacementStrategy` knob for `LocalPlacement` /
  `LeastLoadedPlacement` / future `ZoneSpread`.

### BackpressureController on HTTP path (`parallel/backpressure`, e601a3f)
- Roadmap item 10. `RequestThrottle` admission gate wraps
  distributed-core's `BackpressureController` in `reject` mode + an
  in-flight semaphore. Wraps both standalone `HttpServer` and
  `RaftClusterServer`.
- Sustained overload returns HTTP 429 +
  `ProvisionedThroughputExceededException` shape (chosen for real
  consumer-code compatibility; SDK retry behavior identical to
  `ThrottlingException`).
- `/dashboard/metrics` exposes `throttled` counter +
  `backpressure { inflight, accepted, rejected }`.
- Env: `BACKPRESSURE_ENABLED`, `BACKPRESSURE_MAX_INFLIGHT` (1024 default),
  `BACKPRESSURE_MAX_QUEUE` (= max-inflight default).
- 14 new tests in `test/backpressure.test.ts`, all passing.

### MerkleSyncer Anti-Entropy (`parallel/anti-entropy`, 38824f6)
- Roadmap item 9. Background Merkle-tree sweep per (replica, table, peer)
  catches bit-rot and missed Raft applies. Out-of-band; not a Raft
  replacement.
- `ItemStoreKVAdapter` exposes a table as a `KVStore<string, Item>` for
  `MerkleTree` hashing.
- `AntiEntropySweeper` drives a `MerkleSyncer` per pair; leader-wins
  resolver default; logs + `onDivergence` hook.
- Wired into `MultiNodeCluster` behind `opts.antiEntropy`
  (constructed-but-not-auto-started; opt-in `start`).
- 8 new acceptance tests covering quiescent sweeps, drift repair, missed
  writes, phantom items, bulk divergence, hooks, lifecycle.

### v0.1.0 Release Prep (this commit, `parallel/release-v0.1.0`)
- `package.json` confirmed at `0.1.0`.
- `CHANGELOG.md` written with full per-merge breakdown + honest known
  issues.
- `README.md` updated to remove now-stale "not implemented" claims for
  `DeleteTable` / `UpdateTable` and to mention the new backpressure +
  anti-entropy capabilities.
- This handoff refreshed.
- **Not tagged.** `git tag v0.1.0` is manual after CI is green.

---

## Current DynamoDB API Parity (honest, post-wave-8)

- **78% by op count** — equally-weighted across our targeted DDB op surface.
- **96% by shadow-workload weight** — same op set, weighted by hit count
  under the three shadow-workload runners.

The earlier "~93%" figure quoted in the mid-session HANDOFF was
unweighted optimism — it counted partial wirings (e.g.,
`ReturnConsumedCapacity` accepted but not computed) as full coverage.
The grounded breakdown is in
[`docs/parity-assessment-2026-05-06.md`](../docs/parity-assessment-2026-05-06.md).

**Newly complete after this session (cumulative, waves 1-8):**
- DeleteTable, UpdateTable (GSI add/remove)
- Streams ops over the wire (ListStreams, DescribeStream,
  GetShardIterator, GetRecords)
- TTL ops over the wire (UpdateTimeToLive, DescribeTimeToLive)
- Handler-boundary input validation (TableName regex, expression length,
  depth, attribute-name limits)
- ClientRequestToken idempotency on TransactWriteItems
- GSI/LSI projection enforcement on read
- Scan handler bypass fix
- Prototype-pollution defense in expression placeholder/name resolution
- ConsistentRead / Select / ReturnConsumedCapacity request-side wiring
- HTTP body bound + read timeout (security C-1)
- AdmissionHttpServer + HTTP MerkleTransport adopted from distributed-core

**Still complete from prior sessions:** PutItem, GetItem, UpdateItem,
DeleteItem, Query, Scan, BatchGet/Write, TransactGet/Write, CreateTable,
DescribeTable, ListTables, full expressions, GSI (20), LSI (5), all data
types, wire protocol.

**Remaining gaps (drives the 78% number):**
- 4 MB transaction payload limit — not enforced (audit H-6).
- ConsumedCapacity computation — request-side wired; response value not
  yet computed.
- Backup/Restore family, Export-to-S3, Global Tables admin v2,
  Kinesis export, DAX, Contributor Insights — out of scope for v0.1.0.
- GlobalTables — **aspirational / experimental**; see
  `src/cluster/GlobalTables.ts` top comment.

---

## Remaining Work

### Production Hardening (Phase 8 — partial)
1. **ClusterManager replacement** — swap skeleton with real distributed-core
   `RaftNode` end-to-end (production Raft is wired separately under
   `src/cluster/raft/`; the legacy in-process `ClusterManager` skeleton
   remains for backward compatibility).
2. **Snapshot/restore expansion (`parallel/snapshot-expand`)** — full
   table data in Raft snapshots (currently schemas only). **Deferred to
   v0.1.1.**
3. **Pre-existing TS errors (31)** — clean up `npm run typecheck` output.
4. **Pre-existing test failures (10)** — fix
   `test/durability/streams-api.test.ts` PascalCase / async-handler
   mismatch; `test/e2e-docker.test.ts` is intentionally Docker-gated.

### Consumer Migration (Phase 7)
5. **Run shadow parity tests** — 24h against real consumer workloads
   (0 divergences required).
6. **Tag `v0.1.0`** after CI is green (manual).
7. **Consumer cutover** — websocket-gateway → videonowandlater →
   vnl-ads.

---

## Pre-Existing Test Failures (carried into v0.1.0)

All present on `main` before the seven merges; none are regressions.

- `test/durability/streams-api.test.ts` — PascalCase vs camelCase +
  sync-vs-async handler mismatch.
- `test/e2e-docker.test.ts` — requires a running Docker daemon (Colima
  or Docker Desktop).

Test totals at the close of `parallel/anti-entropy`:
~676/705 pass, 10 fail (pre-existing), 19 skipped.

---

## Architecture Notes

- **ItemStore** (sync, in-process) is used by all operations today and is
  now backed by distributed-core's `MemoryKVStore` via the `SyncKV` facade.
- **DurableItemStore** (async, WAL-backed) exists but is NOT wired into
  operations yet — blocked on async migration.
- **Raft layer** wraps `DurableItemStore` for consensus in clustered mode;
  the legacy in-process `ClusterManager` skeleton still ships.
- **GSI writes are synchronous** (design choice: 0 ms lag, differs from
  real DDB's eventual consistency).
- **Anti-entropy is opt-in** at `MultiNodeCluster` construction — the
  sweeper is constructed but not auto-started so existing tests stay
  deterministic.
- **Backpressure is on by default** for new servers; disable with
  `BACKPRESSURE_ENABLED=0`.
- Docker runtime: **Colima** (not Docker Desktop).
