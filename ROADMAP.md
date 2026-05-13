# Roadmap

Remaining work to close the gap between `managed-nosql-store` and real DynamoDB, **excluding** by design:

- DAX
- Backup/Restore family (`CreateBackup`, `RestoreTableFromBackup`, PITR, etc.)
- AWS-integration ops (Export-to-S3, Kinesis Streams export, Contributor Insights, Account-level limits)

These categories aren't on the path for this project — anyone wanting them should use real DynamoDB. Everything below *is* in scope.

Roughly ordered by priority (top items unblock real users; bottom items are nice-to-have).

---

## P0 — Correctness gaps in shipped features

These are claims the README makes today that the code doesn't fully back. Closing them is non-negotiable for a `1.0`.

### Enforce `TransactWriteItems` 4 MB payload limit
- **Today:** request size is unchecked; oversize transactions are accepted and applied.
- **Should:** reject with `ValidationException` once aggregated `Item` + `ExpressionAttributeValues` exceeds 4 MB (parity with DDB).
- **Audit ref:** H-6 in `docs/audits/2026-05-06-security-input-validation.md`.

### True snapshot isolation for `TransactGetItems`
- **Today:** `src/operations/transact.ts` does sequential `store.get` calls with no locking — concurrent writes between reads are observable mid-transaction.
- **Should:** take a single read snapshot (versioned or lock-free MVCC read) across the entire `TransactItems` array.

### Honest `TransactWriteItems` rollback semantics
- **Today:** two-phase condition-check-then-apply. Condition failures roll the whole txn back. There's no rollback once phase-2 begins; a mid-write throw leaves writes partially applied.
- **Should:** journal phase-2 writes and roll them back on failure, *or* downgrade the README's "all-or-nothing ACID" wording to match what's actually delivered (best-effort apply after pre-flight condition check).

### Fix `UpdateTable → GSIUpdate.Update` silent no-op
- **Today:** `Update` action is accepted by the schema and silently dropped in `src/operations/update-table.ts` (no `else if` branch for `u.Update`).
- **Should:** either implement the update (provisioned-throughput tweaks) or reject with `ValidationException`. Silent acceptance is a footgun.

### Compute `ConsumedCapacity`
- **Today:** `ReturnConsumedCapacity` is plumbed through Query / Scan / Get / Put / Update / Delete / Batch / Transact and always returns `0`.
- **Should:** estimate RCU/WCU using DDB's documented sizing rules (1 RCU = 4 KB strongly-consistent read, 1 WCU = 1 KB write, etc.). Clients use this for cost dashboards and capacity planning.

---

## P0 — Security audit closure

Open items from `docs/audits/2026-05-06-security-input-validation.md`. All low/medium, none of them blockers for v0.1.0, but they need to clear before v1.0.

| ID | Issue |
|----|-------|
| M-1 | `X-Amz-Target` array-header crash |
| M-2 | Unknown-target metrics miss |
| M-3 | `JSON.parse` error swallowed silently |
| M-4 | `<>` parse path always returns undefined |
| M-5 | `applyUpdateExpression` regex matches across SET clauses |
| M-7 | Dashboard route path traversal |
| L-1 | `mapError` 500 leaks stack via `String(err)` |
| L-3 | `BACKPRESSURE_ENABLED.toLowerCase()` crashes on non-string |
| L-4 | Cluster `httpHost` defaults to `0.0.0.0` (should default to loopback in dev) |

---

## P1 — Cluster / replication maturity

### `distributed-core` pin unblock
- **Today:** pinned at commit `1682d1c`; newer commits fail `postinstall`.
- **Should:** fix the upstream postinstall and unpin. The pin freezes us out of every other distributed-core improvement.

### Decide the Global Tables story
`src/cluster/GlobalTables.ts` is real code but unverified against a production cross-DC transport:
- Per-attribute `LWWRegister` conflict resolution: real and tested.
- `CrossDCReplicator` instantiation in `start()`: real.
- Cross-DC HTTP transport, region-id propagation, loop prevention under partition: **not covered** by automated tests on real network.

Two acceptable outcomes:
1. **Promote:** add an integration test that runs two cluster instances in separate Docker networks with a real HTTP transport, validate convergence under partition, document operational caveats.
2. **De-scope:** drop the `GlobalTables` surface from the public API and the dashboard, fail loudly on unsupported control-plane calls.

Pick one — the current "aspirational/experimental" middle ground is a paper-tiger feature.

### Quorum-mode replication (optional)
- **Today:** `ReplicationConfig.ts` still reads `QUORUM_*` env vars, but `QuorumIntegration.ts` was deleted as dead code. Raft is the only working path.
- **Should:** either re-add a sloppy-quorum + hinted-handoff implementation for write-heavy workloads, **or** strip `REPLICATION_MODE=quorum` and the unused env vars so the config surface tells the truth.

---

## P1 — Durability & scaling beyond a single node's RAM

The hard ceiling today: every item lives in `MemoryKVStore`. WAL + snapshots survive process restart, but a single instance still can't outgrow its memory budget.

### Tiered / disk-backed cold storage
- A pluggable `KVStore` that spills cold keyspace ranges to disk (LSM-style or RocksDB-backed) while keeping the hot set in memory.
- Bench rough target: 10× working-set ratio (100 GB on disk, 10 GB RAM) with <5× p99 read latency on cold hits.

### Partition splitting / adaptive capacity
- DDB auto-splits hot partitions. We don't.
- Initial step: surface per-partition load in the dashboard so operators can spot hot keys. Splitting comes after the disk-backed store lands (splitting an in-memory partition is a different problem).

### Per-table backpressure
- **Today:** `RequestThrottle` is a single global in-flight ceiling.
- **Should:** per-table quotas so one table's hot loop doesn't starve another table's reads.

---

## P2 — Test surface & observability

### Bring shadow runners back to green
- `test/shadow/run-*.ts` (websocket-gateway, videonowandlater, vnl-ads) are the only end-to-end correctness signal we have against real workload shapes. They need to be wired into CI (currently optional `npm` scripts) and gating release tags.

### Per-op latency histograms in the dashboard
- The dashboard exposes p50/p95/p99 per op, but not bucketed histograms. Useful for catching long-tail regressions before a percentile shifts visibly.

### Trace context propagation
- Inbound `X-Amzn-Trace-Id` / W3C `traceparent` should be honored and forwarded to the dashboard metrics + emitted in logs. Required for anyone running this behind a load balancer with distributed tracing.

---

## P3 — Smaller polish

| Item | Notes |
|------|-------|
| `DescribeEndpoints` / `DescribeLimits` | Currently wired but return static stubs. Should reflect actual configured limits (`MAX_REQUEST_BODY_BYTES`, throttle ceilings, etc.). |
| PartiQL coverage audit | `ExecuteStatement` / `BatchExecuteStatement` / `ExecuteTransaction` are wired, but no parity test against real DDB. Add a shadow run that drives the same workload through PartiQL and verifies parity with the Document API. |
| Multi-arch image | Image is currently amd64-only. Add arm64 build for Apple Silicon dev and Graviton deployments. |
| Compose example with persistence | `docker-compose.example.yml` is single-node ephemeral. Add a 3-node compose example with named volumes for local cluster testing without K8s. |

---

## Out of scope (forever, not just for now)

To set expectations: these will **not** be added.

- DAX (in-memory accelerator) — the whole server is in-memory; there's nothing to accelerate.
- Backup / Restore / PITR public surface — keep operational snapshots (`SnapshotManager` / `WalManager`) internal; don't expose AWS Backup APIs.
- Export-to-S3, Kinesis Streams export.
- Contributor Insights, Account-level limits.
- Global Tables admin v2 control plane.

If you need any of the above, run real DynamoDB. This project is for the case where you want DDB semantics on your own infra.
