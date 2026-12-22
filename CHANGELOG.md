# Changelog

All notable changes to `managed-nosql-store` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

Stop every node of a cluster before upgrading. Conditions of PutItem and DeleteItem, client request tokens and the number rules are now decided when a log entry is applied; a node still on 0.13.4 ignores them and could end up with different data.

- Cluster: the condition of a PutItem or DeleteItem travels in the log entry and is evaluated when the entry is applied. Two concurrent writers could both pass the same `attribute_not_exists`. The TTL sweeper's delete carries a condition too, so an item whose TTL was just extended is kept.
- Cluster: `ClientRequestToken` works. A repeated TransactWriteItems within 10 minutes succeeds without being applied again; the same token with other content is `IdempotentParameterMismatchException`. Tokens are part of the snapshot.
- Cluster: `ConsistentRead` confirms leadership with a majority before it reads, and answers 503 `NotLeaderException` when it cannot. `DistributedRaftNode.get(..., true)` throws `NotLeaderError` instead of returning the local value.
- Cluster: a put or delete on a missing table returns `ResourceNotFoundException` and no longer blocks the log; invalid input is a 400, not a 500.
- Query and Scan treat `ExclusiveStartKey` as a position. Items that tie on an index sort value are returned once, and paging continues when the named item was deleted. The `LastEvaluatedKey` of an LSI query includes the index sort attribute. A start key without the table key is a `ValidationException`.
- Query and Scan read only the rows of the page instead of the whole partition or table, for the table, GSIs and LSIs, in both directions, also with a sort key condition. Paging through a 100,000-row partition by 100 took about 1 s a page and now takes about 0.1 ms. Results, page keys, snapshots and the log format are unchanged. A table with a cold tier still reads the whole partition or table for a page.
- Parallel scan assigns segments by a hash of the key. Do not continue a parallel scan across the upgrade.
- Numbers follow DynamoDB's rules: they are stored and returned in one spelling (`1.0` becomes `1`, `1e-7` becomes `0.0000001`), `1` and `1.0` are the same key, and strings that are not numbers, more than 38 significant digits, or out of range are a `ValidationException`. Items stored earlier under another spelling are still found, and are respelled when next written. `DurableItemStore` keys are unchanged.
- `DurableItemStore` fills its secondary indexes again after a restart, and replays `updateTable`: an index added later came back missing, and a removed one came back. `createTable`, `updateTable` and `deleteTable` wait for writes in progress and hold back new ones.
- `DurableItemStore` compacts its log: at 50,000 records or 64 MiB (`compactAtRecords`, `compactAtBytes`), or on `compact()`, it writes `snapshot.jsonl` and continues in a new, empty log. Writes wait while the snapshot is written. After the first compaction, 0.13.4 and earlier cannot read the directory and would start empty.
- `DurableItemStore` repairs a log whose last record was cut off by a crash. The next write used to land on the same line, and was lost at the following restart although it had been acknowledged. A log of more than about 100,000 records can be opened again.
- `DurableItemStore` logs a write before applying it, so a write that failed to log is not readable.
- The container image builds without an SSH key or token, and CI needs no dependency token. The compose and `docker run` examples start again: they lacked the settings a server that listens on every interface has required since 0.13.2. The examples use the image you build, `managed-nosql-store:local`; none is published.
- README rewritten: setup prompt, commands, example. The DynamoDB Local guide no longer says that a store without `NODE_ID` keeps items on disk.
- `npm install github:connorhoehn/managed-nosql-store` builds `dist` (`prepare`); the package contains only `dist` and the README.

---

## [0.13.4] - 2026-12-08

- Condition expressions accept document paths: `#d.x`, `a.b.c`, `list[0]`, `#l[1].#n`. A name placeholder whose value contains a dot still names one top-level attribute.
- `AND`/`OR` always parse their right operand. Evaluation still short-circuits, but a decided left side no longer leaves the rest of the expression unread (which rejected `(a OR b) AND c` and skipped validation of the right side). Leftover tokens after a complete expression are now a `ValidationException`.
- Comparing operands of different types evaluates false (`<>` true), as in DynamoDB, instead of throwing.
- A conditional UpdateItem on a missing item evaluates the condition against no item, not against the key alone: `attribute_exists(<key>)` fails with `ConditionalCheckFailedException` and creates nothing; `attribute_not_exists(<key>)` passes. The cluster leader's fast-fail check matches.

---

## [0.13.3] - 2026-12-01

- `insecureDevMode` follows service-runtime's rule: `NODE_ENV=production` vetoes `INSECURE_DEV_MODE=true`, but an unset `NODE_ENV` no longer does. The explicit flag is the opt-in; with it unset nothing opens.
- The Docker end-to-end suite is opt-in (`MNS_E2E_DOCKER=1`).
- The distributed-core pin moves from 0.51.2 to 0.52.0 (db7d7299).

---

## [0.13.2] - 2026-11-07

One-flag dev convention: `INSECURE_DEV_MODE=true` (with `NODE_ENV` set and not `production`; unset counts as production) is the only environment variable that opens a security default, and only `src/main.ts` reads it. Library classes take plain options and never read the environment.

- `MNS_INSECURE_CLUSTER` is retired: setting it (to any value) refuses to start, with a message pointing at `INSECURE_DEV_MODE`. `insecureClusterFromEnv` is removed; `DistributedRaftNode.insecureTransport` defaults to false.
- `HttpServer` takes `adminToken`, `authorize` (data API hook) and `insecure`. `/replication/inbound` and `/audit/tail` answer 401 without the admin token (`/audit/tail` was 400). A non-loopback `host` without a token and hook throws at construction unless `insecure`. `Access-Control-Allow-Origin: *` is gone from the dashboard routes.
- `HttpAntiEntropyServer.listen` defaults to `127.0.0.1` and refuses a non-loopback host without `authorize` unless `insecure`.
- `RaftReplicationLayer` TCP transport goes through `buildTcpTransportConfig` (new `tls` / `insecureTransport` options); it was plaintext on `0.0.0.0:9000`.
- `makeHttpReplicationTransport` no longer defaults its token from `MNS_ADMIN_TOKEN`; pass `authToken`.
- Host: `MNS_ENCRYPTION_KEY` is required for clustered or non-loopback runs unless `INSECURE_DEV_MODE`; new `MNS_DATA_TOKEN` guards the data API on an exposed bind. Single-node loopback with nothing set still starts.
- Compose examples use `INSECURE_DEV_MODE` plus `NODE_ENV: development` (the image sets production).

---

## [0.13.1] - 2026-11-07


- Bump distributed-core to 0.51.2 (0.13.1) and `@opentelemetry/exporter-trace-otlp-http` to ^0.219.0. Fix the flaky follower-knows-leader assertion in `test/raft-cluster-server.test.ts` by waiting for the first heartbeat.
- Start the Raft server before obtaining its state-machine store for backups;
  clustered container startup previously threw `DistributedRaftNode not started`.
- Build containers with clean Linux dependencies and strict TypeScript checks;
  exclude host `node_modules` from the build context.
- Add an isolated single-voter container recovery gate covering acknowledged
  writes, conditional updates, SIGKILL, replacement and durable deletes.

- Container defaults now place data/backups under the non-root user's writable
  `/var/lib/ddb` directory; standalone startup previously failed creating
  `/app/data/backups`. This does not enable item persistence by itself.
- Container health checks use the DynamoDB `ListTables` operation with a timeout;
  the previous `GET /` probe always received 404 from the API router.

---

## [0.13.0] - 2026-11-07

Security fixes from the 7 November 2026 review (fix package 18). Several
defaults now fail closed, so existing deployments may need new settings.

### Changed (breaking for some deployments)

- **`HOST` defaults to `127.0.0.1`.** The container image sets `HOST=0.0.0.0`,
  and the server warns at startup when it binds every interface without
  `MNS_ADMIN_TOKEN`. The compose examples publish ports on `127.0.0.1`.
- **Cluster mode requires `MNS_ADMIN_TOKEN`.** A node with `NODE_ID` set exits
  with `MNS_ADMIN_TOKEN is required in cluster mode` when it is missing (only
  the in-memory test transport may run without it). The cluster compose files
  read it from the environment.
- **Raft traffic between nodes must be TLS.** A node with peers or seeds needs
  `CLUSTER_TLS_CERT`, `CLUSTER_TLS_KEY` and `CLUSTER_TLS_CA` with peer
  verification on, or `MNS_INSECURE_CLUSTER=true` for a plaintext dev cluster.
  `buildTcpTransportConfig` enforces the same rule and takes an `insecure`
  option. A single voter with no seeds binds its Raft listener to `127.0.0.1`.
- **`DurableItemStore` fsyncs before acknowledging** (`syncOnCommit`, default
  on). With it off, an OS crash or power loss can lose up to `syncIntervalMs`
  (1000 ms) of acknowledged writes.

### Security

- `/replication/inbound` checks the admin token (401 without it) in cluster
  mode, and in standalone mode when the token is set. `HttpReplicationTransport`
  sends `MNS_ADMIN_TOKEN` (or its `authToken` option).
- `/backup/prune` now checks the admin token; `mns-admin backups prune` sends it.
- `safeCompare` hashes both sides before `timingSafeEqual`; the old zero
  padding treated `x` and `x\0` as equal. The standalone `/audit/tail` check
  uses it instead of `!==`.

---

## [0.5.0] - 2026-05-14

Wave 2 parallel release: four agents shipped in the same commit window.
Focus: close the remaining operator-facing gaps in clustered mode — backup
portability, schema mutation consistency, and day-2 tooling.

### Added

#### Cluster — Cross-Leader Snapshot Replication
- **Backup files now replicate to every peer immediately after `CreateBackup`**
  commits through Raft. The leader pushes raw snapshot bytes to all peers listed
  in `RaftClusterServerConfig.httpPeerEndpoints` via
  `POST /backup/snapshot-replicate`. The receiver verifies a SHA-256 checksum
  before writing (idempotent — double-push is safe).
- **Pull-on-restore fallback**: when `RestoreTableFromBackup` finds the snapshot
  missing locally (e.g. after a leader election between backup and restore), the
  node tries `GET /backup/snapshot/<id>` on each peer before returning
  `ResourceNotFoundException`. Restore now survives any single node being offline
  at backup time.
- The v0.4 limitation ("cross-leader snapshot replication not yet implemented")
  is fully closed. Cluster test updated to assert 200 + data fidelity instead
  of the former `ResourceNotFoundException`.

#### Cluster — Schema-Mutation Replication Gaps (7 gaps closed)
Previously several schema-mutating operations were missing from `WRITE_OPERATIONS`,
causing silent divergence across replicas:
- `UpdateTable` — carries a full schema delta (GSI add/delete, billing mode,
  throughput, stream spec, deletion protection, table class, SSE) through Raft.
  Each GSI add/delete is a separate proposal; all other fields are batched.
- `TagResource` / `UntagResource` — tag key-value lists now flow through Raft
  so `ListTagsOfResource` reads consistent state on every node.
- `DeleteTable` DeletionProtection guard now checked before proposing through
  Raft (was bypassed in cluster mode).
- `ListTagsOfResource` and `DescribeTimeToLive` added to `READ_OPERATIONS` so
  followers serve them correctly.
- `SSESpecification` wiring fixed in the standalone `UpdateTable` handler.
- New `ItemStore.setSSEDescription()` projects `SSESpecification` into the schema
  `SSEDescription` field (echo-only, consistent with the DDB FIPS surface).

#### CLI — `mns-admin` Operator Tool
- New binary `mns-admin` (entry: `dist/cli/mns-admin.js`, bin key in
  `package.json`) provides a zero-dependency operator CLI over plain HTTP:
  - `mns-admin status` — prints node role, leader ID, and current Raft term.
  - `mns-admin add-node <node-id>` — adds a Raft member via joint consensus.
  - `mns-admin remove-node <node-id>` — removes a Raft member.
  - `mns-admin backups list [--table=<name>]` — lists backups with optional
    table filter.
  - `mns-admin backups describe <backup-arn>` — full backup description.
  - `mns-admin backups restore <backup-arn> --target=<new-table>` — initiates
    a restore.
- `--endpoint=<url>` flag (or `$DDB_ENDPOINT`) targets any cluster node.
- `--json` flag emits raw JSON for scripting.
- Exit code 1 on any error; exit code 0 on success.

#### Stress Testing — Structured Observability Layer
- All five stress-test files (`stress-sigkill-leader`, `stress-network-partition`,
  `stress-cold-restart`, `stress-wal-corruption`, `stress-5node-tolerance`) now
  emit structured progress lines at standard phases (`cluster-up`,
  `leader-elected`, `writes-acknowledged`, `chaos-action`, `recover`,
  `verify-durability`, `done`).
- `progress(test, phase, data?)` in `test/fixtures/cluster.ts` appends a JSONL
  line to `/tmp/mns-stress-status.jsonl` (and stdout) for live monitoring during
  Docker runs: `tail -F /tmp/mns-stress-status.jsonl | jq -c`.
- `startHeartbeat(test, reason, intervalMs?)` emits a `heartbeat` tick every
  15 s (configurable) during long waits so a watching terminal stays alive.
- `markOutcome()` / `writeSummary()` produce a per-test outcome record in
  `/tmp/mns-stress-summary.json` on test completion.

### Changed

#### Cluster — 5-Node Election Timing Tuned
- `DistributedRaftNode` election-timeout window widened from `800–1600 ms` to
  `1000–2000 ms`. Empirical finding from a 5-node Docker run: with 4 followers
  the previous window produced brief election storms (3 simultaneous leaders at
  term 4) under write-saturated event-loop conditions.
- `stress-network-partition` test adds a 12 s settle wait after `docker network
  disconnect` before Phase 2 writes. The wait exceeds `deadTimeoutMs` (10 s at
  new defaults), ensuring the leader stops retrying the isolated peer before
  Phase 2 traffic lands.
- `stress-wal-corruption` per-test timeout raised from 180 s to 240 s for
  5-node runs where the WAL grows ~300 KB more per sequential test case.

### Fixed

- `RestoreTableFromBackup` no longer returns `ResourceNotFoundException` when
  the restoring leader differs from the creating leader (closes the documented
  v0.4 limitation via pull-on-restore fallback; see cross-leader replication above).

---

## [0.4.0] - 2026-05-14

Parallel agent wave: five independent areas shipped in one wave. Primary
theme: completing the cluster mode feature surface so it matches the single-node
capabilities that existed since v0.2.

### Added

#### Cluster — TTL Eviction
- `TTLSweeper` is now constructed by `RaftClusterServer`. The sweep phase is
  gated to `raftNode.isLeader()` to avoid multiple nodes proposing the same
  delete; the leader's `deleteFn` routes through Raft so every replica applies
  the same `REMOVE` event with the AWS TTL `userIdentity` marker.
  Previously `UpdateTimeToLive` returned `UnknownOperationException` in cluster
  mode and TTL never ran.
- `UpdateTimeToLive` added to `WRITE_OPERATIONS` as a new `set-ttl-attribute`
  Raft command. State machine apply is idempotent on replay.

#### Cluster — Capacity Manager
- `CapacityManager` is now wired into `RaftClusterServer`. Every node accounts
  for its own share (matching DDB's per-router token bucket model, not shared
  consensus state). `PutItem`/`DeleteItem` responses now carry `ConsumedCapacity`.
- The adaptive partition-rebalancing sweep runs every 30 s on all nodes but
  short-circuits on followers to avoid conflicting reallocation decisions.

#### Cluster — Signed Stateless Shard-Iterator Tokens
- Shard-iterator tokens are now `<base64url(JSON)>.<base64url(HMAC-SHA256)>`.
  The HMAC secret is derived deterministically from the sorted cluster membership
  list, so every node computes the same key and any node can verify any token.
  Previously, `GetShardIterator` against node A returned an in-memory `iter-N`
  id that node B did not know about, causing `GetRecords` to fail with
  "Iterator expired or invalid".
- Token payload: `{tableName, shardId, position, expiresAt, issuedAt}`. Expiry
  enforced at decode time. Standalone mode falls back to a process-random secret.
- `GetShardIterator`/`GetRecords` now work correctly through any cluster node.

#### Cluster — Backups + PITR Through Raft
- `CreateBackup`, `DeleteBackup`, and `UpdateContinuousBackups` flow through Raft
  as new `create-backup`, `delete-backup`, and `set-pitr` commands. Every cluster
  node converges on the same `BackupsRegistry` view.
- Leader-only work path: `CreateBackup` runs the snapshot on the leader's disk
  and embeds the full `BackupRecord` in the Raft payload so followers record it
  without filesystem access.
- `SnapshotManager.snapshotExists()` added; `RestoreTableFromBackup` pre-checks
  local file presence and returns `ResourceNotFoundException` with a clear message
  when the snapshot is absent (resolved fully in v0.5).

#### Cluster — Dynamic Raft Membership
- `RaftMembershipManager` (Cox-Ongaro joint consensus) from `distributed-core`
  is wired via `MembershipAdapter.ts` which bridges `DistributedRaftNode` to the
  `MembershipContext` interface.
- New admin endpoints (leader-only):
  - `POST /cluster/membership/add` — add a Raft member; returns `409` on
    concurrent change or duplicate add.
  - `POST /cluster/membership/remove` — remove a Raft member.
- `DistributedRaftNode` gains `proposeConfigChange()` and
  `getClusterConfigFromStateMachine()` so post-apply membership truth is readable
  without referring to the startup-time env list.
- Cluster membership changes survive restarts: the committed config is read from
  the Raft log, not environment variables.

#### Stress Testing — 5-Node Fixture
- `test/stress-5node-tolerance.test.ts` spins up a 5-node Docker cluster,
  kills two followers simultaneously, confirms quorum holds, and verifies that
  both nodes replay 300 acked writes after rejoin.
- All stress tests parameterized on `CLUSTER_SIZE` env var (default: 3 for most
  tests, 5 for the tolerance test). `STRESS_TEST=1` is required to opt in;
  tests skip themselves otherwise.

#### Parity — 10 AWS DynamoDB Parity Gaps Closed
- `DescribeTableReplicaAutoScaling` — validates `TableName`, reads replica list
  from `GlobalTablesRegistry`, returns `AutoScalingDisabled=true`.
- `UpdateTableReplicaAutoScaling` — no-op that echoes the same
  `AutoScalingDescription` shape.
- `UpdateKinesisStreamingDestination` — mirrors the existing Enable/Disable
  pattern; returns `DestinationStatus: 'UPDATING'`.
- `ExportTableToPointInTime` + `ImportTable` — throw typed
  `ValidationException('S3 export/import is not supported')` instead of
  `UnknownOperationException`.
- `UpdateTable` GSI `Update` action under `PAY_PER_REQUEST` now silently
  accepted (matches AWS behavior; still rejected under `PROVISIONED`).
- `UpdateTable.ReplicaUpdates` v2019 (CDK/Terraform default) — peels
  `ReplicaUpdates` before delegating; auto-promotes non-global table to global
  table on `Create`.
- `DescribeTable` now emits a `Replicas` block for global tables with
  `ReplicaStatus` and `ReplicaStatusPercentProgress` for boto3 waiter support.
- `DescribeGlobalTableSettings` + `UpdateGlobalTableSettings` echo actual
  `billingMode` from the store schema.
- `ListBackups` `BackupType` filter — wires `BackupType` through to
  `BackupsRegistry.listBackups()` so `SYSTEM`/`AWS_BACKUP` returns an empty list.

#### PartiQL — v2 Pratt Parser (opt-in)
- Full recursive-descent parser behind `PARTIQL_V2_PARSER=1`. Default is `0`
  (off) — all existing tests pass unchanged on the v1 path.
- Unlocks in WHERE: `OR`, `NOT`, parenthesized sub-expressions
  (`(a AND b) OR (c AND d)`), `OR` with `BETWEEN`, and all v1 operators.
- Unlocks in DML: `RETURNING ALL OLD | ALL NEW | MODIFIED OLD | MODIFIED NEW`
  on `UPDATE`; `RETURNING ALL OLD` on `DELETE`; `INSERT VALUE ?` with an
  `M`-type parameter (unwraps map into item).
- Dual-path dispatch in `executeStatement()` allows flipping the default in a
  future release once remaining edge cases are confirmed.

### Changed

- Clustered mode `CreateTable` now propagates `StreamSpecification` (was silently
  dropped, blocking cross-node `GetShardIterator` tests).

### Fixed

- `TransactWriteItems` `Update` expression now charges pre/post-image WCU
  correctly (was charging only one image).
- Oversized request bodies return `HTTP 413` (not `500`); slow-loris read
  timeouts return `HTTP 408` (not `500`).

---

## [0.3.0] - 2026-05-14

Three independent feature areas shipped together. Focus: closing the admin API
surface and expanding the query language.

### Added

#### Backups + PITR — 8 AWS Admin APIs Wired
The `BackupsRegistry` + `SnapshotManager` machinery existed internally; this
release surfaces it over the standard DDB wire protocol:
- `CreateBackup` — per-table snapshot with AWS-canonical `BackupArn` shape.
- `DeleteBackup` — removes the registry entry; underlying snapshot file is
  retained until the retention sweep.
- `DescribeBackup` — full `BackupDescription` with `SourceTableDetails`.
- `ListBackups` — `TableName` / `Limit` / `ExclusiveStartBackupArn` filters
  plus `LastEvaluatedBackupArn` pagination.
- `RestoreTableFromBackup` — schema + items restored into a new target table;
  refuses to overwrite an existing table.
- `DescribeContinuousBackups` — reports `ContinuousBackupsStatus` (`ENABLED`
  — WAL is always on) plus per-table PITR status.
- `UpdateContinuousBackups` — toggles per-table PITR flag; sets
  `earliestRestorableDateTime` / `latestRestorableDateTime` when enabling.
- `RestoreTableToPointInTime` — `UseLatestRestorableTime` restores the current
  state into a new table. Explicit `RestoreDateTime` requires PITR to be
  enabled and the time to be ≥ the earliest restorable timestamp.

When `BackupsRegistry` is not wired, handlers short-circuit with
`ResourceNotFoundException("Backups are not enabled on this node")`.

#### PartiQL — Grammar Expansion
Expanded from equality-only `attr = value` WHERE to a fuller DDB grammar subset:
- Comparison operators: `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`. Type-aware
  comparison (numeric, string lexical, JSON-stringified equality fallback).
- `BETWEEN low AND high` — inclusive range; AND-splitter is BETWEEN-aware.
- `IN (a, b, ...)` — disjunctive value membership.
- DDB scalar functions: `BEGINS_WITH(attr, value)`, `contains(attr, value)`,
  `attribute_exists(attr)`, `attribute_not_exists(attr)`.
- All operators compose via top-level `AND`. Parameter placeholders (`?`) work
  with every operator.
- `UPDATE "T" REMOVE attr [, attr] WHERE ...` — drops attributes. Combinable
  with `SET` in any order; synthesized into an AWS `UpdateExpression` and
  delegated to the existing update-item path.

#### Observability — Real DescribeEndpoints/Limits + Complete Metrics Map
- `DescribeEndpoints` now returns the actual bound `host:port` (captured after
  `admission.start()` resolves), not a hardcoded `localhost:8000`.
- `DescribeLimits` reads ceilings from `CapacityManager` (constructor-
  configurable), so an operator sizing a fleet can advertise actual limits.
- `TARGET_TO_OP` metrics-labeling map extended from 19 ops to all 49
  dispatched ops (PartiQL, Global Tables, Backups, Tags,
  `DescribeEndpoints`/`Limits`, etc.). Previously those ops dispatched
  correctly but were labeled `UnknownOperationException` on the dashboard.
- `OperationName` union widened accordingly; lazy counter/histogram allocation
  in `StoreMetrics.record()` picks them up without further wiring.

---

## [0.2.0] - 2026-05-14

### Added

- Multi-shard streams with split/merge lineage + 24-hour retention.
- LSI wire-protocol + per-LSI store with sparse semantics.
- Global Tables: 6 admin APIs, in-process replication, HTTP inbound endpoint,
  Raft-coordinated registry, leader-only outbound shipping.
- Cross-region stream replication via `ItemStore` unification.
- `CreateTable`/`UpdateTable` parity: Tags, DeletionProtection, TableClass,
  SSESpecification on Create; DeletionProtection + StreamSpec toggle on Update.
- `TTL` stream `userIdentity` marker on evicted `REMOVE` records.
- Stress: cold-restart, partition, SIGKILL, WAL-corruption coverage.
- `distributed-core` bumped to v0.18.4: PreVote stuck-at-equal-term back-off
  and `leaderId`-overwrite defensive fix.

---

## [0.1.0] - 2026-05-06

First semver release. Wire-protocol DDB compatibility, in-process and
Raft-clustered modes, durable WAL + snapshots, streams, TTL, transactions,
GSI/LSI, handler-boundary validation, admission control, distributed-core
adoption across storage / streams / cluster / HTTP / metrics / WAL, and a
built-in operational dashboard. Targeted as a drop-in replacement for
`amazon/dynamodb-local` with a clusterable production path.

**Parity (honest):** 78% by op count, 96% by shadow-workload weight. See
[docs/parity-assessment-2026-05-06.md](docs/parity-assessment-2026-05-06.md).

See the full detail in the [v0.1.0 release notes](#010---2026-05-06) below.

### Added — Core Features

- CRUD: `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`
- Query & Scan: `KeyConditionExpression`, `FilterExpression`, `ProjectionExpression`,
  parallel scan, pagination with `LastEvaluatedKey`
- Batch: `BatchGetItem` (100/op), `BatchWriteItem` (25/op)
- Transactions: `TransactWriteItems` (atomic pre-flight condition check, best-effort
  apply), `TransactGetItems` (snapshot-isolated)
- Indexes: GSI (up to 20/table, `KEYS_ONLY`/`INCLUDE`/`ALL`), LSI
- Streams: `NEW_IMAGE`/`OLD_IMAGE`/`KEYS_ONLY`/`NEW_AND_OLD_IMAGES`;
  `GetShardIterator`/`GetRecords` with at-least-once consumer pattern
- TTL: `UpdateTimeToLive`/`DescribeTimeToLive`, background sweeper, `REMOVE` events
- Production Raft: `DistributedRaftNode`, `DynamoStateMachine`, `RaftClusterServer`,
  `RaftNetworkTransport`, K8s StatefulSet discovery
- Shadow-write parity infrastructure (`test/shadow/`): dual-endpoint interceptor,
  JSONL divergence reporter
- Built-in dashboard at `/dashboard`; metrics JSON at `/dashboard/metrics`;
  Grafana board at `ops/grafana-dashboard.json`

---

[Unreleased]: https://github.com/connorhoehn/managed-nosql-store/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/connorhoehn/managed-nosql-store/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/connorhoehn/managed-nosql-store/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/connorhoehn/managed-nosql-store/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/connorhoehn/managed-nosql-store/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/connorhoehn/managed-nosql-store/releases/tag/v0.1.0
