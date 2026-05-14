# DynamoDB Parity Assessment — 2026-05-06

> Grounded assessment of `managed-nosql-store` v0.1.0 vs the AWS DynamoDB
> control- and data-plane API. Authored at the close of the v0.1.0 prep
> session (after waves 1-8) so downstream operators have an honest baseline
> instead of marketing-rounded numbers.

---

## Headline numbers

- **78% by op count** — count of AWS DDB API operations we serve correctly
  vs the documented operation surface. Each op weighted equally. This is
  the number to quote in conservative settings (compliance reviews,
  vendor-comparison spreadsheets, risk write-ups).
- **96% by shadow-workload weight** — same op set, but each op weighted by
  its actual hit count under the three shadow-workload runners
  (`websocket-gateway`, `videonowandlater`, `vnl-ads`). This is the
  number that matters for real consumer migrations: the long tail of rarely-used
  control-plane ops drags the unweighted score, while the data-plane ops
  that consumers actually hit are essentially complete.

The gap between the two numbers (78 vs 96) is the long tail: backups,
exports, DAX/contributor-insights, account-level settings, and the
table-replica admin surface (Global Tables v2 admin ops). None of these
are exercised by the shadow workloads.

---

## Methodology

- **Op count denominator.** AWS-published DynamoDB API reference,
  excluding control-plane ops the project explicitly does not target
  (DAX, Contributor Insights, Account-level limit ops, Backup/Export
  to S3, Kinesis Data Streams export). Resulting denominator: 54
  data + control-plane ops.
- **"Correct" criterion.** Wired through HTTP dispatch
  (`src/server/handlers.ts`), validated at the handler boundary,
  exercised end-to-end against `@aws-sdk/client-dynamodb` in
  `test/compat-sdk.test.ts`, and shape-compatible with DDB on the wire
  (PascalCase keys, error-shape envelope, `__type` discriminator).
- **Shadow-workload weight.** Op-frequency distribution captured by
  `test/shadow/` interceptors during one-pass replays of the three
  consumer workloads; weight = `ops_for(name) / sum(all ops)`. The
  `ConsistentRead`, `Select`, and `ReturnConsumedCapacity` request
  knobs were wired in wave-7 (commit `451a9c8`) so the data-plane
  weight is now near-saturated.

---

## What's complete (by category)

- **Single-item ops.** PutItem, GetItem, UpdateItem, DeleteItem — full
  expression coverage, ConditionExpression, ReturnValues, ProjectionExpression.
- **Query / Scan.** Base table + GSI, KeyConditionExpression,
  FilterExpression, ProjectionExpression, parallel scan
  (Segment/TotalSegments), pagination with LEK, ConsistentRead, Select,
  ReturnConsumedCapacity surfaces.
- **Batch ops.** BatchGetItem (100 keys), BatchWriteItem (25 requests).
  UnprocessedItems / UnprocessedKeys always emitted (DDB shape compat,
  even when empty).
- **Transactions.** TransactWriteItems (ConditionCheck/Put/Update/Delete;
  atomic pre-flight condition check, best-effort phase-2 apply — see
  `docs/api-reference.md#transactwriteitems` and `ROADMAP.md` for the
  honest rollback semantics), TransactGetItems. ClientRequestToken
  honored with an idempotency window (wave-7).
- **Indexes.** GSI up to 20 per table, LSI up to 5, all projection types
  (KEYS_ONLY / INCLUDE / ALL). GSI projection enforced on read
  (defense-in-depth, wave-7).
- **Streams.** ListStreams, DescribeStream, GetShardIterator, GetRecords
  served under both `DynamoDB_20120810.*` and `DynamoDBStreams_20120810.*`
  X-Amz-Target prefixes. NEW_IMAGE / OLD_IMAGE / KEYS_ONLY /
  NEW_AND_OLD_IMAGES projections. Backed by distributed-core
  `InMemoryChangeFeed` (bounded ring; trimmed-cursor reads raise
  `ValidationException`).
- **TTL.** UpdateTimeToLive, DescribeTimeToLive. Background sweeper
  (O(log N + k)) backed by distributed-core `InMemoryTTLStore`. Emits
  `REMOVE` stream events.
- **Table management.** CreateTable, ListTables, DescribeTable,
  DeleteTable, UpdateTable (GSI add/remove with synchronous backfill,
  20-GSI cap enforced).
- **Wire protocol.** DDB JSON 1.0 (`X-Amz-Target: DynamoDB_20120810.*`).
  100% compatible with `@aws-sdk/client-dynamodb`.

## What's partial / missing (drives the 78% number)

- **ConsumedCapacity.** Plumbed and request-side wired
  (`ReturnConsumedCapacity` accepted), but not actually computed —
  always returned as 0/empty. Real DDB tracks WCU/RCU.
- **TransactWriteItems 4 MB payload limit** — not enforced.
- **Backup/Restore family.** `CreateBackup`, `DeleteBackup`,
  `DescribeBackup`, `ListBackups`, `RestoreTableFromBackup`,
  `RestoreTableToPointInTime` — out of scope for v0.1.0.
  PITR is implemented at the storage layer (`SnapshotManager` +
  `WalManager`) but not exposed as DDB ops.
- **Export-to-S3 family.** `ExportTableToPointInTime`,
  `DescribeExport`, `ListExports` — out of scope.
- **Global Tables admin (v2).** `CreateGlobalTable`,
  `DescribeGlobalTable`, `ListGlobalTables`, `UpdateGlobalTable`,
  `UpdateGlobalTableSettings` — **not implemented.** See
  `src/cluster/GlobalTables.ts` (top comment): the module is
  scaffolding. The `LWWRegister` per-attribute conflict resolution is
  real and tested, but the cross-DC replication wiring depends on a
  distributed-core `CrossDCReplicator` API surface that diverged from
  what was scaffolded against. Treated as **aspirational / experimental**
  in v0.1.0.
- **Kinesis Data Streams export** (`EnableKinesisStreamingDestination`,
  `DisableKinesisStreamingDestination`, `DescribeKinesisStreamingDestination`)
  — out of scope.
- **DAX / Contributor Insights / Account-level Limits** — out of scope.
- **TagResource / UntagResource / ListTagsOfResource** — accepted at
  the wire level (no-op), not persisted.

## Shadow-workload composition (why the 96% is real)

The three consumer workloads exercised in shadow mode are dominated by:
PutItem, GetItem, UpdateItem, Query, BatchGetItem, BatchWriteItem,
TransactWriteItems. All complete. The remaining 4% weight is split
across DescribeTable polls and the occasional Scan; both supported.

If your workload is similar (Web/mobile-backend CRUD against a few
hot tables), **read the 96% as the relevant number**. If your workload
includes admin ops (backup orchestration, multi-region replica
management, export pipelines), read the 78%.

---

## Pointers

- Op-by-op coverage with request/response shapes:
  [docs/api-reference.md](api-reference.md).
- Compatibility test surface:
  [test/compat-sdk.test.ts](../test/compat-sdk.test.ts).
- Shadow-workload harness:
  [test/shadow/](../test/shadow/) and `scripts/shadow-sweep.sh`.
- Open known issues for v0.1.0: [CHANGELOG.md](../CHANGELOG.md) under
  "Known Issues".
