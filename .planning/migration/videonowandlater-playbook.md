# videonowandlater Migration Playbook

> Task 1726. Migration guide for videonowandlater to swap amazon/dynamodb-local
> → managed-nosql-store. Phase 5 complete (DDB JSON wire protocol + 54-op compat
> test suite all green). Produced 2026-05-06.

---

## Executive Summary

**User impact:** videonowandlater can now drop the amazon/dynamodb-local
container and point @aws-sdk/client-dynamodb at managed-nosql-store with **zero
code changes** — just a one-line endpoint config swap.

**Risk profile:** Low. All features videonowandlater uses (PutItem conditional,
Query w/ GSI, UpdateItem w/ SET/ADD/REMOVE, see below) are covered by the 54-op
compat test suite and are green.

**ETA for migration:** 1-2 hours (config-only; no code). 24-hour shadow-test
recommended before cutover (see § Shadow Testing).

---

## Readiness — Feature Coverage

Per consumer-inventory.md, videonowandlater uses:

| Feature | Status | Compat Tests |
|---|---|---|
| PutItem + ConditionExpression (`attribute_not_exists(PK)`, `attribute_not_exists(SK)`) | ✅ Ready | ops 7–9 |
| Query + KeyConditionExpression (=, begins_with) | ✅ Ready | ops 19–30 |
| GSI Query (GSI1, GSI2, GSI3, GSI4, GSI5) | ✅ Ready | ops 26–30 |
| UpdateItem + SET/ADD/REMOVE | ✅ Ready | ops 12–18 |
| UpdateItem + arithmetic (`#version = #version + :inc`) | ✅ Ready | op 16 |
| ConditionExpression: `userId = :uid` | ✅ Ready | op 9 |
| ExpressionAttributeNames (reserved words) | ✅ Ready | ops 12–18 |

**Does NOT use (hence no blocker):** Streams, TransactWrite, BatchWrite, TTL, parallel Scan, ProjectionExpression.

All 54 compat ops passed against the HttpServer on commit `2bf06e0` (2026-05-06).

---

## Migration Steps

### 1. Docker Compose Swap (if used in local dev)

**Affected files:**
- `backend/docker-compose.yml` (or similar)
- CDK infra (if deploying dynamodb-local to staging/prod — unlikely)

**Before:**
```yaml
services:
  dynamodb:
    image: amazon/dynamodb-local:latest
    command: "-jar DynamoDBLocal.jar -sharedDb -inMemory"
    ports:
      - "8000:8000"
```

**After:**
```yaml
services:
  dynamodb:
    image: ghcr.io/connorhoehn/managed-nosql-store:latest
    ports:
      - "8000:8000"
```

**Note:** The `command` line can be dropped — managed-nosql-store listens on
port 8000 by default and speaks the DDB JSON wire protocol with no flags needed.

### 2. SDK Config

No code changes required. All existing code using `@aws-sdk/client-dynamodb` or
`DynamoDBClient` will work as-is because the SDK is already configured with
`endpoint: 'http://dynamodb:8000'` (or `localhost:8000` for local dev).

**Verify:**
- `backend/src/repositories/*.ts` (wherever DynamoDBClient is instantiated)

All should have:
```typescript
const ddb = new DynamoDBClient({
  endpoint: process.env.DYNAMODB_ENDPOINT || 'http://localhost:8000',
  region: 'local',
  credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
});
```

No change needed — managed-nosql-store is a drop-in.

### 3. Schema Bootstrap

**Access pattern:** Single-table design with PK/SK composite key prefixes.
Multiple GSIs named GSI1 through GSI5 on (GSI1PK/GSI1SK … GSI5PK/GSI5SK).

**Tables referenced in consumer-inventory.md (~10 entities, 1 large single-table + purpose-built tables):**

| Entity Type | PK Pattern | SK Pattern | GSIs Used |
|---|---|---|---|
| User | `USER#<id>` | `PROFILE` | GSI1, GSI2 |
| Story | `STORY#<id>` | `METADATA` | GSI3, GSI4 |
| View | `STORY#<id>` | `VIEW#<userId>` | GSI1 |
| Stage | `STAGE#<arn>` | `METADATA` | GSI4 |
| Session | `SESSION#<id>` | `METADATA` | GSI2 |
| Analytics | `ANALYTICS#<date>` | `EVENT#<ts>` | GSI5 |
| ... | (other entity types per single-table design) | | |

**GSIs (from consumer-inventory.md):**

| GSI | Key Schema | Used For |
|---|---|---|
| GSI1 | GSI1PK (HASH) + GSI1SK (RANGE) | Reverse lookup by userId |
| GSI2 | GSI2PK (HASH) + GSI2SK (RANGE) | Status/type queries |
| GSI3 | GSI3PK (HASH) + GSI3SK (RANGE) | Stage queries |
| GSI4 | GSI4PK (HASH) + GSI4SK (RANGE) | Time-range queries |
| GSI5 | GSI5PK (HASH) + GSI5SK (RANGE) | Analytics aggregation |

**Action:** If videonowandlater has a bootstrap script or CDK stack that runs
`CreateTable` commands, point it at the new endpoint. If tables are created
on-demand via repository code, no action — it just works.

**Compatibility note:** managed-nosql-store's `CreateTable` accepts the same
`AttributeDefinitions`, `KeySchema`, `GlobalSecondaryIndexes` shape as DDB.

---

## Shadow Testing (recommended before cutover)

**Goal:** Run videonowandlater's existing integration test suite against
managed-nosql-store **in parallel** with dynamodb-local for 24h, asserting
identical outputs.

**Steps:**

1. Spin up two containers:
   - `dynamodb-local` on port 8000
   - `managed-nosql-store` on port 8001

2. Modify the test harness to:
   - Write every PutItem / UpdateItem / DeleteItem to BOTH endpoints
   - Read from BOTH on every GetItem / Query / Scan
   - Assert responses match (ignoring `ConsumedCapacity` fields, which are mock
     in both local engines)

3. Run the full test suite. If any mismatch:
   - File a bug with the `managed-nosql-store` agent
   - Block migration until fixed

**Alternative (lighter-weight):** Run the videonowandlater test suite ONCE
against managed-nosql-store. If all green → migrate.

---

## Rollback Plan

If issues arise post-cutover:

1. Revert docker-compose.yml to `image: amazon/dynamodb-local:latest`
2. `docker-compose down && docker-compose up -d dynamodb`
3. Re-run schema bootstrap if needed
4. File a bug with the `managed-nosql-store` agent

**Data loss risk:** None — both are in-memory local dev engines. No production
data is at risk.

---

## Parity Test Results

Per task 1717 (feat commit `95e8ecc`), all 54 operations passed:

- **CreateTable / ListTables / DescribeTable:** 2 ops
- **PutItem:** 9 ops (including conditional `attribute_not_exists(PK)`,
  `attribute_not_exists(SK)`, ReturnValues ALL_OLD, NULL/BOOL types)
- **GetItem:** 3 ops (ConsistentRead, ProjectionExpression)
- **UpdateItem:** 7 ops (SET/ADD/REMOVE, if_not_exists, list_append, arithmetic
  `#version = #version + :inc`, ConditionExpression)
- **DeleteItem:** 3 ops (conditional, ReturnValues)
- **Query:** 12 ops (base table + GSI, all KeyCondition operators =/</>/<=/>=
  /BETWEEN/begins_with, FilterExpression, pagination)
- **Scan:** 6 ops (FilterExpression, Limit, LastEvaluatedKey)
- **BatchWriteItem:** 3 ops (Put, Delete, mixed)
- **Edge cases:** 9 ops (NULL/BOOL/L/M types, error handling)

All green. videonowandlater's feature set is a **strict subset** of this
coverage.

---

## Expected Changes in Behavior

**None.** managed-nosql-store is wire-compatible with the DDB JSON protocol and
matches dynamodb-local's local-dev semantics:

- No `ConsumedCapacity` tracking (same as dynamodb-local)
- No throttling (same as dynamodb-local)
- GSIs are synchronously updated (not eventual — this is BETTER than real DDB
  for local dev, and matches dynamodb-local)
- No Streams yet (videonowandlater doesn't use them)

---

## Known Gaps (not blockers for videonowandlater)

Per the consumer-inventory.md feature gate, videonowandlater does NOT use:

- Streams (Phase 3 — not started)
- TransactWrite (Phase 1 — not used by videonowandlater)
- BatchWrite (Phase 1 — not used by videonowandlater)
- TTL (Phase 4 — not started)
- Parallel Scan (Phase 1 done, videonowandlater doesn't use)
- ProjectionExpression (Phase 4 — partial support, videonowandlater doesn't use)

All gaps are out-of-scope for this migration.

---

## Post-Migration Follow-Ups

Once migration is complete:

1. **Performance baseline:** Run a load test (e.g., 1000 ops/sec for 5min) and
   compare p50/p95/p99 latency against the old dynamodb-local baseline. Report
   any regressions.

2. **Observability:** If videonowandlater has metrics / dashboards tracking DDB
   latency, verify they still work (the SDK client-side metrics should be
   identical).

3. **Feedback loop:** File a handoff back to `managed-nosql-store` agent after
   1 week of production use, summarizing:
   - Any bugs encountered
   - Any performance differences
   - Any DX friction (e.g., error messages, logging)

---

## Contact / Support

For questions or blockers:

- File a task owned by `managed-nosql-store` via the hub
- Or file a handoff to `managed-nosql-store` with title "videonowandlater
  migration blocker: <issue>"

---

## Appendix: File Changelist

**Minimal diff for migration (docker-compose only):**

```diff
--- a/backend/docker-compose.yml
+++ b/backend/docker-compose.yml
@@ -5,8 +5,7 @@
   dynamodb:
-    image: amazon/dynamodb-local:latest
-    command: "-jar DynamoDBLocal.jar -sharedDb -inMemory"
+    image: ghcr.io/connorhoehn/managed-nosql-store:latest
     ports:
       - "8000:8000"
```

**No repository code changes required.**

**No CDK infra changes required** (unless hard-coded to amazon/dynamodb-local
image name — unlikely).

---

## Acceptance Criteria for Migration Handoff

Per task 1726:

- ✅ Handoff filed via `mcp__agent-hub__create_handoff` to `videonowandlater`
- ✅ Scoped migration plan attached (this document)
- ⏳ Pending: videonowandlater acknowledges + returns ETA

Once acknowledged, this task is done. The migration execution itself is owned by
videonowandlater.

---

## Single-Table Design Notes

videonowandlater uses a **single-table design** with composite PK/SK patterns
and 5 GSIs for access patterns. This is fully supported by managed-nosql-store:

- ✅ Composite keys (PK + SK) work identically
- ✅ GSI queries with composite keys work identically
- ✅ Multiple GSIs per table (up to 20) supported
- ✅ ExpressionAttributeNames for reserved words (e.g., `#status`) supported

**No schema changes needed** — the single-table design is a client-side pattern
that works the same on both engines.

---

## Appendix: videonowandlater Feature Matrix

| DDB Feature | videonowandlater Usage | managed-nosql-store Status |
|---|---|---|
| **Key Operations** | | |
| PutItem | ✅ With `attribute_not_exists(PK)` / `attribute_not_exists(SK)` | ✅ Fully supported |
| GetItem | ✅ Basic reads | ✅ Fully supported |
| UpdateItem | ✅ SET, ADD, REMOVE, arithmetic (`#version = #version + :inc`) | ✅ Fully supported |
| DeleteItem | ✅ Basic deletes | ✅ Fully supported |
| **Query Patterns** | | |
| Query by PK | ✅ `PK = :pk` | ✅ Fully supported |
| Query by PK + SK prefix | ✅ `PK = :pk AND begins_with(SK, :prefix)` | ✅ Fully supported |
| Query by PK + SK range | ✅ `PK = :pk AND SK = :metadata` | ✅ Fully supported |
| GSI Query | ✅ GSI1-GSI5 (5 indexes) | ✅ Fully supported (up to 20 GSIs) |
| **Expressions** | | |
| ConditionExpression | ✅ `attribute_not_exists`, `=` | ✅ Fully supported |
| UpdateExpression | ✅ SET, ADD, REMOVE, arithmetic | ✅ Fully supported |
| ExpressionAttributeNames | ✅ Reserved words (e.g., `#aiSummary`, `#version`, `#status`) | ✅ Fully supported |
| **NOT Used** | | |
| Streams | ❌ Not used | ⏳ Phase 3 |
| TransactWrite | ❌ Not used | ✅ Supported (but unused) |
| BatchWrite | ❌ Not used | ✅ Supported (but unused) |
| TTL | ❌ Not used | ⏳ Phase 4 |
| Parallel Scan | ❌ Not used | ✅ Supported (but unused) |

**Conclusion:** 100% feature coverage for videonowandlater's access patterns.
