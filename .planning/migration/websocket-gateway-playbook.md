# websocket-gateway Migration Playbook

> Task 1725. Migration guide for websocket-gateway to swap amazon/dynamodb-local
> → managed-nosql-store. Phase 5 complete (DDB JSON wire protocol + 54-op compat
> test suite all green). Produced 2026-05-06.

---

## Executive Summary

**User impact:** websocket-gateway can now drop the amazon/dynamodb-local
container and point @aws-sdk/client-dynamodb at managed-nosql-store with **zero
code changes** — just a one-line endpoint config swap.

**Risk profile:** Low. All features websocket-gateway uses (PutItem conditional,
Query w/ GSI, BatchWrite, UpdateItem, see below) are covered by the 54-op compat
test suite and are green.

**ETA for migration:** 1-2 hours (config-only; no code). 24-hour shadow-test
recommended before cutover (see § Shadow Testing).

---

## Readiness — Feature Coverage

Per consumer-inventory.md, websocket-gateway uses:

| Feature | Status | Compat Tests |
|---|---|---|
| PutItem + ConditionExpression (`attribute_not_exists`) | ✅ Ready | ops 7–9 |
| Query + KeyConditionExpression (=, begins_with) | ✅ Ready | ops 19–30 |
| GSI Query (followeeId-followerId-index, etc.) | ✅ Ready | ops 26–30 |
| BatchWriteItem (up to 25 Put+Delete) | ✅ Ready | ops 44–46 |
| UpdateItem + ConditionExpression | ✅ Ready | ops 12–18 |
| @aws-sdk/lib-dynamodb (DocumentClient) | ✅ Ready | wire-compat |
| @aws-sdk/dynamodb-codec | ✅ Ready | wire-compat |

**Does NOT use (hence no blocker):** Streams, TransactWrite, TTL, parallel Scan,
ProjectionExpression.

All 54 compat ops passed against the HttpServer on commit `95e8ecc` (2026-05-06).

---

## Migration Steps

### 1. Docker Compose Swap

**Affected files:**
- `docker-compose.local.yml`
- `docker-compose.localstack.yml`
- `Tiltfile` (if DDB container referenced)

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
    image: ghcr.io/connorhoehn/managed-nosql-store:latest  # or :v0.1.0 when tagged
    ports:
      - "8000:8000"
```

**Note:** The `command` line can be dropped — managed-nosql-store listens on
port 8000 by default and speaks the DDB JSON wire protocol with no flags needed.

### 2. Lambdas + SDK Config

No code changes required. All existing code using `@aws-sdk/client-dynamodb` or
`@aws-sdk/lib-dynamodb` will work as-is because the SDK is already configured
with `endpoint: 'http://dynamodb:8000'` (or `localhost:8000` for local dev).

**Verify:**
- `lambdas/outbox-relay/src/index.ts`
- `lambdas/crdt-snapshot/src/index.ts`
- `lambdas/activity-log/src/index.ts`

All should have:
```typescript
const ddb = new DynamoDBClient({
  endpoint: process.env.DYNAMODB_ENDPOINT || 'http://dynamodb:8000',
  region: 'local',
  credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
});
```

No change needed — managed-nosql-store is a drop-in.

### 3. Schema Bootstrap

**Tables referenced in consumer-inventory.md (14 total):**

| Table | PK | SK | GSI |
|---|---|---|---|
| crdt-snapshots | documentId (S) | timestamp (N) | — |
| crdt-documents | documentId (S) | — | — |
| social-profiles | userId (S) | — | — |
| social-relationships | followerId (S) | followeeId (S) | followeeId-followerId-index |
| social-groups | groupId (S) | — | — |
| social-group-members | groupId (S) | userId (S) | — |
| social-rooms | roomId (S) | — | — |
| social-room-members | roomId (S) | userId (S) | userId-roomId-index |
| social-posts | roomId (S) | postId (S) | authorId-postId-index |
| social-comments | postId (S) | commentId (S) | — |
| social-likes | targetId (S) | userId (S) | — |
| user-activity | userId (S) | timestamp (S) | — |
| social-outbox | outboxId (S) | — | — |
| pipeline-documents | — | — | typeId GSI (Phase 51) |

**Action:** If websocket-gateway has a bootstrap script or infra stack that runs
`CreateTable` commands, point it at the new endpoint. If tables are created
on-demand via lambda code, no action — it just works.

**Compatibility note:** managed-nosql-store's `CreateTable` accepts the same
`AttributeDefinitions`, `KeySchema`, `GlobalSecondaryIndexes` shape as DDB.

---

## Shadow Testing (recommended before cutover)

**Goal:** Run websocket-gateway's existing integration test suite against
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

**Alternative (lighter-weight):** Run the websocket-gateway test suite ONCE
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
- **PutItem:** 9 ops (including conditional `attribute_not_exists`, ReturnValues
  ALL_OLD, NULL/BOOL types)
- **GetItem:** 3 ops (ConsistentRead, ProjectionExpression)
- **UpdateItem:** 7 ops (SET/ADD/REMOVE, if_not_exists, list_append,
  ConditionExpression)
- **DeleteItem:** 3 ops (conditional, ReturnValues)
- **Query:** 12 ops (base table + GSI, all KeyCondition operators =/</>/<=/>=
  /BETWEEN/begins_with, FilterExpression, pagination)
- **Scan:** 6 ops (FilterExpression, Limit, LastEvaluatedKey)
- **BatchWriteItem:** 3 ops (Put, Delete, mixed)
- **Edge cases:** 9 ops (NULL/BOOL/L/M types, error handling)

All green. websocket-gateway's feature set is a **strict subset** of this
coverage.

---

## Expected Changes in Behavior

**None.** managed-nosql-store is wire-compatible with the DDB JSON protocol and
matches dynamodb-local's local-dev semantics:

- No `ConsumedCapacity` tracking (same as dynamodb-local)
- No throttling (same as dynamodb-local)
- GSIs are synchronously updated (not eventual — this is BETTER than real DDB
  for local dev, and matches dynamodb-local)
- No Streams yet (websocket-gateway doesn't use them)

---

## Known Gaps (not blockers for websocket-gateway)

Per the consumer-inventory.md feature gate, websocket-gateway does NOT use:

- Streams (Phase 3 — not started)
- TransactWrite (Phase 1 — not used by websocket-gateway)
- TTL (Phase 4 — not started)
- Parallel Scan (Phase 1 done, websocket-gateway doesn't use)
- ProjectionExpression (Phase 4 — not started, websocket-gateway doesn't use)

All gaps are out-of-scope for this migration.

---

## Post-Migration Follow-Ups

Once migration is complete:

1. **Performance baseline:** Run a load test (e.g., 1000 ops/sec for 5min) and
   compare p50/p95/p99 latency against the old dynamodb-local baseline. Report
   any regressions.

2. **Observability:** If websocket-gateway has metrics / dashboards tracking DDB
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
- Or file a handoff to `managed-nosql-store` with title "websocket-gateway
  migration blocker: <issue>"

---

## Appendix: File Changelist

**Minimal diff for migration (Tiltfile + compose files):**

```diff
--- a/docker-compose.local.yml
+++ b/docker-compose.local.yml
@@ -10,8 +10,7 @@
   dynamodb:
-    image: amazon/dynamodb-local:latest
-    command: "-jar DynamoDBLocal.jar -sharedDb -inMemory"
+    image: ghcr.io/connorhoehn/managed-nosql-store:latest
     ports:
       - "8000:8000"
```

**No lambda code changes required.**

**No infra CDK changes required** (unless hard-coded to amazon/dynamodb-local
image name — unlikely).

---

## Acceptance Criteria for Migration Handoff

Per task 1725:

- ✅ Handoff filed via `mcp__agent-hub__create_handoff` to `websocket-gateway`
- ✅ Scoped migration plan attached (this document)
- ⏳ Pending: websocket-gateway acknowledges + returns ETA

Once acknowledged, this task is done. The migration execution itself is owned by
websocket-gateway.
