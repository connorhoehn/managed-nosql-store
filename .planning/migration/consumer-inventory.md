# DDB Consumer Inventory

> Task 1693. Matrix of every repo under ~/Projects that uses dynamodb-local or
> @aws-sdk/client-dynamodb, mapping each to the DDB features it uses.
> Produced 2026-05-06. Used to scope Phase 7 migration handoffs.

---

## Consumer Matrix

| Consumer | Files | Tables | GSIs | Streams | CondExpr | UpdateExpr | Transact | Batch |
|---|---|---|---|---|---|---|---|---|
| websocket-gateway | 23 | 14 | 3 | no | yes | yes | no | yes |
| videonowandlater | 15+ | ~10 (single-table) | 5 (GSI1-GSI5) | no | yes | yes | no | no |
| vnl-ads | ~10 | 1 (single-table) | 2 (GSI1, GSI2) | no | no | no | no | no |
| distributed-core | 7 | internal/mock | no | no | no | no | no | no |

---

## websocket-gateway

**Affected files:** 23+ (Tiltfile, docker-compose.local.yml, docker-compose.localstack.yml,
lambdas/outbox-relay, lambdas/crdt-snapshot, lambdas/activity-log, infra/, test/, frontend/)

**Tables (from infra/dynamodb-schemas.json):**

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
| pipeline-documents | (Phase 51 GSI on typeId) | | typeId GSI |

**DDB features used:**
- PutItem with `attribute_not_exists` ConditionExpression
- Query with KeyConditionExpression (= operator)
- BatchWriteCommand (up to 25+5 items, 25+25 pattern)
- UpdateItem with `attribute_not_exists(groupId)` guard
- GSI queries (IndexName: "followeeId-followerId-index", etc.)
- `@aws-sdk/lib-dynamodb` (DocumentClient marshalling)
- `@aws-sdk/dynamodb-codec`

**Does NOT use:** Streams, TransactWrite, TTL, parallel Scan, ProjectionExpression.

---

## videonowandlater

**Affected files:** 15+ (backend/src/repositories/*, infra/lib/stacks/*)

**Access pattern:** Single-table design. PK/SK with composite key prefixes.
Multiple GSIs named GSI1 through GSI5 on (GSI1PK/GSI1SK … GSI5PK/GSI5SK).

**Tables:** At least 1 large single-table + some purpose-built tables via CDK.

**DDB features used:**
- PutItem with `attribute_not_exists(PK)` / `attribute_not_exists(SK)` ConditionExpression
- Query with KeyConditionExpression: `PK = :pk`, `PK = :pk AND begins_with(SK, :prefix)`, `stageArn = :stageArn AND SK = :metadata`
- Query on GSI (IndexName: 'GSI4')
- UpdateItem with SET, ADD, REMOVE (e.g., `ADD storyViewCount :inc`, `REMOVE userId`, `SET #aiSummary = :aiSummary, #version = #version + :inc`)
- ConditionExpression: `userId = :uid`
- ExpressionAttributeNames for reserved words

**Does NOT use:** Streams, TransactWrite, BatchWrite, TTL, parallel Scan.

---

## vnl-ads

**Affected files:** ~10 (src/dynamo/*, src/dynamo/entities/*, test/*, docker-compose.yml)

**Access pattern:** `electrodb` library wrapping DDB. Single-table design with
entity-type prefixed keys. Two GSIs (GSI1PK/GSI1SK, GSI2PK/GSI2SK).

**Entity types:** advertiser, campaign, creative, assignment, product,
creator-agreement, session + analytics events.

**Tables:** 1 single-table with GSI1 and GSI2.

**DDB features used:**
- PutItem / GetItem / UpdateItem via electrodb
- Query on base table and GSI1/GSI2
- GSI key patterns: status/type/entity list queries

**Does NOT use:** Streams, TransactWrite, BatchWrite, TTL, parallel Scan,
ConditionExpression (directly; electrodb may generate some internally).

---

## distributed-core

**Affected files:** 7 internal files (testing/mocking infrastructure only).

Not a migration target — uses DDB as an internal test fixture, not a
production dependency.

---

## Migration Priority for Phase 7

1. **websocket-gateway** — highest impact (23 files, 14 tables, 3 GSIs, lambdas),
   but also most complete feature coverage needed. Prioritized in task 1725.
2. **videonowandlater** — 15+ files, complex single-table with 5 GSIs.
   Requires GSI phase (Phase 2) complete before handoff. Task 1726.
3. **vnl-ads** — simplest (electrodb abstraction, 2 GSIs). Task 1727.
4. **distributed-core** — internal mock only; migrate test harness to point
   at managed-nosql-store Docker image.

---

## Feature Gate for Migration Readiness

A consumer can migrate once:

| Consumer | Minimum phase |
|---|---|
| websocket-gateway | Phase 5 (DDB wire compat) |
| videonowandlater | Phase 5 + Phase 2 (GSI Query) |
| vnl-ads | Phase 5 + Phase 2 (GSI Query) |
