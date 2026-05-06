# Agent Onboarding Audit — managed-nosql-store

> Date: 2026-05-06
> Agent: managed-nosql-store
> Task: hub#1689 — kickoff audit

---

## Repository State

| Property | Value |
|---|---|
| Commits | 3 (bootstrap, CONSTITUTION.md, .claude/settings.json) |
| Source files | `src/.gitkeep`, `test/.gitkeep` — no code yet |
| Planning docs | None pre-existing — created by this audit |
| Test suite | No tests exist yet — nothing to run |

---

## Planning Docs Produced by This Audit

All created under `.planning/`:

| File | Task |
|---|---|
| `.planning/foundation/distributed-core-map.md` | hub#1691 |
| `.planning/design/ddb-compliance-target.md` | hub#1692 |
| `.planning/migration/consumer-inventory.md` | hub#1693 |
| `.planning/design/unique-design.md` | hub#1694 |

---

## Proposed Current Phase

**Phase 0 → Phase 1 transition.**

All Phase-0 design/audit tasks (1689-1694) are being completed in this session.
The immediate next step is **Phase 1: MVP CRUD API** — implement the core item
operations (PutItem, GetItem, UpdateItem, DeleteItem, Query, Scan) against
a distributed-core `KVStore` backend.

---

## Phase North-Star

> At the end of Phase 1, a Node.js program using `@aws-sdk/client-dynamodb`
> can point `endpoint` at managed-nosql-store and successfully run PutItem,
> GetItem, UpdateItem, DeleteItem, Query, Scan on a single table —
> without code changes beyond the endpoint URL.

---

## Ranked Self-Driven Backlog (for constitution refresh)

Ordered by value-to-unblock-ratio. Each item is independently claimable.

| Rank | Title | Est. LOC | Blocks |
|---|---|---|---|
| 1 | Project scaffold: package.json, TypeScript config, test runner (Vitest) | ~50 | Everything |
| 2 | DDB JSON type system (S/N/B/SS/NS/BS/M/L/NULL/BOOL) + marshal/unmarshal | ~120 | Phase 1 |
| 3 | ConditionExpression parser + evaluator (MVP operators) | ~150 | PutItem, DeleteItem |
| 4 | PutItem (full attribute write + ConditionExpression + ReturnValues) | ~150 | Phase 1 |
| 5 | GetItem (ConsistentRead + ProjectionExpression stub) | ~80 | Phase 1 |
| 6 | UpdateItem (SET/REMOVE/ADD/DELETE + ConditionExpression) | ~150 | Phase 1 |
| 7 | DeleteItem (ConditionExpression + ReturnValues) | ~60 | Phase 1 |
| 8 | Query (KeyConditionExpression + FilterExpression + pagination) | ~150 | Phase 1 |
| 9 | Scan (FilterExpression + parallel segments + pagination) | ~100 | Phase 1 |
| 10 | HTTP endpoint: X-Amz-Target routing skeleton (no auth) | ~100 | Phase 5 |

---

## Consumer Summary

| Consumer | DDB tables | GSIs | Readiness gate |
|---|---|---|---|
| websocket-gateway | 14 | 3 | Phase 5 complete |
| videonowandlater | ~10 (single-table) | 5 | Phase 5 + Phase 2 GSI |
| vnl-ads | 1 (single-table) | 2 | Phase 5 + Phase 2 GSI |
| distributed-core | internal mock | 0 | Phase 5 |

---

## Test Suite Baseline

No test files exist. `test/.gitkeep` is a placeholder. No reds to report.
Follow-up: task 1719 (E2E harness) and task 1717 (compat tests) cover this.

---

## Risks Identified

1. **No project scaffold** — `src/.gitkeep` means we can't run anything yet.
   First self-driven task should be package.json + tsconfig + Vitest setup.
2. **distributed-core consumed as a local path** — The README says "layered on
   distributed-core" but no `package.json` exists yet to declare the dependency.
   Need to decide: npm published package or local workspace. Given the project
   linkage rules (git-published artifacts only, no filesystem coupling), we must
   publish distributed-core to npm or use a git dependency.
   → Raise a blocker on the scaffold task if distributed-core is not npm-published.
3. **GSI task (1703/1704) requires Phase 1 complete** — don't claim GSI tasks
   until all Phase 1 CRUD tasks are done and tested.

---

## Constitution Refresh Recommendation

Send as handoff to orchestrator. Constitution `## Current phase` should read:

```
## Current phase

**Phase 1 — MVP CRUD API**

North-star: any Node.js program using @aws-sdk/client-dynamodb can point
endpoint at managed-nosql-store and run PutItem/GetItem/UpdateItem/DeleteItem/
Query/Scan on a single table with no code changes beyond the endpoint URL.

Self-driven work is enabled. Claim Phase 1 tasks from the dispatched queue
first; use the self-driven backlog above when the queue is empty.
```
