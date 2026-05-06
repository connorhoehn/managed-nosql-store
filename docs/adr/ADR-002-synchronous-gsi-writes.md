# ADR-002: Synchronous GSI Writes

**Status**: Accepted  
**Date**: 2026-05-06

## Context

DynamoDB GSI updates are eventually consistent — writes propagate to GSIs asynchronously, meaning queries on a GSI may lag behind the base table. This lag makes integration tests non-deterministic.

## Decision

GSI indexes are updated synchronously in the same `putItem` / `deleteItem` call. No background worker, no replication lag, always 0ms GSI lag.

## Consequences

**Benefits**:
- Tests can read from GSIs immediately after write — no `await`, no polling
- Simplifies consumer code (no need to handle stale GSI reads)
- GSI Lag metric is always 0ms (shown in dashboard)

**Trade-offs**:
- PutItem with 5 GSIs is ~5x more work per call vs base-table-only write. Benchmarks show 1.4M ops/sec still well exceeds dynamodb-local, so this is acceptable.
- Deviates from real DynamoDB behavior. Users should be aware GSI-eventual-consistency bugs won't surface in testing against managed-nosql-store.

## Alternatives Rejected

- **Async GSI worker**: Would require a background queue, mutex for consistency, and polling in tests. Adds complexity without benefit for the dev-tool use case.
- **Best-effort eventual**: Breaks the "zero test flakiness" guarantee.
