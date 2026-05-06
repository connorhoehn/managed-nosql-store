# ADR-001: In-Memory Map Storage

**Status**: Accepted  
**Date**: 2026-05-06

## Context

managed-nosql-store is a drop-in replacement for `amazon/dynamodb-local` targeting local development and integration testing. The primary requirements are DynamoDB API compatibility, fast test turnaround, and zero external dependencies.

## Decision

Use JavaScript `Map<string, Item>` as the storage layer, one map per table, keyed by a deterministic composite of hash+sort key values serialized to JSON.

## Consequences

**Benefits**:
- PutItem/GetItem at 1.4–2.5M ops/sec (10–25x faster than dynamodb-local)
- Zero disk I/O — no SQLite dependency, no setup
- Trivially portable across platforms
- Test isolation: each test instantiates a fresh `ItemStore`

**Trade-offs**:
- Data lost on process restart (acceptable for local dev; WAL phase planned for Phase 8)
- No range-indexed structures — Query requires linear scan through partition's items (1.3K queries/sec vs 10K for B-tree). Acceptable for test workloads.
- Memory bounded by heap (JVM equivalent: ~4GB default). Flagged in benchmark docs.

## Alternatives Rejected

- **SQLite**: Adds native dependency, complicates Docker image, slower for simple key lookups.
- **LevelDB/RocksDB**: Same concerns plus C++ binding compilation.
- **Persistent WAL**: Planned for Phase 8 as an optional add-on; not needed for the dev-tool use case.
