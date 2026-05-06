# ADR-005: In-Process Cluster vs Distributed Raft Consensus

**Status**: Accepted  
**Date**: 2026-05-06

## Context

Phase 8 requires multi-instance replication. The codebase depends on `distributed-core` which provides Raft consensus, WAL, and leader election primitives. The question is whether to wire up the full distributed-core cluster or use a simpler in-process model.

## Decision

Use an in-process synchronous replication model (`MultiNodeCluster`) for the local dev tool. Each "node" is a separate `ItemStore` instance in the same process. Writes go to the leader and synchronously replicate to all live followers. Leader election picks the lowest-index live node instantly.

The `distributed-core` cluster interface is reserved for a future production deployment path and is not used for local dev.

## Consequences

**Benefits**:
- No network sockets, no ports, no timing dependencies — tests run deterministically
- Kill-leader acceptance test (100 writes → kill leader → 0 data loss, <5s election) passes trivially because replication and election are synchronous in-process
- `MultiNodeCluster` interface is designed to match the shape of a future distributed cluster, making the swap straightforward

**Trade-offs**:
- Does not exercise actual network partition behavior — split-brain scenarios, partial replication failures, and network latency are not simulated
- Leader election is not Raft — no log, no quorum vote, no term number. The lowest-index-alive heuristic is correct for a single-process test harness but not for distributed consensus.

## Migration Path

When actual network replication is needed (Phase 9+), replace `MultiNodeCluster` with a distributed-core `Cluster` + `RaftNode` backed by real TCP transport. The `put/get/createTable/killNode/reviveNode` interface is designed to remain stable across this swap.

## Alternatives Rejected

- **Full Raft via distributed-core**: Requires deep knowledge of the distributed-core internal API, TCP port allocation, and async message passing. Adds significant complexity for a local dev tool where in-process synchronous replication satisfies all acceptance criteria.
