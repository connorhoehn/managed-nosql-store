# Cluster

Two replication modes are supported (configured via `replication.mode`):

- **Raft (default)**: Strong consistency via Raft consensus. Writes go through
  `DistributedRaftNode` + `RaftClusterServer` + `DynamoStateMachine` (see
  `src/cluster/raft/`). The multi-group composition path is in
  `RaftIntegration.ts` (`RaftReplicationLayer`).

- **Quorum**: Eventual consistency via Dynamo-style quorum protocol. Writes fan
  out to N replicas via `QuorumReplicationLayer` (see `QuorumIntegration.ts`),
  wait for W acks, and queue failed writes to `HintedHandoffQueue` for replay
  on recovery.

Configuration is in `ReplicationConfig.ts`. Set `REPLICATION_MODE=quorum` or
construct with `{ mode: 'quorum' }` to enable the quorum path.

`GlobalTables.ts` exports `ItemLWWState` and `GlobalTableReplicator` as
programmatic primitives for operators wiring their own cross-DC transport
(HTTP, gRPC, WebSocket — the module does not ship one). There is **no DDB
admin wire surface** for Global Tables — the `CreateGlobalTable` /
`UpdateGlobalTable` / `DescribeGlobalTable` / `ListGlobalTables` operations
return `UnknownOperationException`. Global Tables admin v2 is out of scope
per ROADMAP.
