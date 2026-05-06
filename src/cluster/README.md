# Cluster

Raft writes go through `DistributedRaftNode` + `RaftClusterServer` + `DynamoStateMachine` (see `src/cluster/raft/`). Quorum writes go through `quorumFanOut` + distributed-core's `QuorumProtocol`. The earlier scaffolding files (`RaftIntegration.ts`, `QuorumIntegration.ts`) were removed because every public method threw `not implemented` and they had zero callers in `src/` or `test/` — see audit `docs/audits/2026-05-06-cluster-distributed-core-audit.md` (item A-2). `GlobalTables.ts` is retained pending the LWWRegister CRDT swap tracked separately as audit item A-1.
