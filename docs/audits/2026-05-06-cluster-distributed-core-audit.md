# Cluster Layer — distributed-core Adoption Audit

> Date: 2026-05-06
> Branch: `parallel/audit-cluster`
> Scope: read-only audit of `src/cluster/**` against `distributed-core@0.14.2`
> (`node_modules/distributed-core/dist/index.d.ts`).

---

## Summary

| Bucket                          | Count |
| ------------------------------- | ----- |
| Adopt (drop-in / near drop-in)  | 3     |
| Adopt with adapter              | 3     |
| Signal upstream                 | 3     |
| Keep bespoke                    | 4     |

Top three adoption wins: **CRDT swap** (A-1), **delete dead stubs** (A-2),
and a paired **TLS upstream signal** (S-1) that unblocks security audit C-2.

---

## (Adopt) — drop-in or near drop-in

### A-1 — Replace bespoke `LWWRegister` with `distributed-core/crdt` ★

- **Ours.** `src/cluster/GlobalTables.ts:30-69` (`LWWRegister<T>`) and
  `:74-116` (`ItemLWWState`, per-attribute composition).
- **Upstream.** `dist/crdt/LWWRegister.d.ts:25-62` — same
  `(ts, nodeId)` tie-break (we re-implemented it at lines 51-58), plus
  versioned wire encode/decode (`SerializationEnvelope`), implements
  `Crdt<S, V>` so `MerkleSyncer` / `CrossDCReplicator` ingest uniformly,
  and ships paired `MVRegister` for cases where we'd lose a concurrent
  write silently. Re-exported at `dist/index.d.ts:217`.
- **Effort.** **S** — pure delete + import swap. `ItemLWWState` becomes
  a thin `Map<string, LWWRegister<AttributeValue>>` whose `merge` calls
  `register.merge(remote.state())`.
- **Risk.** Negligible. One caveat is the `bigint` vs `number` timestamp
  type — see S-2.

### A-2 — Delete `RaftIntegration.ts` and `QuorumIntegration.ts` entirely

- **Where.** `src/cluster/RaftIntegration.ts:1-202` (every public method
  throws `not implemented`); `src/cluster/QuorumIntegration.ts:1-95` (same).
- **Why delete (not revive).**
  1. **Zero callers.** `grep -r 'RaftBackedStore\|QuorumBackedStore\|DynamoDBStateMachine'`
     returns only the file itself — no `src/`, no `test/` consumer.
     `src/cluster/raft/DynamoStateMachine.ts:139` is the *real* state
     machine (different class) used by `DistributedRaftNode`.
  2. **The replacement already exists.** `RaftBackedStore` is what
     `ClusterManager.ts:72-211` already wraps via `DistributedRaftNode`.
     For quorum writes, the right move when needed is `Cluster.create({
     registry: { type: 'raft' }})` + `quorumFanOut`
     (`dist/cluster/quorum/index.d.ts:19`), not to revive a 2025 sketch
     against a drifted `MultiRaftCoordinator` API.
  3. **Drift cost.** Reviving means re-learning today's wiring twice —
     once to compile-check the shell, once when we actually need it.
  4. **Scaffolding-as-documentation is misleading.** A grep returns a
     file that looks live and isn't.
- **Effort.** **S** — `git rm` two files. Neither is re-exported from
  `src/index.ts`. Add a one-line pointer in `src/cluster/README.md`:
  *"Raft writes: `DistributedRaftNode`. Quorum writes: see
  `distributed-core` `quorumFanOut`."*

### A-3 — Drop `PartitionRouter`'s `RequestCoordinator` for upstream's

- **Ours.** `src/cluster/PartitionRouter.ts:126-169` — 40-line class
  wrapping `isLocal()` + a hand-written `fetch()` forwarder
  (`:157-167`) with bare `Error: Forward failed: ...` on non-2xx.
- **Upstream.** `dist/cluster/coordinator/RequestCoordinator.d.ts:25-56`
  — generic `RequestCoordinator<TReq, TResp>` with `resolvePartition`,
  pluggable `FanOut`, abortable timeouts, and metrics under `coordinator.*`.
  The forwarder duplicates `dist/routing/HttpForwardingTransport.d.ts`
  which gives us `ForwardingTimeoutError` / `MisdirectedError`.
- **Effort.** **M** — needs a `Partition<unknown>` shape from
  `PartitionRouter.getNodeForKey()` and a `FanOut` that calls
  `HttpForwardingTransport.forward()`. Keep the *placement* facade
  (PartitionRouter `:52-121`); retire only the *coordination* class.

---

## (Adopt with adapter) — close fit, needs glue

### B-1 — Demote `MultiNodeCluster` to a test fixture; prod path is `DistributedRaftNode`

- **Ours.** `src/cluster/MultiNodeCluster.ts:55-223` — synchronous,
  in-process N-replica cluster. `electLeader()` (`:209-216`) is
  "first live index wins"; `killNode`/`reviveNode` (`:173-196`)
  resync via `leader.store.scan()`.
- **Upstream.** `Cluster.createSingleNode` (`dist/cluster/Cluster.d.ts:305-313`)
  + `registry: { type: 'raft', raftConfig }` (`:159-160`) — the same
  path `DistributedRaftNode` uses with `useInMemoryTransport: true`.
- **Why adapter, not drop-in.** `MultiNodeCluster` is tied to
  `AntiEntropySweeper`'s `ReplicaNode[]` shape (`:28-33`, consumed at
  `AntiEntropySweeper.ts:46`) and the test surface
  (`test/cluster-failover.test.ts:6-26`) calls `killNode`,
  `reviveNode`, `lastElectionMs` — semantics that don't map cleanly to
  Raft's election model. Rename to `InProcessReplicaCluster` and call
  it what it is: a fast in-process fixture for failover-style tests.
- **Effort.** **L** — touches `MultiNodeCluster.ts`, `AntiEntropySweeper.ts`,
  and the cluster test files. Acceptance gate: a new integration test
  that boots three `DistributedRaftNode`s in-process and runs the
  current `cluster-failover.test.ts` workload.

### B-2 — Wire real `CrossDCReplicator` in `GlobalTables.start()`

- **Ours.** `src/cluster/GlobalTables.ts:145-152` — `start()` throws
  `not implemented`. The HLC clock (`:142`) and per-attribute LWW
  state (covered by A-1) are already correct.
- **Upstream.** `dist/cluster/replication/CrossDCReplicator.d.ts:49-119`
  takes `sourceFeeds: ChangeFeed<K,V>[]` (we already produce these via
  `src/streams/StreamManager.ts:67` using `InMemoryChangeFeed` from
  distributed-core), a `cursorStore` (`InMemoryCrossDCCursorStore`
  ships in the same module), and an `apply(remote, mutation)` callback.
- **Effort.** **M** — the inputs already exist; new code is the
  per-region `apply` (HTTP POST to remote ingestion) and a durable
  `CrossDCCursorStore` impl backed by our WAL.

### B-3 — Collapse `RaftNetworkTransport` once S-1 lands

- **Ours.** `src/cluster/raft/RaftNetworkTransport.ts:59-67`
  (`buildTcpTransportConfig`); inline use at
  `DistributedRaftNode.ts:107-117`.
- **Why adapter.** `Cluster.create({ transport: { type: 'tcp' }})`
  *almost* covers this — the only gap is TLS plumbing (S-1). Once
  upstream exposes `tls?:` on `ClusterTransportConfig`, this helper is
  a 4-line wrapper around a literal and should be deleted along with
  `buildK8sTransportConfig` (`:112-135`, which re-implements service-DNS
  resolution any operator already does in helm/kustomize).
- **Effort.** **S** post-S-1. Until then mark `@deprecated`.

---

## (Signal upstream) — file an issue

### S-1 — `ClusterTransportConfig` has no `tls?:` field ★ (security audit C-2)

- **Gap.** `dist/cluster/Cluster.d.ts:136-149` defines
  `ClusterTransportConfig` with `type | address | port | announceAddress |
  seedNodes` — **no `tls?:`**. TLS lives on the bare `TCPAdapter`
  (`dist/transport/adapters/TCPAdapter.d.ts:13`), on `NodeOptions.tls`
  for `createNode()` (`dist/frontdoor/types.d.ts:73-74`), and is plumbed
  through `createTransport` (`dist/frontdoor/defaults.js:42-48`). But
  `Cluster.create()` — the facade we use at
  `DistributedRaftNode.ts:144-155` — drops it on the floor. Every cluster
  built via `Cluster.create({ transport: { type: 'tcp' }})` is plain TCP.
  This is the upstream half of security audit **C-2**
  (`docs/audits/2026-05-06-security-input-validation.md:73-95`).
- **Ask.** Add `tls?: TlsConfig` to `ClusterTransportConfig` and forward
  through `Cluster.create` → `createTransport` → `TCPAdapter ({ tlsOptions })`.
  Both endpoints already do this; the facade is the only stop that drops
  it.
- **Workaround until accepted.** Add a `transport?: Transport` escape-hatch
  to `DistributedRaftNode` mirroring `NodeOptions.transport: Transport`
  (`dist/frontdoor/types.d.ts:39-40`). **M** in
  `RaftNetworkTransport.ts` + `DistributedRaftNode.ts`.

### S-2 — `LWWRegister` `ts: number` vs HLC `bigint`

- **Gap.** `dist/crdt/LWWRegister.d.ts:9` (`ts: number`) vs
  `HybridLogicalClock.tick(): HLCTimestamp` whose fields are `bigint`
  (used as such in `GlobalTables.ts:35-69`). Safe at ms precision today
  but forces every adapter to `Number(hlc.physical)` lossily.
- **Ask.** Either generic
  `LWWRegister<T, TS extends number | bigint>` with a `compare`
  injection point, or a paired `HLCRegister<T>` parameterised over
  `HLCTimestamp` for the per-attribute item-LWW use case (our exact
  case).

### S-3 — `MerkleSyncer.fetchValues` API forces a window-bound scan

- **Gap.** `AntiEntropySweeper.ts:271-312` reconstructs a `[lo, hi]`
  window from the divergent key set and passes it to `peerAdapter.scan()`
  because `MerkleSyncer.fetchValues(replica, keys)` only gets the local
  keys, not the divergent range itself (per the upstream docstring
  paraphrased at `:275-282`). In-process this is cheap; over RPC it
  forces every fetch to be a full range scan, amplifying bytes-on-the-wire.
- **Ask.** Either pass `KeyRange<K>` alongside the key list, or ship a
  `fetchRange(replica, range)` variant. Both backwards compatible.

---

## (Keep bespoke) — domain-specific, no upstream fit

- **K-1.** `DynamoStateMachine` (`src/cluster/raft/DynamoStateMachine.ts:139-380`)
  — DDB-shaped commands and the v2-versioned snapshot envelope with
  explicit GSI rebuild + stream-cursor capture (`:317-337`). Already
  extends the upstream `RaftStateMachineBase` correctly.
- **K-2.** `ItemStoreKVAdapter` (`src/cluster/antientropy/ItemStoreKVAdapter.ts:50-162`)
  — DDB-canonical `[hashKey, sortKey?]` JSON keying. No upstream
  primitive knows DDB key extraction.
- **K-3.** `RaftClusterServer` (`src/cluster/raft/RaftClusterServer.ts:43-67, 91-475`)
  — DDB JSON-1.0 wire format, `NotLeaderException` shape, and the
  leader-only condition-expression evaluation (`proposeWrite` `:357-446`)
  are all DDB-protocol concerns.
- **K-4.** `PartitionRouter` *placement facade* (`src/cluster/PartitionRouter.ts:52-121`)
  — `nodeId → {address}` map and synchronous accessors are the value-add
  over raw `HashPlacement` (which only knows nodeIds). Docstring at
  `:1-17` already nails the rationale. Retire only the
  `RequestCoordinator` class below it (A-3).

---

## Ranked list (impact × effort)

| Rank | Item                                                              | Bucket             | Effort                |
|-----:|-------------------------------------------------------------------|--------------------|-----------------------|
| 1    | A-1: swap to upstream `LWWRegister`                               | adopt              | S                     |
| 2    | A-2: delete `RaftIntegration.ts` + `QuorumIntegration.ts`         | adopt              | S                     |
| 3    | S-1: file upstream `ClusterTransportConfig.tls`                   | signal upstream    | S file / M workaround |
| 4    | A-3: drop bespoke `RequestCoordinator`                            | adopt              | M                     |
| 5    | B-2: wire real `CrossDCReplicator` in `GlobalTables.start()`      | adopt with adapter | M                     |
| 6    | B-1: demote `MultiNodeCluster` to test fixture                    | adopt with adapter | L                     |
| 7    | B-3: collapse `RaftNetworkTransport` post-S-1                     | adopt with adapter | S                     |
| 8    | S-2: file `LWWRegister` HLC-typed timestamp story                 | signal upstream    | S                     |
| 9    | S-3: file `MerkleSyncer.fetchRange` enhancement                   | signal upstream    | S                     |

---

## Decision: stubbed `RaftIntegration.ts` / `QuorumIntegration.ts`

**Delete both.** (Repeated for the orchestrator's grep convenience.)
Rationale, full form at A-2:

1. Zero callers in `src/` or `test/` (verified by grep).
2. The replacement (`DistributedRaftNode` + `DynamoStateMachine`
   under `src/cluster/raft/`) already ships and is tested.
3. "Scaffolding preserves the public surface" is invalidated by point (1)
   — there is no public surface to preserve.
4. Reviving means matching today's drifted distributed-core APIs only to
   reach a state functionally equivalent to `DistributedRaftNode`.
5. The doc pointer ("for quorum writes use `quorumFanOut`") is a one-line
   note in `src/cluster/README.md`, not a 200-line shell.

---

*End of audit. Read-only — no source changes.*
