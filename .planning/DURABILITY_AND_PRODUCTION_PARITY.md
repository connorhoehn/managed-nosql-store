# Roadmap: From DDB-API-compatible mock to production-class DynamoDB parity

> Filed: 2026-05-07
> Driver: operator concern that current durability + global-tables + adaptive-capacity story is weaker than the README implies.
> Audience: a future Opus agent (or sequence of them) tasked with closing the gap.

This is a deliberately long document. The goal is for a future Opus agent to walk in cold and have full context — what we have, what we don't, what distributed-core ships, what the work streams are, and the operator's success criteria. **Read it end-to-end before dispatching sub-agents.**

---

## TL;DR — what's broken, what works, what's missing

What works (real, tested, in production-quality shape):
- DDB JSON wire protocol — ~78% op count, ~96% by shadow-workload weight
- Raft-based replication for strong consistency in clustered mode (`DistributedRaftNode`)
- Anti-entropy + Merkle sync between replicas (`AntiEntropySweeper`, HTTP transport since wave-8)
- Backup + Restore + PITR over snapshot + WAL (just shipped wave-10)
- Per-attribute LWW conflict resolution via distributed-core CRDT (`LWWRegister`)
- 1006 tests passing, security audit closed (H-1 through H-7), 0 TS errors

What's weaker than implied:
- **Durability is RAM-bound.** All hot data is in `MemoryKVStore`. WAL + snapshot only protect against process restart, not against running out of RAM. A "100M items" table cannot exist.
- **Replication = Raft only.** No tunable `R+W>N` quorum. No sloppy quorum. No hinted handoff. We **deleted** `QuorumIntegration.ts` in wave-5 as "dead code" — that was a mistake (see §6).
- **Global Tables is aspirational.** `src/cluster/GlobalTables.ts` self-documented as scaffolding. `start()` throws "not implemented." Per-attribute LWW exists but no cross-DC replicator wires it.
- **No capacity modeling.** `BackpressureController` is a fixed in-flight ceiling. No RCU/WCU. `ConsumedCapacity` is synthesized for SDK shape compat — not enforced. No PROVISIONED-vs-ON_DEMAND billing modes. No hot-partition adaptive split.
- **No partition splitting.** Single-shard streams. No `MERGE_SHARDS`/`SPLIT_SHARDS`. No AutoAdmin.

What we ARE: a Dynamo-paper-shaped distributed KV that happens to speak DDB JSON. Useful as a test double + teaching artifact. **Not** a production substitute for `dynamodb` (the cloud service).

What the operator wants us to become: a real production substitute. Specifically: durability ≥ 99.999%, true global tables, adaptive capacity, provisioned capacity modeling.

---

## §1. Current durability model — file-grounded

### 1.1 Hot path
- `src/store/ItemStore.ts:48-109` — `SyncKV` adapter wrapping distributed-core's `MemoryKVStore`. Internal state: a `Map<string, Item>` and a sorted `string[]` of keys.
- All point reads / writes / range scans hit RAM. **No disk in the read path.**
- 100k items ≈ 125MB heap (per `bench/memory-baseline.ts` recent run). 1B items → ~1.25TB RAM. Single Node.js process; no sharding within the process.

### 1.2 Durability path (write-side)
- `src/backup/WalManager.ts` — backed by distributed-core's `WALCoordinatorImpl` since wave-5 wal-adopt. Provides:
  - Append-only segmented WAL, 100MB segment cap, atomic POSIX rotation
  - Per-entry checksums (`validateEntry`)
  - Periodic 1s fsync
  - LSN-based truncation for retention
- `src/backup/SnapshotManager.ts` — atomic write-temp-then-rename for full snapshots (corruption fix shipped, commit `1bbb6f7`).
- `src/cluster/raft/DynamoStateMachine.ts` — full snapshot export/import for Raft (wave-3 snapshot-expand-v2). v1↔v2 backward-compat envelope.

### 1.3 What this means in practice
- **Process crash, single node**: replay WAL from last snapshot. Recovery time ~ O(WAL size since snapshot). Data loss bounded by 1s fsync window.
- **Process crash, clustered (Raft)**: peer replicas have the data. Crashed node rejoins via snapshot + WAL tail.
- **Machine power loss, single node**: same as process crash IF the disk hadn't been rotating to ash. Standard fsync semantics apply.
- **Disk failure**: data loss unless the WAL+snapshot were on independent media. We don't enforce that — it's an operator responsibility.
- **OOM**: process dies, recovery via WAL replay on restart.
- **Hard limit**: per-table item count is bounded by `min(RAM available, Map.size limit ≈ 2^32)`.

This is "database-grade durability for a single-process in-memory store." It is **not** "DynamoDB-grade durability" because there is no SSD-backed primary storage.

---

## §2. Real DynamoDB's durability model (per the 2022 USENIX paper)

For comparison:

- **Storage nodes**: each replica writes to local SSD via a custom B-tree-based engine (originally MySQL InnoDB; now custom). All committed data is durable on at least 3 SSDs across 3 AZs **before the client gets an ack**.
- **Replication groups**: 3-node Multi-Paxos (in this paper; Raft-equivalent properties). Each partition has its own group.
- **Continuous backup**: change-log shipped to S3 continuously. 35-day PITR window.
- **AutoAdmin**: monitors per-partition load + size; splits partitions when hot or full; assigns to new storage nodes; updates routing.
- **MemDS**: in-memory metadata service that handles routing — separate from storage.
- **Adaptive capacity**: monitors hot partitions and reallocates capacity from cold to hot within the same table.
- **Global tables**: cross-region asynchronous replication via stream subscription, with last-writer-wins (timestamp + region tiebreak).

Their RPO is essentially zero (committed = durable on 3 SSDs); ours is 1s + WAL replay if the leader dies and the WAL hadn't fsynced.

---

## §3. distributed-core inventory (what we can adopt)

This drives stream prioritization. As of pin `1682d1c`:

| Primitive | What it gives us | Status |
|---|---|---|
| `MemoryKVStore` | In-memory ordered KV with `peek*` sync reads | ✅ adopted |
| `WALCoordinatorImpl` | WAL with segments, checksums, fsync | ✅ adopted (wave-5) |
| `MerkleSyncer` + `HttpMerkleTransport` | Anti-entropy with HTTP transport | ✅ adopted (wave-1, HTTP wave-8) |
| `LWWRegister` (CRDT) | Per-attribute LWW with HLC timestamps | ✅ adopted (wave-5) |
| `HashPlacement` | Consistent-hash partition routing | ✅ adopted (wave-1) |
| `BackpressureController` | Fixed-threshold admission control | ✅ adopted (wave-1) |
| `MetricsRegistry`, `Histogram` | Prometheus-compatible metrics | ✅ adopted (wave-5) |
| `HybridLogicalClock` | HLC timestamps | ⚠️ used indirectly via LWWRegister |
| `InMemoryChangeFeed` | Change-feed primitive for streams | ✅ adopted (wave-1, public APIs wave-6) |
| `InMemoryTTLStore` | O(log N+k) TTL index | ✅ adopted (wave-1) |
| `HintedHandoffQueue` | Hinted handoff for partition-tolerant writes | ❌ **NOT adopted — was scaffolded in QuorumIntegration.ts which we deleted** |
| `QuorumProtocol` + `ResponseAggregator` | Tunable R+W>N quorum | ❌ **NOT adopted — same deletion** |
| `CrossDCReplicator` | Cross-region async replication | ⚠️ scaffolded in GlobalTables.ts, not wired (API drift) |
| `MultiRaftCoordinator` | Per-partition Raft groups (multi-Paxos equivalent) | ❌ NOT adopted — distributed-core ships it but we use single-Raft via DistributedRaftNode |
| `RangePartitioner` | Range-based partitioning (alternative to hash) | ❌ NOT adopted |
| `ZoneTopology`, `ZoneSpreadPlacement` | AZ-aware placement | ❌ NOT adopted |
| `RebalanceManager` | Topology rebalancing | ❌ NOT adopted |
| FixtureCluster (testing) | Test cluster harness | ⚠️ audited (wave-8); too thin for our needs without 3 gap-fill signals |

**What distributed-core does NOT ship** (these become upstream signals or our own builds):
- SSD-backed KV (no LSM, no B-tree, no LMDB binding) — biggest gap
- Adaptive admission control (load-aware throttling, not just queue depth)
- Auto-partition-splitter triggered by per-partition metrics
- RCU/WCU token bucket for capacity modeling

---

## §4. Work streams to close the gap

Five concrete streams. Each can be a multi-week effort. Sequencing in §5.

### Stream A — Recover sloppy quorum + hinted handoff (the wave-5 mistake)

**The mistake:** wave-5 `parallel/delete-stubs` deleted `RaftIntegration.ts` + `QuorumIntegration.ts` because they had distributed-core API drift (failed typecheck) and **zero callers**. The agent's reasoning was reasonable — they were dead code. But the right move would have been to **fix the API drift** since those files were the future hooks for the eventual-consistency replication path. distributed-core's `parallel/fix-ts-errors` agent documented 6 specific API gaps in its report; those are the recipe for restoration.

**Goal:** restore an opt-in eventual-consistency replication mode using distributed-core's `QuorumProtocol` + `HintedHandoffQueue`. Operators choose Raft (CP) or Quorum (AP-leaning) per cluster.

**Tasks:**
1. Read distributed-core's current `QuorumProtocol`/`HintedHandoffQueue`/`ResponseAggregator`/`MultiRaftCoordinator`/`MembershipTable` shapes (the 6 API gaps from `parallel/fix-ts-errors`).
2. Restore `src/cluster/RaftIntegration.ts` + `QuorumIntegration.ts` against the new APIs. Don't recreate them as stubs — wire them to actual replication paths.
3. Add a `replication.mode` config: `"raft" | "quorum"`. Default raft (current behavior).
4. In quorum mode: `quorumFanOut` writes to N replicas, waits for W acks, writes that fail get hinted handoff entries.
5. Add tests: tunable R+W, hinted handoff on partition, eventual convergence after partition heal.

**Effort:** 2-3 weeks for a single agent.
**Dependencies:** none. **Unblocks:** Stream C.

### Stream B — SSD-backed storage backend (the durability win)

**The biggest gap.** Without this, we can never claim DynamoDB-grade durability. Three options:

**Option B1: Adopt RocksDB via `rocksdb` (Node binding)**
- Pros: battle-tested, ~zero implementation risk, real LSM (compaction included).
- Cons: native binding (build complexity, platform fragility); pulls in C++.
- Shape: `RocksItemStore implements ItemStore` — wrap RocksDB column families per table, encode keys as `<table>/<pk>/<sk>`.
- Effort: 2-3 weeks.

**Option B2: Adopt LMDB via `node-lmdb` or `lmdb` package**
- Pros: simpler than RocksDB, mmap'd B-tree, fast, no compaction.
- Cons: write amplification under high churn; native binding; not LSM (different scaling characteristics).
- Effort: 2 weeks.

**Option B3: File upstream signal — distributed-core ships a disk-backed KV**
- Pros: aligns with our "use distributed-core building blocks" ethos.
- Cons: distributed-core would have to design + ship; long timeline. Per handoff #380, distributed-core install is currently broken on commits past 1682d1c — they have stability work first.
- Effort: 3-6 months elapsed; ~1 week of our PR work if upstream takes our reference impl.

**Recommendation: B1 (RocksDB)** for fastest path to "real durability" claim, with B3 as a parallel signal.

**Critical design consideration:** ItemStore's API is **synchronous** (used by every `src/operations/*` module + shadow tests). RocksDB API is **async**. The wave-1 `SyncKV` adapter exists precisely because we couldn't ship a sync façade over MemoryKVStore's async public API without reaching into private fields. RocksDB doesn't have private fields to peek at — actual disk I/O.

Two paths:
1. **Make ItemStore async** — paint Promise color through every callsite. Multi-week refactor. Probably the right long-term move.
2. **Sync wrapper with read cache** — keep ItemStore sync; reads hit an in-memory LRU first, miss to disk via `Atomics.wait`-blocked sync read (terrible) or a worker thread (complex). Not recommended.

**Recommendation:** bite the bullet, async ItemStore. ~1 week of mechanical refactor + 1 week of test stabilization on top of the RocksDB integration itself.

**Effort:** 3-4 weeks total.
**Dependencies:** none. **Unblocks:** Stream E (tiering on top of disk).

### Stream C — True global tables

**Goal:** make `GlobalTables.start()` not throw. Cross-region replication + LWW conflict resolution working end-to-end.

**Tasks:**
1. Investigate distributed-core's `CrossDCReplicator` current API (audit S-1 from cluster audit flagged drift).
2. Either fix our `GlobalTables.ts` against the new API, OR build our own replicator on top of `MerkleSyncer` (anti-entropy as the cross-DC primitive).
3. Wire LWWRegister-per-attribute (already in tree) to the replication path.
4. Multi-region cluster topology: each region has its own Raft cluster; Global Tables ships writes between regions asynchronously.
5. Conflict resolution: per-attribute LWW with `(timestamp, region_id)` tiebreak. Tests: concurrent writes from 2 regions converge to the same final state.
6. Wire backup operations (just shipped wave-10) per-region.

**Effort:** 2-3 weeks.
**Dependencies:** Stream A (ideally — quorum-based intra-region replication can be more partition-tolerant for cross-DC scenarios). Could proceed without A by coupling to Raft.

### Stream D — Adaptive capacity + provisioned capacity model

**Goal:** real RCU/WCU enforcement, PROVISIONED + ON_DEMAND billing modes, hot-partition adaptive capacity reallocation, (stretch) auto-partition-splitting.

**Tasks:**
1. **Capacity tracking primitive.** Token bucket per (table, partition). Each operation consumes RCU (read) or WCU (write) based on item size. Configurable rate.
2. **PROVISIONED mode.** `BillingMode: "PROVISIONED"` + `ProvisionedThroughput: { RCU, WCU }`. Hard cap. Excess requests throttle with `ProvisionedThroughputExceededException` (already wired in wave-1 backpressure — but enforce on real units now, not in-flight count).
3. **ON_DEMAND mode.** No hard cap. Track p99 actual rate; surface in `ConsumedCapacity` honestly (not synthesized).
4. **Adaptive capacity.** Per-partition load tracking → if one partition is at 100% RCU and others at <30%, reallocate. Implement per-table.
5. **(Stretch) Hot-partition splitting.** When a single partition saturates RCU + has >X items, split into two child partitions. Update routing table. Re-shard the data. Multi-week effort by itself.
6. **Replace synthesized `ConsumedCapacity`** in `src/operations/capacity.ts` with real numbers.
7. **Tests:** PROVISIONED throttles at exact RCU, ON_DEMAND tracks honestly, adaptive reallocation kicks in within N seconds of load skew, hot-partition split round-trips data.

**Effort:** 4-6 weeks (longer with the hot-partition-split stretch goal).
**Dependencies:** ideally on top of Stream B (so partition splits can rebalance disk-backed data, not just RAM).

### Stream E — Storage tiering / hot-cold separation

**Goal:** active set in fast memory, cold data on SSD. LRU eviction. Optional follow-up to Stream B.

This is what real DynamoDB does internally — recent items in MemDS-style hot cache, older data on SSD storage nodes.

**Effort:** 3-4 weeks. **Optional / nice-to-have.**

---

## §5. Sequencing recommendation

Honest read: this is **3-6 months** of real engineering work to close the production-parity gap. Sequence to maximize "production-credibility" milestones:

| Phase | Work | Weeks | Milestone |
|---|---|---|---|
| 1 | Stream A (recover quorum + hinted handoff) | 2-3 | Real eventual-consistency mode shipped; QuorumIntegration mistake repaired |
| 2 | Stream B (SSD-backed storage via RocksDB) | 3-4 | Real durability claim possible; storage no longer RAM-bounded |
| 3 | Stream D phase 1 (capacity buckets, PROVISIONED+ON_DEMAND) | 3 | Real ConsumedCapacity, real throttle behavior matches DDB |
| 4 | Stream C (global tables) | 2-3 | Cross-region replication actually works |
| 5 | Stream D phase 2 (adaptive capacity + hot-partition split) | 3-4 | AutoAdmin-equivalent shipped |
| 6 | Stream E (tiering — optional) | 3-4 | Storage tiering for cost / scale |

**Total**: 16-21 weeks of focused work for full parity. Phases 1+2+3 alone (~8-10 weeks) get to a credible "production-ready test environment" — durable, capacity-modeled, eventually-consistent option available.

---

## §6. The QuorumIntegration deletion — what happened, what to do

### What happened
- Wave-5 `parallel/fix-ts-errors` agent was tasked to fix 31 pre-existing TS errors in `RaftIntegration.ts`, `QuorumIntegration.ts`, `GlobalTables.ts`, `DurableItemStore.ts`.
- The errors were API drift: distributed-core's `MultiRaftCoordinator`, `RaftStateMachineBase`, `RaftGroup`, `HybridLogicalClock`, `CrossDCReplicator`, `QuorumProtocol`/`HintedHandoffQueue`/`FailureDetector` had moved between distributed-core releases.
- The agent **stubbed** the bodies (`throw new Error('not implemented — pending roadmap item 11')`) and documented the 6 specific API gaps. Smart partial recovery.
- Wave-5 `parallel/delete-stubs` then **deleted** `RaftIntegration.ts` + `QuorumIntegration.ts` entirely because no callers existed in `src/` or `test/`. Logic: "stubs with zero callers are dead code; delete." commit `6e719bd`.

### Why this was wrong
- Zero callers existed because the files were **scaffolding for a future phase** (eventual-consistency mode + hinted handoff). Deleting them meant losing the structural commitment to that phase.
- The 6 API gaps that `fix-ts-errors` documented are now buried in agent reports rather than in code that actively type-checks against the upstream.
- Restoring requires re-discovering what was already there, not just fixing the API drift.

### Recovery path
- The deleted files are **recoverable from git** at commit `bfb64aa^` (the parent of `parallel/delete-stubs`). Cherry-pick or reference the original implementations as a starting point — they encode the operator's design intent for the eventual-consistency path.
- Wave-5 `parallel/fix-ts-errors` agent's report (in its commit body or `parallel/fix-ts-errors` branch's commit) lists the exact 6 API drift items with file:line references.
- Stream A above is the formal recovery + extension.

### Lesson for future merges
- "Zero callers" is not a sufficient condition to delete code that documents future structural commitments. Look for grep matches on the **pattern** the file was scaffolding (e.g., "is anyone going to call `RaftIntegration` in a planned phase?") — not just current callers.
- Add this to merge protocol: when a deletion-PR claims "dead code, no callers," require a one-line justification for "and no planned phase needs it either."

---

## §7. Operator success criteria (proposed — to be ratified)

For each of these, the answer should be "yes, demonstrably":

- [ ] **99.999% durability**: a committed write survives single-node power loss + leader-replica failure. RPO < 1s.
- [ ] **Multi-AZ replication**: Raft replicates across 3 AZs (already true; document deployment topology).
- [ ] **Multi-region**: cross-region replication with eventual-consistency lag bounded under N seconds.
- [ ] **Provisioned capacity enforcement**: `BillingMode: "PROVISIONED"` with `RCU=100, WCU=100` actually throttles at those limits within 5% accuracy under sustained load.
- [ ] **On-demand burst**: ON_DEMAND mode handles bursts up to 2× advertised capacity for 5+ minutes.
- [ ] **Storage > RAM**: 1 billion items in a single table with bounded memory (≤16GB resident), p99 read < 50ms.
- [ ] **Hot-partition adaptive split**: a single hot partition consuming all RCU triggers a split within 60 seconds.
- [ ] **Global tables**: write to region A is readable from region B within N seconds (configurable; default 5s).
- [ ] **Crash recovery**: kill -9 the leader; new leader elected and serving reads within 10 seconds; no data loss.

These become the test gates for "we rival DynamoDB."

---

## §8. How to actually drive this work (for the future Opus agent)

1. **Read this doc end-to-end first.** Then read the parity assessment (`docs/parity-assessment-2026-05-06.md`), the security audit, the cluster audit, and the four other audit docs in `docs/audits/`.
2. **Pick a stream.** Don't try to do all 5 in parallel — they're too coupled. Stream A or B first.
3. **Spawn investigation sub-agents** before implementation sub-agents. Each stream needs ~1 week of architecture + interface design before any code.
4. **File handoffs to distributed-core eagerly.** They have a track record of shipping our requested APIs within days. See handoffs #346 (sync KV reads), #348-353 (5 follow-ups all shipped), #380 (4 newer signals + 1 install-fix blocker).
5. **Keep the upstream pin honest.** The `package.json` is currently pinned at `distributed-core#1682d1c` because newer SHAs (44944ec, 90bb5be) fail npm install per handoff #380. Bump only when distributed-core ships a clean tag.
6. **Don't repeat the QuorumIntegration mistake.** Before deleting ANY file in `src/cluster/`, check whether it's scaffolding for a planned phase by grepping the planning docs.
7. **Tests first per stream.** Each stream's success criteria from §7 should be written as a failing test before implementation starts, then made to pass.
8. **Shadow parity sweep at each phase.** `scripts/shadow-sweep.sh` exists and runs against amazon/dynamodb-local. Use it as the regression gate after each phase.

---

## §9. Inventory of related artifacts already in the repo

For the future agent's quick orientation:

- `docs/parity-assessment-2026-05-06.md` — current 78%/96% parity numbers + per-op breakdown.
- `docs/audits/2026-05-06-storage-distributed-core-audit.md` — what's in `src/store/` + `src/backup/` and what distributed-core could replace.
- `docs/audits/2026-05-06-cluster-distributed-core-audit.md` — `src/cluster/*` audit; documents the 3 cluster API gaps (S-1, S-2, S-3) and the `QuorumIntegration` deletion rationale.
- `docs/audits/2026-05-06-http-observability-distributed-core-audit.md` — HTTP / metrics / dashboard.
- `docs/audits/2026-05-06-streams-distributed-core-audit.md` — streams + 10 reach-around call sites (resolved wave-6).
- `docs/audits/2026-05-06-security-input-validation.md` — 22 security findings (most closed; 5 medium open).
- `docs/audits/2026-05-07-testing-harness-adoption.md` — why we kept `MultiNodeCluster` over `FixtureCluster`.
- `docs/backup-pitr-design.md` — original PITR design notes.
- `docs/cluster-replication-design.md` — original replication design.
- `.planning/HANDOFF.md` — older session handoff, pre-this-doc.
- `bench/memory-baseline.ts` + `bench/ttl-sweep-bench.ts` — perf baselines to defend.
- `test/shadow/` — three consumer-workload shadow runners + `ShadowWriter` infrastructure.

Open agent-hub handoffs (relevant to this work):
- **#380** to distributed-core: 4 follow-ups including the install-fix blocker. Critical for Stream B (we need clean distributed-core upgrades).
- **#376** to distributed-core: 6 small signals — most shipped per handoff #377.

---

## §10. The honest framing

Take this as a planning document, not a sales pitch. The current codebase is **legitimate engineering work** — it implements real distributed-systems primitives, integrates a real Raft, ships real anti-entropy, has real backup/PITR. It is **not** a mock. But it is also **not** "production-ready as a DynamoDB substitute" and the README should not imply otherwise (it currently doesn't, post-wave-9 polish).

Closing the gap is months of work, not weeks. The good news: distributed-core ships ~70% of the primitives we need. The hard parts are (a) recovering the QuorumIntegration deletion, (b) the synchronous→async ItemStore migration to support disk-backed storage, and (c) capacity modeling, which is non-trivial because it touches every operation.

When the future agent picks this up, start with Stream A — it's the smallest, most contained, repairs a known mistake, and unblocks Stream C. Treat it as the warm-up for the larger work.

---

## §11. Addendum — Stream F: separate metadata service (MemDS-equivalent)

Filed in response to operator concern that we conflated routing + storage in a single process.

### The gap
Real DDB separates **metadata** (partition → storage-node mapping, table schemas, index definitions) from **storage** (the actual row data). MemDS is the metadata tier — replicated, in-memory, independently scaled. Storage nodes don't talk to each other; they talk to MemDS for routing decisions and to their replication-group peers for replication.

We currently have no such separation. `ItemStore.tables` is an in-process `Map`; routing happens via `HashPlacement` synchronously per request; adding more storage = adding RAM to the same process. This is a **scaling ceiling**: cannot exceed one machine no matter what we do to compaction / disk / capacity.

### What this stream covers
1. Define a `MetadataService` interface: `lookupTable`, `lookupPartition`, `getStorageNodes(tableName, partitionKey)`, `routeWrite(key)`, `routeRead(key)`.
2. In-process implementation (current behavior, just behind the interface).
3. Out-of-process implementation: a small dedicated service over HTTP (or use distributed-core's `frontdoor`) replicated via Raft — the metadata becomes its own Raft group, separate from data Raft groups.
4. Storage nodes (existing `RaftClusterServer`) consult metadata service for routing rather than holding their own routing tables.
5. Migration path: keep in-process metadata as the default; out-of-process opt-in via env config.
6. Hot-partition signal flow: `MetadataService` becomes the natural place for AutoAdmin to update routing after a split (Stream D phase 2 dependency).

### Why this matters
Without separating routing from storage, we cannot:
- Scale data storage independently of metadata
- Add storage nodes without restarting the routing layer
- Implement true global tables (each region needs its own metadata service that can resolve the full namespace)
- Implement AutoAdmin partition splitting (router needs to be able to update routing tables atomically across all storage nodes)

### Effort
4-6 weeks. Largely a refactor + new service, not net-new logic. distributed-core's `frontdoor`/`createNode` family + Raft primitives are exactly the building blocks.

### Sequencing
Bumps after Stream A (need quorum/Raft work first to handle metadata service replication), before Stream D phase 2 (AutoAdmin needs metadata service to update routing). Logical placement: between phases 2 and 3 of the §5 sequencing.

### Updated full sequence

| Phase | Work | Weeks | Milestone |
|---|---|---|---|
| 1 | Stream A (quorum + hinted handoff) | 2-3 | Eventual-consistency mode shipped |
| 2 | Stream B (SSD-backed storage) | 3-4 | Real durability claim possible |
| 3 | **Stream F (separate metadata service)** | **4-6** | **Storage scales independently of routing — architectural ceiling lifted** |
| 4 | Stream D phase 1 (capacity buckets) | 3 | Real ConsumedCapacity, real throttle |
| 5 | Stream C (global tables) | 2-3 | Cross-region replication works |
| 6 | Stream D phase 2 (adaptive + hot-partition split) | 3-4 | AutoAdmin-equivalent shipped |
| 7 | Stream E (tiering — optional) | 3-4 | Storage tiering for cost / scale |

**Total**: 20-27 weeks. Phases 1-4 (~12-16 weeks) get to a credible "scales beyond one machine, durable, capacity-modeled" production-ready system.
