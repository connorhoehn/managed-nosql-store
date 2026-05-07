# Testing Harness Adoption Audit — `distributed-core/testing` vs `MultiNodeCluster`

> Date: 2026-05-07
> Branch: `parallel/dist-core-testing-harness-audit`
> Scope: read-only audit. Can `distributed-core/testing` (subpath export from
> `distributed-core@0.14.2`) replace `src/cluster/MultiNodeCluster.ts` as the
> in-process cluster harness used by our `test/cluster-*.test.ts` suite?

---

## TL;DR

**Recommendation: (c) Keep `MultiNodeCluster`.** Send a gap-fill signal upstream
if/when we want to converge.

`distributed-core/testing` is a **transport-and-membership** fixture (boots a
real `ClusterManager` over `InMemoryTransport` and waits for gossip
convergence). `MultiNodeCluster` is a **domain-aware replication** fixture
(maps DynamoDB-style `ItemStore`s 1:1 to replicas, replicates put/createTable
synchronously, exposes leader / followers, and drives anti-entropy /
Merkle-sync over the per-replica stores). Their concerns barely overlap; the
upstream fixture cannot drive any of the assertions our cluster tests make
without a substantial adapter layer that would be larger than what we delete.

No worked-example migration is shipped: the smallest cluster test
(`test/cluster-skeleton.test.ts`, 111 LOC) does **not** actually use
`MultiNodeCluster` — it constructs `ClusterManager` directly. Every file that
*does* use `MultiNodeCluster` (replication, failover, partition,
anti-entropy, stress, global-tables) depends on `ItemStore`-level access that
`FixtureCluster` does not surface.

---

## 1. Inventory — what `distributed-core/testing` exports

`node_modules/distributed-core/package.json` `exports["./testing"]` →
`dist/testing/index.{d.ts,js}`. The whole subpath surface is:

```ts
// dist/testing/index.d.ts
export { FixtureCluster } from './FixtureCluster';
export type { FixtureClusterOptions } from './FixtureCluster';
export { FixtureEventBus } from './FixtureEventBus';
export type { FixtureEventBusOptions } from './FixtureEventBus';
export { FixtureLLMClient } from '../applications/pipeline/LLMClient';
```

### `FixtureCluster` (the candidate replacement)

Wraps `frontdoor/createCluster()` with jest-friendly defaults
(`transport: 'in-memory'`, `size: 3`, gossip 50 ms, FD 100/300/600 ms,
logging off). Implements `LifecycleAware`. Surface:

| Method                                  | Purpose                                    |
| --------------------------------------- | ------------------------------------------ |
| `start()` / `stop()` / `isStarted()`    | lifecycle                                  |
| `size`                                  | node count                                 |
| `getNode(i) → NodeHandle`               | by index                                   |
| `getNodeById(id)`                       | by id                                      |
| `getNodes()`                            | snapshot array                             |
| `getClusterHandle() → ClusterHandle`    | full underlying handle                     |
| `waitForConvergence(timeoutMs?)`        | event-driven membership convergence wait   |
| `allReady()`                            | sync probe                                 |
| `kill(nodeIndex)`                       | graceful `node.stop()` (NOT a SIGKILL)     |

Each `NodeHandle` exposes: `start/stop/isRunning`, `id`, `getCluster()` (real
`ClusterManager`), `getRouter`, `getConnections`, `getMemberCount`,
`getMembership` (`Map<string, MembershipEntry>`), `getPubSub`, `getPresence`,
`getChannels`, `getMessageRouter`, `getDurableQueue`, `peer`,
`sendToPeer`/`requestPeer`/`onPeerMessage`/`onPeerRequest`, plus generic
`on/off` event subscription.

There is **no application/state-machine layer** — no KV store, no item store,
no leader/follower distinction at the API level, no consensus log replay,
nothing analogous to `ItemStore`.

### `FixtureEventBus`

A test-only `EventBus` over an in-memory PubSub stub, with
`publish/subscribe/allReceived/waitForMessage`. Useful for our event-driven
tests, but unrelated to cluster replication.

### `FixtureLLMClient`

Re-export of an applications-pipeline mock. Not relevant.

---

## 2. What `MultiNodeCluster` actually provides

`src/cluster/MultiNodeCluster.ts` (223 LOC):

| Feature                                                 | API                                                   |
| ------------------------------------------------------- | ----------------------------------------------------- |
| N replicas, each with a private `ItemStore`             | `nodes: string[]`, `replicas[i].store`                |
| Domain DDL replicated to all live nodes                 | `createTable(input)` → `ClusterWriteResult`           |
| Synchronous write replication leader → followers        | `put(table, item, conditionExpression?)`              |
| Eventual / consistent read routing                      | `get(table, key, consistentRead)`                     |
| Leader id / leader node accessor                        | `leaderId`, `leaderNode`                              |
| Live-node enumeration                                   | `getLiveNodes()`, `getNode(id)`                       |
| Instant in-process leader election + timestamps         | `electLeader()` (private), `lastElectionMs()`         |
| Election counter                                        | `electionCount()`                                     |
| Per-node `becameLeaderAt`                               | `replicas[i].becameLeaderAt`                          |
| Mark node dead (with auto re-election if leader)        | `killNode(id)`                                        |
| Revive + state transfer (full ItemStore catch-up)       | `reviveNode(id)`                                      |
| Anti-entropy / Merkle sweeper integration               | `startAntiEntropy/stopAntiEntropy/runAntiEntropySweep`, `antiEntropySweeper` (with `stats()`, `onDivergence`, `alertOnDivergence`, `intervalMs`) |
| `ClusterWriteResult { writtenTo, skipped }`             | returned by every replicated write                    |

Used by 6 test files (totalling ~2.8 kLOC of test code):
`cluster-replication`, `cluster-failover`, `cluster-partition`,
`cluster-anti-entropy`, `cluster-stress`, `cluster-global-tables`.

Patterns the tests rely on (verified by grep):

- Direct `node.store.get/put/scan/delete` for assertions and divergence
  injection — present in every file.
- `cluster.leaderNode.store.*` for leader-only operations
  (`transactWriteItems`, anti-entropy probes).
- `cluster.killNode(id)` / `cluster.reviveNode(id)` as partition simulation —
  both use string node ids (region names in `cluster-global-tables.test.ts`).
- `cluster.electionCount()`, `node.becameLeaderAt`,
  `cluster.antiEntropySweeper!.stats()` for assertions.
- `cluster.put` returns `{ writtenTo, skipped }` arrays asserted by tests.

---

## 3. Feature-by-feature comparison

| Capability                                | `MultiNodeCluster`            | `FixtureCluster`             | Gap                                   |
| ----------------------------------------- | ----------------------------- | ---------------------------- | ------------------------------------- |
| In-process N nodes                        | yes (instant)                 | yes (gossip + FD)            | —                                     |
| Per-node application state (`ItemStore`)  | **first-class** (`node.store`) | none                         | **blocker**                           |
| Synchronous write replication             | yes (`put`)                   | none (no state machine)      | **blocker**                           |
| Table DDL replicated                      | yes (`createTable`)           | none                         | **blocker**                           |
| Leader / follower identity                | yes (`leaderId`, `leaderNode`) | none (gossip is leaderless)  | **blocker**                           |
| Election counter / `becameLeaderAt`       | yes                           | none                         | **blocker**                           |
| `ConsistentRead` → leader routing         | yes                           | none                         | **blocker**                           |
| Kill node (mark dead, auto re-elect)      | yes (`killNode`)              | partial: `kill()` graceful stops via `node.stop()` — no leader semantics, no auto re-elect, no string-id form | partial                               |
| Revive + state transfer                   | yes (`reviveNode`)            | none (no state to transfer)  | **blocker**                           |
| `ClusterWriteResult { writtenTo, skipped }` | yes                         | none                         | **blocker**                           |
| Anti-entropy / Merkle sweep over replicas | yes (sweeper + hooks + stats) | none                         | **blocker**                           |
| Membership convergence wait               | not needed (synchronous)      | yes (`waitForConvergence`)   | upstream win, but unused by us        |
| Real gossip / FD / transport              | no (intentional)              | yes                          | upstream-only                         |
| Pub/sub, channels, presence, durable queues | no                          | yes via `NodeHandle`         | upstream-only, irrelevant here        |

**Coverage:** `FixtureCluster` covers ~1 of 13 features our cluster tests
exercise (graceful stop), and even that one diverges (returns no leader info,
no string-id lookup, no auto-re-election). Every test assertion in our suite
either reads `node.store.*`, asserts on `leaderId`/election, calls
`cluster.put` synchronously, or pokes the anti-entropy sweeper — none of
which is reachable through `FixtureCluster`'s API.

---

## 4. Recommendation: **(c) keep ours, signal upstream**

### Why not (a) full swap

`FixtureCluster` ships zero of the load-bearing primitives our tests need
(per-node application store, leader identity, replicated put, anti-entropy).
A full swap would require us to write a `MultiNodeCluster`-shaped adapter on
top of `NodeHandle` *and* either (i) wire `ItemStore` into the upstream Node
as a custom subsystem, or (ii) keep our own per-node ItemStore map alongside
the cluster handle and re-implement leader election + replication on top of
peer messaging. That adapter would be larger and more fragile than the 223
LOC of `MultiNodeCluster` we'd delete.

### Why not (b) partial swap

We considered using `FixtureCluster` for the *transport/membership* layer and
keeping `MultiNodeCluster` for the application-replication layer. But:

- Our cluster tests deliberately do **not** depend on real gossip — they want
  determinism (synchronous `put`, instant election, no event-loop yields
  between assertions). Introducing a real gossip layer underneath would slow
  the suite (gossip 50 ms × convergence × 6 files × dozens of tests) and
  introduce flake. The `cluster-failover.test.ts` "election within 5 ms"
  assertion would have to be rewritten.
- `MultiNodeCluster` has no current consumer of `NodeHandle` features
  (`getPubSub`, `getDurableQueue`, peer messaging) — there's no value to
  extract from the upstream side.
- The split surface area would be a maintenance headache: two cluster
  abstractions in one harness, with the join-point being the very state
  (leader, ItemStore) upstream doesn't model.

### Recommended path forward

Keep `MultiNodeCluster` as-is. If we ever want upstream parity, the right
move is a **gap-fill signal upstream** along these lines:

1. **`FixtureCluster`-with-state-machine**: an opt-in slot that lets the
   fixture host a per-node application object (KV, ItemStore, anything) with
   replicated apply via the existing peer-messaging layer. This is exactly
   the `RaftNode` + state-machine pattern referenced in the
   `MultiNodeCluster` header comment ("Replace with distributed-core Cluster
   + RaftNode when actual network replication is needed").
2. **Synchronous-replication test mode**: a fixture flag that bypasses
   gossip/FD timers for tests that want determinism (election in 0 ms, write
   visible on all replicas before `put()` resolves). Today, FixtureCluster
   gossip defaults make every test inherently asynchronous.
3. **Leader-first NodeHandle accessor**: `cluster.getLeader()` /
   `cluster.getFollowers()` once a Raft / leader-elected mode is added.

Without those upstream additions, swapping is a regression.

---

## 5. Migration sketch — *if* upstream ever adds the gap-fill

Order of files to migrate, smallest → largest, once an upstream
state-machine slot exists:

| File                             | LOC | Reason for ordering                                  |
| -------------------------------- | --- | ---------------------------------------------------- |
| `cluster-anti-entropy.test.ts`   | 231 | Smallest, but depends on `antiEntropySweeper.stats()` — needs an upstream sweeper too. |
| `cluster-partition.test.ts`      | 362 | Pure kill/revive + write/read assertions; would migrate cleanly once leader semantics exist. |
| `cluster-failover.test.ts`       | 449 | Adds election timing assertions (rewrite needed for gossip-timed elections). |
| `cluster-global-tables.test.ts`  | 584 | Region-id as node-id is fine, but uses `node.store.*` heavily. |
| `cluster-replication.test.ts`    | 629 | Heavy `node.store.*` access; also asserts `writtenTo/skipped` shape. |
| `cluster-stress.test.ts`         | 551 | Last — depends on synchronous write determinism for op counts. |

Expected LOC delta (rough, conditional on upstream gap-fill):
- Delete: `MultiNodeCluster.ts` 223 LOC + `AntiEntropySweeper` integration ~80 LOC.
- Add: thin import + ~5–10 LOC of fixture options per test file (~50 LOC).
- Net: **~−250 LOC** *only if* upstream ships items 1–3 above. Today: net
  positive (would add adapter LOC for zero behavioural gain).

---

## 6. Worked-example migration: not shipped

The brief allowed a worked example "if the swap is obvious and small"
starting with `test/cluster-skeleton.test.ts`. On inspection that file does
not import `MultiNodeCluster` — it instantiates `ClusterManager` directly
from `src/cluster/ClusterManager.ts`. Every cluster test that *does* use
`MultiNodeCluster` requires per-replica `ItemStore` access that
`FixtureCluster` cannot provide. Migrating any of them would mean writing
the very adapter we recommend against in §4. No example migration is
shipped.

---

## Appendix — files inspected

- `node_modules/distributed-core/package.json` (`exports["./testing"]`)
- `node_modules/distributed-core/dist/testing/{index,FixtureCluster,FixtureEventBus}.d.ts`
- `node_modules/distributed-core/dist/testing/FixtureCluster.js`
- `node_modules/distributed-core/dist/frontdoor/{NodeHandle,ClusterHandle}.d.ts`
- `src/cluster/MultiNodeCluster.ts`
- `test/cluster-skeleton.test.ts` (does not use `MultiNodeCluster`)
- `test/cluster-replication.test.ts`
- `test/cluster-failover.test.ts`
- `test/cluster-anti-entropy.test.ts`
- Spot-checks via grep across `cluster-partition`, `cluster-stress`,
  `cluster-global-tables` for API surface.
