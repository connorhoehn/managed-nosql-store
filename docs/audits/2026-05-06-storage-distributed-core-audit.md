# Storage layer — distributed-core adoption audit (2026-05-06)

**Scope:** `src/store/{ItemStore,DurableItemStore,ItemStoreAdapter}.ts`, `src/backup/{SnapshotManager,WalManager}.ts`. Read-only.

**distributed-core surface inventory** (`node_modules/distributed-core/dist/index.d.ts`):
- KV: `MemoryKVStore`, `KVStore`, `PaginatedKVStore`, `ScanOptions`, `ScanCursor` (l. 170-171)
- TTL: `InMemoryTTLStore`, `TTLSweeper`, `Expirable` (l. 172-173)
- WAL: `WALWriterImpl`, `WALReaderImpl`, `WALSegmentManager`, `EntityUpdate` (l. 64-65)
- Snapshot: `InMemorySnapshotVersionStore`, `WALSnapshotVersionStore`, `ISnapshotVersionStore` (l. 66-67)
- Change feed: `InMemoryChangeFeed`, `ChangeFeed`, `Mutation` (l. 212-213)
- File: `atomicWriteFile`, `fsyncFile` (l. 137); LSM compaction (l. 216-217); `CheckpointWriter` (l. 62)

---

## Bespoke logic, classified

### 1. `SyncKV<V>` reach-around — `ItemStore.ts:48-109`

`ItemStore` synchronously wraps `MemoryKVStore` by reaching into the `private values: Map` and `private sortedKeys: string[]` fields (`ItemStore.ts:50-55`), bypassing the `Promise`-returning public API. ~62 LOC of adapter + a hand-rolled `lowerBoundString` binary search (`ItemStore.ts:111-120`) for `range()`.

**Classification:** **(signal upstream)** — severity: blocks-clean-adoption.
`KVStore` is async-only; the doc-comment at `ItemStore.ts:24-47` explicitly enumerates the trade-off (binds to private field layout). Proposed upstream: a `SyncKVStore<K,V>` interface + `MemorySyncKVStore` that also implements `KVStore<K,V>` for bridging. Removes ~62 LOC + the layout coupling. Until then, **keep bespoke** — the alternative is async-coloring all of `src/operations/*`.

### 2. GSI key encoding + projection — `ItemStore.ts:393-455`, `DurableItemStore.ts:516-576`

Identical-shape `buildGSIKey` (~25 LOC) and `projectForGSI` (~30 LOC) duplicated across both stores. Pure DDB-domain logic (sparse GSI, KEYS_ONLY/INCLUDE/ALL projection types).

**Classification:** **(keep bespoke)** — DDB semantics, no upstream analog. The duplication itself is a refactoring opportunity (extract to `src/store/gsi.ts`), but not a distributed-core question. Total dup: ~55 LOC.

### 3. `sweepExpired()` — `ItemStore.ts:351-375`

Hand-rolled O(n) per-table TTL scan: `for (const [k, item] of td.items.entries()) ...`. Already obsoleted by `src/ttl/TTLSweeper.ts` (which composes `InMemoryTTLStore` correctly), but `HttpServer.ts:92` still invokes the legacy method on a timer.

**Classification:** **(adopt)** — effort: **S**. Delete `sweepExpired()` (24 LOC) + the `HttpServer.ts` timer. Switch `HttpServer` to construct/wire the existing `src/ttl/TTLSweeper` (already a thin composer over `InMemoryTTLStore`). No new dependency — it's already used.

What breaks: any test that calls `store.sweepExpired()` directly. Risk: low (grep shows only `HttpServer.ts:92` and a couple of tests).

**Bonus signal-upstream:** `src/ttl/TTLSweeper.ts:35-122` is a sync wrapper around the upstream async `TTLSweeper`. Proposed upstream addition: a `sweepSync()` for in-memory backends, or expose `expirable.expiredKeys()` as a documented contract (it already is — so this is mostly just adopting the upstream `TTLSweeper` directly with `intervalMs`).

### 4. WAL replay loop — `DurableItemStore.ts:91-136`

Uses `WALWriterImpl`/`WALReaderImpl` (already adopted) but stuffs a custom payload into `EntityUpdate.metadata` (`DurableItemStore.ts:127-136`). Replay loop (`DurableItemStore.ts:91-125`) reimplements `replay(handler)` even though `WALReader.replay()` exists upstream (`persistence/wal/types.d.ts:76`).

**Classification:** **(adopt with adapter)** — effort: **S**. Swap `readAll()` + manual switch for `walReader.replay(async (entry) => ...)` — saves ~10 LOC, gets streaming for free. Keep metadata-payload pattern (DDB ops don't map onto `CREATE/UPDATE/DELETE/TRANSFER` in `EntityUpdate.operation`). Low risk.

### 5. `WalManager` (entire file) — 105 LOC

Append-only JSONL WAL via `fs.appendFileSync` (`WalManager.ts:37-39`); `pruneOldEntries` (`WalManager.ts:94-104`) rewrites the entire file on purge. No checksumming, no atomic rename, no segmentation, no partial-write recovery.

**Classification:** **(adopt with adapter)** — effort: **M**, highest leverage in the audit. Replace internals with `WALWriterImpl` (`checksumEnabled`, `maxFileSize` for segmentation, `syncInterval`) + `WALReaderImpl`. Keep public `WalEntry`/`restoreToTime` shape; pack the entry into `EntityUpdate.metadata` exactly as `DurableItemStore.ts:127-136` already does. LOC delta: -80; gains durability + corruption events from `WALSegmentManager`. Risk: medium — PITR tests need rerun; on-disk format change requires migration/importer for old backups.

### 6. `SnapshotManager` (entire file) — 188 LOC

Hand-rolled JSON snapshots via `fs.writeFileSync` — **no atomic rename, partial writes silently corrupt** (`SnapshotManager.ts:79`). Hand-rolled `cleanupOldSnapshots` (`SnapshotManager.ts:178-187`); parallel `*.meta.json` sidecar.

**Classification:** **(adopt with adapter)** — effort: **M**, but split:
- **(adopt, S)** Swap `fs.writeFileSync` → `atomicWriteFile` (`persistence/atomicWrite.d.ts:15`). One-line correctness fix; do immediately.
- **(adapter, M)** Replace meta + retention with `InMemorySnapshotVersionStore` — versioned snapshots with `expiresAt` + `purgeExpired()`. Bytes go to disk via `atomicWriteFile`, `SnapshotEntry<{path:string}>` index in the version store. Persisted index is the gap (see #7).

LOC delta: -80 to -100. Risk low for atomic-write, medium for the version-store swap (touches `restoreToTime`).

### 7. Snapshot version-store persistence — gap

`InMemorySnapshotVersionStore` is in-memory only; we need a durable index across restarts. Today we walk `*.meta.json` files (`SnapshotManager.ts:117-124`).

**Classification:** **(signal upstream)** — severity: nice-to-have.
Proposed: ship a `FileSnapshotVersionStore` (or document a `WALSnapshotVersionStore` reuse — it exists at `persistence/snapshot/index` but isn't documented for app-level snapshots). Without it we keep the meta-sidecar bespoke.

### 8. `ItemStoreAdapter` — 102 LOC

Self-described as "fundamentally broken" (`ItemStoreAdapter.ts:71-74, :78-82`). Sync façade over async `DurableItemStore`; `get`/`scan`/`queryByHashKey` return `undefined`/`[]`.

**Classification:** **(keep bespoke — slate for deletion)**. Not a distributed-core gap; transitional artifact. Path forward: async-color operations layer, delete this file. Ties back to #1.

### 9. `ChangeFeed` for streams — `DurableItemStore.ts:36-37, 145-148, 297-304, 343-350, 489-494`

Already uses `InMemoryChangeFeed` correctly. **(no action — clean adoption already in place.)**

### 10. Range-scan key encoding heuristics — `DurableItemStore.ts:378-393, 460-487`

Hand-rolled hash-key range bound construction (`prefix + ',' / prefix + ']}' / + '~'`). Coupled tightly to JSON-string encoding. Brittle but works.

**Classification:** **(keep bespoke)** — DDB-specific composite key shape; no clean upstream primitive. A `KeyRange.fromPrefix(prefix)` helper upstream would be nice-to-have but low priority.

---

## Ranked adoption queue (leverage = LOC × inverse-risk)

| Rank | Item | Class | Effort | LOC removed |
|------|------|-------|--------|-------------|
| 1 | `WalManager` → `WALWriterImpl`/`WALReaderImpl` (#5) | adapter | M | ~80 |
| 2 | `SnapshotManager` `fs.writeFileSync` → `atomicWriteFile` (#6 sub) | adopt | S | 0 (correctness) |
| 3 | `ItemStore.sweepExpired` → wire existing `TTLSweeper` (#3) | adopt | S | ~24 |
| 4 | `DurableItemStore.replayWAL` → `walReader.replay()` (#4) | adapter | S | ~10 |
| 5 | `SnapshotManager` retention/index → `InMemorySnapshotVersionStore` (#6) | adapter | M | ~60 |

## Top signal-upstream items

1. **Sync `KVStore` reference impl** (#1) — unblocks ~62 LOC of private-field reach-around + the `ItemStoreAdapter` rewrite. Severity: blocks clean adoption.
2. **Durable `SnapshotVersionStore`** (#7) — unblocks deletion of the bespoke meta-sidecar (~40 LOC). Severity: nice-to-have.
3. **`WALReader.replay()` doc visibility / examples** (#4) — already exists, just under-discoverable; we wrote the manual `readAll()` loop instead. Severity: docs.

**Total LOC removable across (adopt) + (adopt with adapter):** ~174 LOC, plus one silent-corruption fix.
