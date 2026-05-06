# Streams / Change-Feed Layer — distributed-core Adoption Audit

**Date:** 2026-05-06
**Branch:** `parallel/audit-streams`
**Scope (READ-ONLY):** `src/streams/StreamManager.ts`, `src/streams/ShardIteratorManager.ts`, `src/streams/projections.ts`, `src/operations/streams.ts`
**Reference:** `node_modules/distributed-core/dist/index.d.ts` (cluster/changefeed, messaging/queue, cluster/replication)

## Summary

The streams layer already adopts `InMemoryChangeFeed` (`StreamManager.ts:1`, `:67`, `:91`) for the bounded ring storage but reaches around its public API to satisfy DDB Streams' synchronous, polling, range-bounded `GetRecords` semantics. The `ChangeFeed` public surface is push-only (`subscribe(): AsyncIterable<MutationWithCursor>`), which does not fit a request/response polling consumer. This audit identifies the smallest upstream change that closes the gap and the largest local primitive that should remain bespoke (DDB-shaped projections).

## `@internal` reach-around inventory

All sites are inside `StreamManager.ts` — `ShardIteratorManager`, `projections.ts`, and `operations/streams.ts` are clean.

| Accessor              | Call sites                                       | Count | Hot path?                            |
| --------------------- | ------------------------------------------------ | ----- | ------------------------------------ |
| `_nextSeq()`          | `:121`, `:189`, `:267`                           | 3     | yes — every `addRecord` + `GetShardIterator` |
| `_bufferLength()`     | `:173`, `:236`, `:305`                           | 3     | yes — every `GetRecords` + every snapshot iterate |
| `_entryAt(i)`         | `:175`, `:307`                                   | 2     | yes — every record returned by `GetRecords` and every snapshot entry |
| `_oldestSeq()`        | `:294`                                           | 1     | yes — every `GetRecords` (eviction probe) |
| `_indexOfSeqAtLeast(seq)` | `:302`                                       | 1     | yes — every `GetRecords` (cursor seek) |

**Total: 10 call sites across 5 `@internal` accessors, 100 % concentrated in `StreamManager.ts`.** Every wire-level `GetRecords` request hits 4 of them (`_oldestSeq`, `_indexOfSeqAtLeast`, `_bufferLength`, `_entryAt`); every wire-level `PutItem`/`UpdateItem`/`DeleteItem` against a streamed table hits `_nextSeq` once (`addRecord` at `:121`). Snapshot capture (`iterateChangeFeed` `:170-178`, `getSeqCounter` `:187-191`) hits `_bufferLength`, `_entryAt`, and `_nextSeq` per Raft snapshot.

## Findings

### (adopt) — use as-is, no upstream change required

1. **`Mutation<K, V>` envelope** — already adopted at `StreamManager.ts:137-144` (`appendToChangeFeed`). Effort: **S** (done). Keep.
2. **`CursorEvictedError`** — re-exported at `StreamManager.ts:7`. Currently we sidestep it by pre-checking `_oldestSeq()` (`:294`) so the error surface stays sync, but the type is the right vocabulary for the `ValidationException` thrown at `:296`. Effort: **S** to attach `cursor` field to the thrown `ValidationException` for parity with consumer-group error model. Keep.
3. **`InMemoryChangeFeed` constructor + `publish`** — adopted at `StreamManager.ts:91`, `:144`. Keep.

### (adopt with adapter) — distributed-core has the primitive but the shape needs a thin local wrapper

4. **`messaging/queue` `OffsetStore` / `InMemoryOffsetStore`** (`node_modules/distributed-core/dist/messaging/queue/OffsetStore.d.ts:192`) for cursor / shard-iterator persistence. Today `ShardIteratorManager.ts:19` keeps iterators in a process-local `Map<string, ShardIterator>` with a 15-min TTL (`:21`, `:75`) — this is exactly what `InMemoryOffsetStore` solves, with `groupId = streamArn`, `partitionId = shardId`, `offset = position`, plus `committedAtMs` for the TTL probe. Adopting buys: cluster-wide iterator survival across leader change (when wired over the Raft-replicated KVStore variant the same module sketches at `OffsetStore.d.ts:14-17`), `FencedOffsetStore` for replica fencing, and a free Kafka-style `reset(...)` matching DDB's `TRIM_HORIZON` / `LATEST` semantics (`ShardIteratorManager.ts:33-51`). Effort: **M** (~120 LoC adapter; `sequenceToPosition` at `:102` becomes trivial because cursor is the sequence directly). Ranked #1.
5. **`messaging/queue` `Subscriber` / `SubscribableQueue`** (`Subscriber.d.ts:60`) is the upstream-blessed shape for "long-poll for the next batch of work, ack/nack." Not a fit for `GetRecords` (which is pull-not-push and stateless across requests), but a fit for the *internal* consumers in `test/stream-consumer-integration.test.ts` and the C2 secondary-index hook described at `ChangeFeed.d.ts:13`. Effort: **M** to retrofit the test consumer; **L** to expose a parallel push API on `StreamManager`. Defer until there's a non-test consumer.

### (signal upstream) — file against distributed-core

6. **`InMemoryChangeFeed.drain(fromCursor, limit)` — non-blocking sync read API.** This is handoff #346. The 5 `@internal` accessors above all exist to synthesize one missing operation: *"give me up to N mutations starting at cursor C, without subscribing."* Concrete proposed shape:

   ```ts
   // on InMemoryChangeFeed (and ideally on ChangeFeed<K,V> as an optional method)
   interface DrainResult<K, V> {
     entries: ReadonlyArray<MutationWithCursor<K, V>>;
     nextCursor: Cursor | null;       // null when caller is at head
     evicted: boolean;                // true when fromCursor < oldestRetainedCursor
     oldestRetainedCursor: Cursor | null;
     headCursor: Cursor;              // = nextSeq, opaque
   }
   drain(fromCursor: Cursor | null, opts?: { limit?: number }): DrainResult<K, V>;
   ```

   **Why a new method, not promoting accessors:** the accessors leak the internal monotonic-int representation (`_nextSeq`, `_indexOfSeqAtLeast(number)`), forcing every consumer to re-derive cursor encoding. `drain` keeps cursors opaque (matching `Cursor = string` at `ChangeFeed.d.ts:39`) and returns the eviction signal in the result instead of as a thrown error — preserving the sync, polling consumer's right to a cheap "just tell me, don't throw" probe. **`evicted: true` replaces the pre-check at `StreamManager.ts:294`; `entries` + `nextCursor` replaces lines `:302-310`; `headCursor` replaces `_nextSeq()` at `:267`.** All 10 reach-arounds collapse to 2 `drain()` calls (one in `getRecords`, one in `getShardIterator` for the LATEST anchor) plus 1 `headCursor` read in `addRecord` — net **-7 reach-arounds**. Ranked #2 in upstream signals (in handoff impact; #1 in the broader "fix this" sense).

7. **`ChangeFeed.headCursor()` (or `latestCursor()`) on the public interface.** Distinct from `drain` because some consumers only need "where is the tail?" without reading. Today `getShardIterator` at `:267` calls `_nextSeq()` solely to anchor a `LATEST` iterator (`ShardIteratorManager.ts:37-39`). Effort upstream: **S**. Could be folded into the `drain` proposal as `headCursor` (already shown above) instead of a separate method — but the *interface* `ChangeFeed<K,V>` should expose at least one of them.

8. **`InMemoryChangeFeed` snapshot/restore hooks (`exportEntries() / importEntries()`).** The snapshot path at `StreamManager.ts:170-178` and `:220-229` exists because `InMemoryChangeFeed` has no public way to round-trip the buffer. Today we re-publish every entry on restore (`:228`), which works but re-stamps wall-clock timestamps and re-derives sequence numbers — fragile against any future invariant on the `Mutation.timestamp` field at `ChangeFeed.d.ts:60`. Upstream effort: **S**. Ranked #3 in upstream signals.

### (keep bespoke) — DDB-specific, no distributed-core analogue

9. **`projections.ts` (`projectStreamRecord`, `extractKeys`, `estimateSize`)** — `KEYS_ONLY` / `NEW_IMAGE` / `OLD_IMAGE` / `NEW_AND_OLD_IMAGES` shaping plus the `eventID` / `eventVersion` / `awsRegion` envelope (`:30`, `:67`) is wire-format glue specific to AWS DynamoDB Streams. distributed-core deliberately stays neutral on payload shape (`Mutation.value` is `V` generic at `ChangeFeed.d.ts:58`). Keep bespoke. Effort to relocate: not applicable.
10. **DDB iterator-id format** (`iter-${nextId++}` at `ShardIteratorManager.ts:58`) and the 21-digit zero-padded sequence string (`StreamManager.ts:128`) are wire contract — keep bespoke even after adopting `OffsetStore`.
11. **Single-shard model** (`describeStream` always emits one shard at `StreamManager.ts:245-251`) — bespoke; not a reuse target.

## Ranked recommendations

| Rank | Action                                                                                | Category               | Effort | Reach-arounds removed |
| ---- | ------------------------------------------------------------------------------------- | ---------------------- | ------ | --------------------- |
| 1    | File `InMemoryChangeFeed.drain()` proposal upstream (attach to handoff #346)          | signal upstream        | M (upstream)  | 7 of 10        |
| 2    | Add `headCursor()` to `ChangeFeed<K,V>` interface (or fold into `drain` result)       | signal upstream        | S      | 3 of 10               |
| 3    | Add `exportEntries()` / `importEntries()` for snapshot round-trip                     | signal upstream        | S      | snapshot path becomes lossless |
| 4    | Adopt `InMemoryOffsetStore` to replace `ShardIteratorManager`'s `Map`                 | adopt with adapter     | M      | enables cluster-wide iterators |
| 5    | Attach evicted-cursor info to local `ValidationException` (parity with `CursorEvictedError`) | adopt              | S      | 1 (semantic, not LoC) |
| 6    | Subscriber API for the C2 secondary-index hook (when one lands)                       | adopt with adapter     | L      | n/a (new functionality) |
| –    | `projections.ts` payload shaping                                                      | keep bespoke           | –      | –                     |

## Top-3 callouts

- **Top adopt:** `InMemoryOffsetStore` replacing `ShardIteratorManager.iterators` — unlocks cluster-wide iterator survival.
- **Top signal:** `InMemoryChangeFeed.drain(fromCursor, { limit })` returning `{ entries, nextCursor, evicted, headCursor }` — collapses 7 of 10 `@internal` reach-arounds at `StreamManager.ts:121, :173, :175, :189, :236, :267, :294, :302, :305, :307`.
- **Top keep-bespoke:** `projections.ts` — DDB wire-format projection has no upstream analogue and shouldn't.
