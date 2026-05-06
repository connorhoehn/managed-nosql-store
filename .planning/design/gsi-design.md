# GSI Design — Async Write Replication

> Task 1703. Specifies GSI maintenance strategy, consistency model, and
> sequence diagram for managed-nosql-store.

---

## Overview

Global Secondary Indexes (GSIs) are eventually-consistent secondary views of a
base table. On every write to the base table, an async index-write event is
emitted via `ChangeFeed`. A leader-elected GSI maintainer consumes the feed
and writes to the GSI partition.

This matches real DynamoDB GSI behavior (eventually consistent, best-effort lag
< 1s under normal load).

---

## Sequence Diagram

```
Client                  Base TableStore         ChangeFeed          GSI Maintainer          GSI Store
  │                          │                       │                     │                     │
  │──PutItem(item)──────────▶│                       │                     │                     │
  │                          │──put(item)──────────▶ │                     │                     │
  │                          │                       │──append(mutation)──▶│                     │
  │◀─── OK ─────────────────│                       │                     │                     │
  │                          │                       │  (async)            │                     │
  │                          │                       │                     │──write(gsi_item)───▶│
  │                          │                       │                     │◀──OK ───────────────│
  │                          │                       │                     │──advance_cursor()──▶│
```

---

## Mutation Payload

Each `ChangeFeed` mutation entry carries:

```typescript
interface GSIMutation {
  type: 'PUT' | 'DELETE';
  tableName: string;
  newImage?: Item;       // full item after write (PUT)
  oldImage?: Item;       // full item before write (DELETE/UPDATE)
  keys: Key;            // base table PK + SK
  timestamp: string;    // HLC timestamp
}
```

---

## Leader Election for GSI Maintainer

One leader per GSI is elected via `distributed-core`'s `ClusterLeaderElection`.
Only the leader processes mutations from the ChangeFeed cursor; followers watch
but do not write.

On leader failover:
1. New leader reads its last committed cursor from the GSI cursor store.
2. Replays any mutations from that cursor to HEAD.
3. Begins processing live mutations.

This guarantees at-least-once delivery of index writes.

---

## GSI Storage

Each GSI is stored as a separate `ItemStore` partition keyed by
`(indexHashKey, indexSortKey)`. The GSI partition contains:

- **KEYS_ONLY** projection: GSI keys + base table keys only.
- **INCLUDE** projection: GSI keys + base table keys + specified non-key attrs.
- **ALL** projection: full item copy.

The GSI item's "primary key" is `(gsiHashKey, gsiSortKey)`. The base table's
PK/SK are always included (needed to retrieve the full item).

---

## Consistency Window Target

- **Target lag**: < 500ms under normal write load (single writer, no backpressure).
- **Worst case**: 5s during leader failover or high write throughput.
- **Monitoring**: GSI lag exposed as a metric (`dc_gsi_lag_ms` histogram per
  table+indexName) scraped by the embedded Prometheus endpoint.

This matches DynamoDB's production behavior documentation ("typically propagated
within a second under low load").

---

## Implementation Notes

1. GSI writes are idempotent: write the full projection on every mutation.
   Duplicate delivery from at-least-once semantics is safe.
2. GSI deletes: when an item is deleted from the base table, the corresponding
   GSI entry must also be deleted. The mutation carries `oldImage` so the
   GSI maintainer can derive the old GSI key.
3. GSI updates: when an item's GSI key attributes change, the maintainer must
   DELETE the old GSI entry and PUT the new one (two writes).
4. Sparse GSIs: if the item does not have the GSI hash key attribute, it is
   not indexed. The maintainer skips it.

---

## Phase Timeline

| Phase | Work |
|---|---|
| Phase 2 | Implement GSI maintainer + GSI storage + single GSI per table |
| Phase 3 | Multi-GSI (up to 5 per table) |
| Phase 3+ | Multi-GSI (up to 20 per table) |
