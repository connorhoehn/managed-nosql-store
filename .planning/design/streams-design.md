# DDB Streams Design — Wrapping distributed-core ChangeFeed

> Task 1707. Specifies DDB Streams compatibility layer on top of ChangeFeed.

---

## Architecture

```
Write path                        Read path
─────────                         ──────────
Client                            Stream Consumer
  │                                     │
  ├─PutItem/UpdateItem/DeleteItem        ├─ListStreams
  │     │                               ├─DescribeStream
  │     ▼                               ├─GetShardIterator
  │  ItemStore                          │    (TRIM_HORIZON / LATEST /
  │     │                               │     AT_SEQUENCE_NUMBER /
  │     ├──emit mutation──▶ ChangeFeed   │     AFTER_SEQUENCE_NUMBER)
  │     │                       │       ├─GetRecords
  │     │                       │       │
  │     │                       └───────▶ StreamManager
  │     │                               │  - shard lookup
  │     │                               │  - iterator cursor
  │     │                               │  - view type projection
```

---

## Stream ARN Format

```
arn:aws:dynamodb:local:000000000000:table/<tableName>/stream/<ISO8601timestamp>
```

Example:
```
arn:aws:dynamodb:local:000000000000:table/social-posts/stream/2026-05-06T00:00:00.000Z
```

---

## Shard Model

Each table has one open shard at a time (single-node model). Shard IDs are
`shardId-<tableName>-<epochMs>`. Shards are sealed when a table is deleted or
`DescribeStream` reports `DISABLED`.

In cluster mode (Phase 8), shards map 1:1 to partitions.

---

## Sequence Numbers

Sequence numbers are 21-digit monotonically increasing strings, derived from:
```
zeroPad(mutationIndex, 21)  // e.g. "000000000000000000001"
```

This matches the DDB Streams wire format (string, not number).

---

## View Types and Projections

| StreamViewType | Event contains |
|---|---|
| KEYS_ONLY | Only the table's PK+SK attributes |
| NEW_IMAGE | Complete item after the write |
| OLD_IMAGE | Complete item before the write (requires pre-image capture) |
| NEW_AND_OLD_IMAGES | Both new and old images |

Pre-image capture: before every write, the old item is read from `ItemStore`
and stored alongside the new item in the `ChangeFeed` mutation entry.

---

## GetRecords Event Shape (DDB Streams wire format)

```json
{
  "Records": [
    {
      "eventID": "1",
      "eventVersion": "1.1",
      "eventSource": "aws:dynamodb",
      "awsRegion": "local",
      "dynamodb": {
        "ApproximateCreationDateTime": 1746489600,
        "Keys": {
          "roomId": { "S": "room1" },
          "postId": { "S": "p1" }
        },
        "NewImage": {
          "roomId": { "S": "room1" },
          "postId": { "S": "p1" },
          "body": { "S": "hello" }
        },
        "OldImage": null,
        "SequenceNumber": "000000000000000000001",
        "SizeBytes": 42,
        "StreamViewType": "NEW_AND_OLD_IMAGES"
      },
      "eventName": "INSERT"
    }
  ],
  "NextShardIterator": "..."
}
```

`eventName` values: `INSERT` (no old image), `MODIFY` (both images), `REMOVE` (no new image).

---

## ShardIterator Expiry

Shard iterators expire after 15 minutes (DDB spec). The `StreamManager` stores
iterators in an in-memory TTL map (`InMemoryTTLStore` with 15-min TTL).

---

## Implementation Plan

| Component | File | Phase |
|---|---|---|
| `StreamManager` | `src/streams/StreamManager.ts` | Phase 3 |
| `ChangeFeedAdapter` | `src/streams/ChangeFeedAdapter.ts` | Phase 3 |
| Pre-image capture in `ItemStore` | `src/store/ItemStore.ts` | Phase 3 |
| `GetShardIterator` handler | `src/operations/get-shard-iterator.ts` | Phase 3 |
| `GetRecords` handler | `src/operations/get-records.ts` | Phase 3 |
| `DescribeStream` / `ListStreams` | `src/operations/describe-stream.ts` | Phase 3 |
| Shard iterator TTL (15min) | reuse `InMemoryTTLStore` | Phase 3 |

---

## At-Least-Once Delivery

Consumers must checkpoint their sequence number after each `GetRecords` call.
On restart, they resume from the checkpointed sequence number using
`AT_SEQUENCE_NUMBER` or `AFTER_SEQUENCE_NUMBER`.

The `ChangeFeed` ring buffer holds mutations; consumers that fall behind the
ring buffer's head will receive `CursorEvictedError` and must restart from
`TRIM_HORIZON` (if the WAL is intact) or accept data loss.

WAL-backed `ChangeFeed` (Phase 8) eliminates this risk for production deployments.
