# Shadow Test Harness

Shadow-write testing validates that `managed-nosql-store` returns identical responses to `amazon/dynamodb-local` for real consumer workloads before migration.

## Architecture

```
Consumer Workload Simulator
    │
    ├──── PutItem/Query/etc ────▶ managed-nosql-store (primary, port 8000)
    │                                  │
    │                                  └──── shadow-write ────▶ dynamodb-local (shadow, port 8001)
    │                                  │
    └──── compare responses ◀──────────┘
```

The `ShadowWriter` intercepts every DDB SDK call, executes it against the primary, asynchronously replays it on the shadow, and compares responses. Divergences are logged to `logs/shadow-*.jsonl`.

## Setup

```bash
# Terminal 1: Start managed-nosql-store
docker compose up managed-nosql-store

# Terminal 2: Start amazon/dynamodb-local on different port
docker run -p 8001:8000 amazon/dynamodb-local -inMemory

# Terminal 3: Run shadow tests
npm run shadow:websocket-gateway  # or videonowandlater, vnl-ads
```

## Per-Consumer Tests

### websocket-gateway (14 tables, 3 GSIs)

```bash
PRIMARY_ENDPOINT=http://localhost:8000 \
SHADOW_ENDPOINT=http://localhost:8001 \
DURATION=60 \
npx tsx test/shadow/run-websocket-gateway.ts
```

**Scenarios covered:**
- User follows (PutItem + ConditionExpression)
- GSI Query (followeeId-followerId-index)
- Create post + fetch by room (PutItem + Query with sort key range)
- Batch write to outbox (BatchWriteItem, 25-item batches)
- Update reaction count (UpdateItem ADD)

### videonowandlater (single-table, 5 GSIs)

```bash
DURATION=60 npx tsx test/shadow/run-videonowandlater.ts
```

**Scenarios covered:**
- Session lifecycle (GSI1 status lookup)
- Story view count increment (UpdateItem ADD)
- Chat message fetch (begins_with SK)

### vnl-ads (electrodb, 2 GSIs)

```bash
DURATION=60 npx tsx test/shadow/run-vnl-ads.ts
```

**Scenarios covered:**
- Campaign CRUD (PutItem/GetItem)
- Assignment query by advertiser (GSI1 Query)
- Analytics event append (BatchWriteItem)

## Output

Each test produces:
1. **JSONL log**: `logs/shadow-<consumer>-<timestamp>.jsonl` — one line per divergence
2. **Summary report**: `logs/shadow-<consumer>-<timestamp>-summary.md` — pass/fail + stats

### Pass Criteria

- Divergence rate < 0.01% (1 in 10,000 operations)
- Zero shadow errors (shadow should always succeed if primary succeeds)
- P95 latency delta within 2× (shadow may be slower, but not by orders of magnitude)

### Example Summary

```
# Shadow Test Summary

Date: 2026-05-06T15:30:00.000Z
Total operations: 6000
Divergences: 0 (0.0000%)
Shadow errors: 0
P95 latency delta: 12.45ms

## Pass criteria
- Divergence rate < 0.01%: ✅ PASS
- Shadow errors: ✅ PASS
```

## 24-Hour Continuous Run

For production-readiness validation, run each consumer test for 24h:

```bash
DURATION=86400 npx tsx test/shadow/run-websocket-gateway.ts
```

This generates ~8.64M operations (at 100 ops/sec). Any divergence at this scale must be investigated and classified as:
- **Acceptable**: SS/NS element ordering, TTL timing variance
- **Unacceptable**: incorrect query results, missing items, wrong counts

## Troubleshooting

**Q: Shadow test fails with connection refused**  
A: Ensure both servers are running on ports 8000 (managed-nosql-store) and 8001 (dynamodb-local).

**Q: High divergence rate (>1%)**  
A: Check the `.jsonl` log for common patterns. Most likely causes:
- GSI eventually-consistent reads (managed-nosql-store GSI writes are synchronous in current impl)
- AttributeValue type serialization differences
- Sort order differences for SS/NS types

**Q: Shadow errors but primary succeeds**  
A: This indicates a feature gap — managed-nosql-store supports something dynamodb-local doesn't, or vice versa. Review the error message in the log.
