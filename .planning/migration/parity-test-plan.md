# Migration Parity Test Plan

> Task 1728. Shadow-write strategy for validating managed-nosql-store against
> amazon/dynamodb-local before consumer migration.

---

## Goal

Before any consumer switches its `endpoint` from `dynamodb-local` to
`managed-nosql-store`, we need evidence that both systems return identical
responses for that consumer's real workload.

---

## Shadow-Write Architecture

```
Consumer App
    │
    ├──── PutItem/GetItem/Query/etc ────▶ managed-nosql-store (primary)
    │                                          │
    │                                          └──── shadow-write ────▶ dynamodb-local
    │                                          │
    └──── compare responses ◀─────────────────┘
```

The `ShadowWriter` wrapper intercepts every DDB SDK call and:
1. Executes the call against managed-nosql-store (primary) and returns its response.
2. Asynchronously replays the same call against dynamodb-local.
3. Compares the responses and logs any divergence.
4. Never blocks the primary response.

---

## Implementation: ShadowWriter (test/shadow/ShadowWriter.ts)

```typescript
class ShadowWriter {
  constructor(
    private primary: DynamoDBClient,    // managed-nosql-store
    private shadow: DynamoDBClient,     // dynamodb-local
    private reporter: DivergenceReporter,
  ) {}

  async send<T>(cmd: Command<T>): Promise<T> {
    const [primaryResult] = await Promise.allSettled([
      this.primary.send(cmd),
      this.replayOnShadow(cmd),
    ]);
    return primaryResult.status === 'fulfilled'
      ? primaryResult.value
      : Promise.reject((primaryResult as any).reason);
  }

  private async replayOnShadow<T>(cmd: Command<T>): Promise<void> {
    try {
      const shadowResult = await this.shadow.send(cmd);
      // Compare with primary — run asynchronously
      this.reporter.compare(cmd.constructor.name, primaryResult, shadowResult);
    } catch (err) {
      this.reporter.shadowError(cmd.constructor.name, err);
    }
  }
}
```

---

## Per-Consumer Test Plan

### websocket-gateway (14 tables, 3 GSIs)

| Test scenario | Operations | Volume |
|---|---|---|
| User follows another user | PutItem + GSI Query (followee-index) | 500 pairs |
| Create post + fetch by room | PutItem + Query (sort key range) | 1000 posts |
| Add comment with condition | PutItem (attribute_not_exists) | 500 |
| BatchWriteItem social-outbox | BatchWriteItem (25-item batches) | 20 batches |
| Update reaction count | UpdateItem (ADD count :n) | 500 |

**Duration:** 24h shadow run with workload replay.
**Pass criteria:** 0 divergences on response bodies (Keys, Item, Items, Count);
error codes match; response times within 2× for p95.

### videonowandlater (5 GSIs, single-table)

| Test scenario | Operations |
|---|---|
| Session lifecycle (GSI1 status lookup) | PutItem + GSI Query (STATUS#LIVE) |
| Story view count increment | UpdateItem (ADD storyViewCount :n) |
| Chat message fetch (begins_with SK) | Query (PK = :pk AND begins_with(SK, :p)) |

### vnl-ads (electrodb, 2 GSIs)

| Test scenario | Operations |
|---|---|
| Campaign CRUD | PutItem/GetItem/UpdateItem |
| Assignment query by advertiser | GSI1 Query |
| Analytics event append | BatchWriteItem |

---

## Divergence Reporter

Divergences are written to `logs/shadow-divergences-<consumer>-<date>.jsonl`:

```json
{"ts": "...", "op": "PutItem", "primary": {...}, "shadow": {...}, "diff": [...]}
```

At the end of the 24h run, a summary report is generated:
- Total ops sent
- Divergence count + rate
- Most common divergence types
- P95 latency delta

**Pass threshold:** < 0.01% divergence rate; all divergences reviewed and
classified as known-acceptable (e.g. TTL timing, ordering of SS/NS elements).

---

## Run Command

```bash
# Start both servers
docker compose -f docker-compose.example.yml up -d          # managed-nosql-store on 8000
docker run -p 8001:8000 amazon/dynamodb-local -inMemory     # dynamodb-local on 8001

# Run shadow test for websocket-gateway workload
npx tsx test/shadow/run-websocket-gateway.ts \
  --primary http://localhost:8000 \
  --shadow http://localhost:8001 \
  --duration 3600 \
  --report logs/shadow-wsg-$(date +%Y%m%d).jsonl
```
