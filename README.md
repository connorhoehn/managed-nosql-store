# managed-nosql-store

Drop-in replacement for `amazon/dynamodb-local` — DynamoDB-equivalent durable KV store layered on distributed-core for cluster + leader election + replicated log. Provides PutItem/GetItem/UpdateItem/DeleteItem/Query/Scan, BatchGetItem/BatchWriteItem, TransactWriteItems/TransactGetItems, GSI support, and DDB JSON wire protocol compatibility.

## DynamoDB Parity (honest)

- **78% by op count** — equally-weighted across the AWS DDB API surface we target.
- **96% by shadow-workload weight** — same op set, weighted by actual hit count under the three shadow-workload runners (`websocket-gateway`, `videonowandlater`, `vnl-ads`).

The gap is the long tail (Backup/Restore, Export-to-S3, Global Tables admin v2, Kinesis export, DAX, Contributor Insights, Account-level limits) — none exercised by the shadow workloads. Methodology and op-by-op breakdown: [docs/parity-assessment-2026-05-06.md](docs/parity-assessment-2026-05-06.md).

## Quick Start (< 5 minutes)

### Hello World

```bash
# 1. Start the server (Docker)
docker run -p 8000:8000 ghcr.io/connorhoehn/managed-nosql-store:latest

# 2. Create hello-world.ts
cat > hello-world.ts << 'EOF'
import { DynamoDBClient, CreateTableCommand, PutItemCommand, GetItemCommand } from '@aws-sdk/client-dynamodb';

const ddb = new DynamoDBClient({
  endpoint: 'http://localhost:8000',
  region: 'local',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

async function main() {
  // Create table
  await ddb.send(new CreateTableCommand({
    TableName: 'users',
    KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
    BillingMode: 'PAY_PER_REQUEST',
  }));
  
  // Put item
  await ddb.send(new PutItemCommand({
    TableName: 'users',
    Item: { userId: { S: 'user123' }, name: { S: 'Alice' }, age: { N: '30' } },
  }));
  
  // Get item
  const result = await ddb.send(new GetItemCommand({
    TableName: 'users',
    Key: { userId: { S: 'user123' } },
  }));
  
  console.log('Retrieved:', result.Item);
}

main();
EOF

# 3. Run it
npx tsx hello-world.ts
```

**Zero code changes required** — swap `amazon/dynamodb-local` → `managed-nosql-store` in docker-compose and you're done.

### From Source

```bash
npm install
npm run build
npm start  # listens on http://localhost:8000
```

## Features

### Supported Operations

| Operation | Status | Notes |
|-----------|--------|-------|
| **Table Management** | | |
| CreateTable | ✅ | Hash + range keys, GSIs, LSIs, StreamSpecification, BillingMode |
| ListTables | ✅ | |
| DescribeTable | ✅ | |
| DeleteTable | ✅ | Drops items, GSI keyspaces, stream/TTL state; returns `TableStatus: DELETING` |
| UpdateTable | ✅ | `GlobalSecondaryIndexUpdates` (Create/Delete), synchronous backfill, 20-GSI cap |
| **Single Item Ops** | | |
| PutItem | ✅ | ConditionExpression, ReturnValues |
| GetItem | ✅ | ConsistentRead, ProjectionExpression |
| UpdateItem | ✅ | SET/ADD/REMOVE/DELETE, if_not_exists, list_append |
| DeleteItem | ✅ | ConditionExpression, ReturnValues |
| **Query & Scan** | | |
| Query | ✅ | Base table + GSI, KeyConditionExpression, FilterExpression, pagination |
| Scan | ✅ | FilterExpression, parallel scan (Segment/TotalSegments), pagination |
| **Batch Ops** | | |
| BatchGetItem | ✅ | Up to 100 items, ProjectionExpression |
| BatchWriteItem | ✅ | Up to 25 Put+Delete requests |
| **Transactions** | | |
| TransactWriteItems | ✅ | ConditionCheck/Put/Update/Delete, all-or-nothing ACID |
| TransactGetItems | ✅ | Cross-table snapshot reads |
| **Indexes** | | |
| Global Secondary Indexes (GSI) | ✅ | Up to 20 per table, KEYS_ONLY/INCLUDE/ALL projections |
| Local Secondary Indexes (LSI) | ✅ | Same PK, alternate sort key, strong consistency |
| **Expressions** | | |
| ConditionExpression | ✅ | attribute_exists/not_exists, =/</>/<=/>=/<>/BETWEEN/IN, AND/OR/NOT, size(), contains(), begins_with() |
| KeyConditionExpression | ✅ | =, <, >, <=, >=, BETWEEN, begins_with |
| UpdateExpression | ✅ | SET/ADD/REMOVE/DELETE, if_not_exists, list_append, arithmetic |
| FilterExpression | ✅ | Post-scan filtering |
| ProjectionExpression | ✅ | All read operations (GetItem/Query/Scan/Batch/Transact) |
| **Streams** | ✅ | |
| DynamoDB Streams | ✅ | NEW_IMAGE/OLD_IMAGE/KEYS_ONLY/NEW_AND_OLD_IMAGES |
| ListStreams / DescribeStream | ✅ | Per-table |
| GetShardIterator / GetRecords | ✅ | TRIM_HORIZON / LATEST / AT_SEQUENCE_NUMBER / AFTER_SEQUENCE_NUMBER. Backed by `InMemoryChangeFeed` (bounded ring) — evicted-cursor reads raise `ValidationException` |
| Stream Consumers | ✅ | At-least-once delivery, checkpointing, see `docs/streams-consumer-guide.md` |
| **Other** | | |
| TTL (UpdateTimeToLive / DescribeTimeToLive) | ✅ | Background sweeper (5-min interval), emits `REMOVE` stream events |
| Pagination | ✅ | Query/Scan with LastEvaluatedKey/ExclusiveStartKey |
| Admission control / backpressure | ✅ | `RequestThrottle` returns `ProvisionedThroughputExceededException`; tunable via `BACKPRESSURE_*` env vars |

### Data Types

✅ S (String), N (Number), B (Binary)  
✅ SS (String Set), NS (Number Set), BS (Binary Set)  
✅ M (Map), L (List)  
✅ NULL, BOOL

## Compatibility

### Wire Protocol

Speaks the DDB JSON wire protocol (`X-Amz-Target: DynamoDB_20120810.*`) — **100% compatible with @aws-sdk/client-dynamodb**.

54 operations tested end-to-end in the compat test suite (see `test/compat-sdk.test.ts`). All green.

### Differences from DynamoDB

| Feature | managed-nosql-store | Real DynamoDB |
|---------|---------------------|---------------|
| GSI consistency | **Synchronous** (always up-to-date) | Eventually consistent (lag) |
| Capacity tracking | Not tracked | ConsumedCapacity returned |
| Throttling | Admission-control (in-flight ceiling via `RequestThrottle`; returns `ProvisionedThroughputExceededException` / HTTP 429) | Provisioned/on-demand WCU/RCU limits |
| Item size limit | ✅ 400 KB | ✅ 400 KB |
| Batch size limits | ✅ 25 writes / 100 gets | ✅ 25 writes / 100 gets |
| Transaction limits | ✅ 100 items / 4 MB | ✅ 100 items / 4 MB |

### Differences from dynamodb-local

| Feature | managed-nosql-store | amazon/dynamodb-local |
|---------|---------------------|------------------------|
| GSI maintenance | Leader-elected background writer | In-process |
| Clustering | ✅ Raft-backed (`RaftClusterServer`) + in-process `MultiNodeCluster` | ❌ Single-node only |
| Anti-entropy | ✅ Periodic Merkle sync (`src/cluster/antientropy/`) | ❌ Not applicable |
| Streams | ✅ `InMemoryChangeFeed`-backed, opt-in per table via `StreamSpecification` | Opt-in per table |
| Cross-DC replication | 🟡 `GlobalTables` scaffolding + shard export (see `src/cluster/GlobalTables.ts`)¹ | ❌ Not supported |
| Persistent storage | In-memory + WAL + snapshots (PITR via `WalManager` + `SnapshotManager`) | -inMemory or -dbPath file |

¹ **Global Tables is aspirational / experimental in v0.1.0.** `src/cluster/GlobalTables.ts` is self-documented as scaffolding (top-of-file comment) — the per-attribute `LWWRegister` conflict resolution is real and tested, but the cross-DC replication path depends on a `distributed-core` `CrossDCReplicator` API surface that diverged from what the module was written against. `start()` raises an explicit "not implemented" error rather than crashing. Treat the row as a public-surface placeholder, not a shipping feature.

## Development

```bash
# Install
npm install

# Type check
npm run typecheck

# Run unit tests
npm test

# Run E2E Docker tests (requires Docker daemon — see "Running e2e-docker tests" below)
npm test -- e2e-docker.test.ts

# Run Docker compat test script
./test-docker-compat.sh

# Build
npm run build

# Start server
npm start
```

### Running e2e-docker tests

`test/e2e-docker.test.ts` boots a real container of `managed-nosql-store` and exercises the full DDB API surface end-to-end via `@aws-sdk/client-dynamodb`. It requires a running Docker daemon. The test suite is skipped automatically (with a `Colima/Docker not available — skipping e2e tests` log line) when no daemon is reachable, so it never produces a hard failure on machines without Docker.

On macOS the project uses **Colima** (not Docker Desktop). One-time setup:

```bash
# Install Colima + the Docker CLI (if not already present)
brew install colima docker

# Start the VM (defaults are fine; bump CPU/RAM if you run heavy workloads)
colima start

# Sanity-check
colima status
docker info
```

Once Colima is running, the e2e suite will execute against a freshly-built container:

```bash
npm test -- e2e-docker.test.ts
```

Notes:
- The `beforeAll` hook runs `docker build -t managed-nosql-store:e2e-test .` and `docker run -d -p 8003:8000 ...` against the project's `Dockerfile`. The container is torn down in `afterAll`.
- If you need to rebuild from scratch, remove the cached image first: `docker rmi managed-nosql-store:e2e-test`.
- To stop Colima when done: `colima stop`.

## Deployment

### Docker Image

Built automatically in CI and pushed to `ghcr.io/connorhoehn/managed-nosql-store:latest`.

Tags:
- `latest` — most recent commit on main
- `vX.Y.Z` — semver releases
- `main-<sha>` — per-commit builds

See `.planning/ci/github-actions-proposal.yml` for the CI/CD pipeline (operator to commit to `.github/workflows/ci.yml`).

### Kubernetes / Helm

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dynamodb
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: dynamodb
          image: ghcr.io/connorhoehn/managed-nosql-store:latest
          ports:
            - containerPort: 8000
          env:
            - name: PORT
              value: "8000"
            - name: HOST
              value: "0.0.0.0"
```

## Examples

### Query with GSI

```typescript
// Query GSI by status
const result = await ddb.send(new QueryCommand({
  TableName: 'orders',
  IndexName: 'by-status',
  KeyConditionExpression: '#status = :status',
  ExpressionAttributeNames: { '#status': 'status' },
  ExpressionAttributeValues: { ':status': { S: 'pending' } },
  Limit: 20,
}));
```

### Conditional Update

```typescript
// Increment counter only if < 100
await ddb.send(new UpdateItemCommand({
  TableName: 'counters',
  Key: { counterId: { S: 'views' } },
  UpdateExpression: 'ADD #count :inc',
  ConditionExpression: '#count < :max',
  ExpressionAttributeNames: { '#count': 'count' },
  ExpressionAttributeValues: { ':inc': { N: '1' }, ':max': { N: '100' } },
}));
```

### Stream Consumer

See `examples/stream-consumer.ts` and `docs/streams-consumer-guide.md` for a complete example with checkpointing and crash recovery.

## Operational Dashboard

The server ships a built-in web dashboard at `GET /dashboard` (same port as the DDB endpoint, default 8000).

```
# Start the server
npm run build && node dist/main.js

# Open the dashboard
open http://localhost:8000/dashboard
```

The dashboard auto-refreshes every 3 seconds and shows:

| Panel | Description |
|---|---|
| **Total Operations** | Cumulative op count since startup |
| **Ops / sec** | 60-second rolling RPS average |
| **Latency p50 / p95 / p99** | Aggregated across all operation types |
| **Errors** | Count of 4xx/5xx responses |
| **GSI Lag** | Always 0 ms (synchronous GSI writes) |
| **Tables** | Per-table item count + estimated size |
| **Operation Latency** | Per-operation p50/p95/p99 breakdown |

The metrics JSON is also available at `GET /dashboard/metrics` for scripting:

```bash
curl http://localhost:8000/dashboard/metrics | jq .
```

Example output:
```json
{
  "uptimeSeconds": 42.3,
  "opsTotal": { "PutItem": 150, "Query": 80, "GetItem": 200 },
  "opsPerSec": 7.2,
  "latency": {
    "PutItem":  { "p50": 0.1, "p95": 0.4, "p99": 1.2, "count": 150 },
    "Query":    { "p50": 0.3, "p95": 0.9, "p99": 2.1, "count": 80 }
  },
  "errors": 0,
  "tables": {
    "users": { "itemCount": 1024, "estimatedBytes": 204800, "gsiLagMs": 0 }
  }
}
```

## Migration from dynamodb-local

1. Swap `image: amazon/dynamodb-local` → `image: ghcr.io/connorhoehn/managed-nosql-store:latest` in docker-compose
2. Remove `-command` flags (managed-nosql-store uses env vars `PORT`/`HOST`)
3. No code changes required

See `.planning/migration/websocket-gateway-playbook.md` for a full migration example.

## Documentation

| Doc | Description |
|-----|-------------|
| [API Reference](docs/api-reference.md) | All operations with request/response shapes |
| [Streams Consumer Guide](docs/streams-consumer-guide.md) | At-least-once delivery, checkpointing, crash recovery |
| [Dashboard Guide](docs/dashboard-guide.md) | Operational dashboard and metrics API |
| [Benchmark Results](docs/benchmark-results.md) | Throughput + latency vs dynamodb-local |
| [Stress Test Results](docs/stress-test-results.md) | Hot partition, high-cardinality GSI, large items |
| [Cluster Replication Design](docs/cluster-replication-design.md) | Multi-node replication architecture |
| [Backup & PITR Design](docs/backup-pitr-design.md) | Snapshot + WAL design |

### Architecture Decision Records

| ADR | Decision |
|-----|----------|
| [ADR-001](docs/adr/ADR-001-in-memory-storage.md) | In-memory Map storage |
| [ADR-002](docs/adr/ADR-002-synchronous-gsi-writes.md) | Synchronous GSI writes (always 0ms lag) |
| [ADR-003](docs/adr/ADR-003-ddb-json-wire-protocol.md) | DynamoDB JSON wire protocol compatibility |
| [ADR-004](docs/adr/ADR-004-stream-sequence-numbers.md) | Stream sequence number design |
| [ADR-005](docs/adr/ADR-005-in-process-cluster.md) | In-process cluster vs distributed Raft |

## Current Status

**v0.1.0** — first semver release. See [CHANGELOG.md](CHANGELOG.md) for the
full breakdown.

**Phase 1-7 Complete** ✅
- All CRUD operations (Put/Get/Update/Delete/Query/Scan/Batch/Transact)
- Expressions (Condition/Update/KeyCondition/Filter/Projection)
- Indexes (GSI up to 20 + LSI up to 5, all projection types)
- Streams (projections + iterators + GetRecords + at-least-once consumer guide), wired over the wire
- TTL with background sweeper (O(log N + k)), `UpdateTimeToLive` / `DescribeTimeToLive` wired
- Table management: Create / Describe / List / Delete / Update (GSI add/remove)
- DDB JSON wire protocol (54 ops tested)
- Docker image as drop-in replacement
- Operational dashboard + metrics API (now includes throttling + backpressure stats)
- Benchmark harness + stress tests
- Property-based consistency tests (1000 random seeds)
- Multi-node in-process cluster with leader failover

**Phase 8 — Landed**
- ✅ Backup/restore + point-in-time recovery (`SnapshotManager` + `WalManager`)
- ✅ Distributed Raft consensus (`RaftClusterServer`, `DynamoStateMachine`)
- ✅ Full-data Raft snapshots (v2 envelope, streaming chunk export)
- ✅ Anti-entropy / Merkle sync, now over distributed-core's HTTP `MerkleTransport`
- ✅ Partition routing (`PartitionRouter` on distributed-core `HashPlacement`)
- 🟡 Global Tables — **aspirational / experimental** (see footnote ¹ above)
- ✅ Admission control / backpressure (`RequestThrottle`, HTTP 429)
- ✅ HTTP body size + slow-loris guards via distributed-core `AdmissionHttpServer`
- ✅ DeleteTable / UpdateTable (add/remove GSI)
- ✅ Handler-boundary input validation (TableName regex, expression length, depth, attribute-name limits)
- ✅ Prototype-pollution defense in expression placeholder/name resolution
- ✅ ConsistentRead / Select / ReturnConsumedCapacity wired (request side; ConsumedCapacity not yet computed)

**Known issues for v0.1.0** — see [CHANGELOG.md](CHANGELOG.md) "Known Issues".

## License

MIT (or match distributed-core license — operator to decide)
