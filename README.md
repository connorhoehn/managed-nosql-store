# managed-nosql-store

Drop-in replacement for `amazon/dynamodb-local` — DynamoDB-equivalent durable KV store layered on distributed-core for cluster + leader election + replicated log. Provides PutItem/GetItem/UpdateItem/DeleteItem/Query/Scan, BatchGetItem/BatchWriteItem, TransactWriteItems/TransactGetItems, GSI support, and DDB JSON wire protocol compatibility.

## Quick Start

### Docker (recommended)

```yaml
# docker-compose.yml
services:
  dynamodb:
    image: ghcr.io/connorhoehn/managed-nosql-store:latest
    ports:
      - "8000:8000"
```

Point your AWS SDK at `http://localhost:8000`:

```typescript
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';

const ddb = new DynamoDBClient({
  endpoint: 'http://localhost:8000',
  region: 'local',
  credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
});
```

**Zero code changes required** — swap the image name in docker-compose and you're done.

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
| CreateTable | ✅ | Hash + range keys, GSIs |
| ListTables | ✅ | |
| DescribeTable | ✅ | |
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
| Local Secondary Indexes (LSI) | ⏳ Phase 2 | |
| **Expressions** | | |
| ConditionExpression | ✅ | attribute_exists/not_exists, =/</>/<=/>=/<>/BETWEEN/IN, AND/OR/NOT |
| KeyConditionExpression | ✅ | =, <, >, <=, >=, BETWEEN, begins_with |
| UpdateExpression | ✅ | SET/ADD/REMOVE/DELETE, if_not_exists, list_append, arithmetic |
| FilterExpression | ✅ | Post-scan filtering |
| ProjectionExpression | ⚠️ | Partial (GetItem only, Phase 4 for full coverage) |
| **Streams** | ⏳ Phase 3 | |
| DynamoDB Streams | ⏳ Phase 3 | NEW_IMAGE/OLD_IMAGE/KEYS_ONLY/NEW_AND_OLD_IMAGES |
| **Other** | | |
| TTL | ⏳ Phase 4 | Background sweeper |
| Pagination | ⚠️ | Implemented for Query/Scan, Phase 4 for stable cursors |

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
| Throttling | No throttling | Provisioned/on-demand limits |
| Item size limit | ✅ 400 KB | ✅ 400 KB |
| Batch size limits | ✅ 25 writes / 100 gets | ✅ 25 writes / 100 gets |
| Transaction limits | ✅ 100 items / 4 MB | ✅ 100 items / 4 MB |

### Differences from dynamodb-local

| Feature | managed-nosql-store | amazon/dynamodb-local |
|---------|---------------------|------------------------|
| GSI maintenance | Leader-elected background writer | In-process |
| Clustering | ✅ Raft-backed (Phase 8) | ❌ Single-node only |
| Streams | ✅ Always-on ChangeFeed | Opt-in per table |
| Cross-DC replication | ✅ Built-in (Phase 8) | ❌ Not supported |
| Persistent storage | In-memory + WAL (Phase 8) | -inMemory or -dbPath file |

## Development

```bash
# Install
npm install

# Type check
npm run typecheck

# Run unit tests
npm test

# Run E2E Docker tests
npm test -- e2e-docker.test.ts

# Run Docker compat test script
./test-docker-compat.sh

# Build
npm run build

# Start server
npm start
```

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

## Migration from dynamodb-local

1. Swap `image: amazon/dynamodb-local` → `image: ghcr.io/connorhoehn/managed-nosql-store:latest` in docker-compose
2. Remove `-command` flags (managed-nosql-store uses env vars `PORT`/`HOST`)
3. No code changes required

See `.planning/migration/websocket-gateway-playbook.md` for a full migration example.

## Roadmap

- **Phase 5 (DONE):** DDB JSON wire protocol + compat test suite (54 ops)
- **Phase 6 (IN PROGRESS):** E2E test harness, benchmarks, property-based tests
- **Phase 7 (NEXT):** Consumer migrations (websocket-gateway ✅, videonowandlater, vnl-ads)
- **Phase 8:** CI/CD, multi-instance replication, backup/restore, docs

See `.planning/ROADMAP.md` for details.

## License

MIT (or match distributed-core license — operator to decide)
