# managed-nosql-store

A self-hosted, DynamoDB-compatible KV store. Speaks the DDB JSON wire protocol so any `@aws-sdk/client-dynamodb` client works unchanged — point it at this server instead of AWS.

Runs as a single container (drop-in for `amazon/dynamodb-local`) or as a clustered StatefulSet on Kubernetes with Raft consensus, durable WAL + snapshots, and a built-in operational dashboard.

---

## Quick Start

### 1. Run the server

```bash
docker run --rm -p 8000:8000 ghcr.io/connorhoehn/managed-nosql-store:latest
```

Server is up on `http://localhost:8000`. The healthcheck (`HEALTHCHECK` in the image) becomes healthy within a few seconds.

### 2. Talk to it with any AWS SDK

```bash
# AWS CLI
aws dynamodb list-tables \
  --endpoint-url http://localhost:8000 \
  --region local
```

```typescript
// Node — @aws-sdk/client-dynamodb
import { DynamoDBClient, CreateTableCommand, PutItemCommand, GetItemCommand } from '@aws-sdk/client-dynamodb';

const ddb = new DynamoDBClient({
  endpoint: 'http://localhost:8000',
  region: 'local',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

await ddb.send(new CreateTableCommand({
  TableName: 'users',
  KeySchema: [{ AttributeName: 'userId', KeyType: 'HASH' }],
  AttributeDefinitions: [{ AttributeName: 'userId', AttributeType: 'S' }],
  BillingMode: 'PAY_PER_REQUEST',
}));

await ddb.send(new PutItemCommand({
  TableName: 'users',
  Item: { userId: { S: 'u-1' }, name: { S: 'Alice' } },
}));

const { Item } = await ddb.send(new GetItemCommand({
  TableName: 'users',
  Key: { userId: { S: 'u-1' } },
}));
console.log(Item);
```

Any SDK that speaks the DDB JSON wire protocol works (Go, Python boto3, Java, Rust). Credentials are accepted but not validated — pass anything.

### 3. Open the dashboard

```
http://localhost:8000/dashboard
```

Live ops/sec, latency p50/p95/p99, per-table item counts, error rate. Metrics JSON at `GET /dashboard/metrics`.

---

## Docker

### docker-compose

```yaml
services:
  ddb:
    image: ghcr.io/connorhoehn/managed-nosql-store:latest
    ports:
      - "8000:8000"
    environment:
      PORT: "8000"
      HOST: "0.0.0.0"
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://localhost:8000/ --post-data '{}' --header 'X-Amz-Target: DynamoDB_20120810.ListTables' --header 'Content-Type: application/x-amz-json-1.0' || exit 1"]
      interval: 5s
      timeout: 3s
      retries: 5
```

A ready-to-use example is at `docker-compose.example.yml`. For a 3-node Raft cluster on your laptop (no Kubernetes), use `docker-compose-cluster.example.yml` — it brings up `ddb-0`/`ddb-1`/`ddb-2` on ports 8000/8001/8002 with persistent volumes for each node's Raft log.

### Migrating from `amazon/dynamodb-local`

Swap the image and drop the `command:` flags — env vars replace them:

```diff
-  image: amazon/dynamodb-local
-  command: ["-jar", "DynamoDBLocal.jar", "-inMemory", "-port", "8000"]
+  image: ghcr.io/connorhoehn/managed-nosql-store:latest
+  environment:
+    PORT: "8000"
+    HOST: "0.0.0.0"
```

Client code does not change.

### Building the image

This project does not ship a CI pipeline — there is no auto-published `ghcr.io/...` tag to pull. Build the image locally and push to whatever registry you operate.

The Dockerfile is multi-stage, runs as a non-root `app` user, and ships with a built-in `HEALTHCHECK` against `GET /`. Single-arch (host platform):

```bash
docker build -t managed-nosql-store:local .
```

Multi-arch (works on Apple Silicon / AWS Graviton without emulation):

```bash
docker buildx create --use --name multiarch || true
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -t managed-nosql-store:local \
  --load \
  .
```

The compose examples reference `ghcr.io/connorhoehn/managed-nosql-store:latest` for convenience — swap that for `managed-nosql-store:local` (or your private registry tag) after building.

---

## Kubernetes

Two deployment shapes: **single-node** (ephemeral, like dynamodb-local) and **clustered** (Raft, 3+ replicas, durable).

### Single-node Deployment

For dev/test/CI. No replication, no durability across pod restarts.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ddb
spec:
  replicas: 1
  selector: { matchLabels: { app: ddb } }
  template:
    metadata: { labels: { app: ddb } }
    spec:
      containers:
        - name: ddb
          image: ghcr.io/connorhoehn/managed-nosql-store:latest
          ports: [{ containerPort: 8000, name: http }]
          env:
            - { name: PORT, value: "8000" }
            - { name: HOST, value: "0.0.0.0" }
          readinessProbe:
            httpGet: { path: /, port: http }
            periodSeconds: 5
          resources:
            requests: { cpu: 100m, memory: 256Mi }
            limits:   { cpu: "1",  memory: 1Gi }
---
apiVersion: v1
kind: Service
metadata: { name: ddb }
spec:
  selector: { app: ddb }
  ports: [{ port: 8000, targetPort: http, name: http }]
```

Apps in-cluster reach it at `http://ddb:8000`.

### Clustered StatefulSet (3-node Raft)

Production shape. Writes go through Raft consensus; the leader applies and replicates to followers. Followers redirect writes to the leader. Survives single-node failure.

```yaml
apiVersion: v1
kind: Service
metadata: { name: ddb-peers }     # headless service for peer DNS
spec:
  clusterIP: None
  selector: { app: ddb }
  ports:
    - { port: 8000, name: http }
    - { port: 9000, name: raft }
---
apiVersion: v1
kind: Service
metadata: { name: ddb }           # client-facing service
spec:
  selector: { app: ddb }
  ports: [{ port: 8000, targetPort: http, name: http }]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: { name: ddb }
spec:
  serviceName: ddb-peers
  replicas: 3
  selector: { matchLabels: { app: ddb } }
  template:
    metadata: { labels: { app: ddb } }
    spec:
      containers:
        - name: ddb
          image: ghcr.io/connorhoehn/managed-nosql-store:latest
          ports:
            - { containerPort: 8000, name: http }
            - { containerPort: 9000, name: raft }
          env:
            - { name: PORT,             value: "8000" }
            - { name: HOST,             value: "0.0.0.0" }
            - { name: CLUSTER_PORT,     value: "9000" }
            - { name: DATA_DIR,         value: "/var/lib/ddb/raft" }
            # NODE_ID and ANNOUNCE_ADDRESS resolve per-pod from the
            # StatefulSet ordinal hostname (ddb-0, ddb-1, ddb-2).
            - name: NODE_ID
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: ANNOUNCE_ADDRESS
              value: "$(NODE_ID).ddb-peers"
            - name: CLUSTER_NODES
              value: "ddb-0,ddb-1,ddb-2"
            - name: CLUSTER_SEEDS
              value: "ddb-0.ddb-peers:9000,ddb-1.ddb-peers:9000,ddb-2.ddb-peers:9000"
          readinessProbe:
            httpGet: { path: /, port: http }
            periodSeconds: 5
          volumeMounts:
            - { name: data, mountPath: /var/lib/ddb }
          resources:
            requests: { cpu: 500m, memory: 1Gi }
            limits:   { cpu: "2",  memory: 4Gi }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        accessModes: ["ReadWriteOnce"]
        resources: { requests: { storage: 20Gi } }
```

Notes:
- `CLUSTER_NODES` lists every peer's `NODE_ID` (including self). For a 5-node cluster, add `ddb-3,ddb-4` and a matching pair to `CLUSTER_SEEDS`.
- `ANNOUNCE_ADDRESS` must be reachable by all peers. With a headless service, `<pod-name>.<service>` resolves to the pod IP.
- `DATA_DIR` lives on a `PersistentVolumeClaim` so the Raft log and snapshots survive pod restarts.
- All data lives in memory at runtime — size memory for your working set. The WAL + snapshots protect against process restart, not OOM.

### TLS between Raft peers (optional)

Set `CLUSTER_TLS_CERT`, `CLUSTER_TLS_KEY`, and (for mTLS) `CLUSTER_TLS_CA` to PEM paths inside the pod. Mount the certs via a `Secret`.

---

## Configuration

All configuration is via environment variables.

### Core

| Var | Default | Notes |
|-----|---------|-------|
| `PORT` | `8000` | HTTP API port |
| `HOST` | `0.0.0.0` | HTTP bind address |

### Clustered mode (set `NODE_ID` to enable)

| Var | Default | Notes |
|-----|---------|-------|
| `NODE_ID` | — | Unique node id. **Setting this enables Raft.** |
| `CLUSTER_NODES` | — | Comma-separated peer node IDs (including self) |
| `CLUSTER_PORT` | `9000` | TCP port for Raft transport |
| `CLUSTER_SEEDS` | — | Comma-separated `host:port` peer seeds |
| `ANNOUNCE_ADDRESS` | `127.0.0.1` | Address advertised to peers |
| `DATA_DIR` | `./data/raft` | Raft log + snapshot directory |
| `CLUSTER_TLS_CERT` | — | PEM cert for in-flight encryption |
| `CLUSTER_TLS_KEY` | — | PEM private key |
| `CLUSTER_TLS_CA` | — | PEM CA bundle (enables mTLS) |
| `CLUSTER_TLS_REQUIRE_CLIENT_AUTH` | `true` | Set `false` to allow non-mTLS peers |

### Admission control & limits

Two layers of throttling: a global in-flight ceiling that runs pre-parse (DoS protection) and a per-table ceiling that runs post-parse (noisy-neighbor isolation). Both return `HTTP 429` + `ProvisionedThroughputExceededException` — the AWS SDK retries automatically.

| Var | Default | Notes |
|-----|---------|-------|
| `BACKPRESSURE_ENABLED` | `true` | Global admission. Set `0` or `false` to disable |
| `BACKPRESSURE_MAX_INFLIGHT` | (server default) | Max concurrent in-flight requests globally |
| `BACKPRESSURE_MAX_QUEUE` | = max-inflight | Admission queue cap |
| `BACKPRESSURE_PER_TABLE_ENABLED` | `true` | Per-table throttle. Set `0` or `false` to disable |
| `BACKPRESSURE_TABLE_DEFAULT` | `256` | Per-table in-flight ceiling for tables without an explicit quota |
| `BACKPRESSURE_TABLE_UNKNOWN` | `64` | Ceiling for table-less ops (`ListTables`) and unparseable bodies |
| `BACKPRESSURE_TABLE_<NAME>` | — | Explicit override per table, e.g. `BACKPRESSURE_TABLE_users=128` |
| `MAX_REQUEST_BODY_BYTES` | `16777216` | 16 MB cap on request body |
| `REQUEST_READ_TIMEOUT_MS` | `30000` | Slow-loris guard |
| `CAPACITY_PARTITION_BUCKETS` | `256` | Cap on per-table `PartitionState` allocations (token buckets + load trackers). Hash-key cardinality is bounded via SHA-1 first byte mod N. Set to `0` for unlimited per-key isolation. |

### Cold-tier storage (optional)

Set `COLD_STORAGE_DATA_DIR` to spill overflow items from RAM to disk. Each table gets its own LSM-backed cold tier (`src/store/lsm/DiskKVStore.ts`) under `<dir>/<tableName>/`. Cold storage activates per-table at `CreateTable` time; existing tables aren't retro-attached.

Reads stay synchronous-against-hot for `GetItem` / `Query` / `Scan` — the cold tier is consulted only via the `TransactGetItems` prefetch path, where the async fault-in is safe behind the snapshot boundary.

| Var | Default | Notes |
|-----|---------|-------|
| `COLD_STORAGE_DATA_DIR` | — | Filesystem root. Setting this enables cold storage. |
| `COLD_STORAGE_ENABLED` | `true` when dataDir set | Force off with `0` or `false` even if dataDir is set. |
| `COLD_STORAGE_HOT_BUDGET_BYTES` | `134217728` | 128 MB hot-tier budget per table. LRU evicts to cold above this. |
| `COLD_STORAGE_SWEEP_INTERVAL_MS` | `10000` | How often the eviction sweeper runs. |
| `COLD_STORAGE_PROMOTION_THRESHOLD` | `0` | Promote a cold key back to hot after N faults. `0` (default) never promotes. Set to `2`-`3` for repeat-read workloads to amortize disk I/O. |

---

## Features

- **CRUD:** PutItem, GetItem, UpdateItem, DeleteItem
- **Query & Scan:** KeyConditionExpression, FilterExpression, ProjectionExpression, parallel scan (`Segment`/`TotalSegments`), pagination
- **Batch:** BatchGetItem (100/op), BatchWriteItem (25/op)
- **Transactions:** TransactWriteItems (atomic pre-flight condition check, best-effort apply — see [API Reference](docs/api-reference.md#transactwriteitems) for honest semantics), TransactGetItems (snapshot-isolated)
- **Indexes:** GSI (up to 20/table, KEYS_ONLY/INCLUDE/ALL), LSI
- **Expressions:** Condition, Update (SET/ADD/REMOVE/DELETE, `if_not_exists`, `list_append`, arithmetic), KeyCondition, Filter, Projection
- **Streams:** `NEW_IMAGE` / `OLD_IMAGE` / `KEYS_ONLY` / `NEW_AND_OLD_IMAGES`; `GetShardIterator` / `GetRecords` with at-least-once consumer pattern (see `docs/streams-consumer-guide.md`)
- **TTL:** `UpdateTimeToLive` / `DescribeTimeToLive`, background sweeper, emits `REMOVE` stream events
- **Data types:** S, N, B, SS, NS, BS, M, L, NULL, BOOL
- **Dashboard:** built-in at `/dashboard`, metrics JSON at `/dashboard/metrics`, Grafana board at `ops/grafana-dashboard.json`

### Differences worth knowing about

| | managed-nosql-store | Real DynamoDB |
|---|---|---|
| GSI consistency | Synchronous (0 ms lag) | Eventually consistent |
| Storage | In-memory + WAL + snapshots (clustered: Raft replicated) | Managed |
| Throttling | Admission control via in-flight ceiling | Provisioned/on-demand WCU/RCU |
| `ConsumedCapacity` | Plumbed but not computed (always 0) | Reported |
| Item / batch / txn size limits | 400 KB / 25 writes / 100 gets / 100 txn-items | Same |

See [ROADMAP.md](ROADMAP.md) for known gaps and the work planned to close them.

---

## Development

```bash
npm install
npm run typecheck
npm test
npm run build
npm start                          # runs dist/main.js
```

### E2E Docker tests

`test/e2e-docker.test.ts` builds the image and runs the full DDB API surface against it. The suite **skips itself** when no Docker daemon is reachable, so it's safe to run on machines without Docker.

macOS: the project uses Colima (`brew install colima docker && colima start`).

---

## Documentation

| Doc | Description |
|-----|-------------|
| [API Reference](docs/api-reference.md) | All operations with request/response shapes |
| [Streams Consumer Guide](docs/streams-consumer-guide.md) | At-least-once delivery, checkpointing |
| [Dashboard Guide](docs/dashboard-guide.md) | Metrics + Grafana board |
| [Cluster Replication Design](docs/cluster-replication-design.md) | Multi-node architecture |
| [Roadmap](ROADMAP.md) | Remaining work to close DDB parity gaps |

### ADRs

- [ADR-001](docs/adr/ADR-001-in-memory-storage.md) — In-memory Map storage
- [ADR-002](docs/adr/ADR-002-synchronous-gsi-writes.md) — Synchronous GSI writes
- [ADR-003](docs/adr/ADR-003-ddb-json-wire-protocol.md) — DDB JSON wire protocol
- [ADR-004](docs/adr/ADR-004-stream-sequence-numbers.md) — Stream sequence numbers
- [ADR-005](docs/adr/ADR-005-in-process-cluster.md) — In-process cluster vs distributed Raft

---

## License

MIT
