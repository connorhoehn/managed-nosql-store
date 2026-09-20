# managed-nosql-store

A self-hosted, DynamoDB-compatible NoSQL store that speaks the DDB JSON wire
protocol. Any `@aws-sdk/client-dynamodb` client works unchanged — point it at
this server instead of AWS. Runs as a single binary for local development or
as an N-node Raft-replicated cluster for production.

Current version: [v0.5.0](https://github.com/connorhoehn/managed-nosql-store/releases/tag/v0.5.0)

---

## Quick Start

### Single node

```bash
npm install
npm run build
npm start
# or, without a build step:
npx tsx src/main.ts
```

Server listens on `http://0.0.0.0:8000` by default.

```bash
# Docker single-node (drop-in for amazon/dynamodb-local)
docker run --rm -p 8000:8000 ghcr.io/connorhoehn/managed-nosql-store:latest
```

### Persistent single-voter container

The default standalone mode keeps item data in memory. Mounting `DATA_DIR`
alone does **not** make its items durable. For a local persistent backend,
use the existing Raft mode with one voter and a stable node identity:

```bash
docker build --ssh default -t managed-nosql-store:local .
docker volume create mns-data
docker run --rm -p 127.0.0.1:8000:8000 \
  -v mns-data:/var/lib/ddb \
  -e NODE_ID=local-store -e CLUSTER_NODES= \
  -e ANNOUNCE_ADDRESS=127.0.0.1 managed-nosql-store:local
```

Wait for `/cluster/status` to report `role: leader` before writing. Keep
`NODE_ID` and the volume together when replacing the container: the Raft
state lives beneath `DATA_DIR/<NODE_ID>`. This mode is one failure domain,
not a highly available cluster. The API has no credential validation; keep
it on a private network.

The image installs Linux dependencies from its lockfile using BuildKit SSH
forwarding; host `node_modules` is excluded. To verify acknowledged writes,
conditional updates and deletes across SIGKILL and container replacement:

```bash
python3 scripts/test-container-durability.py managed-nosql-store:local
```

The gate creates and removes only its own isolated containers and volume,
uses no host ports, and exits nonzero on data loss. It verifies process and
container recovery, not host power-loss or multi-voter failover.

### Talk to it with any AWS SDK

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
```

Any SDK that speaks the DDB JSON wire protocol works (Go, Python boto3, Java,
Rust). Credentials are accepted but not validated.

### Open the dashboard

```
http://localhost:8000/dashboard
```

Live ops/sec, latency p50/p95/p99, per-table item counts, error rate. Metrics
JSON at `GET /dashboard/metrics`.

---

## Docker

### docker-compose (single node)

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

A ready-to-use example is at `docker-compose.example.yml`.

### 3-node Raft cluster

```bash
docker compose -f docker-compose-cluster.example.yml up -d
```

Brings up `ddb-0`/`ddb-1`/`ddb-2` on ports 8000/8001/8002 with persistent
volumes for each node's Raft log. Survives one node failure.

### 5-node Raft cluster

```bash
docker compose -f docker-compose-cluster-5node.example.yml up -d
```

Brings up `ddb-0` through `ddb-4` on ports 8000–8004. Tolerates two simultaneous
node failures (majority = 3 of 5).

Verify the cluster once it settles (~5 s):

```bash
npx mns-admin --endpoint=http://localhost:8000 status
```

### Migrating from `amazon/dynamodb-local`

```diff
-  image: amazon/dynamodb-local
-  command: ["-jar", "DynamoDBLocal.jar", "-inMemory", "-port", "8000"]
+  image: ghcr.io/connorhoehn/managed-nosql-store:latest
+  environment:
+    PORT: "8000"
+    HOST: "0.0.0.0"
```

Client code does not change.

For a full migration guide covering docker-compose, Tiltfile, Kubernetes,
feature comparison, and known differences, see
[docs/MNS_AS_DYNAMODB_LOCAL.md](docs/MNS_AS_DYNAMODB_LOCAL.md).

### Building the image

This project does not ship a CI pipeline — there is no auto-published
`ghcr.io/...` tag to pull. Build the image locally and push to whatever
registry you operate.

The Dockerfile is multi-stage, runs as a non-root `app` user, and ships with a
built-in `HEALTHCHECK`. Single-arch (host platform):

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

The compose examples reference `ghcr.io/connorhoehn/managed-nosql-store:latest`
for convenience — swap that for `managed-nosql-store:local` (or your private
registry tag) after building.

---

## Operator Runbook

### Adding a node at runtime

Nodes can be added to a running cluster without downtime using joint-consensus
membership transitions.

1. Start the new node with the existing cluster members in `CLUSTER_NODES` and
   `CLUSTER_SEEDS`.
2. Call `add-node` against the current leader:

```bash
mns-admin --endpoint=http://<leader>:8000 add-node <new-node-id>
```

The cluster transitions through a joint-consensus configuration. Write
availability is maintained throughout. Verify the new membership:

```bash
mns-admin --endpoint=http://<leader>:8000 status
```

The `config.members` list in the response reflects the post-commit cluster
configuration.

### Removing a node

```bash
mns-admin --endpoint=http://<leader>:8000 remove-node <node-id>
```

Returns `409` if another membership change is already in progress or if the
node is not a current member. Do not remove more nodes than the cluster can
tolerate losing (quorum = ⌊N/2⌋ + 1).

### Creating and restoring backups

Create a named backup:

```bash
aws dynamodb create-backup \
  --endpoint-url http://localhost:8000 \
  --table-name my-table \
  --backup-name my-backup-2026-05-14
```

Or via `mns-admin`:

```bash
mns-admin --endpoint=http://localhost:8000 backups list
mns-admin --endpoint=http://localhost:8000 backups list --table=my-table
mns-admin --endpoint=http://localhost:8000 backups describe <backup-arn>
mns-admin --endpoint=http://localhost:8000 backups restore <backup-arn> --target=my-table-restored
```

In cluster mode (v0.5+), backup files are replicated to every peer immediately
after `CreateBackup` commits. `RestoreTableFromBackup` works on any node,
including nodes that were offline when the backup was created (pull-on-restore
fallback).

For PITR, enable continuous backups per-table:

```bash
aws dynamodb update-continuous-backups \
  --endpoint-url http://localhost:8000 \
  --table-name my-table \
  --point-in-time-recovery-specification PointInTimeRecoveryEnabled=true
```

### Watching stress test progress

All stress tests write structured progress lines to `/tmp/mns-stress-status.jsonl`
as they run. Follow live output during a Docker stress run:

```bash
tail -F /tmp/mns-stress-status.jsonl | jq -c
```

Each line has `{"t":<epoch-ms>,"test":"...","phase":"...","elapsedMs":<ms>,...}`.
Phases: `cluster-up`, `leader-elected`, `writes-acknowledged`, `chaos-action`,
`recover`, `verify-durability`, `done`, and periodic `heartbeat` ticks during
long waits.

A per-test summary is written to `/tmp/mns-stress-summary.json` on test
completion.

Run stress tests (requires Docker):

```bash
STRESS_TEST=1 npx vitest run test/stress-sigkill-leader.test.ts
STRESS_TEST=1 CLUSTER_SIZE=5 npx vitest run test/stress-5node-tolerance.test.ts
```

---

## Kubernetes

Two deployment shapes: **single-node** (ephemeral, like dynamodb-local) and
**clustered** (Raft, 3+ replicas, durable).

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

Production shape. Writes go through Raft consensus; the leader applies and
replicates to followers. Followers redirect writes to the leader. Survives
single-node failure.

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
- `CLUSTER_NODES` lists every peer's `NODE_ID` (including self). For a 5-node
  cluster, add `ddb-3,ddb-4` and a matching pair to `CLUSTER_SEEDS`.
- `ANNOUNCE_ADDRESS` must be reachable by all peers. With a headless service,
  `<pod-name>.<service>` resolves to the pod IP.
- `DATA_DIR` lives on a `PersistentVolumeClaim` so the Raft log and snapshots
  survive pod restarts.
- All data lives in memory at runtime — size memory for your working set. The
  WAL + snapshots protect against process restart, not OOM.

### TLS between Raft peers (optional)

Set `CLUSTER_TLS_CERT`, `CLUSTER_TLS_KEY`, and (for mTLS) `CLUSTER_TLS_CA`
to PEM paths inside the pod. Mount the certs via a `Secret`.

---

## Configuration Reference

All configuration is via environment variables.

### Core

| Var | Default | Notes |
|-----|---------|-------|
| `PORT` | `8000` | HTTP API port |
| `HOST` | `0.0.0.0` | HTTP bind address. Set `127.0.0.1` for local-only access. |

### Clustered mode (set `NODE_ID` to enable Raft)

| Var | Default | Notes |
|-----|---------|-------|
| `NODE_ID` | — | Unique node identifier. **Setting this switches to cluster mode.** |
| `CLUSTER_NODES` | — | Comma-separated peer node IDs (include self) |
| `CLUSTER_PORT` | `9000` | TCP port for Raft transport |
| `CLUSTER_SEEDS` | — | Comma-separated `host:port` peer seeds |
| `ANNOUNCE_ADDRESS` | `127.0.0.1` | Address advertised to peers |
| `DATA_DIR` | `./data/raft` | Raft log + snapshot directory |
| `CLUSTER_TLS_CERT` | — | PEM cert for in-flight encryption |
| `CLUSTER_TLS_KEY` | — | PEM private key |
| `CLUSTER_TLS_CA` | — | PEM CA bundle (enables mTLS) |
| `CLUSTER_TLS_REQUIRE_CLIENT_AUTH` | `true` | Set `false` to allow non-mTLS peers |

### Admission control and limits

Two layers of throttling: a global in-flight ceiling that runs pre-parse (DoS
protection) and a per-table ceiling that runs post-parse (noisy-neighbor
isolation). Both return `HTTP 429` + `ProvisionedThroughputExceededException`
— the AWS SDK retries automatically.

| Var | Default | Notes |
|-----|---------|-------|
| `BACKPRESSURE_ENABLED` | `true` | Global admission control. Set `0` or `false` to disable. |
| `BACKPRESSURE_MAX_INFLIGHT` | 1024 | Max concurrent in-flight requests globally |
| `BACKPRESSURE_MAX_QUEUE` | = max-inflight | Admission queue cap |
| `BACKPRESSURE_PER_TABLE_ENABLED` | `true` | Per-table throttle. Set `0` or `false` to disable. |
| `BACKPRESSURE_TABLE_DEFAULT` | `256` | Per-table in-flight ceiling for tables without an explicit quota |
| `BACKPRESSURE_TABLE_UNKNOWN` | `64` | Ceiling for table-less ops (`ListTables`) and unparseable bodies |
| `BACKPRESSURE_TABLE_<NAME>` | — | Explicit per-table override, e.g. `BACKPRESSURE_TABLE_users=128` |
| `MAX_REQUEST_BODY_BYTES` | `16777216` | 16 MB cap on request body size |
| `REQUEST_READ_TIMEOUT_MS` | `30000` | Slow-loris guard on request reads |

### Capacity

| Var | Default | Notes |
|-----|---------|-------|
| `CAPACITY_PARTITION_BUCKETS` | `256` | Cap on per-table `PartitionState` allocations (token buckets + load trackers). Hash-key cardinality is bounded via SHA-1 first-byte mod N. Set to `0` for unlimited per-key isolation. |

### Cold-tier storage (optional)

Set `COLD_STORAGE_DATA_DIR` to spill overflow items from RAM to disk. Each
table gets its own LSM-backed cold tier under `<dir>/<tableName>/`. Cold
storage activates per-table at `CreateTable` time; existing tables are not
retro-attached.

| Var | Default | Notes |
|-----|---------|-------|
| `COLD_STORAGE_DATA_DIR` | — | Filesystem root. Setting this enables cold storage. |
| `COLD_STORAGE_ENABLED` | `true` when `DATA_DIR` set | Force off with `0` or `false` even if `DATA_DIR` is set. |
| `COLD_STORAGE_HOT_BUDGET_BYTES` | `134217728` | 128 MB hot-tier budget per table. LRU evicts to cold above this threshold. |
| `COLD_STORAGE_SWEEP_INTERVAL_MS` | `10000` | How often the eviction sweeper runs. |
| `COLD_STORAGE_PROMOTION_THRESHOLD` | `0` | Promote a cold key back to hot after N faults. `0` never promotes. Set to `2`–`3` for repeat-read workloads. |

### Feature flags

| Var | Default | Notes |
|-----|---------|-------|
| `PARTIQL_V2_PARSER` | `0` | Set to `1` to enable the v2 Pratt parser. Adds `OR`, `NOT`, parenthesized sub-expressions, and `RETURNING` clauses. Default will flip to `1` in a future release. |

### Stress test fixtures

| Var | Default | Notes |
|-----|---------|-------|
| `STRESS_TEST` | — | Set to `1` to run stress tests. Tests skip themselves if unset. |
| `CLUSTER_SIZE` | `3` | Number of nodes to spin up (most tests); `5` for `stress-5node-tolerance`. |

---

## mns-admin CLI

The `mns-admin` binary (available after `npm run build`) provides operator
access to cluster and backup operations over plain HTTP.

```
Usage: mns-admin [--endpoint=<url>] [--json] <command> [args]

Commands:
  status                                     show node role, leader, term
  add-node <node-id>                         add a Raft member
  remove-node <node-id>                      remove a Raft member
  backups list [--table=<name>]              list backups
  backups describe <backup-arn>              describe a backup
  backups restore <backup-arn> --target=<t>  restore a backup to new table

Flags:
  --endpoint=<url>  API base URL (default: $DDB_ENDPOINT or http://localhost:8000)
  --json            emit raw JSON output
```

Exit codes: `0` on success, `1` on error.

---

## API Feature Matrix

| API Family | Coverage | Notes |
|---|---|---|
| CRUD (`PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`) | Full | All expression types; `ReturnValues`; `ConditionExpression` |
| Query & Scan | Full | `KeyConditionExpression`, `FilterExpression`, `ProjectionExpression`, parallel scan, LEK pagination |
| Batch (`BatchGetItem`, `BatchWriteItem`) | Full | 100-get / 25-write limits; `UnprocessedItems`/`UnprocessedKeys` always emitted |
| Transactions (`TransactWriteItems`, `TransactGetItems`) | Partial | Atomic pre-flight condition check; apply is best-effort (not serializable). `ClientRequestToken` idempotency honored. |
| Indexes (GSI, LSI) | Full | GSI: up to 20/table, synchronous (0 ms lag); LSI: per-LSI store with sparse semantics |
| Streams | Full | All `StreamViewType`s; `GetShardIterator`/`GetRecords`; signed stateless tokens in cluster mode (v0.4+) |
| TTL | Full | `UpdateTimeToLive`/`DescribeTimeToLive`; background sweeper; `userIdentity` on TTL `REMOVE` stream events |
| Backups + PITR | Full | 8 AWS admin APIs; cross-leader snapshot replication (v0.5+) |
| PartiQL | Partial | v1: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `BEGINS_WITH`, `contains`, `attribute_exists`/`not_exists`, `REMOVE`. v2 (opt-in): adds `OR`, `NOT`, parenthesized expressions, `RETURNING` |
| Global Tables | Partial | Admin APIs wired; in-process + HTTP replication; cross-DC relay depends on upstream `distributed-core` API surface |
| `ConsumedCapacity` | Partial | Reported for all write ops; GSI cost + 2× transaction multiplier applied |
| `DescribeEndpoints`/`DescribeLimits` | Full | Returns actual bound address and `CapacityManager`-configured limits |
| Auto Scaling (`DescribeTableReplicaAutoScaling`, etc.) | Stub | Accepts calls; returns `AutoScalingDisabled=true`; no actual scaling |
| S3 export/import (`ExportTableToPointInTime`, `ImportTable`) | Out of scope | Returns typed `ValidationException` |
| Kinesis streaming destination | Stub | `Enable`/`Disable`/`Update` accepted; returns `UPDATING`/`DISABLED` status |

---

## Architecture

The server is a single Node.js process running two components behind one HTTP
port: the DDB wire-protocol dispatch layer and (when `NODE_ID` is set) the Raft
consensus engine from `distributed-core`.

**Storage model.** All data lives in memory at runtime (`MemoryKVStore`-backed
`ItemStore`). Durability comes from a WAL that is appended on every write and
snapshotted periodically; a fresh start replays the WAL tail on top of the
latest snapshot. In cluster mode, Raft's log replication provides the durability
guarantee instead. An optional disk-spill cold tier (`COLD_STORAGE_DATA_DIR`)
backs an LSM store for each table's cold items when the hot budget is exhausted.

**Cluster mode.** `RaftClusterServer` routes every write through
`DistributedRaftNode.propose()`, which blocks until the entry is committed by a
quorum. `DynamoStateMachine` applies committed entries deterministically on every
node. Reads are served from local state (eventual) or via `readIndex` when
`ConsistentRead=true` (strong). Followers return `NotLeaderException` with a
leader hint on write requests; client-side redirect or a load balancer handles
re-routing. Schema mutations (`UpdateTable`, `TagResource`, etc.) flow through
Raft from v0.5 so every replica's `DescribeTable` returns a consistent view.

**Streams and iterators.** Each streamed table has a `ChangeFeed` backed by
`InMemoryChangeFeed`. From v0.4, shard-iterator tokens are signed stateless
JWTs (HMAC-SHA256) derived from the cluster membership list — any node can
verify any token, eliminating the "iterator expired" error when `GetRecords`
lands on a different node than `GetShardIterator`.

**Admission control.** The HTTP path has two throttle layers: a global in-flight
ceiling (pre-parse, DoS protection) and a per-table ceiling (post-parse,
noisy-neighbor isolation). Both are backed by `distributed-core`'s
`BackpressureController`. The per-table ceiling is derived from table
provisioned throughput when available, and from the `BACKPRESSURE_TABLE_DEFAULT`
env var otherwise.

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

`test/e2e-docker.test.ts` builds the image and runs the full DDB API surface
against it. The suite **skips itself** when no Docker daemon is reachable, so
it's safe to run on machines without Docker.

macOS: the project uses Colima (`brew install colima docker && colima start`).

---

## Documentation

| Doc | Description |
|-----|-------------|
| [Migration from dynamodb-local](docs/MNS_AS_DYNAMODB_LOCAL.md) | Paste-ready recipe: compose, Tilt, k8s, feature comparison, checklist |
| [API Reference](docs/api-reference.md) | All operations with request/response shapes |
| [Streams Consumer Guide](docs/streams-consumer-guide.md) | At-least-once delivery, checkpointing |
| [Dashboard Guide](docs/dashboard-guide.md) | Metrics + Grafana board |
| [Cluster Replication Design](docs/cluster-replication-design.md) | Multi-node architecture |
| [CHANGELOG](CHANGELOG.md) | Version history from v0.1.0 to v0.5.0 |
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
