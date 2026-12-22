# Operations guide

Running and administering managed-nosql-store: persistent and clustered
containers, building the image, adding and removing nodes, backups,
Kubernetes manifests, the configuration reference, the `mns-admin` CLI, API
coverage and a short architecture overview. For a first run, start with the
[README](../README.md).

---

## Persistent single-voter container

The default standalone mode keeps item data in memory. Mounting `DATA_DIR`
alone does **not** make its items durable. For a local persistent backend,
use the existing Raft mode with one voter and a stable node identity:

```bash
docker build -t managed-nosql-store:local .
docker volume create mns-data
docker run --rm -p 127.0.0.1:8000:8000 \
  -v mns-data:/var/lib/ddb \
  -e NODE_ID=local-store -e CLUSTER_NODES= \
  -e MNS_ADMIN_TOKEN=local-admin -e INSECURE_DEV_MODE=true -e NODE_ENV=development \
  -e ANNOUNCE_ADDRESS=127.0.0.1 managed-nosql-store:local
```

`INSECURE_DEV_MODE` is for a port that only this machine can reach. Without it,
set `MNS_DATA_TOKEN` and `MNS_ENCRYPTION_KEY`; the server refuses to start on
an exposed address without them.

Wait for `/cluster/status` to report `role: leader` before writing. Keep
`NODE_ID` and the volume together when replacing the container: the Raft
state lives beneath `DATA_DIR/<NODE_ID>`. This mode is one failure domain,
not a highly available cluster. AWS credentials are not checked; keep
it on a private network.

The image installs Linux dependencies from its lockfile; host `node_modules`
is excluded. To verify acknowledged writes,
conditional updates and deletes across SIGKILL and container replacement:

```bash
python3 scripts/test-container-durability.py managed-nosql-store:local
```

The gate creates and removes only its own isolated containers and volume,
uses no host ports, and exits nonzero on data loss. It verifies process and
container recovery, not host power-loss or multi-voter failover.

---

## 3-node Raft cluster

```bash
docker compose -f docker-compose-cluster.example.yml up -d
```

Brings up `ddb-0`/`ddb-1`/`ddb-2` on ports 8000/8001/8002 with persistent
volumes for each node's Raft log. Survives one node failure.

## 5-node Raft cluster

```bash
docker compose -f docker-compose-cluster-5node.example.yml up -d
```

Brings up `ddb-0` through `ddb-4` on ports 8000–8004. Tolerates two simultaneous
node failures (majority = 3 of 5).

Verify the cluster once it settles (~5 s):

```bash
npx mns-admin --endpoint=http://localhost:8000 status
```

---

## Building the image

No image is published. Build it locally, and push it to a registry you operate
if other machines need it.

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

The compose examples use `managed-nosql-store:local`. For the cluster files, set
`MNS_IMAGE` to use another tag.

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
  --backup-name my-backup
```

Or via `mns-admin`:

```bash
mns-admin --endpoint=http://localhost:8000 backups list
mns-admin --endpoint=http://localhost:8000 backups list --table=my-table
mns-admin --endpoint=http://localhost:8000 backups describe <backup-arn>
mns-admin --endpoint=http://localhost:8000 backups restore <backup-arn> --target=my-table-restored
```

In cluster mode, backup files are replicated to every peer immediately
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
          image: managed-nosql-store:local
          ports: [{ containerPort: 8000, name: http }]
          env:
            - { name: PORT, value: "8000" }
            - { name: HOST, value: "0.0.0.0" }
            # Dev only. Otherwise set MNS_DATA_TOKEN and MNS_ENCRYPTION_KEY.
            - { name: INSECURE_DEV_MODE, value: "true" }
            - { name: NODE_ENV, value: "development" }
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
          image: managed-nosql-store:local
          ports:
            - { containerPort: 8000, name: http }
            - { containerPort: 9000, name: raft }
          env:
            - { name: PORT,             value: "8000" }
            - { name: HOST,             value: "0.0.0.0" }
            - { name: CLUSTER_PORT,     value: "9000" }
            - { name: DATA_DIR,         value: "/var/lib/ddb/raft" }
            - { name: CLUSTER_TLS_CERT, value: "/etc/ddb-tls/tls.crt" }
            - { name: CLUSTER_TLS_KEY,  value: "/etc/ddb-tls/tls.key" }
            - { name: CLUSTER_TLS_CA,   value: "/etc/ddb-tls/ca.crt" }
            - name: MNS_ADMIN_TOKEN
              valueFrom: { secretKeyRef: { name: ddb-admin, key: token } }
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
            - { name: tls,  mountPath: /etc/ddb-tls, readOnly: true }
          resources:
            requests: { cpu: 500m, memory: 1Gi }
            limits:   { cpu: "2",  memory: 4Gi }
      volumes:
        - name: tls
          secret: { secretName: ddb-raft-tls }   # tls.crt, tls.key, ca.crt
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

### TLS between Raft peers (required)

A node with peers or seeds refuses to start unless Raft traffic is TLS with
peer verification: set `CLUSTER_TLS_CERT`, `CLUSTER_TLS_KEY` and
`CLUSTER_TLS_CA` to PEM paths inside the pod (mount them from a `Secret`).
Sign every node's certificate with that CA and put the node's announce
address (for example `ddb-0.ddb-peers`) in its subject alternative names;
each side checks the other's certificate, which is how a node proves it
belongs to the cluster. distributed-core has no hook for a shared token on
Raft frames, so mutual TLS is the peer authentication.

For a dev cluster on a trusted network, `INSECURE_DEV_MODE=true` (with `NODE_ENV`
set to something other than `production`) allows
plaintext, unauthenticated Raft traffic and logs a warning at startup. A
single voter with no peers or seeds needs neither; its Raft listener binds
`127.0.0.1`.

---

## Configuration Reference

All configuration is via environment variables.

### Core

| Var | Default | Notes |
|-----|---------|-------|
| `PORT` | `8000` | HTTP API port |
| `HOST` | `127.0.0.1` | HTTP bind address. The container image sets `0.0.0.0`; the server warns at startup when it binds every interface without `MNS_ADMIN_TOKEN`. |

### Clustered mode (set `NODE_ID` to enable Raft)

| Var | Default | Notes |
|-----|---------|-------|
| `NODE_ID` | — | Unique node identifier. **Setting this switches to cluster mode.** |
| `MNS_ADMIN_TOKEN` | — | **Required in cluster mode**; the node refuses to start without it. Shared secret, the same on every node (and every Global Tables region). Checked with a timing-safe comparison as `Authorization: Bearer <token>` on `/cluster/membership/*`, `/backup/*`, `/audit/tail` (400 `AccessDeniedException`) and `/replication/inbound` (401). Peers and `mns-admin` send it. In standalone mode it gates `/audit/tail` and `/replication/inbound` when set. |
| `CLUSTER_NODES` | — | Comma-separated peer node IDs (include self) |
| `CLUSTER_PORT` | `9000` | TCP port for Raft transport |
| `CLUSTER_SEEDS` | — | Comma-separated `host:port` peer seeds |
| `ANNOUNCE_ADDRESS` | `127.0.0.1` | Address advertised to peers |
| `DATA_DIR` | `./data/raft` | Raft log + snapshot directory |
| `CLUSTER_TLS_CERT` | — | PEM cert for Raft TLS. Required with peers unless `INSECURE_DEV_MODE=true` |
| `CLUSTER_TLS_KEY` | — | PEM private key |
| `CLUSTER_TLS_CA` | — | PEM CA bundle that signs every node's cert (mutual TLS). Required with peers |
| `CLUSTER_TLS_REQUIRE_CLIENT_AUTH` | `true` | `false` turns off peer verification; only accepted with `INSECURE_DEV_MODE=true` |
| `INSECURE_DEV_MODE` | unset | `true` (with `NODE_ENV` set and not `production`) allows plaintext Raft, an exposed bind with no tokens, and no encryption key. Read only by `src/main.ts`; dev only |
| `MNS_DATA_TOKEN` | — | Data API secret (`x-mns-token` or `Authorization: Bearer`); required on a non-loopback `HOST` unless `INSECURE_DEV_MODE` |
| `MNS_INSECURE_CLUSTER` | — | Retired. Setting it refuses to start; use `INSECURE_DEV_MODE` |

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
| Streams | Full | All `StreamViewType`s; `GetShardIterator`/`GetRecords`; signed stateless tokens in cluster mode |
| TTL | Full | `UpdateTimeToLive`/`DescribeTimeToLive`; background sweeper; `userIdentity` on TTL `REMOVE` stream events |
| Backups + PITR | Full | 8 AWS admin APIs; cross-leader snapshot replication |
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
Raft so every replica's `DescribeTable` returns a consistent view.

**Streams and iterators.** Each streamed table has a `ChangeFeed` backed by
`InMemoryChangeFeed`. Shard-iterator tokens are signed stateless
JWTs (HMAC-SHA256) derived from the cluster membership list — any node can
verify any token, eliminating the "iterator expired" error when `GetRecords`
lands on a different node than `GetShardIterator`.

**Admission control.** The HTTP path has two throttle layers: a global in-flight
ceiling (pre-parse, DoS protection) and a per-table ceiling (post-parse,
noisy-neighbor isolation). Both are backed by `distributed-core`'s
`BackpressureController`. The per-table ceiling is derived from table
provisioned throughput when available, and from the `BACKPRESSURE_TABLE_DEFAULT`
env var otherwise.
