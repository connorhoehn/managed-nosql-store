# MNS as a drop-in replacement for `amazon/dynamodb-local`

MNS (`managed-nosql-store`) is a drop-in replacement for `amazon/dynamodb-local`
that adds: a durable Raft mode with one or more nodes, a live dashboard,
per-table capacity tracking, backups/PITR, and a straight path to self-hosted
production.

Any `@aws-sdk/client-dynamodb` client (or CLI) pointed at `http://localhost:8000`
works against MNS with **zero code changes**.

---

## When to use MNS vs alternatives

| Need | Use |
|---|---|
| Local dev parity with prod DDB | MNS or `amazon/dynamodb-local` — pick MNS for richer ops tooling |
| Shared dev cluster (team / CI) | MNS in 3-node Raft mode — survives a node restart, single endpoint |
| Self-hosted prod DDB-compatible store | MNS (no AWS bill, you own the data) |
| Real AWS DDB at cloud scale | Real AWS DynamoDB (MNS is not designed to replace cloud-managed DDB at petabyte scale) |

---

## Migration recipes

### docker-compose

```yaml
# Before
services:
  dynamodb-local:
    image: amazon/dynamodb-local:latest
    command: ["-jar", "DynamoDBLocal.jar", "-inMemory", "-port", "8000"]
    ports:
      - "8000:8000"

# After
services:
  dynamodb-local:
    image: managed-nosql-store:local
    ports:
      - "127.0.0.1:8000:8000"
    environment:
      PORT: "8000"
      HOST: "0.0.0.0"
      # Dev only. Otherwise set MNS_DATA_TOKEN and MNS_ENCRYPTION_KEY.
      INSECURE_DEV_MODE: "true"
      NODE_ENV: development
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://localhost:8000/ --post-data '{}' --header 'X-Amz-Target: DynamoDB_20120810.ListTables' --header 'Content-Type: application/x-amz-json-1.0' || exit 1"]
      interval: 5s
      timeout: 3s
      retries: 5
```

A ready-to-use file is at `docker-compose.example.yml` in this repo.

The service name (`dynamodb-local`) is intentionally kept the same so that any
other compose service that `depends_on: dynamodb-local` needs no change.

### Tiltfile

If your Tiltfile loads a `docker-compose.yml` that references
`amazon/dynamodb-local`, replace the image there as shown above. Tilt picks up
the change on the next run.

```python
# docker-compose.yml already updated → Tiltfile needs no change
docker_compose('./docker-compose.yml')
```

To swap the image at runtime without touching `docker-compose.yml`, use Tilt's
`update_settings` + custom resource pattern, or simply edit the compose file —
that is the simpler path.

### Kubernetes

Single-node (dev/CI):

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dynamodb-local
spec:
  replicas: 1
  selector: { matchLabels: { app: dynamodb-local } }
  template:
    metadata: { labels: { app: dynamodb-local } }
    spec:
      containers:
        - name: dynamodb-local
          image: managed-nosql-store:local
          ports: [{ containerPort: 8000 }]
          env:
            - { name: PORT, value: "8000" }
            - { name: HOST, value: "0.0.0.0" }
            # Dev only. Otherwise set MNS_DATA_TOKEN and MNS_ENCRYPTION_KEY.
            - { name: INSECURE_DEV_MODE, value: "true" }
            - { name: NODE_ENV, value: "development" }
          readinessProbe:
            httpGet: { path: /, port: 8000 }
            periodSeconds: 5
---
apiVersion: v1
kind: Service
metadata: { name: dynamodb-local }
spec:
  selector: { app: dynamodb-local }
  ports: [{ port: 8000, targetPort: 8000 }]
```

For a production 3-node Raft cluster, see the StatefulSet example in
`operations.md`.

### Application code — no changes needed

```typescript
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';

const ddb = new DynamoDBClient({
  endpoint: process.env.DYNAMODB_ENDPOINT ?? 'http://localhost:8000',
  region: 'us-east-1',
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});
// Works against MNS or amazon/dynamodb-local with zero diff.
```

AWS CLI works too:

```bash
AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local aws dynamodb list-tables \
  --endpoint-url http://localhost:8000 \
  --region local
```

---

## What MNS gives you over `dynamodb-local`

| Feature | `amazon/dynamodb-local` | MNS |
|---|---|---|
| DDB-wire-compatible | yes | yes |
| Persists to disk | optional (`-sharedDb` flag) | Raft mode only (set `NODE_ID`; one node is enough) |
| Multi-pod replication | no | yes — Raft (opt-in, set `NODE_ID`) |
| Auth | no | one shared token (`MNS_DATA_TOKEN`); AWS credentials are not checked |
| Live dashboard | no | yes — `http://localhost:8000/dashboard` |
| Per-table capacity tracking | no | yes |
| DDB Streams | partial | full — all `StreamViewType`s, signed stateless shard tokens |
| TTL sweeper | yes | yes |
| GSI / LSI | yes | yes — synchronous GSI writes (0 ms lag) |
| Transactions | partial | partial — atomic pre-flight check; apply is best-effort |
| Backups + PITR | no | yes — 8 AWS backup APIs, cross-leader replication |
| PartiQL | partial | partial — v1 built-in; v2 opt-in (`PARTIQL_V2_PARSER=1`) |
| Global Tables | no | partial |
| Admission control / back-pressure | no | yes — global + per-table `HTTP 429` |
| Runtime language | Java (JVM startup ~2 s) | Node.js |

---

## Production deployment (self-hosted)

### Single-node with durability

Without `NODE_ID` the store keeps items in memory only. Run it as a Raft cluster
of one node to keep them: see "Persistent single-voter container" in
`operations.md`. `COLD_STORAGE_DATA_DIR` moves items that do not fit in memory to
disk; it does not make a store without `NODE_ID` durable.

### 3-node Raft cluster

```bash
docker compose -f docker-compose-cluster.example.yml up -d
```

Nodes are `ddb-0`/`ddb-1`/`ddb-2` on ports 8000/8001/8002. Survives one node
failure. Use `mns-admin status` to verify leader election:

```bash
npx mns-admin --endpoint=http://localhost:8000 status
```

See the cluster example files and `docs/cluster-replication-design.md` for:
- Adding/removing nodes at runtime (joint-consensus transitions, zero downtime)
- TLS between Raft peers (`CLUSTER_TLS_CERT` / `CLUSTER_TLS_KEY` / `CLUSTER_TLS_CA`)
- Backup + PITR (`CreateBackup`, `UpdateContinuousBackups`, `RestoreTableFromBackup`)
- Kubernetes StatefulSet pattern (in `operations.md`)

### Backup and restore

```bash
# Create a named backup
aws dynamodb create-backup \
  --endpoint-url http://localhost:8000 \
  --table-name my-table \
  --backup-name my-backup-$(date +%Y-%m-%d)

# List and restore via mns-admin
npx mns-admin --endpoint=http://localhost:8000 backups list
npx mns-admin --endpoint=http://localhost:8000 backups restore <backup-arn> --target=my-table-restored
```

---

## Performance notes

- **Local dev (single node):** equivalent startup latency to `dynamodb-local`
  without the JVM cold-start. Data lives in memory at runtime.
- **Single Raft node:** durable across restarts; every write waits for an fsync
  of the log.
- **Cluster mode:** Raft adds one RTT to write latency (leader → follower ACK).
  `ConsistentRead=true` reads go through `readIndex` and add one more RTT.
  Tune `BACKPRESSURE_MAX_INFLIGHT` to match your write volume.
- **Scale ceiling:** MNS is not designed to compete with AWS DDB at petabyte scale
  or millions of WCU. It targets the "self-hosted, team-to-startup" tier.

---

## Migration checklist

- [ ] Stop the `amazon/dynamodb-local` container
- [ ] Swap the image in your `docker-compose.yml` / Tiltfile / k8s manifest
- [ ] Start MNS and confirm it is healthy:
  ```bash
  aws dynamodb list-tables --endpoint-url http://localhost:8000 --region local
  ```
- [ ] Run your app's smoke tests against the new endpoint
- [ ] (Optional) Open the dashboard: `http://localhost:8000/dashboard`
- [ ] (Optional) Keep data across restarts by running one Raft node (`NODE_ID`)
- [ ] (Optional) Migrate existing data if you were using `dynamodb-local`'s
  `-sharedDb` file — export from DDB Local, reimport via `BatchWriteItem`
- [ ] (Optional) Set up Raft cluster for shared-dev or production durability

---

## Known differences from `amazon/dynamodb-local`

- **Transactions are not fully serializable.** `TransactWriteItems` runs an
  atomic pre-flight condition check and a best-effort apply phase. In the
  unlikely event of a crash between the two phases, a partial apply is possible.
  `amazon/dynamodb-local` has the same limitation. AWS DDB uses serializable
  2PC with rollback.

- **Global Tables (multi-region replication) is partial.** Admin APIs are wired;
  cross-DC relay depends on the upstream `distributed-core` API surface.
  `amazon/dynamodb-local` has no Global Tables support at all.

- **`ExportTableToPointInTime` and `ImportTable` are out of scope.** Both return
  a typed `ValidationException`. Use MNS backups + restore instead.

- **Auto Scaling APIs are stubbed.** Calls succeed and return
  `AutoScalingDisabled=true`; no actual scaling occurs. `amazon/dynamodb-local`
  behaves identically.

- **Kinesis Data Streams export is stubbed.** `Enable`/`Disable`/`Update` calls
  succeed and return `UPDATING`/`DISABLED` status; no Kinesis delivery occurs.

- **Data does not persist across restarts by default** (same as
  `amazon/dynamodb-local` without `-sharedDb`). With `DATA_DIR` set, the tables
  come back but are empty. Set `NODE_ID` as well to keep the items.

- **The image is not published.** Build locally:
  ```bash
  docker build -t managed-nosql-store:local .
  ```
  See `operations.md`, "Building the image", for multi-arch and registry push steps.
