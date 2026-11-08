# managed-nosql-store

A DynamoDB-compatible NoSQL store that speaks the DynamoDB JSON wire protocol. It
exists so that applications written for DynamoDB can run locally, in tests and in
CI without an AWS account: point any AWS SDK client or the AWS CLI at it and the
code does not change. It supports tables, global and local secondary indexes,
streams, TTL, transactions, backups and point-in-time restore, and it can run
as a single process or as a Raft-replicated cluster.

## What's in the repo

- `src/` - the server, DynamoDB operations, expression engine, storage, streams, clustering and the `mns-admin` CLI
- `test/` - the test suite, including cluster, failure and AWS SDK compatibility tests
- `test/shadow/` - a harness that replays consumer workloads against this store and DynamoDB Local and compares the results
- `bench/` - throughput, latency, contention and memory benchmarks
- `examples/` - small runnable programs for streams, backups, metrics and the dashboard
- `ops/` - the embedded dashboard page and a Grafana dashboard
- `scripts/` - shadow-test sweep and the container durability check
- `docs/` - guides, design documents and architecture decision records
- `Dockerfile` and `docker-compose*.example.yml` - the container image and single-node and cluster examples

## Getting started

Prerequisites: Node.js 20 or newer, and Git access to `connorhoehn/distributed-core`,
which is installed as a Git dependency. Docker is only needed for the container.

```bash
npm install
npm run build        # compile TypeScript to dist/
npm start            # run the server from dist/ on http://127.0.0.1:8000
npm run dev          # or run from source with tsx, no build step
npm test             # run the test suite (vitest)
npm run typecheck    # type-check without emitting
```

CI: `.github/workflows/ci.yml` runs typecheck and tests on push; it has not run yet (no GitHub access from the machine that wrote it).

There is no separate lint script; `npm run typecheck` is the static check.

By default data is held in memory. To keep data across restarts, run the store as a
Raft node (one voter is enough); see the operations guide. A Raft node fsyncs its log
before it acknowledges a write. The library's `DurableItemStore` does the same by
default (`syncOnCommit: true`); with `syncOnCommit: false` it fsyncs once a second,
so an OS crash or power loss can drop up to the last second of acknowledged writes
(a process crash alone loses nothing). Details are in
[the replication design](docs/cluster-replication-design.md#write-durability).

Cluster mode refuses to start without `MNS_ADMIN_TOKEN`, and refuses plaintext Raft
traffic between nodes unless `CLUSTER_TLS_*` is set or the host runs with `INSECURE_DEV_MODE=true` (and
`NODE_ENV` set to something other than `production`; `MNS_INSECURE_CLUSTER` is retired and refuses to start);
see the operations guide's configuration reference.

### Run it in a container

The image installs the Git dependency over SSH, so build it with SSH forwarding:

```bash
docker build --ssh default -t managed-nosql-store:local .
docker run --rm -p 127.0.0.1:8000:8000 managed-nosql-store:local
```

The server binds `127.0.0.1` unless `HOST` is set; the image sets `HOST=0.0.0.0`
so a published port works, and the examples publish on `127.0.0.1` so only this
machine can reach it. Drop the `127.0.0.1:` prefix to expose the port to your network.

For multi-node setups use the compose examples:

```bash
docker compose -f docker-compose.example.yml up -d                 # one node
docker compose -f docker-compose-cluster.example.yml up -d         # three-node Raft cluster
docker compose -f docker-compose-cluster-5node.example.yml up -d   # five-node Raft cluster
```

The examples name a registry image that is not published. After building, set
`MNS_IMAGE=managed-nosql-store:local` for the cluster files, or edit `image:` in the
single-node file.

### Point an AWS client at it

Use the local endpoint, any region and any credentials; they are accepted but not checked.

```bash
aws dynamodb list-tables --endpoint-url http://localhost:8000 --region local
```

```typescript
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';

const ddb = new DynamoDBClient({
  endpoint: 'http://localhost:8000',
  region: 'local',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});
```

The live dashboard is at `http://localhost:8000/dashboard`. The API has no
authentication, so keep it on a private network.

## Related repositories

- [`connorhoehn/distributed-core`](https://github.com/connorhoehn/distributed-core) - the Raft, clustering and backpressure library this store is built on.
- [`connorhoehnslalom/aws-agentcore`](https://github.com/connorhoehnslalom/aws-agentcore) and [`connorhoehnslalom/message-queue`](https://github.com/connorhoehnslalom/message-queue) use it as their local DynamoDB, along with other projects that need DynamoDB-shaped storage without AWS.

## Documentation

- [Operations guide](docs/operations.md) - containers, clusters, Kubernetes, configuration reference, `mns-admin`, API coverage
- [Replacing DynamoDB Local](docs/MNS_AS_DYNAMODB_LOCAL.md) - migration recipes and known differences
- [API reference](docs/api-reference.md) - supported operations with request and response shapes
- [Streams consumer guide](docs/streams-consumer-guide.md) - reading streams with at-least-once delivery
- [Dashboard guide](docs/dashboard-guide.md) and [metrics guide](docs/metrics-guide.md)
- [Backup and point-in-time restore design](docs/backup-pitr-design.md)
- [Cluster replication design](docs/cluster-replication-design.md) and [cluster module notes](src/cluster/README.md)
- [Shadow test harness](test/shadow/README.md)
- [Changelog](CHANGELOG.md)
- Architecture decisions:
  [in-memory storage](docs/adr/ADR-001-in-memory-storage.md),
  [synchronous GSI writes](docs/adr/ADR-002-synchronous-gsi-writes.md),
  [DynamoDB JSON wire protocol](docs/adr/ADR-003-ddb-json-wire-protocol.md),
  [stream sequence numbers](docs/adr/ADR-004-stream-sequence-numbers.md),
  [in-process cluster](docs/adr/ADR-005-in-process-cluster.md)
