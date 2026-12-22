# managed-nosql-store

A server that speaks the DynamoDB HTTP API. Run it on your machine or in CI and point any AWS SDK or the AWS CLI at it: code written for DynamoDB works against it unchanged, without an AWS account. It covers tables, secondary indexes, conditions, transactions, streams, TTL, backups and PartiQL, and it has a dashboard.

It is for people who develop against DynamoDB and want a local stand-in, as with Amazon's DynamoDB Local. It is not a replacement for the AWS service in production. By default everything is in memory and gone when the process stops.

## Paste this into Claude or Codex

```text
Set up managed-nosql-store as the local DynamoDB for this project.

Check first: Node.js 20 or newer and git are installed, and nothing listens on port 8000. If the port
is taken, choose another one, start with PORT=<port>, and use it everywhere below.

1. Outside this project, run: git clone https://github.com/connorhoehn/managed-nosql-store.git
2. In that folder run: npm ci
   This also compiles the server. It needs no account or token and can take a few minutes.
3. Start it in the background with: npm start
   It listens on http://127.0.0.1:8000.
4. Verify it from this project, with the AWS SDK it already uses or with the AWS CLI. Endpoint
   http://127.0.0.1:8000, region "local", access key "local", secret "local". Create a table named
   setup-check, put an item, read it back, and delete the table.
5. Find where this project creates its DynamoDB clients. Make the endpoint configurable by an environment
   variable (AWS_ENDPOINT_URL_DYNAMODB works without code changes in current AWS SDKs) and leave the
   default as it is, so that deployed code still talks to AWS.
6. Create the tables this project needs in the local store, from its own table definitions.

Report back: the port, what the check in step 4 returned, which files you changed, how to start and stop
the server, and any call this project makes that the store answered with an error.
Don't deploy anything or create cloud resources.
```

## By hand

```bash
git clone https://github.com/connorhoehn/managed-nosql-store.git
cd managed-nosql-store
npm ci        # also compiles
npm start     # http://127.0.0.1:8000, dashboard at /dashboard
```

Or in a container: `docker compose -f docker-compose.example.yml up -d`.

## Example

```bash
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_REGION=local
export AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8000

aws dynamodb create-table --table-name notes --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=id,AttributeType=S --key-schema AttributeName=id,KeyType=HASH
aws dynamodb put-item --table-name notes --item '{"id":{"S":"1"},"text":{"S":"hello"}}'
aws dynamodb get-item --table-name notes --key '{"id":{"S":"1"}}'
```

```typescript
import { DynamoDBClient, GetItemCommand } from '@aws-sdk/client-dynamodb';

const db = new DynamoDBClient({
  endpoint: 'http://127.0.0.1:8000',
  region: 'local',
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});
console.log((await db.send(new GetItemCommand({ TableName: 'notes', Key: { id: { S: '1' } } }))).Item);
```

## Good to know

- AWS credentials are accepted but not checked. The server listens on this machine only; on any other address it refuses to start without `MNS_DATA_TOKEN` and `MNS_ENCRYPTION_KEY`.
- To keep data across restarts, run it as a cluster of one: `NODE_ID=local MNS_ADMIN_TOKEN=local INSECURE_DEV_MODE=true NODE_ENV=development npm start`. The [operations guide](docs/operations.md) has containers, real clusters and all settings.
- What differs from DynamoDB Local is listed in [the migration guide](docs/MNS_AS_DYNAMODB_LOCAL.md#known-differences-from-amazondynamodb-local).

It is built on [distributed-core](https://github.com/connorhoehn/distributed-core), and [message-queue](https://github.com/connorhoehn/message-queue) and [agent-portal](https://github.com/connorhoehn/agent-portal) use it as their local DynamoDB.
