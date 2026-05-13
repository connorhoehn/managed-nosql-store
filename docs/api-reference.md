# API Reference

managed-nosql-store speaks the **DynamoDB JSON wire protocol** (`X-Amz-Target: DynamoDB_20120810.*`). All operations are invoked via HTTP POST with `Content-Type: application/x-amz-json-1.0`.

The easiest way to use the API is through `@aws-sdk/client-dynamodb` — point it at `http://localhost:8000` and use any DDB SDK command as you normally would.

---

## Table Operations

### CreateTable

Creates a table with optional GSIs, LSIs, TTL, and Streams.

```json
POST /
X-Amz-Target: DynamoDB_20120810.CreateTable

{
  "TableName": "orders",
  "KeySchema": [
    { "AttributeName": "orderId", "KeyType": "HASH" },
    { "AttributeName": "createdAt", "KeyType": "RANGE" }
  ],
  "AttributeDefinitions": [
    { "AttributeName": "orderId", "AttributeType": "S" },
    { "AttributeName": "createdAt", "AttributeType": "S" },
    { "AttributeName": "status", "AttributeType": "S" }
  ],
  "BillingMode": "PAY_PER_REQUEST",
  "GlobalSecondaryIndexes": [
    {
      "IndexName": "by-status",
      "KeySchema": [{ "AttributeName": "status", "KeyType": "HASH" }],
      "Projection": { "ProjectionType": "ALL" }
    }
  ],
  "StreamSpecification": {
    "StreamEnabled": true,
    "StreamViewType": "NEW_AND_OLD_IMAGES"
  }
}
```

**Limits**: max 20 GSIs, max 5 LSIs.  
**GSI projection types**: `ALL`, `KEYS_ONLY`, `INCLUDE` (with `NonKeyAttributes`).

### DescribeTable / ListTables

Standard DynamoDB shapes. See [AWS docs](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/).

### DeleteTable

Removes a table and all of its items. Returns the table description with `TableStatus: "DELETING"` (for AWS-SDK parity); the table is removed synchronously in this implementation.

```json
POST /
X-Amz-Target: DynamoDB_20120810.DeleteTable

{ "TableName": "orders" }
```

### UpdateTable

Add or remove a Global Secondary Index on an existing table. Each `GlobalSecondaryIndexUpdates` entry must specify exactly one of `Create`, `Delete`, or `Update` (no-op).

```json
POST /
X-Amz-Target: DynamoDB_20120810.UpdateTable

{
  "TableName": "orders",
  "AttributeDefinitions": [
    { "AttributeName": "customerId", "AttributeType": "S" }
  ],
  "GlobalSecondaryIndexUpdates": [
    {
      "Create": {
        "IndexName": "by-customer",
        "KeySchema": [{ "AttributeName": "customerId", "KeyType": "HASH" }],
        "Projection": { "ProjectionType": "ALL" }
      }
    },
    {
      "Delete": { "IndexName": "old-index" }
    }
  ]
}
```

**Limits**: total GSI count after update may not exceed 20 (raises `ValidationException`).
**Backfill**: GSI creation is synchronous and includes existing rows — the new index is queryable immediately on success. The wire response sets `IndexStatus: "ACTIVE"` for current indexes.

---

## Item Operations

### PutItem

```json
{
  "TableName": "orders",
  "Item": {
    "orderId": { "S": "order-123" },
    "createdAt": { "S": "2026-05-06T00:00:00Z" },
    "status": { "S": "pending" },
    "amount": { "N": "99.99" }
  },
  "ConditionExpression": "attribute_not_exists(orderId)",
  "ReturnValues": "ALL_OLD"
}
```

**Supported `ConditionExpression` functions**: `attribute_exists`, `attribute_not_exists`, `begins_with`, `contains`, `size`.  
**Supported operators**: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `AND`, `OR`, `NOT`.

### GetItem

```json
{
  "TableName": "orders",
  "Key": { "orderId": { "S": "order-123" }, "createdAt": { "S": "2026-05-06T00:00:00Z" } },
  "ConsistentRead": true,
  "ProjectionExpression": "orderId, #s",
  "ExpressionAttributeNames": { "#s": "status" }
}
```

### UpdateItem

```json
{
  "TableName": "orders",
  "Key": { "orderId": { "S": "order-123" }, "createdAt": { "S": "2026-05-06T00:00:00Z" } },
  "UpdateExpression": "SET #s = :s, attempts = if_not_exists(attempts, :zero) + :one",
  "ConditionExpression": "#s <> :done",
  "ExpressionAttributeNames": { "#s": "status" },
  "ExpressionAttributeValues": {
    ":s": { "S": "shipped" },
    ":done": { "S": "shipped" },
    ":zero": { "N": "0" },
    ":one": { "N": "1" }
  },
  "ReturnValues": "ALL_NEW"
}
```

**Supported UpdateExpression clauses**: `SET`, `ADD`, `REMOVE`, `DELETE`.  
**Supported SET functions**: `if_not_exists`, `list_append`.

### DeleteItem

```json
{
  "TableName": "orders",
  "Key": { "orderId": { "S": "order-123" }, "createdAt": { "S": "2026-05-06T00:00:00Z" } },
  "ConditionExpression": "attribute_exists(orderId)",
  "ReturnValues": "ALL_OLD"
}
```

---

## Query & Scan

### Query

```json
{
  "TableName": "orders",
  "IndexName": "by-status",
  "KeyConditionExpression": "#s = :status AND createdAt >= :since",
  "FilterExpression": "amount > :min",
  "ExpressionAttributeNames": { "#s": "status" },
  "ExpressionAttributeValues": {
    ":status": { "S": "pending" },
    ":since": { "S": "2026-01-01" },
    ":min": { "N": "10" }
  },
  "Limit": 20,
  "ScanIndexForward": false,
  "ExclusiveStartKey": { "orderId": { "S": "order-99" }, "createdAt": { "S": "..." } }
}
```

**KeyConditionExpression operators**: `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `begins_with`.

### Scan

```json
{
  "TableName": "orders",
  "FilterExpression": "amount > :min",
  "ExpressionAttributeValues": { ":min": { "N": "100" } },
  "Limit": 100,
  "Segment": 0,
  "TotalSegments": 4
}
```

Parallel scan supported via `Segment` / `TotalSegments`.

---

## Batch Operations

### BatchGetItem

Up to 100 items across multiple tables per call.

```json
{
  "RequestItems": {
    "orders": {
      "Keys": [
        { "orderId": { "S": "order-1" }, "createdAt": { "S": "2026-05-06" } }
      ],
      "ProjectionExpression": "orderId, status"
    }
  }
}
```

### BatchWriteItem

Up to 25 put/delete requests per call.

```json
{
  "RequestItems": {
    "orders": [
      { "PutRequest": { "Item": { "orderId": { "S": "order-2" }, "createdAt": { "S": "2026-05-06" }, "status": { "S": "new" } } } },
      { "DeleteRequest": { "Key": { "orderId": { "S": "order-1" }, "createdAt": { "S": "2026-05-06" } } } }
    ]
  }
}
```

---

## Transactions

### TransactWriteItems

Up to 100 items / 4 MB total. Supports `ConditionCheck`, `Put`, `Update`, `Delete`.

Pre-flight evaluates every `ConditionExpression` and aborts the whole transaction (no writes applied) if any check fails. Once writes begin they are applied synchronously against the in-memory store — there is no journaled undo path, so a hypothetical mid-write throw is not rolled back. This is safe in practice because the underlying `Map` writes don't throw; treat the semantics as "atomic pre-flight, best-effort apply" rather than full ACID.

```json
{
  "TransactItems": [
    {
      "ConditionCheck": {
        "TableName": "inventory",
        "Key": { "itemId": { "S": "widget" } },
        "ConditionExpression": "stock > :zero",
        "ExpressionAttributeValues": { ":zero": { "N": "0" } }
      }
    },
    {
      "Put": {
        "TableName": "orders",
        "Item": { "orderId": { "S": "order-123" }, "createdAt": { "S": "2026-05-06" } }
      }
    },
    {
      "Update": {
        "TableName": "inventory",
        "Key": { "itemId": { "S": "widget" } },
        "UpdateExpression": "ADD stock :dec",
        "ExpressionAttributeValues": { ":dec": { "N": "-1" } }
      }
    }
  ]
}
```

### TransactGetItems

Cross-table snapshot reads up to 100 items.

---

## Streams

### ListStreams

```json
{ "TableName": "orders" }
```

### DescribeStream

```json
{ "StreamArn": "arn:aws:dynamodb:local:000000000000:table/orders/stream/..." }
```

### GetShardIterator

```json
{
  "StreamArn": "arn:...",
  "ShardId": "shardId-000000000000",
  "ShardIteratorType": "AFTER_SEQUENCE_NUMBER",
  "SequenceNumber": "000000000000000000009"
}
```

**Iterator types**: `TRIM_HORIZON`, `LATEST`, `AT_SEQUENCE_NUMBER`, `AFTER_SEQUENCE_NUMBER`.

### GetRecords

```json
{
  "ShardIterator": "...",
  "Limit": 100
}
```

**Response `Records[].dynamodb`**:

| Field | Description |
|-------|-------------|
| `Keys` | Primary key attributes |
| `NewImage` | Item after the operation (INSERT/MODIFY) |
| `OldImage` | Item before the operation (MODIFY/REMOVE) |
| `SequenceNumber` | 21-digit zero-padded integer (use for checkpointing) |
| `StreamViewType` | Reflects table's stream view type |

---

## Backup & Restore

The DDB Backup family is implemented over the existing `SnapshotManager` (full snapshots) + `WalManager` (write-ahead log) infrastructure described in `docs/backup-pitr-design.md`. Backups are stored on local disk under `MNS_BACKUP_DIR` (defaults to `<os.tmpdir()>/mns-backups-<pid>`).

**Notes & limitations**

- `BackupArn` shape: `arn:aws:dynamodb:local:000000000000:table/{TableName}/backup/{snapshotId}` — the snapshotId round-trips through `DescribeBackup` / `DeleteBackup` / `RestoreTableFromBackup`.
- Only `BackupType: USER` is produced. `SYSTEM` (PITR-internal) and `AWS_BACKUP` are not applicable to local deployments — `ListBackups` with those filters returns an empty `BackupSummaries` list.
- Backup creation is synchronous: the response advertises `BackupStatus: AVAILABLE` immediately. Restore is also synchronous; `RestoreInProgress: false` is set on response.
- `RestoreTableToPointInTime` requires that PITR-shaped writes have flowed through `WalManager.recordPut` / `recordDelete`. Auto-attaching a `WriteObserver` to the store is left as an opt-in future enhancement (would couple every write to disk fsync).
- S3 export (`ExportTableToPointInTime`, `DescribeExport`, `ListExports`) is **not** implemented — local-only deployment makes that family inapplicable.

### CreateBackup

```json
POST /
X-Amz-Target: DynamoDB_20120810.CreateBackup

{ "TableName": "orders", "BackupName": "nightly-2026-05-06" }
```

Response:

```json
{
  "BackupDetails": {
    "BackupArn": "arn:aws:dynamodb:local:000000000000:table/orders/backup/snapshot-1746489600-abc123",
    "BackupName": "nightly-2026-05-06",
    "BackupSizeBytes": 4321,
    "BackupStatus": "AVAILABLE",
    "BackupType": "USER",
    "BackupCreationDateTime": 1746489600
  }
}
```

### DescribeBackup

```json
{ "BackupArn": "arn:aws:dynamodb:local:000000000000:table/orders/backup/snapshot-1746489600-abc123" }
```

Returns `BackupDescription` with `BackupDetails`, `SourceTableDetails` (KeySchema, ItemCount, TableSizeBytes), and `SourceTableFeatureDetails` (GSIs, LSIs, TTL, Streams).

### DeleteBackup

```json
{ "BackupArn": "..." }
```

Removes the on-disk snapshot file and returns the `BackupDescription` with `BackupStatus: DELETED`.

### ListBackups

```json
{
  "TableName": "orders",
  "BackupType": "USER",
  "Limit": 10,
  "ExclusiveStartBackupArn": "arn:..."
}
```

All fields are optional. Returns `BackupSummaries` (most-recent first) and an opaque `LastEvaluatedBackupArn` cursor when more pages exist. `TableName` filter restricts to backups whose source table matches.

### RestoreTableFromBackup

```json
{ "TargetTableName": "orders-restored", "BackupArn": "arn:..." }
```

Recreates the source table under `TargetTableName` with all backed-up items. Returns `TableDescription` with `RestoreSummary.SourceBackupArn`. Throws `ResourceInUseException` if the target name already exists.

### RestoreTableToPointInTime

```json
{
  "TargetTableName": "orders-pit",
  "SourceTableName": "orders",
  "RestoreDateTime": 1746489600
}
```

Or restore to the latest available time:

```json
{
  "TargetTableName": "orders-now",
  "SourceTableName": "orders",
  "UseLatestRestorableTime": true
}
```

`RestoreDateTime` is in epoch seconds. The handler walks the snapshot index to find the latest snapshot at or before `RestoreDateTime`, replays WAL entries between the snapshot timestamp and the requested point, then materializes the source table under `TargetTableName`. Throws `ResourceInUseException` if the target name already exists; surfaces an `InternalServerError` if no snapshot exists at or before the requested time.

---

## TTL

### UpdateTimeToLive

```json
{
  "TableName": "sessions",
  "TimeToLiveSpecification": {
    "Enabled": true,
    "AttributeName": "expiresAt"
  }
}
```

Items with `expiresAt` (Unix timestamp, `N` type) older than `now` are swept every 5 minutes by the background sweeper. Swept items emit `REMOVE` stream events if streams are enabled.

### DescribeTimeToLive

```json
{ "TableName": "sessions" }
```

Response:

```json
{
  "TimeToLiveDescription": {
    "TimeToLiveStatus": "ENABLED",
    "AttributeName": "expiresAt"
  }
}
```

`TimeToLiveStatus` is `DISABLED` when no TTL attribute has been configured for the table. `AttributeName` is omitted in the disabled case.

---

## Resource Tagging

Tags are per-table key/value metadata. They have no semantic effect on storage or query — the operations exist for parity with IaC tools (Terraform's `aws_dynamodb_table` and the AWS CDK both call `TagResource` immediately after `CreateTable`).

`ResourceArn` must be of the form:

```
arn:aws:dynamodb:<region>:<account-id>:table/<TableName>
```

`region` and `account-id` are accepted permissively (we use `local` and `000000000000` by default but do not enforce them on input).

**Limits** (all rejected with `ValidationException`):

| Rule | Limit |
|------|-------|
| Tags per table | 50 |
| Tag key length | 1..128 chars (cannot be empty) |
| Tag value length | 0..256 chars |

Tags are dropped when the table is deleted. Re-creating a table with the same name yields an empty tag set.

### TagResource

Add or overwrite tags on a table. Returns `{}` on success.

```json
POST /
X-Amz-Target: DynamoDB_20120810.TagResource

{
  "ResourceArn": "arn:aws:dynamodb:local:000000000000:table/orders",
  "Tags": [
    { "Key": "env",  "Value": "prod" },
    { "Key": "team", "Value": "platform" }
  ]
}
```

The call is all-or-nothing: a single invalid entry rejects the whole batch.

### UntagResource

Remove tags by key. Unknown keys are silently ignored. Returns `{}`.

```json
{
  "ResourceArn": "arn:aws:dynamodb:local:000000000000:table/orders",
  "TagKeys": ["env", "team"]
}
```

### ListTagsOfResource

Returns up to 10 tags per page. Round-trip the opaque `NextToken` to fetch subsequent pages.

```json
{
  "ResourceArn": "arn:aws:dynamodb:local:000000000000:table/orders",
  "NextToken": "10"
}
```

Response:

```json
{
  "Tags": [
    { "Key": "env",  "Value": "prod" },
    { "Key": "team", "Value": "platform" }
  ],
  "NextToken": "20"
}
```

`NextToken` is omitted on the final page.

---

## Data Types

| DDB Type | Description |
|----------|-------------|
| `S` | String |
| `N` | Number (stored as string, compared numerically) |
| `B` | Binary (base64) |
| `SS` | String Set |
| `NS` | Number Set |
| `BS` | Binary Set |
| `M` | Map |
| `L` | List |
| `BOOL` | Boolean |
| `NULL` | Null |

---

## Dashboard & Metrics

| Endpoint | Description |
|----------|-------------|
| `GET /dashboard` | HTML dashboard with real-time metrics |
| `GET /dashboard/metrics` | JSON metrics snapshot |

See `docs/dashboard-guide.md` for the full metrics schema.

---

## Error Codes

| Code | HTTP Status | Meaning |
|------|-------------|---------|
| `ConditionalCheckFailedException` | 400 | ConditionExpression evaluated to false |
| `ResourceNotFoundException` | 400 | Table or stream not found |
| `ResourceInUseException` | 400 | Table already exists |
| `ValidationException` | 400 | Invalid input (missing key, bad expression, etc.) |
| `TransactionCanceledException` | 400 | One or more TransactWriteItems conditions failed |
| `TransactionConflictException` | 400 | Concurrent transaction conflict |
| `ProvisionedThroughputExceededException` | 400 | Admission control rejected the request (in-flight ceiling or queue depth exceeded — see `RequestThrottle` and `BACKPRESSURE_*` env vars). Retryable with the AWS SDK's default backoff. |
