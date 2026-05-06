# DynamoDB API Compliance Target

> Task 1692. Defines the exact API surface managed-nosql-store targets.
> Scope: AWS DynamoDB API, amazon/dynamodb-local behavior, and the 2007 Dynamo whitepaper.

---

## End-to-End Happy-Path Scenario

```
// 1. Create table
client.createTable({ TableName: "social-posts",
  KeySchema: [{ AttributeName: "roomId", KeyType: "HASH" },
               { AttributeName: "postId", KeyType: "RANGE" }],
  GlobalSecondaryIndexes: [{
    IndexName: "authorId-postId-index",
    KeySchema: [{ AttributeName: "authorId", KeyType: "HASH" },
                 { AttributeName: "postId", KeyType: "RANGE" }],
    Projection: { ProjectionType: "ALL" }
  }],
  BillingMode: "PAY_PER_REQUEST" })

// 2. PutItem with condition
client.putItem({ TableName: "social-posts",
  Item: { roomId: { S: "room1" }, postId: { S: "p1" }, authorId: { S: "alice" }, body: { S: "Hello" } },
  ConditionExpression: "attribute_not_exists(postId)" })

// 3. Query base table
client.query({ TableName: "social-posts",
  KeyConditionExpression: "roomId = :r AND begins_with(postId, :prefix)",
  ExpressionAttributeValues: { ":r": { S: "room1" }, ":prefix": { S: "p" } } })

// 4. Query GSI
client.query({ TableName: "social-posts", IndexName: "authorId-postId-index",
  KeyConditionExpression: "authorId = :a",
  ExpressionAttributeValues: { ":a": { S: "alice" } } })

// 5. UpdateItem
client.updateItem({ TableName: "social-posts",
  Key: { roomId: { S: "room1" }, postId: { S: "p1" } },
  UpdateExpression: "SET #likes = if_not_exists(#likes, :zero) + :one",
  ExpressionAttributeNames: { "#likes": "likes" },
  ExpressionAttributeValues: { ":zero": { N: "0" }, ":one": { N: "1" } } })

// 6. DeleteItem with condition
client.deleteItem({ TableName: "social-posts",
  Key: { roomId: { S: "room1" }, postId: { S: "p1" } },
  ConditionExpression: "authorId = :a",
  ExpressionAttributeValues: { ":a": { S: "alice" } } })
```

---

## API Surface — MVP / Phase-2+ / OUT-OF-SCOPE

### Table Lifecycle

| Operation | Status | Notes |
|---|---|---|
| CreateTable | MVP | KeySchema, BillingMode=PAY_PER_REQUEST; skip provisioned throughput enforcement |
| DescribeTable | MVP | Returns table status, GSI descriptors |
| ListTables | MVP | |
| DeleteTable | MVP | |
| UpdateTable | Phase-2 | Add/remove GSI, UpdateStreamSpec |
| TagResource / UntagResource | OUT-OF-SCOPE | |

### Item Operations

| Operation | Status | Notes |
|---|---|---|
| PutItem | MVP | Full attribute write; ConditionExpression; ReturnValues NONE/ALL_OLD |
| GetItem | MVP | ConsistentRead flag; ProjectionExpression |
| UpdateItem | MVP | SET/REMOVE/ADD/DELETE; ExpressionAttributeNames/Values; ReturnValues UPDATED_NEW/OLD/ALL_NEW/ALL_OLD; ConditionExpression |
| DeleteItem | MVP | ConditionExpression; ReturnValues NONE/ALL_OLD |
| Query | MVP | KeyConditionExpression (=, <, >, <=, >=, BETWEEN, begins_with); FilterExpression; ScanIndexForward; Limit + LastEvaluatedKey |
| Scan | MVP | FilterExpression; Limit; Segment/TotalSegments (parallel scan) |
| BatchGetItem | Phase-1 | Up to 100 items; UnprocessedKeys |
| BatchWriteItem | Phase-1 | Put + Delete, up to 25 per call; UnprocessedItems |
| TransactWriteItems | Phase-2 | ConditionCheck/Put/Update/Delete; up to 100 items/4MB; ClientRequestToken idempotency |
| TransactGetItems | Phase-2 | Up to 100 items |

### Expressions

| Feature | Status | Notes |
|---|---|---|
| ConditionExpression | MVP | attribute_exists, attribute_not_exists, =, <>, <, >, <=, >=, IN, BETWEEN, AND, OR, NOT |
| UpdateExpression (SET) | MVP | SET, function calls: if_not_exists, list_append |
| UpdateExpression (REMOVE) | MVP | |
| UpdateExpression (ADD) | MVP | Numeric increment; set union |
| UpdateExpression (DELETE) | MVP | Set subtraction |
| FilterExpression | MVP | Same grammar as ConditionExpression |
| KeyConditionExpression | MVP | =, <, >, <=, >=, BETWEEN, begins_with on sort key |
| ProjectionExpression | Phase-4 | Attribute path subset on read |
| ExpressionAttributeNames | MVP | #name placeholders |
| ExpressionAttributeValues | MVP | :value placeholders |
| attribute_type() function | Phase-4 | |
| contains() function | Phase-4 | |
| size() function | Phase-4 | |

### Indexes

| Feature | Status | Notes |
|---|---|---|
| GSI (1 per table) | MVP | KEYS_ONLY / INCLUDE / ALL projections; eventually consistent; async write via ChangeFeed |
| GSI (up to 5 per table) | Phase-2 | |
| GSI (up to 20 per table) | Phase-3 | |
| LSI | Phase-2 | Strong consistency option; same PK, alt sort key |

### Streams

| Feature | Status | Notes |
|---|---|---|
| EnableStream on CreateTable/UpdateTable | Phase-3 | StreamSpecification |
| DescribeStream | Phase-3 | |
| ListStreams | Phase-3 | |
| GetShardIterator | Phase-3 | TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER, AFTER_SEQUENCE_NUMBER |
| GetRecords | Phase-3 | NEW_IMAGE, OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES; ShardIterator 5-min TTL |
| At-least-once delivery | Phase-3 | Sequence-number checkpoint; consumer dedup pattern |

### TTL

| Feature | Status | Notes |
|---|---|---|
| UpdateTimeToLive | Phase-4 | Enable/disable TTL attribute on table |
| DescribeTimeToLive | Phase-4 | |
| Background TTL sweep | Phase-4 | configurable interval (default 5min); TTL deletes emit Streams event with userIdentity=DynamoDB |

### Batch & Transactions

| Feature | Status | Notes |
|---|---|---|
| BatchGetItem | Phase-1 | |
| BatchWriteItem (Put) | Phase-1 | |
| BatchWriteItem (Delete) | Phase-1 | |
| TransactWriteItems | Phase-2 | |
| TransactGetItems | Phase-2 | |

### DDB Wire Protocol Compatibility

| Feature | Status | Notes |
|---|---|---|
| HTTP endpoint with X-Amz-Target routing | Phase-5 | Enables `@aws-sdk/client-dynamodb` to connect via `endpoint` option |
| DDB JSON attribute types (S/N/B/SS/NS/BS/M/L/NULL/BOOL) | Phase-5 | |
| AWS signature V4 validation (skip in local mode) | Phase-5 | Accept any signature for local dev |
| Drop-in Docker image (`amazon/dynamodb-local` replacement) | Phase-5 | Same default port 8000 |

### OUT-OF-SCOPE

- Provisioned throughput enforcement (WCU/RCU)
- Auto-scaling
- Encryption at rest (KMS)
- VPC endpoints / IAM policies
- CloudWatch integration
- DynamoDB Accelerator (DAX)
- Global Tables (multi-region active-active in AWS sense; cross-DC via distributed-core is our differentiator)
- Contributor Insights
- Export to S3
- Import from S3
- DynamoDB Streams → Kinesis bridge
- Conditional expressions > 4KB
- Item > 400KB (enforce this limit)
- Table > 10GB (no enforcement; unlimited for local dev)
