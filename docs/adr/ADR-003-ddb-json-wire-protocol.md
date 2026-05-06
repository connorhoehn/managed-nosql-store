# ADR-003: DynamoDB JSON Wire Protocol Compatibility

**Status**: Accepted  
**Date**: 2026-05-06

## Context

`amazon/dynamodb-local` is the standard local DynamoDB emulator used by teams. To replace it with zero code changes, managed-nosql-store must speak the exact same HTTP wire protocol.

## Decision

Implement the DynamoDB JSON wire protocol (`X-Amz-Target: DynamoDB_20120810.*`, `Content-Type: application/x-amz-json-1.0`) over plain HTTP on port 8000. The AWS SDK's endpoint override (`endpoint: 'http://localhost:8000'`) requires no other changes.

Implemented operations: PutItem, GetItem, UpdateItem, DeleteItem, Query, Scan, BatchGetItem, BatchWriteItem, TransactWriteItems, TransactGetItems, CreateTable, DeleteTable, DescribeTable, ListTables, UpdateTimeToLive, ListStreams, DescribeStream, GetShardIterator, GetRecords. Verified with 54 compat tests against `@aws-sdk/client-dynamodb`.

## Consequences

**Benefits**:
- Drop-in replacement: swap `image: amazon/dynamodb-local` → managed-nosql-store in docker-compose, no code changes
- Entire AWS SDK ecosystem works out of the box
- Same test suite can run against both local and real DynamoDB

**Trade-offs**:
- Must track DynamoDB wire protocol changes (rare — the 2012-08-10 target version has been stable for years)
- Error shapes must match DynamoDB's exactly (e.g., `ConditionalCheckFailedException`, `ResourceNotFoundException`) for SDK error handling to work correctly

## Alternatives Rejected

- **Custom REST API**: Would require SDK changes in every consumer — defeats the "drop-in" goal.
- **GraphQL / gRPC**: Same concern, plus no AWS SDK support.
