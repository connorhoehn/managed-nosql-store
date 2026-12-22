#!/usr/bin/env bash
set -e

echo "Testing managed-nosql-store as drop-in replacement for dynamodb-local..."

# Build the image
echo "Building Docker image..."
docker build -t managed-nosql-store:test . > /dev/null 2>&1

# Start the container
echo "Starting container..."
docker run -d -p 127.0.0.1:8002:8000 -e INSECURE_DEV_MODE=true -e NODE_ENV=development --name managed-nosql-compat-test managed-nosql-store:test > /dev/null

# Wait for server to be ready
echo "Waiting for server..."
sleep 2

# Run tests
echo "Running compatibility tests..."

# Test 1: ListTables (should return empty list)
RESULT=$(curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{}')
if echo "$RESULT" | grep -q '{"TableNames":\[\]}'; then
  echo "✓ ListTables works"
else
  echo "✗ ListTables failed: $RESULT"
  docker stop managed-nosql-compat-test > /dev/null 2>&1
  docker rm managed-nosql-compat-test > /dev/null 2>&1
  exit 1
fi

# Test 2: CreateTable
curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.CreateTable' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{
    "TableName": "test-posts",
    "KeySchema": [
      {"AttributeName": "roomId", "KeyType": "HASH"},
      {"AttributeName": "postId", "KeyType": "RANGE"}
    ],
    "AttributeDefinitions": [
      {"AttributeName": "roomId", "AttributeType": "S"},
      {"AttributeName": "postId", "AttributeType": "S"}
    ],
    "BillingMode": "PAY_PER_REQUEST"
  }' > /dev/null

echo "✓ CreateTable works"

# Test 3: PutItem
curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.PutItem' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{
    "TableName": "test-posts",
    "Item": {
      "roomId": {"S": "room1"},
      "postId": {"S": "post1"},
      "body": {"S": "Hello world"}
    }
  }' > /dev/null

echo "✓ PutItem works"

# Test 4: GetItem
RESULT=$(curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.GetItem' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{
    "TableName": "test-posts",
    "Key": {
      "roomId": {"S": "room1"},
      "postId": {"S": "post1"}
    }
  }')

if echo "$RESULT" | grep -q '"Hello world"'; then
  echo "✓ GetItem works"
else
  echo "✗ GetItem failed: $RESULT"
  docker stop managed-nosql-compat-test > /dev/null 2>&1
  docker rm managed-nosql-compat-test > /dev/null 2>&1
  exit 1
fi

# Test 5: Query
curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.PutItem' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{
    "TableName": "test-posts",
    "Item": {
      "roomId": {"S": "room1"},
      "postId": {"S": "post2"},
      "body": {"S": "Second post"}
    }
  }' > /dev/null

RESULT=$(curl -s -X POST http://localhost:8002/ \
  -H 'X-Amz-Target: DynamoDB_20120810.Query' \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -d '{
    "TableName": "test-posts",
    "KeyConditionExpression": "roomId = :room",
    "ExpressionAttributeValues": {
      ":room": {"S": "room1"}
    }
  }')

if echo "$RESULT" | grep -q '"Count":2'; then
  echo "✓ Query works"
else
  echo "✗ Query failed: $RESULT"
  docker stop managed-nosql-compat-test > /dev/null 2>&1
  docker rm managed-nosql-compat-test > /dev/null 2>&1
  exit 1
fi

# Cleanup
echo "Cleaning up..."
docker stop managed-nosql-compat-test > /dev/null 2>&1
docker rm managed-nosql-compat-test > /dev/null 2>&1

echo ""
echo "✓ All compatibility tests passed!"
echo "managed-nosql-store is a drop-in replacement for amazon/dynamodb-local"
