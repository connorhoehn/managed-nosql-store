/**
 * Clustered-mode capacity accounting.
 *
 * Locks down the Week-1 distributed fix: `RaftClusterServer` constructs a
 * per-node `CapacityManager`, threads it through `DispatchContext`, and
 * registers tables on apply. Without this wiring the `ConsumedCapacity`
 * response field collapses to no-op in cluster mode and the adaptive
 * partition-rebalancing sweep is dead.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 20000;
let testCounter = 9000;

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `cap-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-capacity-${Date.now()}-${prefix}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

function getPort(s: RaftClusterServer): number {
  const httpServer = s.httpServer;
  if (!httpServer) throw new Error('not started');
  const addr = httpServer.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('no leader');
}

function request(port: number, target: string, body: Record<string, unknown>): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      method: 'POST',
      path: '/',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(data),
      },
    }, (res) => {
      let raw = '';
      res.on('data', c => { raw += c; });
      res.on('end', () => {
        try { resolve({ status: res.statusCode!, body: JSON.parse(raw) }); }
        catch { resolve({ status: res.statusCode!, body: raw }); }
      });
    });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

describe('Clustered capacity', () => {
  let servers: RaftClusterServer[] = [];
  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  it('PutItem on leader returns ConsumedCapacity (capacity manager is wired)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'cap-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    // Apply propagation
    await new Promise(r => setTimeout(r, 100));

    const res = await request(port, 'PutItem', {
      TableName: 'cap-table',
      Item: { pk: { S: 'k1' }, val: { S: 'v1' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    // The hard ask: in standalone mode this field is populated. In the
    // pre-Week-1 cluster path the handlers see capacityManager=undefined
    // and skip it entirely — so its presence here proves the wiring.
    expect(res.body.ConsumedCapacity).toBeDefined();
    expect(res.body.ConsumedCapacity.TableName).toBe('cap-table');
    expect(res.body.ConsumedCapacity.CapacityUnits).toBeGreaterThan(0);
  }, TIMEOUT_MS);

  it('GetItem returns ConsumedCapacity on followers too (per-node accounting)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'cap-table-2',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await request(leaderPort, 'PutItem', {
      TableName: 'cap-table-2',
      Item: { pk: { S: 'k1' }, val: { S: 'v1' } },
    });
    // Wait for the write to apply on followers.
    await new Promise(r => setTimeout(r, 200));

    // GetItem on a follower (any non-leader). Capacity must be charged
    // locally — that's how real DDB reports it too (per-router buckets,
    // not shared consensus state).
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const followerPort = getPort(follower);
    const res = await request(followerPort, 'GetItem', {
      TableName: 'cap-table-2',
      Key: { pk: { S: 'k1' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    expect(res.body.ConsumedCapacity).toBeDefined();
    expect(res.body.ConsumedCapacity.TableName).toBe('cap-table-2');
  }, TIMEOUT_MS);

  // ── Bug 1: DeleteItem ConditionExpression bypass ────────────────────────────

  it('DeleteItem with failing ConditionExpression returns 400 and item is NOT deleted (bug 1)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'del-cond-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    // Put an item that has status=active
    await request(port, 'PutItem', {
      TableName: 'del-cond-table',
      Item: { pk: { S: 'item1' }, status: { S: 'active' } },
    });
    await new Promise(r => setTimeout(r, 200));

    // Try to delete with a condition that will FAIL (status = 'inactive')
    const delRes = await request(port, 'DeleteItem', {
      TableName: 'del-cond-table',
      Key: { pk: { S: 'item1' } },
      ConditionExpression: '#s = :inactive',
      ExpressionAttributeNames: { '#s': 'status' },
      ExpressionAttributeValues: { ':inactive': { S: 'inactive' } },
    });
    expect(delRes.status).toBe(400);
    expect(delRes.body.__type).toBe('ConditionalCheckFailedException');

    // Verify item still exists
    const getRes = await request(port, 'GetItem', {
      TableName: 'del-cond-table',
      Key: { pk: { S: 'item1' } },
    });
    expect(getRes.status).toBe(200);
    expect(getRes.body.Item).toBeDefined();
    expect(getRes.body.Item.pk.S).toBe('item1');
  }, TIMEOUT_MS);

  it('DeleteItem with passing ConditionExpression returns 200 and item IS deleted (bug 1)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'del-cond-pass-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    await request(port, 'PutItem', {
      TableName: 'del-cond-pass-table',
      Item: { pk: { S: 'item2' }, status: { S: 'active' } },
    });
    await new Promise(r => setTimeout(r, 200));

    // Delete with a condition that PASSES (status = 'active')
    const delRes = await request(port, 'DeleteItem', {
      TableName: 'del-cond-pass-table',
      Key: { pk: { S: 'item2' } },
      ConditionExpression: '#s = :active',
      ExpressionAttributeNames: { '#s': 'status' },
      ExpressionAttributeValues: { ':active': { S: 'active' } },
    });
    expect(delRes.status).toBe(200);

    // Verify item is gone
    const getRes = await request(port, 'GetItem', {
      TableName: 'del-cond-pass-table',
      Key: { pk: { S: 'item2' } },
    });
    expect(getRes.status).toBe(200);
    expect(getRes.body.Item).toBeUndefined();
  }, TIMEOUT_MS);

  // ── Bug 2: PutItem with ConditionExpression double-write ─────────────────────

  it('PutItem with passing ConditionExpression emits exactly ONE stream event (bug 2)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'put-cond-stream-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    });
    await new Promise(r => setTimeout(r, 300));

    // First put: no condition, establishes a pre-image
    await request(port, 'PutItem', {
      TableName: 'put-cond-stream-table',
      Item: { pk: { S: 'k1' }, v: { N: '1' } },
    });
    await new Promise(r => setTimeout(r, 200));

    // Get stream ARN from DescribeTable
    const descRes = await request(port, 'DescribeTable', { TableName: 'put-cond-stream-table' });
    const streamArn = descRes.body.Table?.LatestStreamArn;
    expect(streamArn).toBeDefined();

    // Get initial shard iterator
    const listShardsRes = await request(port, 'DescribeStream', { StreamArn: streamArn, Limit: 1 });
    const shardId = listShardsRes.body.StreamDescription?.Shards?.[0]?.ShardId;
    expect(shardId).toBeDefined();

    const iterRes = await request(port, 'GetShardIterator', {
      StreamArn: streamArn, ShardId: shardId,
      ShardIteratorType: 'LATEST',
    });
    const shardIterator = iterRes.body.ShardIterator;
    expect(shardIterator).toBeDefined();

    // Conditional PutItem — condition passes (attribute_exists(pk))
    const putRes = await request(port, 'PutItem', {
      TableName: 'put-cond-stream-table',
      Item: { pk: { S: 'k1' }, v: { N: '2' } },
      ConditionExpression: 'attribute_exists(pk)',
      ReturnValues: 'ALL_OLD',
    });
    expect(putRes.status).toBe(200);
    // ReturnValues=ALL_OLD should return the pre-image
    expect(putRes.body.Attributes?.pk?.S).toBe('k1');
    expect(putRes.body.Attributes?.v?.N).toBe('1');
    await new Promise(r => setTimeout(r, 300));

    // Read stream events — must be exactly 1 (not 2 from double-write)
    const recsRes = await request(port, 'GetRecords', { ShardIterator: shardIterator });
    expect(recsRes.status).toBe(200);
    const recs = recsRes.body.Records ?? [];
    // Filter for MODIFY events on pk=k1 (written after we started)
    const modifies = recs.filter((r: any) => r.eventName === 'MODIFY' && r.dynamodb?.Keys?.pk?.S === 'k1');
    expect(modifies.length).toBe(1);
  }, TIMEOUT_MS);

  it('PutItem with passing ConditionExpression returns correct ALL_OLD pre-image (bug 2)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'put-cond-retval-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    // Put initial item
    await request(port, 'PutItem', {
      TableName: 'put-cond-retval-table',
      Item: { pk: { S: 'old-item' }, data: { S: 'original' } },
    });
    await new Promise(r => setTimeout(r, 200));

    // Conditional put — should succeed and return the old item
    const putRes = await request(port, 'PutItem', {
      TableName: 'put-cond-retval-table',
      Item: { pk: { S: 'old-item' }, data: { S: 'updated' } },
      ConditionExpression: 'attribute_exists(pk)',
      ReturnValues: 'ALL_OLD',
    });
    expect(putRes.status).toBe(200);
    expect(putRes.body.Attributes?.pk?.S).toBe('old-item');
    expect(putRes.body.Attributes?.data?.S).toBe('original');
  }, TIMEOUT_MS);

  // ── Bug 5: BatchGetItem ConsistentRead on followers ──────────────────────────

  it('BatchGetItem with per-table ConsistentRead=true on a follower returns 503 NotLeaderException (bug 5)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'batch-consistent-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 300));

    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const followerPort = getPort(follower);

    // BatchGetItem with ConsistentRead=true nested per-table
    const batchRes = await request(followerPort, 'BatchGetItem', {
      RequestItems: {
        'batch-consistent-table': {
          Keys: [{ pk: { S: 'k1' } }],
          ConsistentRead: true,
        },
      },
    });
    expect(batchRes.status).toBe(503);
    expect(batchRes.body.__type).toBe('NotLeaderException');
  }, TIMEOUT_MS);

  // ── Bug 6: ItemCollectionMetrics absent from cluster PutItem/DeleteItem ───────

  it('PutItem on a table with LSI with ReturnItemCollectionMetrics=SIZE returns ItemCollectionMetrics (bug 6)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'icm-lsi-table',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
        { AttributeName: 'lsi_sk', AttributeType: 'S' },
      ],
      LocalSecondaryIndexes: [{
        IndexName: 'lsi_sk-index',
        KeySchema: [
          { AttributeName: 'pk', KeyType: 'HASH' },
          { AttributeName: 'lsi_sk', KeyType: 'RANGE' },
        ],
        Projection: { ProjectionType: 'ALL' },
      }],
    });
    await new Promise(r => setTimeout(r, 300));

    const putRes = await request(port, 'PutItem', {
      TableName: 'icm-lsi-table',
      Item: { pk: { S: 'part1' }, sk: { S: 'sort1' }, lsi_sk: { S: 'lsi_val1' } },
      ReturnItemCollectionMetrics: 'SIZE',
    });
    expect(putRes.status).toBe(200);
    expect(putRes.body.ItemCollectionMetrics).toBeDefined();
    expect(putRes.body.ItemCollectionMetrics.ItemCollectionKey).toBeDefined();
    expect(putRes.body.ItemCollectionMetrics.ItemCollectionKey.pk).toBeDefined();
    expect(Array.isArray(putRes.body.ItemCollectionMetrics.SizeEstimateRangeGB)).toBe(true);
  }, TIMEOUT_MS);
});
