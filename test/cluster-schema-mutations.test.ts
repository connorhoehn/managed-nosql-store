/**
 * Cluster-mode schema-mutation replication tests.
 *
 * Verifies that all UpdateTable sub-operations (ProvisionedThroughput,
 * BillingMode, GSI add/delete, StreamSpecification, DeletionProtectionEnabled,
 * TableClass, SSESpecification) and TagResource / UntagResource are replicated
 * through Raft so every follower's local schema matches the leader's after the
 * Raft apply.
 *
 * Pattern: start 3-node cluster → issue mutation against leader → wait for
 * Raft apply → verify every node's schema via DescribeTable (or
 * ListTagsOfResource).
 *
 * Already-covered ops (skipped here):
 *   - UpdateTimeToLive → cluster-ttl.test.ts
 *   - UpdateContinuousBackups → cluster-backups.test.ts
 *   - CreateGlobalTable / UpdateGlobalTable → cluster-global-tables.test.ts
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 30_000;
let testCounter = 50000;

// ─── Test harness helpers ──────────────────────────────────────────────────────

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `schema-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-schema-${Date.now()}-${prefix}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

function getPort(s: RaftClusterServer): number {
  const addr = s.httpServer?.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('server not started');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('no leader elected within 10s');
}

function post(port: number, target: string, body: Record<string, unknown>): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1', port, method: 'POST', path: '/',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(data),
      },
    }, res => {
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

/** Wait for Raft apply to propagate across all nodes (conservative 400ms). */
async function waitApply(): Promise<void> {
  await new Promise(r => setTimeout(r, 400));
}

// ─── Tests ─────────────────────────────────────────────────────────────────────

describe('Cluster schema-mutation replication', () => {
  let servers: RaftClusterServer[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  // ── 1. ProvisionedThroughput change ─────────────────────────────────────────
  it('ProvisionedThroughput change replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Create table with PROVISIONED billing.
    const createRes = await post(leaderPort, 'CreateTable', {
      TableName: 'pt-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
    expect(createRes.status).toBe(200);
    await waitApply();

    // Scale up throughput.
    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'pt-table',
      ProvisionedThroughput: { ReadCapacityUnits: 20, WriteCapacityUnits: 20 },
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    // Every node must reflect the new capacity.
    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'pt-table' });
      expect(desc.status).toBe(200);
      const pt = desc.body.Table?.ProvisionedThroughput;
      expect(pt?.ReadCapacityUnits).toBe(20);
      expect(pt?.WriteCapacityUnits).toBe(20);
    }
  }, TIMEOUT_MS);

  // ── 2. BillingMode change (PROVISIONED → PAY_PER_REQUEST) ───────────────────
  it('BillingMode change replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'bm-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
    await waitApply();

    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'bm-table',
      BillingMode: 'PAY_PER_REQUEST',
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'bm-table' });
      expect(desc.status).toBe(200);
      const bm = desc.body.Table?.BillingModeSummary?.BillingMode;
      expect(bm).toBe('PAY_PER_REQUEST');
    }
  }, TIMEOUT_MS);

  // ── 3. GSI add replicates to all nodes ──────────────────────────────────────
  it('GSI create (GlobalSecondaryIndexUpdates.Create) replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'gsi-add-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'gsi_pk', AttributeType: 'S' },
      ],
    });
    await waitApply();

    // Add a GSI.
    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'gsi-add-table',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'gsi_pk', AttributeType: 'S' },
      ],
      GlobalSecondaryIndexUpdates: [{
        Create: {
          IndexName: 'gsi_pk-index',
          KeySchema: [{ AttributeName: 'gsi_pk', KeyType: 'HASH' }],
          Projection: { ProjectionType: 'ALL' },
        },
      }],
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    // Every node must show the new GSI.
    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'gsi-add-table' });
      expect(desc.status).toBe(200);
      const gsis: any[] = desc.body.Table?.GlobalSecondaryIndexes ?? [];
      const newGsi = gsis.find((g: any) => g.IndexName === 'gsi_pk-index');
      expect(newGsi).toBeDefined();
      expect(newGsi?.IndexStatus).toBe('ACTIVE');
    }
  }, TIMEOUT_MS);

  // ── 4. GSI delete replicates to all nodes ───────────────────────────────────
  it('GSI delete (GlobalSecondaryIndexUpdates.Delete) replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Create table with a GSI at table-creation time.
    await post(leaderPort, 'CreateTable', {
      TableName: 'gsi-del-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
      GlobalSecondaryIndexes: [{
        IndexName: 'sk-index',
        KeySchema: [{ AttributeName: 'sk', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      }],
    });
    await waitApply();

    // Verify GSI is present everywhere before delete.
    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'gsi-del-table' });
      const gsis: any[] = desc.body.Table?.GlobalSecondaryIndexes ?? [];
      expect(gsis.some((g: any) => g.IndexName === 'sk-index')).toBe(true);
    }

    // Delete the GSI.
    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'gsi-del-table',
      GlobalSecondaryIndexUpdates: [{ Delete: { IndexName: 'sk-index' } }],
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    // GSI must be gone on every node.
    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'gsi-del-table' });
      expect(desc.status).toBe(200);
      const gsis: any[] = desc.body.Table?.GlobalSecondaryIndexes ?? [];
      expect(gsis.some((g: any) => g.IndexName === 'sk-index')).toBe(false);
    }
  }, TIMEOUT_MS);

  // ── 5. DeletionProtectionEnabled replicates to all nodes ────────────────────
  it('DeletionProtectionEnabled=true replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'dp-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'dp-table',
      DeletionProtectionEnabled: true,
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'dp-table' });
      expect(desc.status).toBe(200);
      expect(desc.body.Table?.DeletionProtectionEnabled).toBe(true);
    }

    // Also verify leader rejects DeleteTable with protection enabled.
    const delRes = await post(leaderPort, 'DeleteTable', { TableName: 'dp-table' });
    expect(delRes.status).not.toBe(200);
    expect(delRes.body.__type).toBe('ResourceInUseException');
  }, TIMEOUT_MS);

  // ── 6. StreamSpecification toggle replicates to all nodes ───────────────────
  it('StreamSpecification enable/disable replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'stream-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    // Enable stream.
    const enableRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'stream-table',
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    });
    expect(enableRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'stream-table' });
      expect(desc.status).toBe(200);
      const ss = desc.body.Table?.StreamSpecification;
      expect(ss?.StreamEnabled).toBe(true);
      expect(ss?.StreamViewType).toBe('NEW_AND_OLD_IMAGES');
    }

    // Disable stream.
    const disableRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'stream-table',
      StreamSpecification: { StreamEnabled: false },
    });
    expect(disableRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'stream-table' });
      expect(desc.status).toBe(200);
      // StreamSpecification is omitted from the response when disabled.
      expect(desc.body.Table?.StreamSpecification?.StreamEnabled).not.toBe(true);
    }
  }, TIMEOUT_MS);

  // ── 7. TableClass change replicates to all nodes ────────────────────────────
  it('TableClass change replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'tc-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'tc-table',
      TableClass: 'STANDARD_INFREQUENT_ACCESS',
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'tc-table' });
      expect(desc.status).toBe(200);
      expect(desc.body.Table?.TableClassSummary?.TableClass).toBe('STANDARD_INFREQUENT_ACCESS');
    }
  }, TIMEOUT_MS);

  // ── 8. TagResource replicates to all nodes ──────────────────────────────────
  it('TagResource replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'tag-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    // Tags use the table ARN as ResourceArn.
    const tableArn = 'arn:aws:dynamodb:local:000000000000:table/tag-table';
    const tagRes = await post(leaderPort, 'TagResource', {
      ResourceArn: tableArn,
      Tags: [
        { Key: 'env', Value: 'test' },
        { Key: 'owner', Value: 'ci' },
      ],
    });
    expect(tagRes.status).toBe(200);
    await waitApply();

    // ListTagsOfResource is now a READ_OPERATION, served locally on each node.
    for (const s of servers) {
      const listRes = await post(getPort(s), 'ListTagsOfResource', { ResourceArn: tableArn });
      expect(listRes.status).toBe(200);
      const tags: Array<{ Key: string; Value: string }> = listRes.body.Tags ?? [];
      expect(tags.some(t => t.Key === 'env' && t.Value === 'test')).toBe(true);
      expect(tags.some(t => t.Key === 'owner' && t.Value === 'ci')).toBe(true);
    }
  }, TIMEOUT_MS);

  // ── 9. UntagResource replicates to all nodes ────────────────────────────────
  it('UntagResource replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'untag-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    const tableArn = 'arn:aws:dynamodb:local:000000000000:table/untag-table';
    // Tag first.
    await post(leaderPort, 'TagResource', {
      ResourceArn: tableArn,
      Tags: [{ Key: 'to-remove', Value: 'yes' }, { Key: 'keeper', Value: 'yes' }],
    });
    await waitApply();

    // Remove one tag.
    const untagRes = await post(leaderPort, 'UntagResource', {
      ResourceArn: tableArn,
      TagKeys: ['to-remove'],
    });
    expect(untagRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const listRes = await post(getPort(s), 'ListTagsOfResource', { ResourceArn: tableArn });
      expect(listRes.status).toBe(200);
      const tags: Array<{ Key: string; Value: string }> = listRes.body.Tags ?? [];
      expect(tags.some(t => t.Key === 'to-remove')).toBe(false);
      expect(tags.some(t => t.Key === 'keeper')).toBe(true);
    }
  }, TIMEOUT_MS);

  // ── 10. SSESpecification replicates to all nodes ─────────────────────────────
  it('SSESpecification enable replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await post(leaderPort, 'CreateTable', {
      TableName: 'sse-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    const updateRes = await post(leaderPort, 'UpdateTable', {
      TableName: 'sse-table',
      SSESpecification: { Enabled: true, SSEType: 'AES256' },
    });
    expect(updateRes.status).toBe(200);
    await waitApply();

    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'sse-table' });
      expect(desc.status).toBe(200);
      const sse = desc.body.Table?.SSEDescription;
      expect(sse?.Status).toBe('ENABLED');
      expect(sse?.SSEType).toBe('AES256');
    }
  }, TIMEOUT_MS);

  // ── 11. Follower rejects UpdateTable with NotLeaderException ─────────────────
  it('follower rejects UpdateTable and returns NotLeaderException', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const leaderPort = getPort(leader);
    const followerPort = getPort(follower);

    await post(leaderPort, 'CreateTable', {
      TableName: 'follower-reject-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await waitApply();

    const res = await post(followerPort, 'UpdateTable', {
      TableName: 'follower-reject-table',
      DeletionProtectionEnabled: true,
    });
    expect(res.status).toBe(503);
    expect(res.body.__type).toBe('NotLeaderException');
  }, TIMEOUT_MS);

  // ── 12. CreateTable with all optional fields replicates correctly (bug 3 + 4) ─

  it('CreateTable with GSI, LSI, BillingMode=PROVISIONED, Tags, DeletionProtectionEnabled, TableClass, SSESpecification replicates to all nodes', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    const createRes = await post(leaderPort, 'CreateTable', {
      TableName: 'full-schema-table',
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
        { AttributeName: 'gsi_pk', AttributeType: 'S' },
        { AttributeName: 'lsi_sk', AttributeType: 'S' },
      ],
      GlobalSecondaryIndexes: [{
        IndexName: 'gsi_pk-index',
        KeySchema: [{ AttributeName: 'gsi_pk', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      }],
      LocalSecondaryIndexes: [{
        IndexName: 'lsi_sk-index',
        KeySchema: [
          { AttributeName: 'pk', KeyType: 'HASH' },
          { AttributeName: 'lsi_sk', KeyType: 'RANGE' },
        ],
        Projection: { ProjectionType: 'KEYS_ONLY' },
      }],
      BillingMode: 'PROVISIONED',
      ProvisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
      Tags: [{ Key: 'env', Value: 'test' }],
      DeletionProtectionEnabled: true,
      TableClass: 'STANDARD_INFREQUENT_ACCESS',
      SSESpecification: { Enabled: true, SSEType: 'AES256' },
    });
    expect(createRes.status).toBe(200);
    // Bug 4 check: response must include full TableDescription (not a stub)
    const td = createRes.body.TableDescription;
    expect(td).toBeDefined();
    expect(td.TableName).toBe('full-schema-table');
    expect(td.TableStatus).toBe('CREATING');
    // Must include LSI in the response
    const lsis: any[] = td.LocalSecondaryIndexes ?? [];
    expect(lsis.some((l: any) => l.IndexName === 'lsi_sk-index')).toBe(true);
    // Must include GSI in the response
    const gsis: any[] = td.GlobalSecondaryIndexes ?? [];
    expect(gsis.some((g: any) => g.IndexName === 'gsi_pk-index')).toBe(true);

    await waitApply();

    // Every node must reflect ALL fields via DescribeTable
    for (const s of servers) {
      const desc = await post(getPort(s), 'DescribeTable', { TableName: 'full-schema-table' });
      expect(desc.status).toBe(200);
      const t = desc.body.Table;
      expect(t).toBeDefined();

      // GSI
      const nodeGsis: any[] = t.GlobalSecondaryIndexes ?? [];
      expect(nodeGsis.some((g: any) => g.IndexName === 'gsi_pk-index')).toBe(true);

      // LSI — must NOT be empty (was hardcoded to [] before bug 3 fix)
      const nodeLsis: any[] = t.LocalSecondaryIndexes ?? [];
      expect(nodeLsis.some((l: any) => l.IndexName === 'lsi_sk-index')).toBe(true);

      // BillingMode
      expect(t.BillingModeSummary?.BillingMode).toBe('PROVISIONED');
      expect(t.ProvisionedThroughput?.ReadCapacityUnits).toBe(10);
      expect(t.ProvisionedThroughput?.WriteCapacityUnits).toBe(10);

      // DeletionProtectionEnabled
      expect(t.DeletionProtectionEnabled).toBe(true);

      // TableClass
      expect(t.TableClassSummary?.TableClass).toBe('STANDARD_INFREQUENT_ACCESS');

      // SSESpecification
      expect(t.SSEDescription?.Status).toBe('ENABLED');
    }

    // Tags must be present on all nodes via ListTagsOfResource
    const tableArn = `arn:aws:dynamodb:local:000000000000:table/full-schema-table`;
    for (const s of servers) {
      const tagsRes = await post(getPort(s), 'ListTagsOfResource', { ResourceArn: tableArn });
      expect(tagsRes.status).toBe(200);
      const tags: any[] = tagsRes.body.Tags ?? [];
      expect(tags.some((t: any) => t.Key === 'env' && t.Value === 'test')).toBe(true);
    }
  }, TIMEOUT_MS);
});
