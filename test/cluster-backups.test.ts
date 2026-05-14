/**
 * Clustered Backups + PITR through Raft.
 *
 * Verifies that CreateBackup/DeleteBackup/UpdateContinuousBackups flow
 * through Raft consensus and that the BackupsRegistry converges on every
 * node. Read operations (DescribeBackup, ListBackups, DescribeContinuousBackups)
 * are served from the local per-node registry view.
 *
 * Leader-local-files limitation: RestoreTableFromBackup requires the
 * snapshot file to exist on the current leader's disk. Test 5 proves that
 * the error is reported clearly when a backup was created on a different
 * leader after a leadership change.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { SnapshotManager } from '../src/backup/SnapshotManager';

const TIMEOUT_MS = 30000;
let testCounter = 7800;

function createClusterWithBackups(count = 3): {
  servers: RaftClusterServer[];
  tmpDirs: string[];
} {
  const prefix = `bkp-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  const tmpDirs: string[] = [];
  const servers = nodeIds.map(nodeId => {
    const server = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      raft: {
        nodeId,
        peers: nodeIds.filter(id => id !== nodeId),
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-backups-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
    });
    // Each node gets its own snapshot directory (simulates separate disks).
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `bkp-snap-${prefix}-`));
    tmpDirs.push(tmpDir);
    const snapMgr = new SnapshotManager({ backupDir: tmpDir });
    // BackupsRegistry uses the node's own store — wired after start() via
    // attachBackupsRegistry, so we create it with a dummy store here and
    // re-attach after start() in each test that needs it.
    // NOTE: we attach below after start() with the real store.
    (server as any)._snapMgr = snapMgr;
    (server as any)._tmpDir = tmpDir;
    return server;
  });
  return { servers, tmpDirs };
}

function wireBackups(server: RaftClusterServer): BackupsRegistry {
  const snapMgr: SnapshotManager = (server as any)._snapMgr;
  const store = server.getRaftNode().getStore();
  const reg = new BackupsRegistry(store, snapMgr);
  server.attachBackupsRegistry(reg);
  return reg;
}

function getPort(s: RaftClusterServer): number {
  const httpServer = s.httpServer;
  if (!httpServer) throw new Error('not started');
  const addr = httpServer.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 12000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('no leader elected');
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

describe('Clustered Backups + PITR through Raft', () => {
  let servers: RaftClusterServer[] = [];
  let tmpDirs: string[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
    for (const d of tmpDirs) {
      try { fs.rmSync(d, { recursive: true, force: true }); } catch {}
    }
    tmpDirs = [];
  });

  // ─── 1. CreateBackup on leader succeeds; registry visible on every follower ──

  it('1: CreateBackup on leader; registry converges on every follower', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    // Wire backups on every node after start so stores are live.
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Create the source table on the leader.
    await request(leaderPort, 'CreateTable', {
      TableName: 'bkp-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await request(leaderPort, 'PutItem', {
      TableName: 'bkp-table',
      Item: { pk: { S: 'item1' } },
    });
    await new Promise(r => setTimeout(r, 200));

    const res = await request(leaderPort, 'CreateBackup', {
      TableName: 'bkp-table',
      BackupName: 'test-backup-1',
    });
    expect(res.status).toBe(200);
    const arn: string = res.body.BackupDetails.BackupArn;
    expect(arn).toMatch(/^arn:aws:dynamodb:/);
    expect(res.body.BackupDetails.BackupStatus).toBe('AVAILABLE');

    // Allow Raft to propagate the create-backup command to followers.
    await new Promise(r => setTimeout(r, 300));

    // Every follower's registry must have the record.
    const followers = servers.filter(s => !s.getRaftNode().isLeader());
    for (const follower of followers) {
      const port = getPort(follower);
      const descRes = await request(port, 'DescribeBackup', { BackupArn: arn });
      expect(descRes.status).toBe(200);
      expect(descRes.body.BackupDescription.BackupDetails.BackupArn).toBe(arn);
      expect(descRes.body.BackupDescription.BackupDetails.BackupName).toBe('test-backup-1');
    }
  }, TIMEOUT_MS);

  // ─── 2. CreateBackup on follower returns NotLeaderException ──────────────

  it('2: CreateBackup on follower returns 503 NotLeaderException', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    await findLeader(servers);
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const port = getPort(follower);

    // CreateTable first (leader has to do it) so the table exists.
    const leader = await findLeader(servers);
    await request(getPort(leader), 'CreateTable', {
      TableName: 'f-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    const res = await request(port, 'CreateBackup', {
      TableName: 'f-table',
      BackupName: 'follower-backup',
    });
    expect(res.status).toBe(503);
    expect(res.body.__type).toBe('NotLeaderException');
  }, TIMEOUT_MS);

  // ─── 3. DescribeBackup eventually consistent on followers ────────────────

  it('3: DescribeBackup eventually consistent on followers after apply', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'ec-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 150));

    const bRes = await request(leaderPort, 'CreateBackup', {
      TableName: 'ec-table',
      BackupName: 'ec-backup',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;

    // Brief wait for Raft apply to reach followers.
    await new Promise(r => setTimeout(r, 300));

    for (const s of servers) {
      const d = await request(getPort(s), 'DescribeBackup', { BackupArn: arn });
      expect(d.status).toBe(200);
      expect(d.body.BackupDescription.BackupDetails.BackupName).toBe('ec-backup');
    }
  }, TIMEOUT_MS);

  // ─── 4. RestoreTableFromBackup on the leader that holds the snapshot ─────

  it('4: RestoreTableFromBackup works on the leader that holds the snapshot', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await request(port, 'CreateTable', {
      TableName: 'src-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await request(port, 'PutItem', {
      TableName: 'src-table',
      Item: { pk: { S: 'r1' }, data: { S: 'hello' } },
    });
    await new Promise(r => setTimeout(r, 200));

    const bRes = await request(port, 'CreateBackup', {
      TableName: 'src-table',
      BackupName: 'snap-for-restore',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;
    await new Promise(r => setTimeout(r, 200));

    const rRes = await request(port, 'RestoreTableFromBackup', {
      BackupArn: arn,
      TargetTableName: 'restored-table',
    });
    expect(rRes.status).toBe(200);
    expect(rRes.body.TableDescription.TableName).toBe('restored-table');

    const scan = await request(port, 'Scan', { TableName: 'restored-table' });
    expect(scan.status).toBe(200);
    expect(scan.body.Count).toBe(1);
  }, TIMEOUT_MS);

  // ─── 5. After leader change, RestoreTableFromBackup on new leader returns ──
  //        the documented ResourceNotFoundException (leader-local-files limit)

  it('5: after leader change, RestoreTableFromBackup on new leader returns ResourceNotFoundException', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'lc-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    const bRes = await request(leaderPort, 'CreateBackup', {
      TableName: 'lc-table',
      BackupName: 'leader-snap',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;
    await new Promise(r => setTimeout(r, 300));

    // Simulate leadership change: stop the old leader, wait for a new one.
    await leader.stop();
    servers = servers.filter(s => s !== leader);
    const newLeader = await findLeader(servers);
    const newLeaderPort = getPort(newLeader);

    // The new leader knows about the backup (registry converged via Raft)
    // but doesn't have the snapshot file on disk.
    const rRes = await request(newLeaderPort, 'RestoreTableFromBackup', {
      BackupArn: arn,
      TargetTableName: 'lc-restored',
    });
    expect(rRes.status).toBe(400);
    expect(rRes.body.__type).toBe('ResourceNotFoundException');
    expect(rRes.body.message).toMatch(/Cross-leader snapshot replication is not yet implemented/);
  }, TIMEOUT_MS);

  // ─── 6. UpdateContinuousBackups(PITR=true) propagates to every node ──────

  it('6: UpdateContinuousBackups(PITR=true) propagates to every node', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'pitr-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 200));

    const pitrRes = await request(leaderPort, 'UpdateContinuousBackups', {
      TableName: 'pitr-table',
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
    expect(pitrRes.status).toBe(200);
    expect(pitrRes.body.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('ENABLED');

    // Allow Raft apply to reach all nodes.
    await new Promise(r => setTimeout(r, 300));

    for (const s of servers) {
      const d = await request(getPort(s), 'DescribeContinuousBackups', { TableName: 'pitr-table' });
      expect(d.status).toBe(200);
      expect(d.body.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('ENABLED');
    }
  }, TIMEOUT_MS);

  // ─── 7. DeleteBackup propagates; DescribeBackup returns NotFound everywhere ─

  it('7: DeleteBackup propagates; DescribeBackup returns NotFound on every node', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'del-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 150));

    const bRes = await request(leaderPort, 'CreateBackup', {
      TableName: 'del-table',
      BackupName: 'to-be-deleted',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;
    await new Promise(r => setTimeout(r, 300));

    // Delete on the leader.
    const delRes = await request(leaderPort, 'DeleteBackup', { BackupArn: arn });
    expect(delRes.status).toBe(200);

    await new Promise(r => setTimeout(r, 300));

    // Every node must now return NotFound.
    for (const s of servers) {
      const d = await request(getPort(s), 'DescribeBackup', { BackupArn: arn });
      expect(d.status).toBe(400);
      expect(d.body.__type).toBe('ResourceNotFoundException');
    }
  }, TIMEOUT_MS);

  // ─── 8. ListBackups on a follower returns the same set as the leader ──────

  it('8: ListBackups on a follower returns the same set as the leader', async () => {
    const c = createClusterWithBackups(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    await request(leaderPort, 'CreateTable', {
      TableName: 'list-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 150));

    await request(leaderPort, 'CreateBackup', { TableName: 'list-table', BackupName: 'lb-1' });
    await request(leaderPort, 'CreateBackup', { TableName: 'list-table', BackupName: 'lb-2' });
    // Wait long enough for both proposals to be applied on followers.
    await new Promise(r => setTimeout(r, 400));

    const leaderList = await request(leaderPort, 'ListBackups', {});
    const leaderArns = (leaderList.body.BackupSummaries as Array<{ BackupArn: string }>)
      .map(s => s.BackupArn)
      .sort();
    expect(leaderArns).toHaveLength(2);

    for (const s of servers.filter(s => !s.getRaftNode().isLeader())) {
      const followerList = await request(getPort(s), 'ListBackups', {});
      const followerArns = (followerList.body.BackupSummaries as Array<{ BackupArn: string }>)
        .map(s => s.BackupArn)
        .sort();
      expect(followerArns).toEqual(leaderArns);
    }
  }, TIMEOUT_MS);
});
