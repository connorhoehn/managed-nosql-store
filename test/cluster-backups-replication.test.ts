/**
 * Snapshot replication focused tests.
 *
 * These tests exercise the cross-leader snapshot replication mechanism added
 * in v0.5: when CreateBackup commits on the leader the snapshot bytes are
 * pushed to every peer via POST /backup/snapshot-replicate, and
 * RestoreTableFromBackup on a node that missed the push can pull the file
 * from any reachable peer via GET /backup/snapshot/<snapshotId>.
 *
 * Design: Option 2 — simple HTTP shipping (no upstream Raft dependency).
 *   - Push-on-create: best-effort, does not fail the CreateBackup call.
 *   - Pull-on-restore: fallback triggered when the file is absent locally.
 *   - Idempotent receive: pushing the same arn twice is a no-op.
 *   - Checksum verification: SHA-256 hex; rejected on mismatch.
 *   - httpPeerEndpoints absent: falls back to leader-local behavior.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as crypto from 'crypto';
import * as zlib from 'zlib';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { SnapshotManager } from '../src/backup/SnapshotManager';

const TIMEOUT_MS = 30_000;
let testCounter = 9900;

// ─── Helpers ────────────────────────────────────────────────────────────────

function createCluster(count = 3, withPeerEndpoints = true): {
  servers: RaftClusterServer[];
  tmpDirs: string[];
  updatePeerEndpoints: () => void;
} {
  const prefix = `rep-t${testCounter++}`;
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
        dataDir: `/tmp/raft-rep-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
      // Populated after start() by updatePeerEndpoints().
      httpPeerEndpoints: withPeerEndpoints ? {} : undefined,
    });
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `rep-snap-${prefix}-`));
    tmpDirs.push(tmpDir);
    (server as any)._snapMgr = new SnapshotManager({ backupDir: tmpDir });
    (server as any)._tmpDir = tmpDir;
    return server;
  });

  function updatePeerEndpoints(): void {
    for (const server of servers) {
      const myPort = getPort(server);
      const peers: Record<string, string> = {};
      for (const other of servers) {
        if (other === server) continue;
        const otherId = (other as any).raftNode.config.nodeId as string;
        peers[otherId] = `http://127.0.0.1:${getPort(other)}`;
      }
      if ((server as any).httpPeerEndpoints) {
        Object.assign((server as any).httpPeerEndpoints, peers);
      }
      void myPort;
    }
  }

  return { servers, tmpDirs, updatePeerEndpoints };
}

function wireBackups(server: RaftClusterServer): BackupsRegistry {
  const snapMgr: SnapshotManager = (server as any)._snapMgr;
  const store = server.getRaftNode().getStore();
  const reg = new BackupsRegistry(store, snapMgr);
  server.attachBackupsRegistry(reg);
  return reg;
}

function getPort(s: RaftClusterServer): number {
  const addr = s.httpServer?.address();
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return (addr as import('net').AddressInfo).port;
}

async function findLeader(servers: RaftClusterServer[], timeoutMs = 20_000): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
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

function ddbRequest(
  port: number,
  target: string,
  body: Record<string, unknown>,
): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: '/',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(data),
        },
      },
      rsp => {
        let raw = '';
        rsp.on('data', (c: string) => { raw += c; });
        rsp.on('end', () => {
          try { resolve({ status: rsp.statusCode!, body: JSON.parse(raw) }); }
          catch { resolve({ status: rsp.statusCode!, body: raw }); }
        });
      },
    );
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

/** Raw HTTP helper (non-DDB). */
function rawRequest(opts: http.RequestOptions, body?: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = http.request(opts, rsp => {
      let raw = '';
      rsp.on('data', (c: string) => { raw += c; });
      rsp.on('end', () => resolve({ status: rsp.statusCode ?? 0, body: raw }));
    });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

// ─── Suite ──────────────────────────────────────────────────────────────────

describe('Snapshot replication — cross-leader backup/restore', () => {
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

  // ─── 1. Push-on-create: every peer receives the snapshot file ─────────────

  it('1: CreateBackup pushes snapshot bytes to every follower', async () => {
    const c = createCluster(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    c.updatePeerEndpoints();
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const lPort = getPort(leader);

    await ddbRequest(lPort, 'CreateTable', {
      TableName: 'rep-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await ddbRequest(lPort, 'PutItem', {
      TableName: 'rep-table',
      Item: { pk: { S: 'r1' } },
    });
    await new Promise(r => setTimeout(r, 200));

    const bRes = await ddbRequest(lPort, 'CreateBackup', {
      TableName: 'rep-table',
      BackupName: 'rep-backup-1',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;

    // Allow the async push to complete.
    await new Promise(r => setTimeout(r, 600));

    // Every node's SnapshotManager must have the file on disk.
    for (const s of servers) {
      const reg = (s as any).backupsRegistry as BackupsRegistry;
      expect(reg.snapshotExists(arn)).toBe(true);
    }
  }, TIMEOUT_MS);

  // ─── 2. Pull-on-restore: node that missed push fetches from peer ──────────

  it('2: RestoreFromBackup on a node that missed the push pulls from peer and succeeds', async () => {
    const c = createCluster(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    c.updatePeerEndpoints();
    servers.forEach(wireBackups);

    // Wait for a stable leader (re-poll after finding to reduce race window).
    let leader = await findLeader(servers);
    await new Promise(r => setTimeout(r, 200));
    leader = await findLeader(servers);
    const lPort = getPort(leader);

    // Retry writes until the leader is stable — the cluster may briefly have
    // two candidates in the first 300ms after start.
    let createTableRes = await ddbRequest(lPort, 'CreateTable', {
      TableName: 'pull-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    if (createTableRes.status !== 200) {
      // Leadership changed between findLeader and the request; wait and retry.
      await new Promise(r => setTimeout(r, 500));
      leader = await findLeader(servers);
      createTableRes = await ddbRequest(getPort(leader), 'CreateTable', {
        TableName: 'pull-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });
    }
    expect(createTableRes.status).toBe(200);

    await ddbRequest(getPort(leader), 'PutItem', {
      TableName: 'pull-table',
      Item: { pk: { S: 'p1' }, val: { S: 'hello' } },
    });
    await new Promise(r => setTimeout(r, 200));

    let bRes = await ddbRequest(getPort(leader), 'CreateBackup', {
      TableName: 'pull-table',
      BackupName: 'pull-backup',
    });
    if (bRes.status !== 200) {
      // Leadership changed again; re-find and retry.
      await new Promise(r => setTimeout(r, 500));
      leader = await findLeader(servers);
      bRes = await ddbRequest(getPort(leader), 'CreateBackup', {
        TableName: 'pull-table',
        BackupName: 'pull-backup',
      });
    }
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;
    // Allow Raft to propagate the registry record.
    await new Promise(r => setTimeout(r, 300));

    // Pick a follower and manually delete its local snapshot file to simulate
    // a missed push (e.g. the follower was offline when CreateBackup ran).
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const reg = (follower as any).backupsRegistry as BackupsRegistry;
    const record = (reg as any).backups.get(arn) as { snapshotId: string };
    const snapDir: string = (follower as any)._tmpDir;
    // Remove both variants — snapshots may be .json.gz (compressed) or .json
    // (legacy). We want to simulate a node that never received the file.
    for (const ext of ['.json.gz', '.json']) {
      const p = path.join(snapDir, `${record.snapshotId}${ext}`);
      if (fs.existsSync(p)) fs.unlinkSync(p);
    }
    expect(reg.snapshotExists(arn)).toBe(false);

    // RestoreTableFromBackup on the follower (not the leader — demonstrate
    // the pull path works regardless of role; note: writes bounce unless it
    // wins leadership, so we force leadership to the follower by stopping
    // the original leader).
    await leader.stop();
    servers = servers.filter(s => s !== leader);
    const newLeader = await findLeader(servers);
    const nlPort = getPort(newLeader);

    // The new leader's registry has the record but may or may not have the
    // file (push may or may not have landed before the forced stop). Either
    // way the pull-fallback must make it work.
    const rRes = await ddbRequest(nlPort, 'RestoreTableFromBackup', {
      BackupArn: arn,
      TargetTableName: 'pull-restored',
    });
    expect(rRes.status).toBe(200);
    expect(rRes.body.TableDescription.TableName).toBe('pull-restored');

    const scan = await ddbRequest(nlPort, 'Scan', { TableName: 'pull-restored' });
    expect(scan.status).toBe(200);
    expect(scan.body.Count).toBeGreaterThanOrEqual(1);
  }, TIMEOUT_MS);

  // ─── 3. Checksum mismatch is rejected ────────────────────────────────────

  it('3: POST /backup/snapshot-replicate with corrupt payload is rejected', async () => {
    const c = createCluster(1); // single-node; we test the endpoint directly
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    servers.forEach(wireBackups);

    const [node] = servers;
    const port = getPort(node);

    // Send a payload with a deliberately wrong checksum.
    const fakeBytes = Buffer.from(JSON.stringify({ tables: [] }));
    const wrongChecksum = crypto.createHash('sha256').update('garbage').digest('hex');
    const payload = JSON.stringify({
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/x/backup/fake',
      snapshotId: 'snapshot-fake-id',
      bytes: fakeBytes.toString('base64'),
      checksum: wrongChecksum,
    });

    const res = await rawRequest(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: '/backup/snapshot-replicate',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        },
      },
      payload,
    );

    expect(res.status).toBe(400);
    const body = JSON.parse(res.body);
    expect(body.error).toMatch(/checksum/i);
  }, TIMEOUT_MS);

  // ─── 4. httpPeerEndpoints absent → CreateBackup succeeds, no push ─────────

  it('4: when httpPeerEndpoints is unset, CreateBackup succeeds but snapshot stays leader-local', async () => {
    // withPeerEndpoints=false → no httpPeerEndpoints in config → no push.
    const c = createCluster(3, false);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    // Intentionally do NOT call c.updatePeerEndpoints().
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const lPort = getPort(leader);

    await ddbRequest(lPort, 'CreateTable', {
      TableName: 'nopeer-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await new Promise(r => setTimeout(r, 150));

    const bRes = await ddbRequest(lPort, 'CreateBackup', {
      TableName: 'nopeer-table',
      BackupName: 'nopeer-backup',
    });
    // CreateBackup must still succeed.
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;

    // Give the (non-existent) push ample time to not happen.
    await new Promise(r => setTimeout(r, 400));

    // Leader has the file; followers don't.
    const leaderReg = (leader as any).backupsRegistry as BackupsRegistry;
    expect(leaderReg.snapshotExists(arn)).toBe(true);

    const followers = servers.filter(s => !s.getRaftNode().isLeader());
    for (const f of followers) {
      const fReg = (f as any).backupsRegistry as BackupsRegistry;
      expect(fReg.snapshotExists(arn)).toBe(false);
    }
  }, TIMEOUT_MS);

  // ─── Auth: token gating on snapshot endpoints ─────────────────────────────

  it('6: snapshot-replicate rejects push without token; correct token accepted', async () => {
    // Build a single node with an adminToken so the snapshot endpoints are gated.
    const prefix = `rep-t${testCounter++}`;
    const server = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      adminToken: 'snap-secret',
      raft: {
        nodeId: `${prefix}-0`,
        peers: [],
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-rep-auth-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
    });
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `rep-auth-snap-${prefix}-`));
    tmpDirs.push(tmpDir);
    (server as any)._snapMgr = new SnapshotManager({ backupDir: tmpDir });
    (server as any)._tmpDir = tmpDir;
    servers.push(server);
    await server.start();
    wireBackups(server);

    const port = getPort(server);
    const fakeBytes = Buffer.from(JSON.stringify({ tables: [] }));
    const checksum = crypto.createHash('sha256').update(fakeBytes).digest('hex');
    const payload = JSON.stringify({
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/auth-test/backup/fake',
      snapshotId: 'snapshot-auth-test-id',
      bytes: fakeBytes.toString('base64'),
      checksum,
    });

    // Push without Authorization → 400 AccessDeniedException (AWS-compatible status).
    const noAuthRes = await rawRequest(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: '/backup/snapshot-replicate',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
        },
      },
      payload,
    );
    expect(noAuthRes.status).toBe(400);
    const noAuthBody = JSON.parse(noAuthRes.body);
    expect(noAuthBody.__type).toBe('AccessDeniedException');

    // Push with correct Authorization → 200.
    const authRes = await rawRequest(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: '/backup/snapshot-replicate',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
          Authorization: 'Bearer snap-secret',
        },
      },
      payload,
    );
    expect(authRes.status).toBe(200);
  }, TIMEOUT_MS);

  // ─── 5. Receive-endpoint is idempotent ───────────────────────────────────

  it('5: pushing the same snapshot twice does not corrupt anything', async () => {
    const c = createCluster(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    c.updatePeerEndpoints();
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const lPort = getPort(leader);

    await ddbRequest(lPort, 'CreateTable', {
      TableName: 'idem-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await ddbRequest(lPort, 'PutItem', {
      TableName: 'idem-table',
      Item: { pk: { S: 'x1' }, v: { S: 'orig' } },
    });
    await new Promise(r => setTimeout(r, 200));

    const bRes = await ddbRequest(lPort, 'CreateBackup', {
      TableName: 'idem-table',
      BackupName: 'idem-backup',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;
    await new Promise(r => setTimeout(r, 500));

    // Read the snapshot from the leader and manually push it again to the
    // follower via the replicate endpoint — simulating a duplicate delivery.
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const fPort = getPort(follower);
    const leaderReg = (leader as any).backupsRegistry as BackupsRegistry;
    const record = (leaderReg as any).backups.get(arn) as { snapshotId: string };
    const snapMgr: SnapshotManager = (leader as any)._snapMgr;
    const snapBytes = snapMgr.readSnapshotBytes(record.snapshotId);
    const checksum = crypto.createHash('sha256').update(snapBytes).digest('hex');

    const payload = JSON.stringify({
      backupArn: arn,
      snapshotId: record.snapshotId,
      bytes: snapBytes.toString('base64'),
      checksum,
    });

    // Send twice.
    for (let i = 0; i < 2; i++) {
      const res = await rawRequest(
        {
          hostname: '127.0.0.1',
          port: fPort,
          method: 'POST',
          path: '/backup/snapshot-replicate',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
          },
        },
        payload,
      );
      expect(res.status).toBe(200);
    }

    // The follower must now be able to restore without errors.
    // (The follower isn't the leader, so we promote it by stopping the leader.)
    await leader.stop();
    servers = servers.filter(s => s !== leader);
    const newLeader = await findLeader(servers);
    const nlPort = getPort(newLeader);

    const rRes = await ddbRequest(nlPort, 'RestoreTableFromBackup', {
      BackupArn: arn,
      TargetTableName: 'idem-restored',
    });
    expect(rRes.status).toBe(200);
    expect(rRes.body.TableDescription.TableName).toBe('idem-restored');
  }, TIMEOUT_MS);

  // ─── 6. Compressed snapshot replicates correctly ──────────────────────────

  it('6: CreateBackup produces .json.gz; peers receive gzip bytes and can restore', async () => {
    const c = createCluster(3);
    servers = c.servers;
    tmpDirs = c.tmpDirs;
    await Promise.all(servers.map(s => s.start()));
    c.updatePeerEndpoints();
    servers.forEach(wireBackups);

    const leader = await findLeader(servers);
    const lPort = getPort(leader);

    await ddbRequest(lPort, 'CreateTable', {
      TableName: 'gz-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await ddbRequest(lPort, 'PutItem', {
      TableName: 'gz-table',
      Item: { pk: { S: 'gz-item-1' }, data: { S: 'hello-gzip' } },
    });
    await new Promise(r => setTimeout(r, 200));

    const bRes = await ddbRequest(lPort, 'CreateBackup', {
      TableName: 'gz-table',
      BackupName: 'gz-backup',
    });
    expect(bRes.status).toBe(200);
    const arn: string = bRes.body.BackupDetails.BackupArn;

    // Allow async push to all peers.
    await new Promise(r => setTimeout(r, 600));

    // Every node must have received the snapshot file.
    for (const s of servers) {
      const reg = (s as any).backupsRegistry as BackupsRegistry;
      expect(reg.snapshotExists(arn)).toBe(true);
    }

    // Verify the leader wrote a .json.gz file (not plain .json).
    const leaderSnapMgr: SnapshotManager = (leader as any)._snapMgr;
    const leaderReg = (leader as any).backupsRegistry as BackupsRegistry;
    const record = (leaderReg as any).backups.get(arn) as { snapshotId: string };
    const snapDir: string = (leader as any)._tmpDir;
    const gzPath = path.join(snapDir, `${record.snapshotId}.json.gz`);
    expect(fs.existsSync(gzPath)).toBe(true);

    // The bytes shipped over the wire must have gzip magic bytes.
    const bytes = leaderSnapMgr.readSnapshotBytes(record.snapshotId);
    expect(bytes[0]).toBe(0x1f);
    expect(bytes[1]).toBe(0x8b);

    // Each peer must also have stored the .json.gz variant.
    for (const s of servers.filter(s => s !== leader)) {
      const peerSnapDir: string = (s as any)._tmpDir;
      const peerGzPath = path.join(peerSnapDir, `${record.snapshotId}.json.gz`);
      expect(fs.existsSync(peerGzPath)).toBe(true);
      // Peer's copy decompresses to valid JSON.
      const peerBytes = fs.readFileSync(peerGzPath);
      const decoded = JSON.parse(zlib.gunzipSync(peerBytes).toString('utf8'));
      expect(decoded.tables).toBeDefined();
    }

    // RestoreTableFromBackup on any peer must succeed.
    await leader.stop();
    servers = servers.filter(s => s !== leader);
    const newLeader = await findLeader(servers);
    const nlPort = getPort(newLeader);

    const rRes = await ddbRequest(nlPort, 'RestoreTableFromBackup', {
      BackupArn: arn,
      TargetTableName: 'gz-restored',
    });
    expect(rRes.status).toBe(200);
    expect(rRes.body.TableDescription.TableName).toBe('gz-restored');

    const scan = await ddbRequest(nlPort, 'Scan', { TableName: 'gz-restored' });
    expect(scan.status).toBe(200);
    expect(scan.body.Count).toBeGreaterThanOrEqual(1);
  }, TIMEOUT_MS);
});
