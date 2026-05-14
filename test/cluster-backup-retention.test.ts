/**
 * Backup retention policy — automated pruning tests.
 *
 * Tests the two env-knob retention policies (BACKUP_RETENTION_COUNT,
 * BACKUP_RETENTION_DAYS), their union semantics, the leader-only sweeper,
 * the in-progress-restore guard, and the `mns-admin backups prune` CLI.
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import fs from 'fs';
import path from 'path';
import os from 'os';
import { spawn } from 'child_process';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { SnapshotManager } from '../src/backup/SnapshotManager';

const TIMEOUT_MS = 30_000;
let testCounter = 9000;

// ─── Cluster helpers ──────────────────────────────────────────────────────────

interface ClusterResult {
  servers: RaftClusterServer[];
  tmpDirs: string[];
  registries: BackupsRegistry[];
}

/**
 * Build a 3-node in-memory cluster with BackupsRegistry wired on every node.
 * `retentionNowFn` is injected into every server so tests can control the
 * simulated clock without sleeping. `retentionSweepIntervalMs` is set very
 * large so the automatic timer never fires during tests; we call
 * `tickRetentionSweep()` directly instead.
 *
 * `retentionConfig` is forwarded to each BackupsRegistry constructor so the
 * per-env policies can be set per-test without touching process.env.
 */
function createCluster(opts: {
  retentionConfig?: { retentionDays?: number; retentionCount?: number };
  retentionNowFn?: () => number;
} = {}): ClusterResult {
  const prefix = `ret-t${testCounter++}`;
  const nodeIds = ['a', 'b', 'c'].map(s => `${prefix}-${s}`);
  const tmpDirs: string[] = [];
  const registries: BackupsRegistry[] = [];

  const servers = nodeIds.map((nodeId, i) => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `ret-snap-${prefix}-${i}-`));
    tmpDirs.push(tmpDir);

    const server = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      raft: {
        nodeId,
        peers: nodeIds.filter(id => id !== nodeId),
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-ret-${Date.now()}-${prefix}-${nodeId}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
      httpPeerEndpoints: {},
      // Prevent the automatic timer from firing during tests by using a very
      // large interval. Node.js setInterval uses a 32-bit signed int internally
      // (max ~2.1 billion ms ≈ 24 days), so we cap at 24 days.
      retentionSweepIntervalMs: 24 * 60 * 60 * 1000 * 24,
      retentionNowFn: opts.retentionNowFn,
    });

    (server as any)._tmpDir = tmpDir;
    return server;
  });

  return { servers, tmpDirs, registries };
}

/** Wire a BackupsRegistry onto a server with the given retention config. */
function wireBackupsRegistry(
  server: RaftClusterServer,
  opts: { retentionDays?: number; retentionCount?: number } = {},
): BackupsRegistry {
  const tmpDir = (server as any)._tmpDir as string;
  const snapMgr = new SnapshotManager({ backupDir: tmpDir });
  const store = server.getRaftNode().getStore();
  const reg = new BackupsRegistry(store, snapMgr, 'local', opts);
  server.attachBackupsRegistry(reg);
  return reg;
}

function getPort(s: RaftClusterServer): number {
  const srv = s.httpServer;
  if (!srv) throw new Error('not started');
  const addr = srv.address() as AddressInfo | null;
  if (!addr) throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[], timeoutMs = 12_000): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await pause(100);
  }
  throw new Error('no leader elected');
}

function pause(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

/** POST a DynamoDB-shaped request. */
function ddbRequest(port: number, target: string, body: Record<string, unknown>): Promise<{ status: number; body: any }> {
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
    }, res => {
      let raw = '';
      res.on('data', (c: string) => { raw += c; });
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

/** POST to an admin endpoint (non-DDB). */
function adminPost(port: number, path: string): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      method: 'POST',
      path,
      headers: { 'Content-Length': 0 },
    }, res => {
      let raw = '';
      res.on('data', (c: string) => { raw += c; });
      res.on('end', () => {
        try { resolve({ status: res.statusCode!, body: JSON.parse(raw) }); }
        catch { resolve({ status: res.statusCode!, body: raw }); }
      });
    });
    req.on('error', reject);
    req.end();
  });
}

/** Wait until every node's registry has exactly `count` backups for `tableName`. */
async function waitForBackupCount(
  servers: RaftClusterServer[],
  tableName: string,
  count: number,
  timeoutMs = 8_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const allMatch = servers.every(s => {
      const reg: BackupsRegistry | undefined = (s as any).backupsRegistry;
      if (!reg) return false;
      const { records } = reg.listBackups({ tableName });
      return records.length === count;
    });
    if (allMatch) return;
    await pause(100);
  }
  const counts = servers.map(s => {
    const reg: BackupsRegistry | undefined = (s as any).backupsRegistry;
    return reg ? reg.listBackups({ tableName }).records.length : -1;
  });
  throw new Error(`Timeout waiting for ${count} backups on all nodes; got [${counts.join(', ')}]`);
}

// ─── CLI helpers ──────────────────────────────────────────────────────────────

function resolveRunner(): { bin: string; args: string[] } {
  const candidates = [
    path.resolve(__dirname, '../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../../../node_modules/.bin/vite-node'),
  ];
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      return { bin: c, args: [path.resolve(__dirname, '../src/cli/mns-admin.ts')] };
    } catch { /* try next */ }
  }
  return { bin: process.execPath, args: [path.resolve(__dirname, '../dist/cli/mns-admin.js')] };
}

const { bin: RUNNER_BIN, args: RUNNER_PREFIX_ARGS } = resolveRunner();

function runCli(args: string[]): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  return new Promise(resolve => {
    const proc = spawn(RUNNER_BIN, [...RUNNER_PREFIX_ARGS, ...args], {
      env: { ...process.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    proc.stdout.on('data', (d: Buffer) => { stdout += d.toString(); });
    proc.stderr.on('data', (d: Buffer) => { stderr += d.toString(); });
    proc.on('close', (code: number | null) => {
      resolve({ exitCode: code ?? 1, stdout, stderr });
    });
  });
}

// ─── Tests ────────────────────────────────────────────────────────────────────

describe('Backup retention policy', () => {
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

  // ── Test 1: BACKUP_RETENTION_COUNT=2 keeps exactly the 2 newest ──────────

  it('1: count-based retention prunes oldest backups; 2 newest remain on all nodes', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    // Wire BACKUP_RETENTION_COUNT=2 on every node.
    const regs = servers.map(s => wireBackupsRegistry(s, { retentionCount: 2 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);
    const leaderReg = (leader as any).backupsRegistry as BackupsRegistry;

    // Create the table.
    await ddbRequest(port, 'CreateTable', {
      TableName: 'ret-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    // Create 5 backups. Timestamps are distinct because createBackup uses
    // Date.now() — slight pauses ensure ordering.
    const arns: string[] = [];
    for (let i = 1; i <= 5; i++) {
      const res = await ddbRequest(port, 'CreateBackup', {
        TableName: 'ret-table',
        BackupName: `bkp-${i}`,
      });
      expect(res.status).toBe(200);
      arns.push(res.body.BackupDetails.BackupArn);
      await pause(20); // ensure distinct creationDateTime
    }

    // All 5 should be visible on every node before the sweep.
    await waitForBackupCount(servers, 'ret-table', 5);

    // Tick the sweeper on the leader with the current time (all backups are
    // recent — only count-based pruning applies).
    const pruned = await (leader as any).tickRetentionSweep();
    expect(pruned).toBe(3); // 5 - 2 = 3 pruned

    // Wait for the 3 deletions to propagate to all nodes.
    await waitForBackupCount(servers, 'ret-table', 2);

    // Verify the 2 newest remain on every node.
    for (const reg of regs) {
      const { records } = reg.listBackups({ tableName: 'ret-table' });
      expect(records.length).toBe(2);
      // The newest 2 are arns[4] and arns[3] (sorted newest-first).
      const remainingArns = records.map(r => r.backupArn);
      expect(remainingArns).toContain(arns[4]);
      expect(remainingArns).toContain(arns[3]);
    }
  }, TIMEOUT_MS);

  // ── Test 2: BACKUP_RETENTION_DAYS time-based pruning ─────────────────────

  it('2: time-based retention prunes backups older than retentionDays', async () => {
    // Three backups at times base+0, base+1d, base+2d. retentionDays=1.
    // Sweep at base+2d+1ms (exactly 1 day after base+1d, slightly more after base+0):
    //   - bkp at base+0: base+0 + 1d = base+1d < base+2d+1 → prune
    //   - bkp at base+1d: base+1d + 1d = base+2d < base+2d+1 → prune
    //   - bkp at base+2d: base+2d + 1d = base+3d < base+2d+1 → false → keep
    // Expected: 2 pruned, 1 kept (the newest).
    const DAY = 86_400_000;
    const baseTime = Date.now() - 3 * DAY;

    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    const regs = servers.map(s => wireBackupsRegistry(s, { retentionDays: 1 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await ddbRequest(port, 'CreateTable', {
      TableName: 'days-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    for (let i = 0; i < 3; i++) {
      await ddbRequest(port, 'CreateBackup', { TableName: 'days-table', BackupName: `day-bkp-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'days-table', 3);

    // Back-date creationDateTime on all nodes so the pruner sees simulated ages.
    // Assign base+0, base+1d, base+2d (oldest to newest order).
    for (const reg of regs) {
      const { records } = reg.listBackups({ tableName: 'days-table' });
      // Sort oldest-first so we can assign increasing ages.
      const sorted = [...records].sort((a, b) => a.creationDateTime - b.creationDateTime);
      for (let i = 0; i < sorted.length; i++) {
        (sorted[i] as any).creationDateTime = baseTime + i * DAY;
        (reg as any).backups.set(sorted[i].backupArn, sorted[i]);
      }
    }

    // Sweep at base+2d+1ms: bkp@base+0 and bkp@base+1d both have
    // creationDateTime + 1d < sweepNow, so they're pruned. bkp@base+2d is not.
    const sweepNow = baseTime + 2 * DAY + 1;
    const origNowFn = (leader as any).retentionNowFn;
    (leader as any).retentionNowFn = () => sweepNow;
    let pruned: number;
    try {
      pruned = await (leader as any).tickRetentionSweep();
    } finally {
      (leader as any).retentionNowFn = origNowFn;
    }

    expect(pruned).toBe(2);
    await waitForBackupCount(servers, 'days-table', 1);

    for (const reg of regs) {
      const { records } = reg.listBackups({ tableName: 'days-table' });
      expect(records.length).toBe(1);
      // The surviving backup is the newest one at baseTime+2d.
      expect(records[0].creationDateTime).toBe(baseTime + 2 * DAY);
    }
  }, TIMEOUT_MS);

  // ── Test 3: union semantics (both policies set) ───────────────────────────

  it('3: both policies set — union semantics, each ARN counted once', async () => {
    // 4 backups at base+0, base+1d, base+2d, base+3d. retentionCount=3, retentionDays=3.
    // sweepNow = base+3d+1ms.
    //
    // Age check (creationDateTime + 3d < sweepNow):
    //   bkp@base+0: base+0+3d = base+3d < base+3d+1 → prune
    //   bkp@base+1d: base+1d+3d = base+4d < base+3d+1 → false
    //   bkp@base+2d: false; bkp@base+3d: false
    //
    // Count check (pos >= 3, newest-first ordering):
    //   bkp@base+3d → pos=0; bkp@base+2d → pos=1; bkp@base+1d → pos=2; bkp@base+0 → pos=3 ≥ 3 → prune
    //
    // Union: {bkp@base+0} — qualifies by BOTH age and count, counted once. Pruned = 1.
    const DAY = 86_400_000;
    const baseTime = Date.now() - 4 * DAY;

    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    const regs = servers.map(s => wireBackupsRegistry(s, { retentionCount: 3, retentionDays: 3 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await ddbRequest(port, 'CreateTable', {
      TableName: 'union-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    for (let i = 0; i < 4; i++) {
      await ddbRequest(port, 'CreateBackup', { TableName: 'union-table', BackupName: `u-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'union-table', 4);

    // Assign ages oldest-first: base+0, base+1d, base+2d, base+3d.
    for (const reg of regs) {
      const { records } = reg.listBackups({ tableName: 'union-table' });
      const sorted = [...records].sort((a, b) => a.creationDateTime - b.creationDateTime);
      for (let i = 0; i < sorted.length; i++) {
        (sorted[i] as any).creationDateTime = baseTime + i * DAY;
        (reg as any).backups.set(sorted[i].backupArn, sorted[i]);
      }
    }

    // Sweep at base+3d+1ms. Only bkp@base+0 is prunable (age ✓, count ✓).
    // The fact that it qualifies by both criteria must not inflate the count.
    const sweepNow = baseTime + 3 * DAY + 1;
    const origNowFn = (leader as any).retentionNowFn;
    (leader as any).retentionNowFn = () => sweepNow;
    let pruned: number;
    try {
      pruned = await (leader as any).tickRetentionSweep();
    } finally {
      (leader as any).retentionNowFn = origNowFn;
    }

    expect(pruned).toBe(1);
    await waitForBackupCount(servers, 'union-table', 3);
  }, TIMEOUT_MS);

  // ── Test 4: CLI `mns-admin backups prune` ─────────────────────────────────

  it('4: CLI backups prune returns pruned count via POST /backup/prune', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    servers.forEach(s => wireBackupsRegistry(s, { retentionCount: 1 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await ddbRequest(port, 'CreateTable', {
      TableName: 'cli-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    // Create 3 backups — after prune only 1 should remain.
    for (let i = 0; i < 3; i++) {
      await ddbRequest(port, 'CreateBackup', { TableName: 'cli-table', BackupName: `cli-bkp-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'cli-table', 3);

    // Invoke the CLI.
    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'backups', 'prune']);
    expect(result.exitCode).toBe(0);
    expect(result.stdout).toContain('Pruned 2 backup');

    await waitForBackupCount(servers, 'cli-table', 1);
  }, TIMEOUT_MS);

  // ── Test 4b: CLI --json flag returns JSON ─────────────────────────────────

  it('4b: CLI backups prune --json returns valid JSON with pruned count', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    servers.forEach(s => wireBackupsRegistry(s, { retentionCount: 1 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await ddbRequest(port, 'CreateTable', {
      TableName: 'cli-json-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    for (let i = 0; i < 2; i++) {
      await ddbRequest(port, 'CreateBackup', { TableName: 'cli-json-table', BackupName: `j-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'cli-json-table', 2);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, '--json', 'backups', 'prune']);
    expect(result.exitCode).toBe(0);
    const parsed = JSON.parse(result.stdout);
    expect(typeof parsed.pruned).toBe('number');
    expect(parsed.pruned).toBe(1);
  }, TIMEOUT_MS);

  // ── Test 5: sweep on a follower is a no-op ────────────────────────────────

  it('5: sweep on a follower is a no-op (returns 0)', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    servers.forEach(s => wireBackupsRegistry(s, { retentionCount: 1 }));

    const leader = await findLeader(servers);
    const follower = servers.find(s => !s.getRaftNode().isLeader());
    if (!follower) throw new Error('no follower found');
    const followerPort = getPort(follower);

    await ddbRequest(getPort(leader), 'CreateTable', {
      TableName: 'follower-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);
    for (let i = 0; i < 3; i++) {
      await ddbRequest(getPort(leader), 'CreateBackup', { TableName: 'follower-table', BackupName: `f-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'follower-table', 3);

    // tickRetentionSweep on a follower returns 0 without proposing anything.
    const pruned = await (follower as any).tickRetentionSweep();
    expect(pruned).toBe(0);

    // All 3 backups still intact after some settle time.
    await pause(300);
    for (const server of servers) {
      const reg: BackupsRegistry = (server as any).backupsRegistry;
      const { records } = reg.listBackups({ tableName: 'follower-table' });
      expect(records.length).toBe(3);
    }
  }, TIMEOUT_MS);

  // ── Test 6: backup in restoresInProgress skipped; pruned on next tick ─────

  it('6: backup in restoresInProgress is skipped then pruned on next tick', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    servers.forEach(s => wireBackupsRegistry(s, { retentionCount: 1 }));

    const leader = await findLeader(servers);
    const port = getPort(leader);
    const leaderReg = (leader as any).backupsRegistry as BackupsRegistry;

    await ddbRequest(port, 'CreateTable', {
      TableName: 'restore-guard-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    const arns: string[] = [];
    for (let i = 0; i < 3; i++) {
      const res = await ddbRequest(port, 'CreateBackup', { TableName: 'restore-guard-table', BackupName: `rg-${i}` });
      arns.push(res.body.BackupDetails.BackupArn);
      await pause(20);
    }
    await waitForBackupCount(servers, 'restore-guard-table', 3);

    // Simulate a restore in progress on the oldest backup (arns[0], least
    // recent). With retentionCount=1 only the newest should survive; arns[0]
    // and arns[1] should be pruned. But arns[0] is guarded.
    // After first tick: arns[1] pruned; arns[0] skipped; arns[2] kept.
    // After second tick (no restore): arns[0] pruned.

    // Mark arns[0] (oldest) as in-progress on the leader's registry.
    leaderReg.markRestoreStart(arns[0]);

    const pruned1 = await (leader as any).tickRetentionSweep();
    // arns[0] is skipped (in progress); arns[1] gets pruned → 1 pruned.
    expect(pruned1).toBe(1);

    // arns[0] and arns[2] should remain.
    await waitForBackupCount(servers, 'restore-guard-table', 2);

    // Release the guard.
    leaderReg.markRestoreEnd(arns[0]);

    // Second tick: now arns[0] is eligible (position 1 >= retentionCount=1).
    const pruned2 = await (leader as any).tickRetentionSweep();
    expect(pruned2).toBe(1);

    await waitForBackupCount(servers, 'restore-guard-table', 1);

    for (const server of servers) {
      const reg: BackupsRegistry = (server as any).backupsRegistry;
      const { records } = reg.listBackups({ tableName: 'restore-guard-table' });
      expect(records.length).toBe(1);
      // Only the newest (arns[2]) survives.
      expect(records[0].backupArn).toBe(arns[2]);
    }
  }, TIMEOUT_MS);

  // ── Test 7: no-op when neither retention policy is configured ─────────────

  it('7: no pruning when neither BACKUP_RETENTION_DAYS nor BACKUP_RETENTION_COUNT is set', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    // Wire with empty config — no retention.
    servers.forEach(s => wireBackupsRegistry(s, {}));

    const leader = await findLeader(servers);
    const port = getPort(leader);

    await ddbRequest(port, 'CreateTable', {
      TableName: 'noop-table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    await pause(200);

    for (let i = 0; i < 5; i++) {
      await ddbRequest(port, 'CreateBackup', { TableName: 'noop-table', BackupName: `n-${i}` });
      await pause(20);
    }
    await waitForBackupCount(servers, 'noop-table', 5);

    const pruned = await (leader as any).tickRetentionSweep();
    expect(pruned).toBe(0);

    await pause(300);
    for (const server of servers) {
      const reg: BackupsRegistry = (server as any).backupsRegistry;
      const { records } = reg.listBackups({ tableName: 'noop-table' });
      expect(records.length).toBe(5);
    }
  }, TIMEOUT_MS);

  // ── Test 8: POST /backup/prune endpoint returns 503 on follower ───────────

  it('8: POST /backup/prune on a follower returns 503', async () => {
    const cluster = createCluster();
    servers = cluster.servers;
    tmpDirs = cluster.tmpDirs;
    await Promise.all(servers.map(s => s.start()));

    servers.forEach(s => wireBackupsRegistry(s, { retentionCount: 1 }));

    await findLeader(servers);
    const follower = servers.find(s => !s.getRaftNode().isLeader());
    if (!follower) throw new Error('no follower');
    const followerPort = getPort(follower);

    const res = await adminPost(followerPort, '/backup/prune');
    expect(res.status).toBe(503);
    expect(res.body).toHaveProperty('error');
  }, TIMEOUT_MS);
});
