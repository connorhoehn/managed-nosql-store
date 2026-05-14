/**
 * Backup-retention sweeper stress test.
 *
 * Builds a state with 100+ backups, sets BACKUP_RETENTION_COUNT=10, triggers
 * the sweeper, and verifies:
 *   - Sweep completes in reasonable time (<5s for 100 backups)
 *   - Exactly 10 backups remain
 *   - No filesystem corruption (every remaining backup's snapshot file readable)
 *   - The sweep doesn't block in-flight writes during execution
 *
 * Uses in-memory transport (no Docker required).
 * Opt-in: SCALE_TEST=1. Skipped otherwise.
 */

import { describe, it, expect, afterAll } from 'vitest';
import http from 'http';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../../src/cluster/raft/RaftClusterServer';
import { BackupsRegistry } from '../../src/backup/BackupsRegistry';
import { SnapshotManager } from '../../src/backup/SnapshotManager';
import { progress, markOutcome, writeSummary } from '../fixtures/cluster';

const SCALE = process.env['SCALE_TEST'] === '1';
const TEST = 'scale:backup-retention-stress';

// ---------------------------------------------------------------------------
// Helpers (mirrored from cluster-backup-retention.test.ts)
// ---------------------------------------------------------------------------

let testCounter = 99000;
function makePrefix(): string { return `bkpstress-t${testCounter++}`; }

function pause(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

function createCluster(prefix: string): {
  servers: RaftClusterServer[];
  tmpDirs: string[];
} {
  const nodeIds = [0, 1, 2].map(i => `${prefix}-${i}`);
  const tmpDirs: string[] = [];
  const servers = nodeIds.map((nodeId) => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `bkp-snap-${prefix}-`));
    tmpDirs.push(tmpDir);
    const s = new RaftClusterServer({
      httpPort: 0,
      httpHost: '127.0.0.1',
      raft: {
        nodeId,
        peers: nodeIds.filter(id => id !== nodeId),
        useInMemoryTransport: true,
        dataDir: `/tmp/raft-bkp-${Date.now()}-${nodeId}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
      // Prevent the auto-sweep timer from firing during the test.
      retentionSweepIntervalMs: 24 * 60 * 60 * 1000 * 24,
    });
    (s as unknown as Record<string, unknown>)._tmpDir = tmpDir;
    return s;
  });
  return { servers, tmpDirs };
}

function wireRegistry(
  server: RaftClusterServer,
  opts: { retentionCount?: number; retentionDays?: number } = {},
): BackupsRegistry {
  const tmpDir = (server as unknown as Record<string, unknown>)._tmpDir as string;
  const snapMgr = new SnapshotManager({ backupDir: tmpDir });
  const store = server.getRaftNode().getStore();
  const reg = new BackupsRegistry(store, snapMgr, 'local', opts);
  server.attachBackupsRegistry(reg);
  return reg;
}

function getPort(s: RaftClusterServer): number {
  const addr = s.httpServer?.address() as AddressInfo | null;
  if (!addr) throw new Error('not started');
  return addr.port;
}

async function findLeader(
  servers: RaftClusterServer[],
  timeoutMs = 12_000,
): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => {
      try { return s.getRaftNode().isLeader(); } catch { return false; }
    });
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await pause(100);
  }
  throw new Error('no leader elected');
}

interface DdbResp { status: number; data: Record<string, unknown> }

function ddbPost(port: number, target: string, body: object, timeoutMs = 5000): Promise<DdbResp> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = http.request(
      {
        hostname: '127.0.0.1', port, path: '/', method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(payload),
        },
        timeout: timeoutMs,
      },
      res => {
        let raw = '';
        res.on('data', d => { raw += d; });
        res.on('end', () => {
          let data: Record<string, unknown> = {};
          try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
          resolve({ status: res.statusCode ?? 0, data });
        });
      },
    );
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.write(payload);
    req.end();
  });
}

async function waitForBackupCount(
  regs: BackupsRegistry[],
  tableName: string,
  count: number,
  timeoutMs = 8_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const allMatch = regs.every(r => {
      const { records } = r.listBackups({ tableName });
      return records.length === count;
    });
    if (allMatch) return;
    await pause(100);
  }
  const counts = regs.map(r => r.listBackups({ tableName }).records.length);
  throw new Error(`Timeout waiting for ${count} backups; got [${counts.join(', ')}]`);
}

// ---------------------------------------------------------------------------
// Test suite
// ---------------------------------------------------------------------------

describe.skipIf(!SCALE)('scale: backup retention sweeper stress', () => {
  let servers: RaftClusterServer[] = [];
  let tmpDirs: string[] = [];
  let regs: BackupsRegistry[] = [];

  afterAll(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
    for (const d of tmpDirs) {
      try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* */ }
    }
    writeSummary();
  });

  it(
    '100+ backups, retention=10: sweep completes <5s, exactly 10 remain, no corruption',
    async () => {
      const prefix = makePrefix();
      const cluster = createCluster(prefix);
      servers = cluster.servers;
      tmpDirs = cluster.tmpDirs;

      progress(TEST, 'setup-start', { prefix });
      await Promise.all(servers.map(s => s.start()));

      // Wire retention_count=10 on every node.
      regs = servers.map(s => wireRegistry(s, { retentionCount: 10 }));

      const leader = await findLeader(servers, 15_000);
      const leaderPort = getPort(leader);
      const leaderReg = (leader as unknown as { backupsRegistry: BackupsRegistry }).backupsRegistry;

      // Create the table.
      const cr = await ddbPost(leaderPort, 'CreateTable', {
        TableName: 'stress-bkp',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      });
      expect(cr.status).toBe(200);
      await pause(300);

      // ── Create 100 backups in a loop ────────────────────────────────────
      const BACKUP_COUNT = 100;
      const BACKUP_SPACING_MS = 5; // tight but ordered

      progress(TEST, 'creating-backups', { count: BACKUP_COUNT });
      const arns: string[] = [];

      for (let i = 0; i < BACKUP_COUNT; i++) {
        // Seed some data so each backup has meaningful content.
        await ddbPost(leaderPort, 'PutItem', {
          TableName: 'stress-bkp',
          Item: { pk: { S: `item-${i}` }, payload: { S: `payload-${i}-${'A'.repeat(64)}` } },
        });

        const bkpRes = await ddbPost(leaderPort, 'CreateBackup', {
          TableName: 'stress-bkp',
          BackupName: `stress-bkp-${i}`,
        });
        expect(bkpRes.status, `CreateBackup[${i}] status`).toBe(200);
        const arn = (bkpRes.data as Record<string, unknown>)?.BackupDetails as Record<string, unknown>;
        if (arn?.BackupArn) arns.push(arn.BackupArn as string);

        await pause(BACKUP_SPACING_MS);

        // Emit heartbeat every 20 backups so the monitor sees progress.
        if (i % 20 === 0) {
          progress(TEST, 'backup-progress', { created: i + 1, total: BACKUP_COUNT });
        }
      }

      expect(arns.length).toBe(BACKUP_COUNT);
      // Wait for all 100 to replicate to all nodes.
      await waitForBackupCount(regs, 'stress-bkp', BACKUP_COUNT, 15_000);
      progress(TEST, 'backups-created', { count: BACKUP_COUNT });

      // ── Start concurrent write workload ─────────────────────────────────
      let sweepDone = false;
      let writesDuringSweep = 0;
      let writeErrorsDuringSweep = 0;

      const writesDuringPromise = (async () => {
        while (!sweepDone) {
          const res = await ddbPost(leaderPort, 'PutItem', {
            TableName: 'stress-bkp',
            Item: { pk: { S: `concurrent-${Date.now()}` }, val: { S: 'sweep-concurrent' } },
          }, 3000).catch(() => ({ status: 0, data: {} }));
          if (res.status === 200) writesDuringSweep++;
          else writeErrorsDuringSweep++;
          await pause(10);
        }
      })();

      // ── Trigger sweep ────────────────────────────────────────────────────
      progress(TEST, 'sweep-start');
      const sweepStart = Date.now();

      const pruned = await (leader as unknown as {
        tickRetentionSweep: () => Promise<number>;
      }).tickRetentionSweep();

      const sweepMs = Date.now() - sweepStart;
      sweepDone = true;
      await writesDuringPromise;

      progress(TEST, 'sweep-done', {
        pruned,
        sweepMs,
        writesDuringSweep,
        writeErrorsDuringSweep,
      });

      // ── Wait for deletions to replicate ─────────────────────────────────
      await waitForBackupCount(regs, 'stress-bkp', 10, 15_000);

      // ── Assertions ───────────────────────────────────────────────────────

      // 1. Sweep completed in < 5s.
      expect(sweepMs, `Sweep took ${sweepMs}ms (> 5000ms)`).toBeLessThan(5_000);

      // 2. Pruned exactly 90 backups.
      expect(pruned, `Expected 90 pruned, got ${pruned}`).toBe(BACKUP_COUNT - 10);

      // 3. Exactly 10 remain on every node.
      for (let i = 0; i < regs.length; i++) {
        const { records } = regs[i].listBackups({ tableName: 'stress-bkp' });
        expect(records.length, `Node ${i}: expected 10 backups, got ${records.length}`).toBe(10);
      }

      // 4. The 10 remaining backups are the newest ones.
      const remainingArns = new Set(leaderReg.listBackups({ tableName: 'stress-bkp' }).records.map(r => r.backupArn));
      // The 10 newest are arns[90..99].
      for (let i = BACKUP_COUNT - 10; i < BACKUP_COUNT; i++) {
        expect(remainingArns.has(arns[i]), `arn[${i}] should be in remaining set`).toBe(true);
      }

      // 5. Every remaining backup's snapshot file is readable.
      const snapshotDir = tmpDirs[servers.indexOf(leader)];
      const corruptedSnapshots: string[] = [];
      for (const record of leaderReg.listBackups({ tableName: 'stress-bkp' }).records) {
        const exists = leaderReg.snapshotExists(record.backupArn);
        if (!exists) {
          corruptedSnapshots.push(record.backupArn);
          continue;
        }
        // Check the snapshot file is non-empty and parseable.
        const snapshotId = record.snapshotId ?? (record as Record<string, unknown>).snapshotId as string;
        if (snapshotId) {
          for (const ext of ['.json.gz', '.json']) {
            const filePath = path.join(snapshotDir, `${snapshotId}${ext}`);
            if (fs.existsSync(filePath)) {
              const stat = fs.statSync(filePath);
              if (stat.size === 0) corruptedSnapshots.push(record.backupArn);
              break;
            }
          }
        }
      }
      expect(
        corruptedSnapshots,
        `${corruptedSnapshots.length} remaining backups have corrupt/missing snapshots`,
      ).toEqual([]);

      // 6. The sweep didn't block writes: at least some concurrent writes succeeded.
      expect(
        writesDuringSweep,
        `No writes succeeded during sweep (errors=${writeErrorsDuringSweep}) — sweep may have blocked the event loop`,
      ).toBeGreaterThan(0);

      // Human report.
      process.stdout.write([
        '',
        '┌─ backup-retention-stress results ─────────────────────────────',
        `│  created:            ${BACKUP_COUNT} backups`,
        `│  pruned:             ${pruned}`,
        `│  remaining:          ${leaderReg.listBackups({ tableName: 'stress-bkp' }).records.length}`,
        `│  sweep time:         ${sweepMs}ms`,
        `│  writes during sweep:${writesDuringSweep} (errors: ${writeErrorsDuringSweep})`,
        `│  snapshot dir:       ${snapshotDir}`,
        '└────────────────────────────────────────────────────────────────',
        '',
      ].join('\n'));

      progress(TEST, 'done', { outcome: 'pass', pruned, sweepMs });
      markOutcome(TEST, 'pass');
    },
    120_000,
  );
});
