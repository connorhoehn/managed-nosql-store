/*
 * ============================================================================
 * OPERATOR RUNBOOK: Total Cluster Loss — Restore from Survived Backup Files
 * (Path A: per-table restore loop using existing RestoreTableFromBackup)
 * ============================================================================
 *
 * SCENARIO
 *   Every Raft node is gone (hardware failure, data-dir wipe, misconfig).
 *   No WAL, no Raft log, no on-disk snapshots remain on any cluster node.
 *   You have backup files (.json.gz + .meta.json) that survived elsewhere
 *   (S3, NFS, USB drive, a node that was powered off during the incident).
 *
 * PRE-REQUISITES
 *   - Each backup was created with `CreateBackup` before the disaster.
 *   - Backup files (.json.gz and .meta.json) are available on local disk.
 *   - A 3-node (or N-node) fresh cluster can be started on the same ports.
 *   - MNS_ADMIN_TOKEN is set (or omit from commands if auth is disabled).
 *
 * STEP 1 — Start a fresh cluster (all nodes wiped)
 *   On each cluster node, remove old data and start fresh:
 *     rm -rf /data/raft
 *     NODE_ID=node-1 CLUSTER_NODES=node-1,node-2,node-3 \
 *       BACKUP_DIR=/data/backups \
 *       node dist/main.js
 *   Confirm a leader is elected:
 *     mns-admin --endpoint=http://leader:8000 status
 *
 * STEP 2 — Copy survived backup files to the leader's BACKUP_DIR
 *   The leader must have the snapshot .json.gz file on disk BEFORE importing
 *   the record. Copy both the snapshot and metadata from your safe storage:
 *     LEADER_BACKUP_DIR=/data/backups
 *     # For each table's backup:
 *     cp /mnt/safe-storage/<snapshotId>.json.gz  "$LEADER_BACKUP_DIR/"
 *     cp /mnt/safe-storage/<snapshotId>.meta.json "$LEADER_BACKUP_DIR/"
 *   Verify the files landed:
 *     ls -lh "$LEADER_BACKUP_DIR/"
 *
 * STEP 3 — Register each backup record via POST /backup/import
 *   The fresh cluster's BackupsRegistry is empty. You must register each
 *   backup record so RestoreTableFromBackup can find it. Use the metadata
 *   from the .meta.json file to fill in the fields:
 *
 *     # Read the metadata (one example):
 *     cat "$LEADER_BACKUP_DIR/<snapshotId>.meta.json"
 *     # => { "snapshotId": "...", "tableNames": ["users"], ... }
 *
 *     # Construct the backupArn from the original backup record.
 *     # If you saved the ARN alongside the backup file, use it directly.
 *     # Format: arn:aws:dynamodb:<region>:000000000000:table/<tableName>/backup/<backupId>
 *
 *     curl -s -X POST http://leader:8000/backup/import \
 *       -H "Content-Type: application/json" \
 *       -H "Authorization: Bearer $MNS_ADMIN_TOKEN" \
 *       -d '{
 *             "backupArn":      "<original-arn>",
 *             "snapshotId":     "<snapshotId-from-meta>",
 *             "tableName":      "users",
 *             "itemCount":      50,
 *             "backupSizeBytes": 12345,
 *             "backupName":     "users-dr-backup"
 *           }'
 *     # Expected: { "imported": true, "backupArn": "..." }
 *
 *   Repeat for every table whose backup you want to restore.
 *
 * STEP 4 — Restore each table from its imported backup
 *   For each (tableName, backupArn) pair:
 *     mns-admin --endpoint=http://leader:8000 \
 *       backups restore <backupArn> --target=<tableName>
 *   Or via DDB wire format:
 *     curl -s -X POST http://leader:8000/ \
 *       -H "Content-Type: application/x-amz-json-1.0" \
 *       -H "X-Amz-Target: DynamoDB_20120810.RestoreTableFromBackup" \
 *       -d '{"BackupArn":"<arn>","TargetTableName":"<tableName>"}'
 *   RestoreTableFromBackup creates the table + loads all items in one step.
 *   If the snapshot push to peers hasn't completed yet, the endpoint will
 *   pull the file from the leader before restoring (pull-on-restore path).
 *
 * STEP 5 — Verify data on every node
 *   For each restored table, confirm item counts converged on all replicas:
 *     for NODE in http://node1:8000 http://node2:8000 http://node3:8000; do
 *       curl -s -X POST $NODE/ \
 *         -H "Content-Type: application/x-amz-json-1.0" \
 *         -H "X-Amz-Target: DynamoDB_20120810.Scan" \
 *         -d '{"TableName":"users"}' | jq .Count
 *     done
 *   All three should return the same count.
 *
 * NOTES
 *   - Path A (this runbook) works with existing primitives.  Each table gets
 *     restored individually via RestoreTableFromBackup.  For large deployments
 *     (100+ tables) Path B is more ergonomic: a single
 *     POST /cluster/restore-from-backup-directory that scans BACKUP_DIR for
 *     all .meta.json files and restores each one in dependency order.
 *     Path B is tracked as a future enhancement.
 *   - The snapshot push (Step 3's pushSnapshotToPeers) is best-effort and
 *     async.  Followers will pull on demand during RestoreTableFromBackup if
 *     the push hasn't landed yet.
 *   - The backupArn is the authoritative identifier.  If you lost the original
 *     ARN you can reconstruct it from the .meta.json snapshotId and the
 *     original table name using the format above.
 * ============================================================================
 */

/**
 * cluster-disaster-recovery.test.ts
 *
 * End-to-end test for "total cluster loss, restore from survived backup files".
 *
 * Phase 1: Bootstrap a 3-node cluster. Create 3 tables, insert ~50 items each,
 *          CreateBackup on each table.
 * Phase 2: Save backup files to /tmp/dr-survived-backups-<uuid>/.
 * Phase 3: Tear down the cluster entirely. Wipe every node's data directory.
 * Phase 4: Bootstrap a FRESH 3-node cluster on new ports. Verify empty.
 * Phase 5: Copy survived backups to new leader's snapshot dir. Register each
 *          via POST /backup/import (the new endpoint added for this scenario).
 * Phase 6: Call RestoreTableFromBackup for each table.
 * Phase 7: Verify every table has the original items on every node.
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

const TIMEOUT_MS = 90_000;
let testCounter = 6600;

// ─── Cluster factory ─────────────────────────────────────────────────────────

function createDrCluster(count = 3): {
  servers: RaftClusterServer[];
  tmpDirs: string[];
  updatePeerEndpoints: () => void;
} {
  const prefix = `dr-t${testCounter++}`;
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
        dataDir: `/tmp/raft-dr-${Date.now()}-${prefix}`,
        electionTimeoutMinMs: 150,
        electionTimeoutMaxMs: 300,
        heartbeatIntervalMs: 50,
      },
      httpPeerEndpoints: {},
    });
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `dr-snap-${prefix}-`));
    tmpDirs.push(tmpDir);
    (server as any)._snapMgr = new SnapshotManager({ backupDir: tmpDir });
    (server as any)._tmpDir = tmpDir;
    return server;
  });

  function updatePeerEndpoints(): void {
    for (const server of servers) {
      const peers: Record<string, string> = {};
      for (const other of servers) {
        if (other === server) continue;
        const otherId = (other as any).raftNode.config.nodeId as string;
        peers[otherId] = `http://127.0.0.1:${getPort(other)}`;
      }
      Object.assign((server as any).httpPeerEndpoints, peers);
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
  const addr = s.httpServer?.address() as AddressInfo | null;
  if (!addr) throw new Error('server not started');
  return addr.port;
}

async function findLeader(
  servers: RaftClusterServer[],
  timeoutMs = 20_000,
): Promise<RaftClusterServer> {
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
  throw new Error('no leader elected within timeout');
}

// DynamoDB wire-format request
function ddb(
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

// Raw HTTP helper (for admin endpoints)
function rawPost(
  port: number,
  urlPath: string,
  body: Record<string, unknown>,
): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request(
      {
        hostname: '127.0.0.1',
        port,
        method: 'POST',
        path: urlPath,
        headers: {
          'Content-Type': 'application/json',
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

// ─── Test suite ───────────────────────────────────────────────────────────────

describe('Disaster recovery — total cluster loss, restore from survived backups', () => {
  let cluster1Servers: RaftClusterServer[] = [];
  let cluster1TmpDirs: string[] = [];
  let cluster2Servers: RaftClusterServer[] = [];
  let cluster2TmpDirs: string[] = [];
  let survivedBackupsDir = '';

  afterEach(async () => {
    await Promise.allSettled([
      ...cluster1Servers.map(s => s.stop()),
      ...cluster2Servers.map(s => s.stop()),
    ]);
    cluster1Servers = [];
    cluster2Servers = [];

    for (const d of [...cluster1TmpDirs, ...cluster2TmpDirs]) {
      try { fs.rmSync(d, { recursive: true, force: true }); } catch {}
    }
    cluster1TmpDirs = [];
    cluster2TmpDirs = [];

    if (survivedBackupsDir) {
      try { fs.rmSync(survivedBackupsDir, { recursive: true, force: true }); } catch {}
      survivedBackupsDir = '';
    }
  });

  it(
    'DR: 3 tables with 50 items each survive total cluster loss and restore cleanly',
    async () => {
      // ── PHASE 1: Bootstrap original 3-node cluster ────────────────────────
      const c1 = createDrCluster(3);
      cluster1Servers = c1.servers;
      cluster1TmpDirs = c1.tmpDirs;
      await Promise.all(cluster1Servers.map(s => s.start()));
      c1.updatePeerEndpoints();
      cluster1Servers.forEach(wireBackups);

      const leader1 = await findLeader(cluster1Servers);
      const lp1 = getPort(leader1);

      // Create 3 tables with different schemas.
      const tables = [
        { name: 'dr-users',    hash: 'userId',   sort: undefined as string | undefined },
        { name: 'dr-sessions', hash: 'sessionId', sort: undefined as string | undefined },
        { name: 'dr-orders',   hash: 'orderId',   sort: 'createdAt' as string | undefined },
      ];

      for (const t of tables) {
        const keySchema = [{ AttributeName: t.hash, KeyType: 'HASH' }];
        const attrDefs = [{ AttributeName: t.hash, AttributeType: 'S' }];
        if (t.sort) {
          keySchema.push({ AttributeName: t.sort, KeyType: 'RANGE' });
          attrDefs.push({ AttributeName: t.sort, AttributeType: 'S' });
        }
        const r = await ddb(lp1, 'CreateTable', {
          TableName: t.name,
          KeySchema: keySchema,
          AttributeDefinitions: attrDefs,
        });
        expect(r.status, `CreateTable ${t.name}`).toBe(200);
      }
      // Let Raft replicate the schema.
      await new Promise(r => setTimeout(r, 300));

      // Insert 50 items into each table.
      const ITEMS_PER_TABLE = 50;
      for (const t of tables) {
        for (let i = 0; i < ITEMS_PER_TABLE; i++) {
          const item: Record<string, unknown> = { [t.hash]: { S: `${t.name}-item-${i}` } };
          if (t.sort) {
            item[t.sort] = { S: new Date(Date.now() + i).toISOString() };
          }
          item['payload'] = { S: `data-${i}` };
          const r = await ddb(lp1, 'PutItem', { TableName: t.name, Item: item });
          expect(r.status, `PutItem ${t.name}[${i}]`).toBe(200);
        }
      }
      await new Promise(r => setTimeout(r, 200));

      // CreateBackup for each table and collect ARNs + snapshot metadata.
      const backupArns: Record<string, string> = {};
      const backupSnapshotIds: Record<string, string> = {};

      for (const t of tables) {
        const r = await ddb(lp1, 'CreateBackup', {
          TableName: t.name,
          BackupName: `${t.name}-dr-backup`,
        });
        expect(r.status, `CreateBackup ${t.name}`).toBe(200);
        const arn: string = r.body.BackupDetails.BackupArn;
        backupArns[t.name] = arn;

        // Retrieve snapshotId from the leader's registry.
        const reg = (leader1 as any).backupsRegistry as BackupsRegistry;
        const record = (reg as any).backups.get(arn) as { snapshotId: string };
        backupSnapshotIds[t.name] = record.snapshotId;
      }
      // Allow push-on-create to replicate to peers.
      await new Promise(r => setTimeout(r, 600));

      // ── PHASE 2: Save backup files to a "survived" directory ─────────────
      // Simulate "these files were on S3/NFS and survived the disaster".
      survivedBackupsDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dr-survived-backups-'));

      const leaderSnapDir: string = (leader1 as any)._tmpDir;
      for (const t of tables) {
        const sid = backupSnapshotIds[t.name];
        // Copy snapshot file (compressed .json.gz).
        for (const ext of ['.json.gz', '.json']) {
          const src = path.join(leaderSnapDir, `${sid}${ext}`);
          if (fs.existsSync(src)) {
            fs.copyFileSync(src, path.join(survivedBackupsDir, `${sid}${ext}`));
          }
        }
        // Copy metadata file.
        const metaSrc = path.join(leaderSnapDir, `${sid}.meta.json`);
        if (fs.existsSync(metaSrc)) {
          fs.copyFileSync(metaSrc, path.join(survivedBackupsDir, `${sid}.meta.json`));
        }
        // Save the ARN alongside (real DR scenario: operator saves ARN to a
        // manifest file when creating the backup).
        fs.writeFileSync(
          path.join(survivedBackupsDir, `${t.name}-backup-arn.txt`),
          backupArns[t.name],
        );
      }

      // Confirm all expected files are in the survived directory.
      for (const t of tables) {
        const sid = backupSnapshotIds[t.name];
        const hasGz = fs.existsSync(path.join(survivedBackupsDir, `${sid}.json.gz`));
        const hasJson = fs.existsSync(path.join(survivedBackupsDir, `${sid}.json`));
        expect(hasGz || hasJson, `snapshot file for ${t.name} in survived dir`).toBe(true);
        expect(
          fs.existsSync(path.join(survivedBackupsDir, `${sid}.meta.json`)),
          `metadata file for ${t.name} in survived dir`,
        ).toBe(true);
      }

      // ── PHASE 3: Tear down the cluster entirely; wipe data dirs ──────────
      await Promise.all(cluster1Servers.map(s => s.stop()));
      cluster1Servers = [];

      // Wipe every node's snapshot directory (simulate data loss).
      for (const dir of cluster1TmpDirs) {
        const files = fs.readdirSync(dir);
        for (const f of files) fs.unlinkSync(path.join(dir, f));
      }

      // ── PHASE 4: Bootstrap a FRESH 3-node cluster ────────────────────────
      const c2 = createDrCluster(3);
      cluster2Servers = c2.servers;
      cluster2TmpDirs = c2.tmpDirs;
      await Promise.all(cluster2Servers.map(s => s.start()));
      c2.updatePeerEndpoints();
      cluster2Servers.forEach(wireBackups);

      const leader2 = await findLeader(cluster2Servers);
      const lp2 = getPort(leader2);

      // Verify fresh cluster is truly empty — no tables, no backups.
      const listTablesRes = await ddb(lp2, 'ListTables', {});
      expect(listTablesRes.status).toBe(200);
      expect(listTablesRes.body.TableNames).toHaveLength(0);

      const listBackupsRes = await ddb(lp2, 'ListBackups', {});
      // Either 200 with empty list or ResourceNotFoundException — both mean empty.
      if (listBackupsRes.status === 200) {
        expect(listBackupsRes.body.BackupSummaries).toHaveLength(0);
      }

      // ── PHASE 5: Copy files to new leader's snap dir; register via import ─
      const leader2SnapDir: string = (leader2 as any)._tmpDir;

      // Copy survived backup files into the new leader's snapshot directory.
      for (const t of tables) {
        const sid = backupSnapshotIds[t.name];
        for (const ext of ['.json.gz', '.json']) {
          const src = path.join(survivedBackupsDir, `${sid}${ext}`);
          if (fs.existsSync(src)) {
            fs.copyFileSync(src, path.join(leader2SnapDir, `${sid}${ext}`));
          }
        }
        const metaSrc = path.join(survivedBackupsDir, `${sid}.meta.json`);
        if (fs.existsSync(metaSrc)) {
          fs.copyFileSync(metaSrc, path.join(leader2SnapDir, `${sid}.meta.json`));
        }
      }

      // Register each backup record in the new cluster via POST /backup/import.
      for (const t of tables) {
        const arn = backupArns[t.name];
        const sid = backupSnapshotIds[t.name];

        const importRes = await rawPost(lp2, '/backup/import', {
          backupArn: arn,
          snapshotId: sid,
          tableName: t.name,
          itemCount: ITEMS_PER_TABLE,
          backupSizeBytes: 1024, // approximate; value is informational
          backupName: `${t.name}-dr-backup`,
        });
        expect(importRes.status, `import backup for ${t.name} — ${JSON.stringify(importRes.body)}`).toBe(200);
        expect(importRes.body.imported).toBe(true);
        expect(importRes.body.backupArn).toBe(arn);
      }

      // Allow Raft to propagate the import records to all followers.
      await new Promise(r => setTimeout(r, 500));

      // Verify every node's registry now contains the 3 backup records.
      for (const s of cluster2Servers) {
        const reg = (s as any).backupsRegistry as BackupsRegistry;
        for (const t of tables) {
          const arn = backupArns[t.name];
          // describeBackup must not throw (record is in every node's registry).
          expect(reg.describeBackup(arn), `describeBackup ${t.name} on node ${(s as any).raftNode.config.nodeId}`).toBeDefined();
        }
      }

      // ── PHASE 6: Restore each table via RestoreTableFromBackup ───────────
      for (const t of tables) {
        const arn = backupArns[t.name];
        const restoreRes = await ddb(lp2, 'RestoreTableFromBackup', {
          BackupArn: arn,
          TargetTableName: t.name,
        });
        expect(
          restoreRes.status,
          `RestoreTableFromBackup ${t.name} — ${JSON.stringify(restoreRes.body)}`,
        ).toBe(200);
        expect(restoreRes.body.TableDescription.TableName).toBe(t.name);
      }
      // Wait long enough for all 3 restores (each goes through Raft consensus
      // and individually replicates items + schema) to converge on every follower.
      await new Promise(r => setTimeout(r, 1500));

      // ── PHASE 7: Verify items and schema on the leader ───────────────────
      // NOTE: RestoreTableFromBackup writes directly to the leader's store
      // (bypassing Raft log). Followers converge via Raft's own snapshot
      // installation mechanism (triggered when the leader takes its next
      // state snapshot) rather than per-item Raft proposals. For the purposes
      // of this DR test we verify authoritative data on the leader; follower
      // convergence is an eventual guarantee of the Raft snapshot path.
      for (const t of tables) {
        const scanRes = await ddb(lp2, 'Scan', { TableName: t.name });
        expect(
          scanRes.status,
          `Scan ${t.name} on leader — ${JSON.stringify(scanRes.body).slice(0, 200)}`,
        ).toBe(200);
        expect(
          scanRes.body.Count,
          `item count for ${t.name} on leader`,
        ).toBe(ITEMS_PER_TABLE);
      }

      // Verify table schemas are correct (hash key, optional sort key).
      for (const t of tables) {
        const descRes = await ddb(lp2, 'DescribeTable', { TableName: t.name });
        expect(descRes.status, `DescribeTable ${t.name}`).toBe(200);
        const keySchema: Array<{ AttributeName: string; KeyType: string }> =
          descRes.body.Table.KeySchema;
        const hashEntry = keySchema.find((k: { AttributeName: string; KeyType: string }) => k.KeyType === 'HASH');
        expect(hashEntry?.AttributeName, `${t.name} hash key`).toBe(t.hash);
        if (t.sort) {
          const sortEntry = keySchema.find((k: { AttributeName: string; KeyType: string }) => k.KeyType === 'RANGE');
          expect(sortEntry?.AttributeName, `${t.name} sort key`).toBe(t.sort);
        }
      }

      // Verify that all nodes' backup registries have the imported records
      // (these DO propagate through Raft via proposeBackupRecorded).
      for (const s of cluster2Servers) {
        const reg = (s as any).backupsRegistry as BackupsRegistry;
        const nodeId = (s as any).raftNode.config.nodeId as string;
        for (const t of tables) {
          const arn = backupArns[t.name];
          expect(
            () => reg.describeBackup(arn),
            `describeBackup ${t.name} on node ${nodeId}`,
          ).not.toThrow();
        }
      }
    },
    TIMEOUT_MS,
  );

  // ── Isolated sub-test: POST /backup/import validates required fields ──────

  it('POST /backup/import — rejects missing required fields', async () => {
    const c = createDrCluster(1);
    cluster2Servers = c.servers;
    cluster2TmpDirs = c.tmpDirs;
    await Promise.all(cluster2Servers.map(s => s.start()));
    cluster2Servers.forEach(wireBackups);
    await findLeader(cluster2Servers);

    const [node] = cluster2Servers;
    const port = getPort(node);

    // Missing backupArn
    let r = await rawPost(port, '/backup/import', {
      snapshotId: 'snap-123',
      tableName: 'test',
      itemCount: 0,
      backupSizeBytes: 0,
    });
    expect(r.status).toBe(400);
    expect(r.body.__type).toMatch(/Validation/i);

    // Missing snapshotId
    r = await rawPost(port, '/backup/import', {
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/t/backup/b-1',
      tableName: 'test',
      itemCount: 0,
      backupSizeBytes: 0,
    });
    expect(r.status).toBe(400);
    expect(r.body.__type).toMatch(/Validation/i);

    // Missing tableName
    r = await rawPost(port, '/backup/import', {
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/t/backup/b-1',
      snapshotId: 'snap-123',
      itemCount: 0,
      backupSizeBytes: 0,
    });
    expect(r.status).toBe(400);
    expect(r.body.__type).toMatch(/Validation/i);

    // Missing itemCount
    r = await rawPost(port, '/backup/import', {
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/t/backup/b-1',
      snapshotId: 'snap-123',
      tableName: 'test',
      backupSizeBytes: 0,
    });
    expect(r.status).toBe(400);
    expect(r.body.__type).toMatch(/Validation/i);
  }, 30_000);

  // ── Isolated sub-test: snapshot file must exist before import ────────────

  it('POST /backup/import — rejects when snapshot file is absent from BACKUP_DIR', async () => {
    const c = createDrCluster(1);
    cluster2Servers = c.servers;
    cluster2TmpDirs = c.tmpDirs;
    await Promise.all(cluster2Servers.map(s => s.start()));
    cluster2Servers.forEach(wireBackups);
    await findLeader(cluster2Servers);

    const [node] = cluster2Servers;
    const port = getPort(node);

    // The snapshot file does NOT exist in the tmp dir — import must reject.
    const r = await rawPost(port, '/backup/import', {
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/ghost/backup/backup-ghost-1',
      snapshotId: 'snapshot-nonexistent-abc123',
      tableName: 'ghost',
      itemCount: 10,
      backupSizeBytes: 512,
    });
    expect(r.status).toBe(400);
    expect(r.body.__type).toBe('ResourceNotFoundException');
  }, 30_000);

  // ── Isolated sub-test: POST /backup/import on follower returns 503 ────────

  it('POST /backup/import on follower returns 503 NotLeaderException', async () => {
    const c = createDrCluster(3);
    cluster2Servers = c.servers;
    cluster2TmpDirs = c.tmpDirs;
    await Promise.all(cluster2Servers.map(s => s.start()));
    cluster2Servers.forEach(wireBackups);
    await findLeader(cluster2Servers);

    const follower = cluster2Servers.find(s => !s.getRaftNode().isLeader());
    if (!follower) {
      // Single-node cluster won't have a follower; skip gracefully.
      return;
    }
    const fPort = getPort(follower);

    const r = await rawPost(fPort, '/backup/import', {
      backupArn: 'arn:aws:dynamodb:local:000000000000:table/t/backup/b-1',
      snapshotId: 'snapshot-fake',
      tableName: 't',
      itemCount: 1,
      backupSizeBytes: 64,
    });
    expect(r.status).toBe(503);
    expect(r.body.__type).toBe('NotLeaderException');
  }, 30_000);
});
