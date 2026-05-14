/**
 * WAL corruption / torn-tail recovery stress test.
 *
 * Simulates the "fsync-but-power-cut" edge case: a follower's
 * Raft WAL has its last record truncated mid-write (the bytes were
 * never fsynced past the previous full record). On reboot the node
 * must:
 *   1. Boot cleanly (no crash-loop on JSON.parse).
 *   2. Skip the partial record without silently dropping
 *      committed-on-majority entries before it.
 *   3. Catch up missing entries from peers via Raft log replication.
 *
 * Opt-in: `STRESS_TEST=1`. Same Docker-compose harness as
 * `stress-3node-cluster.test.ts`; helpers are inlined per the
 * convention there.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { execSync } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import http from 'http';
import {
  createComposeYaml,
  nodeNames,
  nodePorts,
  progress,
  startHeartbeat,
  markOutcome,
  writeSummary,
} from './fixtures/cluster';

const TEST = 'wal-corruption';

const STRESS = process.env['STRESS_TEST'] === '1';
const NODE_COUNT = parseInt(process.env['CLUSTER_SIZE'] ?? '3', 10);
const IMAGE = 'managed-nosql-store:stress-test';
// Unique project name + ports so this test doesn't collide with other
// concurrent compose-based stress suites running on the same Docker daemon.
// Use ports 8100+ to avoid collision with the default 8000+ cluster.
const PROJECT = 'mns-walcorrupt';
const BASE_PORT = 8100;
const PORTS = nodePorts(NODE_COUNT, BASE_PORT);
const SERVICES = nodeNames(NODE_COUNT);
const CONTAINERS = SERVICES.map(s => `${PROJECT}-${s}`);
const COMPOSE_FILE = path.join(os.tmpdir(), `docker-compose-${PROJECT}.yml`);

function writeComposeFile(): void {
  // Generate using the fixture — mirrors docker-compose-cluster.example.yml exactly
  // but with PROJECT-prefixed container names and ports starting at BASE_PORT.
  const yaml = createComposeYaml({
    nodeCount: NODE_COUNT,
    basePort: BASE_PORT,
    image: '${MNS_IMAGE}',
  });
  // The fixture generates container_name: ddb-N, but we need PROJECT-ddb-N
  // to avoid collisions. Patch the container_name and hostname lines.
  // The hostname stays as ddb-N (used for inter-container DNS inside docker).
  // Only container_name gets the project prefix.
  const patched = yaml.replace(/container_name: (ddb-\d+)/g, `container_name: ${PROJECT}-$1`);
  fs.writeFileSync(COMPOSE_FILE, patched);
}

interface ClusterStatus {
  nodeId: string;
  role: 'leader' | 'follower' | 'candidate';
  leader: string | null;
  term: number;
}

function compose(args: string): string {
  return execSync(`docker compose -p ${PROJECT} -f ${COMPOSE_FILE} ${args}`, {
    env: { ...process.env, MNS_IMAGE: IMAGE },
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'pipe'],
  });
}

function sh(cmd: string): string {
  return execSync(cmd, { encoding: 'utf8', stdio: ['inherit', 'pipe', 'pipe'] });
}

async function getStatus(port: number): Promise<ClusterStatus> {
  return new Promise((resolve, reject) => {
    const req = http.get(`http://127.0.0.1:${port}/cluster/status`, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        try { resolve(JSON.parse(raw)); } catch (e) { reject(e); }
      });
    });
    req.on('error', reject);
    req.setTimeout(2000, () => req.destroy(new Error('status timeout')));
  });
}

async function findLeaderPort(): Promise<number | null> {
  for (const port of PORTS) {
    try {
      const s = await getStatus(port);
      if (s.role === 'leader') return port;
    } catch { /* node not up yet */ }
  }
  return null;
}

async function waitForLeader(timeoutMs: number): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const port = await findLeaderPort();
    if (port !== null) return port;
    await new Promise(r => setTimeout(r, 500));
  }
  throw new Error(`No leader elected within ${timeoutMs}ms`);
}

interface DdbResponse { status: number; data: any }

function ddbPost(port: number, target: string, body: object, timeoutMs = 5000): Promise<DdbResponse> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
      timeout: timeoutMs,
    }, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('request timeout')));
    req.write(payload);
    req.end();
  });
}

async function writeWithLeaderRedirect(
  startPort: number,
  target: string,
  body: object,
  maxAttempts = 20,
): Promise<DdbResponse> {
  let port = startPort;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    let res: DdbResponse | undefined;
    try {
      res = await ddbPost(port, target, body, 2000);
    } catch (e) {
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 150));
      continue;
    }
    if (res.status === 200) return res;
    if (res.data?.__type === 'NotLeaderException') {
      const hintedLeaderId = res.data.leader as string | undefined;
      if (hintedLeaderId) {
        // hint is NODE_ID (ddb-0/1/2), map to host port via SERVICES.
        const idx = SERVICES.indexOf(hintedLeaderId);
        if (idx >= 0) { port = PORTS[idx]; continue; }
      }
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 150));
      continue;
    }
    if (res.status >= 500) {
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 150));
      continue;
    }
    return res;
  }
  throw new Error(`writeWithLeaderRedirect exhausted ${maxAttempts} attempts`);
}

// 240 s per test-case: with 5 nodes the WAL grows larger across sequential
// it.each runs (the cluster accumulates all prior writes), so catchup of the
// corrupted follower takes longer than it does at 3 nodes.
const TIMEOUT = 240_000;

describe.skipIf(!STRESS)(`WAL corruption — torn-tail follower recovery (${NODE_COUNT}-node)`, () => {
  beforeAll(async () => {
    progress(TEST, 'setup-start');
    // Build the image if missing.
    let haveImage = false;
    try {
      const out = execSync(`docker images -q ${IMAGE}`, { encoding: 'utf8' });
      haveImage = out.trim().length > 0;
    } catch { /* fall through to build */ }
    if (!haveImage) {
      console.log('Building image (cold cache, slow)...');
      execSync(`docker build -t ${IMAGE} .`, { stdio: 'inherit' });
    } else {
      console.log(`Using existing image ${IMAGE}`);
    }

    writeComposeFile();
    console.log(`Compose project ${PROJECT}, file ${COMPOSE_FILE}, ports ${PORTS.join(',')}`);

    try { compose('down -v'); } catch { /* nothing to clean */ }
    console.log('Bringing up cluster...');
    compose('up -d');
    progress(TEST, 'cluster-up');
    console.log('Waiting for leader election...');
    const cancelHb = startHeartbeat(TEST, 'waiting for initial leader election');
    const leaderPort = await waitForLeader(60_000);
    cancelHb();
    progress(TEST, 'leader-elected', { leaderPort });
    console.log(`Leader on port ${leaderPort}`);
  }, TIMEOUT);

  afterAll(async () => {
    progress(TEST, 'teardown');
    writeSummary();
    console.log('Tearing down cluster...');
    try { compose('down -v'); } catch (e) { console.error('teardown error:', e); }
  }, TIMEOUT);

  // Multiple truncation offsets — different chances of cutting mid-record
  // versus exactly on a record boundary. 64 / 50 / 30 / 97 (prime; very
  // unlikely to align to a record edge) cover the spec's request.
  const TRUNCATION_OFFSETS = [64, 50, 30, 97];

  it.each(TRUNCATION_OFFSETS)('follower with torn-tail WAL (-%i bytes) rejoins and catches up', async (cutBytes) => {
    progress(TEST, 'test-start', { cutBytes });
    const tableName = `walcorrupt_${cutBytes}`;
    const leaderPort = await waitForLeader(30_000);

    // 1. CreateTable + write 500 items.
    const cr = await writeWithLeaderRedirect(leaderPort, 'CreateTable', {
      TableName: tableName,
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    console.log(`CreateTable(${tableName}): status=${cr.status} data=${JSON.stringify(cr.data).slice(0, 200)}`);
    expect(cr.status).toBe(200);
    await new Promise(r => setTimeout(r, 2000));

    const originalItems: { key: string; value: string }[] = [];
    for (let i = 0; i < 500; i++) {
      const key = `orig-${i}`;
      const value = `v${i}-${'A'.repeat(40)}`;
      let res: DdbResponse;
      try {
        res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
          TableName: tableName,
          Item: { pk: { S: key }, payload: { S: value } },
        });
      } catch (e) {
        // Diagnostic: dump status of every node + last 30 log lines from leader.
        console.error(`PutItem i=${i} threw: ${e instanceof Error ? e.message : e}`);
        for (let j = 0; j < PORTS.length; j++) {
          try {
            const s = await getStatus(PORTS[j]);
            console.error(`  ${CONTAINERS[j]} (port ${PORTS[j]}): ${JSON.stringify(s)}`);
          } catch (se) {
            console.error(`  ${CONTAINERS[j]} (port ${PORTS[j]}): status err ${se instanceof Error ? se.message : se}`);
          }
        }
        try { console.error('compose ps:\n' + compose('ps')); } catch { /* */ }
        throw e;
      }
      if (res.status !== 200) {
        console.error(`PutItem i=${i} non-200: status=${res.status} data=${JSON.stringify(res.data).slice(0, 200)}`);
      }
      expect(res.status).toBe(200);
      originalItems.push({ key, value });
    }
    progress(TEST, 'writes-acknowledged', { phase: 'original', count: originalItems.length, cutBytes });
    console.log(`Wrote ${originalItems.length} original items`);

    // Let everyone catch up so the follower's WAL has all entries.
    await new Promise(r => setTimeout(r, 2000));

    // 2. Pick a FOLLOWER (not the leader).
    let victimService: string | null = null;
    let victimContainer: string | null = null;
    let victimPort: number | null = null;
    for (let i = 0; i < SERVICES.length; i++) {
      try {
        const s = await getStatus(PORTS[i]);
        if (s.role !== 'leader') {
          victimService = SERVICES[i];
          victimContainer = CONTAINERS[i];
          victimPort = PORTS[i];
          break;
        }
      } catch { /* skip */ }
    }
    expect(victimService).not.toBeNull();
    expect(victimPort).not.toBeNull();
    console.log(`Victim follower: ${victimService} (container=${victimContainer}, port=${victimPort})`);

    // 3. Clean stop (service name, not container name).
    console.log(`Stopping ${victimService}...`);
    compose(`stop ${victimService}`);

    // 4. Find the WAL file inside the volume.
    // Compose v2 names volumes <project>_<service>-data. Probe with fallbacks.
    const volumeCandidates = [
      `${PROJECT}_${victimService}-data`,
      `${victimService}-data`,
    ];
    let resolvedVolume = volumeCandidates[0];
    for (const cand of volumeCandidates) {
      try {
        execSync(`docker volume inspect ${cand}`, { stdio: 'ignore' });
        resolvedVolume = cand;
        break;
      } catch { /* try next */ }
    }
    console.log(`Inspecting volume ${resolvedVolume}...`);

    const lsOut = sh(`docker run --rm -v ${resolvedVolume}:/d alpine sh -c 'echo "--- /d ---"; ls -la /d 2>&1; echo "--- find wal ---"; find /d -name "*.wal" -exec ls -la {} \\;'`);
    console.log('WAL listing:\n' + lsOut);

    // Pick raft.wal — the Raft log itself (where committed entries land).
    // raft-persistent-state.wal stores only term/votedFor (not log entries).
    // Path layout: /var/lib/ddb/<NODE_ID>/raft.wal (the node creates a
    // subdir named after NODE_ID inside DATA_DIR's parent).
    const walMatch = lsOut.match(/(\/d\/[^\s]*raft\.wal)\b/);
    if (!walMatch) {
      throw new Error('Could not locate raft.wal inside volume:\n' + lsOut);
    }
    const walPath = walMatch[1];
    console.log(`Targeting WAL path: ${walPath}`);

    // Capture pre-truncation size for the report.
    const preSize = parseInt(sh(`docker run --rm -v ${resolvedVolume}:/d alpine stat -c '%s' ${walPath}`).trim(), 10);
    console.log(`raft.wal pre-truncation size: ${preSize} bytes`);

    // 5. Truncate the tail. Different `cutBytes` simulate different
    // mid-record-vs-boundary alignment of the torn last record.
    // Busybox `truncate` doesn't accept the relative `-N` syntax; compute
    // the absolute new size ourselves.
    const newSize = Math.max(0, preSize - cutBytes);
    progress(TEST, 'wal-corrupted', { nodeId: victimService, cutBytes, preSize, newSize });
    console.log(`Corrupting tail: truncating raft.wal from ${preSize} to ${newSize} bytes (-${cutBytes})...`);
    sh(`docker run --rm -v ${resolvedVolume}:/d alpine truncate -s ${newSize} ${walPath}`);
    const postSize = parseInt(sh(`docker run --rm -v ${resolvedVolume}:/d alpine stat -c '%s' ${walPath}`).trim(), 10);
    console.log(`raft.wal post-truncation size: ${postSize} bytes (was ${preSize})`);
    expect(postSize).toBeLessThan(preSize);

    // 6. Write another 500 items while the victim is down (2-node majority).
    const survivorPort = await waitForLeader(30_000);
    const downtimeItems: { key: string; value: string }[] = [];
    let downtimeFailures = 0;
    for (let i = 0; i < 500; i++) {
      const key = `down-${i}`;
      const value = `d${i}-${'B'.repeat(40)}`;
      try {
        const res = await writeWithLeaderRedirect(survivorPort, 'PutItem', {
          TableName: tableName,
          Item: { pk: { S: key }, payload: { S: value } },
        });
        if (res.status === 200) downtimeItems.push({ key, value });
        else downtimeFailures++;
      } catch {
        downtimeFailures++;
      }
    }
    progress(TEST, 'writes-acknowledged', { phase: 'downtime', count: downtimeItems.length, failures: downtimeFailures, cutBytes });
    console.log(`Wrote ${downtimeItems.length}/500 downtime items (failures=${downtimeFailures})`);

    // 7. Bring the victim back.
    progress(TEST, 'recover', { nodeId: victimService, cutBytes });
    console.log(`Starting ${victimService}...`);
    compose(`start ${victimService}`);

    // 8. Wait for healthy cluster.
    const leaderAfter = await waitForLeader(60_000);
    console.log(`Leader after victim restart: port ${leaderAfter}`);

    // 9. Wait up to 60s for victim to catch up.
    const cancelCatchup = startHeartbeat(TEST, `waiting for ${victimService} to catch up after WAL corruption (cut=${cutBytes}b)`);
    const catchupDeadline = Date.now() + 60_000;
    let caughtUp = false;
    let victimDidntStart = false;
    let lastVictimErr: string = '';
    while (Date.now() < catchupDeadline) {
      try {
        const leaderStatus = await getStatus(leaderAfter);
        const victimStatus = await getStatus(victimPort!);
        // Term match → both on the same view of history.
        if (victimStatus.term >= leaderStatus.term) {
          // Sample probe: a downtime key.
          const sample = await ddbPost(victimPort!, 'GetItem', {
            TableName: tableName,
            Key: { pk: { S: 'down-499' } },
          });
          if (sample.status === 200 && sample.data?.Item?.payload?.S) {
            caughtUp = true;
            break;
          }
        }
      } catch (e) {
        lastVictimErr = e instanceof Error ? e.message : String(e);
        victimDidntStart = true;
      }
      await new Promise(r => setTimeout(r, 1000));
    }

    cancelCatchup();
    progress(TEST, 'verify-durability', { nodeId: victimService, caughtUp, cutBytes });
    if (!caughtUp) {
      // Diagnostic dump.
      console.error(`Victim did NOT catch up. didntStart=${victimDidntStart} lastErr=${lastVictimErr}`);
      let psOut = '';
      try { psOut = compose('ps'); } catch { /* */ }
      console.error('compose ps:\n' + psOut);
      let logs = '';
      try { logs = compose(`logs --tail=40 ${victimService}`); } catch { /* */ }
      console.error(`logs ${victimService} (last 40):\n` + logs);
    }
    expect(caughtUp).toBe(true);

    // 10. Assertions: victim has every original + downtime item.
    let psOut = '';
    try { psOut = compose('ps'); } catch { /* */ }
    expect(psOut).toContain(victimService!);
    expect(psOut.includes('Up') || psOut.includes('running')).toBe(true);

    const missingOriginal: string[] = [];
    const wrongOriginal: { key: string; got: string; want: string }[] = [];
    for (const { key, value } of originalItems) {
      const gi = await ddbPost(victimPort!, 'GetItem', {
        TableName: tableName,
        Key: { pk: { S: key } },
      });
      if (gi.status !== 200 || !gi.data?.Item) {
        missingOriginal.push(key);
      } else if (gi.data.Item.payload?.S !== value) {
        wrongOriginal.push({ key, got: gi.data.Item.payload?.S, want: value });
      }
    }

    const missingDowntime: string[] = [];
    const wrongDowntime: { key: string; got: string; want: string }[] = [];
    for (const { key, value } of downtimeItems) {
      const gi = await ddbPost(victimPort!, 'GetItem', {
        TableName: tableName,
        Key: { pk: { S: key } },
      });
      if (gi.status !== 200 || !gi.data?.Item) {
        missingDowntime.push(key);
      } else if (gi.data.Item.payload?.S !== value) {
        wrongDowntime.push({ key, got: gi.data.Item.payload?.S, want: value });
      }
    }

    if (missingOriginal.length || wrongOriginal.length) {
      console.error(`Original-items: missing=${missingOriginal.length}, wrong=${wrongOriginal.length}`);
      console.error('first 10 missing:', missingOriginal.slice(0, 10));
      console.error('first 5 wrong:', wrongOriginal.slice(0, 5));
    }
    if (missingDowntime.length || wrongDowntime.length) {
      console.error(`Downtime-items: missing=${missingDowntime.length}, wrong=${wrongDowntime.length}`);
      console.error('first 10 missing:', missingDowntime.slice(0, 10));
      console.error('first 5 wrong:', wrongDowntime.slice(0, 5));
    }

    expect(missingOriginal).toEqual([]);
    expect(wrongOriginal).toEqual([]);
    expect(missingDowntime).toEqual([]);
    expect(wrongDowntime).toEqual([]);
    progress(TEST, 'done', { cutBytes, missingOriginal: missingOriginal.length, missingDowntime: missingDowntime.length });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);
});
