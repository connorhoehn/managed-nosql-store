/**
 * Cold-restart durability — closes the gap left by the header comment in
 * `stress-3node-cluster.test.ts` ("recovers from full cluster restart")
 * which was never implemented.
 *
 * What this exercises:
 *   - distributed-core v0.18.1 added fsyncs in two places that matter on
 *     cold restart:
 *       1. RaftPersistentStateStore.save() now fsyncs term/votedFor.
 *       2. RaftSnapshotManager.takeSnapshot() now fsyncs the snapshot file
 *          BEFORE the caller truncates the Raft log.
 *   - Without those fsyncs, a `docker compose down` (or a host crash)
 *     immediately after committed writes could silently discard data still
 *     sitting in the kernel page cache. End-to-end coverage that catches
 *     regressions: write N rows, take the whole cluster down, bring it
 *     back, read every row.
 *
 * Opt-in: STRESS_TEST=1. Docker-based, ~30–60s per variant.
 *
 * Helpers are duplicated from stress-3node-cluster.test.ts on purpose; the
 * spec says don't refactor that file. Phase 3 can dedupe.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { execSync } from 'child_process';
import * as fs from 'fs';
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

const TEST = 'cold-restart';

const STRESS = process.env['STRESS_TEST'] === '1';
const NODE_COUNT = parseInt(process.env['CLUSTER_SIZE'] ?? '3', 10);
const COMPOSE_FILE = 'docker-compose-cluster.example.yml';
const IMAGE = 'managed-nosql-store:stress-test';
const PORTS = nodePorts(NODE_COUNT);
const CONTAINERS = nodeNames(NODE_COUNT);

interface ClusterStatus {
  nodeId: string;
  role: 'leader' | 'follower' | 'candidate';
  leader: string | null;
  term: number;
}

function compose(args: string): string {
  if (NODE_COUNT === 3) {
    return execSync(`docker compose -f ${COMPOSE_FILE} ${args}`, {
      env: { ...process.env, MNS_IMAGE: IMAGE },
      encoding: 'utf8',
      stdio: ['inherit', 'pipe', 'pipe'],
    });
  }
  const yaml = createComposeYaml({ nodeCount: NODE_COUNT, image: IMAGE });
  const tmpFile = os.tmpdir() + `/docker-compose-coldrestart-n${NODE_COUNT}.yml`;
  fs.writeFileSync(tmpFile, yaml);
  return execSync(`docker compose -f ${tmpFile} ${args}`, {
    env: { ...process.env, MNS_IMAGE: IMAGE },
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'pipe'],
  });
}

async function getStatus(port: number): Promise<ClusterStatus> {
  return new Promise((resolve, reject) => {
    const req = http.get(`http://127.0.0.1:${port}/cluster/status`, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        try { resolve(JSON.parse(raw)); }
        catch (e) { reject(e); }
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

/**
 * After a leader is elected, the new leader can still throw
 * LeadershipLostError on the FIRST proposal (peer connections not yet
 * established → replication fails → leader steps down → new election).
 *
 * Gate: confirm there's a leader AND ListTables succeeds. We do NOT require
 * a long stability window — under load the cluster may re-elect every few
 * seconds and we'd never proceed. Instead we lean on writeWithLeaderRedirect
 * to absorb the occasional leader hiccup.
 */
async function waitForStableLeader(timeoutMs: number, _stableMs = 0): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const port = await findLeaderPort();
    if (port === null) {
      await new Promise(r => setTimeout(r, 250));
      continue;
    }
    let probeOk = false;
    try {
      const r = await ddbPost(port, 'ListTables', {}, 5000);
      probeOk = r.status === 200;
    } catch { /* transient */ }
    if (probeOk) return port;
    await new Promise(r => setTimeout(r, 250));
  }
  throw new Error(`No stable leader within ${timeoutMs}ms`);
}

interface DdbResponse { status: number; data: any }

async function getItemWithRetry(
  port: number,
  table: string,
  pk: string,
  maxAttempts = 5,
): Promise<DdbResponse> {
  let lastErr: unknown;
  let lastRes: DdbResponse | undefined;
  let p = port;
  for (let i = 0; i < maxAttempts; i++) {
    try {
      const r = await ddbPost(p, 'GetItem', { TableName: table, Key: { pk: { S: pk } } }, 4000);
      if (r.status === 200) return r;
      lastRes = r;
      // 5xx or transient: try another node.
      if (r.status >= 500) {
        const probed = await findLeaderPort();
        if (probed !== null && probed !== p) p = probed;
        else p = PORTS[(PORTS.indexOf(p) + 1) % PORTS.length];
        await new Promise(r => setTimeout(r, 200));
        continue;
      }
      // 4xx — caller's request (or table genuinely doesn't exist). Don't retry.
      return r;
    } catch (e) {
      lastErr = e;
      // Connection-level failure: bounce to a different node.
      p = PORTS[(PORTS.indexOf(p) + 1) % PORTS.length];
      await new Promise(r => setTimeout(r, 200));
    }
  }
  if (lastRes) return lastRes;
  throw lastErr ?? new Error('getItemWithRetry exhausted attempts');
}

function ddbPost(port: number, target: string, body: object, timeoutMs = 10000): Promise<DdbResponse> {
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
        'Connection': 'close',
      },
      agent: false, // disable keepalive — sockets can get stale across restart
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
  let lastRes: DdbResponse | undefined;
  let lastErr: unknown;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    let res: DdbResponse | undefined;
    try {
      res = await ddbPost(port, target, body, 8000);
    } catch (e) {
      lastErr = e;
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 300));
      continue;
    }
    lastRes = res;
    if (res.status === 200) return res;
    if (res.data?.__type === 'NotLeaderException') {
      const hintedLeaderId = res.data.leader as string | undefined;
      if (hintedLeaderId) {
        const idx = CONTAINERS.indexOf(hintedLeaderId);
        if (idx >= 0) { port = PORTS[idx]; continue; }
      }
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 300));
      continue;
    }
    if (res.status >= 500) {
      // 500 includes LeadershipLostError-during-proposal and "no leader yet".
      // Backoff longer here: term churn can take >1s to settle.
      const probed = await findLeaderPort();
      if (probed !== null) port = probed;
      await new Promise(r => setTimeout(r, 500));
      continue;
    }
    // 4xx other than NotLeader — caller's request is bad; surface.
    return res;
  }
  throw new Error(`writeWithLeaderRedirect ${target} exhausted ${maxAttempts} attempts; last=${JSON.stringify(lastRes)?.slice(0, 200)} err=${lastErr instanceof Error ? lastErr.message : String(lastErr)}`);
}


function imageExists(image: string): boolean {
  try {
    const out = execSync(`docker image inspect ${image} --format '{{.Id}}'`, {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    });
    return out.trim().length > 0;
  } catch {
    return false;
  }
}

const TIMEOUT = 180_000;

describe.skipIf(!STRESS)(`cold-restart durability — fsync end-to-end (${NODE_COUNT}-node)`, () => {
  beforeAll(async () => {
    progress(TEST, 'setup-start');
    if (!imageExists(IMAGE)) {
      console.log(`Building ${IMAGE} (cold cache, ~30s+)...`);
      execSync(`docker build -t ${IMAGE} .`, { stdio: 'inherit' });
    } else {
      console.log(`Reusing existing image ${IMAGE}`);
    }
    // Always start from a clean slate at suite entry (kill anything from a
    // previous run, wipe volumes).
    try { compose('down -v'); } catch { /* nothing to clean */ }
    console.log('Bringing up cluster...');
    compose('up -d');
    progress(TEST, 'cluster-up');
    console.log('Waiting for stable leader...');
    const cancelHb = startHeartbeat(TEST, 'waiting for initial stable leader');
    const leaderPort = await waitForStableLeader(60_000);
    cancelHb();
    progress(TEST, 'leader-elected', { leaderPort });
    console.log(`Initial stable leader on port ${leaderPort}`);
    // Extra settle window: even after a "stable" leader probe passes,
    // distributed-core's first proposal after election can hit
    // LeadershipLostError if peer streams are still warming up. An extra
    // sleep here costs little vs. the rest of the suite.
    await new Promise(r => setTimeout(r, 5000));
  }, TIMEOUT);

  afterAll(async () => {
    progress(TEST, 'teardown');
    writeSummary();
    console.log('Final teardown (down -v)...');
    try { compose('down -v'); } catch (e) { console.error('teardown error:', e); }
  }, TIMEOUT);

  it('clean cold restart preserves all 1000 committed writes', async () => {
    progress(TEST, 'test-start', { variant: 'clean-restart' });
    const leaderPort = await waitForStableLeader(30_000);

    const TABLE = 'cold1';
    const cr = await writeWithLeaderRedirect(leaderPort, 'CreateTable', {
      TableName: TABLE,
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(cr.status).toBe(200);
    await new Promise(r => setTimeout(r, 1000)); // let table replicate

    const N = 1000;
    let acked = 0;
    for (let i = 0; i < N; i++) {
      const res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: `key-${i}` }, idx: { N: String(i) }, payload: { S: 'X'.repeat(20) } },
      });
      expect(res.status).toBe(200);
      acked++;
    }
    expect(acked).toBe(N);
    progress(TEST, 'writes-acknowledged', { count: acked, variant: 'clean-restart' });

    // Sanity read before restart.
    const sanity = await getItemWithRetry(leaderPort, TABLE, 'key-0');
    expect(sanity.status).toBe(200);
    expect(sanity.data.Item).toBeDefined();
    expect(sanity.data.Item.idx?.N).toBe('0');

    // Give replication a beat to settle (this is the "clean" variant).
    await new Promise(r => setTimeout(r, 2000));

    progress(TEST, 'cold-restart', { variant: 'clean-restart' });
    console.log('Cold restart (preserving volumes)...');
    const t0 = Date.now();
    compose('down'); // NO -v — keep Raft logs & snapshots on disk
    compose('up -d');
    const cancelRestartHb = startHeartbeat(TEST, 'waiting for leader re-election after clean cold restart');
    const newLeaderPort = await waitForStableLeader(60_000);
    cancelRestartHb();
    const recoveryMs = Date.now() - t0;
    progress(TEST, 'leader-elected', { leaderPort: newLeaderPort, recoveryMs, variant: 'clean-restart' });
    console.log(`Leader re-elected after restart in ${recoveryMs}ms on port ${newLeaderPort}`);

    // All three nodes healthy.
    const statuses = await Promise.all(PORTS.map(p => getStatus(p)));
    const leaders = statuses.filter(s => s.role === 'leader');
    expect(leaders.length).toBe(1);
    expect(statuses.length).toBe(NODE_COUNT);

    // Read every key.
    let lost = 0;
    const losses: string[] = [];
    for (let i = 0; i < N; i++) {
      const gi = await getItemWithRetry(newLeaderPort, TABLE, `key-${i}`);
      if (gi.status !== 200 || !gi.data.Item || gi.data.Item.idx?.N !== String(i)) {
        lost++;
        if (losses.length < 10) {
          losses.push(`key-${i}: status=${gi.status} data=${JSON.stringify(gi.data).slice(0, 200)}`);
        }
      }
    }
    progress(TEST, 'verify-durability', { variant: 'clean-restart', lost, checked: N });
    if (lost > 0) console.error(`Lost ${lost}/${N} items. First losses:`, losses);
    expect(lost).toBe(0);
    progress(TEST, 'done', { variant: 'clean-restart' });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);

  it('immediate cold restart (no settle) preserves all 1000 writes', async () => {
    progress(TEST, 'test-start', { variant: 'immediate-restart' });
    const leaderPort = await waitForStableLeader(30_000);

    const TABLE = 'cold2';
    const cr = await writeWithLeaderRedirect(leaderPort, 'CreateTable', {
      TableName: TABLE,
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(cr.status).toBe(200);
    await new Promise(r => setTimeout(r, 1000));

    const N = 1000;
    let acked = 0;
    for (let i = 0; i < N; i++) {
      const res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
        TableName: TABLE,
        Item: { pk: { S: `key-${i}` }, idx: { N: String(i) }, payload: { S: 'Y'.repeat(20) } },
      });
      expect(res.status).toBe(200);
      acked++;
    }
    expect(acked).toBe(N);
    progress(TEST, 'writes-acknowledged', { count: acked, variant: 'immediate-restart' });

    // NO sleep — this is the fsync stress: writes were acked microseconds ago
    // and we yank the cluster. Anything in page cache only would vanish.
    progress(TEST, 'cold-restart', { variant: 'immediate-restart' });
    console.log('Immediate cold restart (no settle)...');
    const t0 = Date.now();
    compose('down');
    compose('up -d');
    const cancelRestartHb2 = startHeartbeat(TEST, 'waiting for leader re-election after immediate cold restart');
    const newLeaderPort = await waitForStableLeader(60_000);
    cancelRestartHb2();
    const recoveryMs = Date.now() - t0;
    progress(TEST, 'leader-elected', { leaderPort: newLeaderPort, recoveryMs, variant: 'immediate-restart' });
    console.log(`Leader re-elected after immediate restart in ${recoveryMs}ms on port ${newLeaderPort}`);

    // Diagnostic: does the table itself still exist? If not, this is a
    // table-schema-loss bug, not just item loss.
    const lt = await ddbPost(newLeaderPort, 'ListTables', {}, 4000);
    console.log(`Post-restart ListTables on leader: ${JSON.stringify(lt.data)}`);
    // Also check each individual node so we know which (if any) preserved state.
    for (const p of PORTS) {
      try {
        const r = await ddbPost(p, 'ListTables', {}, 3000);
        console.log(`  port ${p}: ${JSON.stringify(r.data).slice(0, 200)}`);
      } catch (e) {
        console.log(`  port ${p}: error ${e instanceof Error ? e.message : e}`);
      }
    }

    let lost = 0;
    const losses: string[] = [];
    for (let i = 0; i < N; i++) {
      const gi = await getItemWithRetry(newLeaderPort, TABLE, `key-${i}`);
      if (gi.status !== 200 || !gi.data.Item || gi.data.Item.idx?.N !== String(i)) {
        lost++;
        if (losses.length < 10) {
          losses.push(`key-${i}: status=${gi.status} data=${JSON.stringify(gi.data).slice(0, 200)}`);
        }
      }
    }
    progress(TEST, 'verify-durability', { variant: 'immediate-restart', lost, checked: N });
    if (lost > 0) console.error(`Lost ${lost}/${N} items after immediate restart. First losses:`, losses);
    expect(lost).toBe(0);
    progress(TEST, 'done', { variant: 'immediate-restart' });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);

  // NOTE: snapshot threshold is hardcoded to 10000 in
  // src/cluster/raft/DistributedRaftNode.ts:131 (and RaftIntegration.ts:275).
  // It is NOT exposed via env var, so we cannot reliably make a snapshot fire
  // from a test of this size without writing >10k entries (very slow over
  // HTTP + Raft replication). We document this as a finding and skip.
  it.skip('cold restart with snapshot in the mix (skipped — snapshotThreshold not env-configurable)', async () => {
    // To enable, either:
    //   (a) add SNAPSHOT_THRESHOLD env plumbing to DistributedRaftNode, or
    //   (b) accept ~5–10 min runtime and write >10000 entries here.
  }, TIMEOUT);
});
