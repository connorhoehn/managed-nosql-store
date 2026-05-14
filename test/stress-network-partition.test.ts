/**
 * 3-node Raft cluster — network partition stress test.
 *
 * Validates the CAP-theorem-relevant Raft safety invariant: under a network
 * partition, only the side holding majority quorum (2 of 3) can commit
 * writes. The minority side (1 of 3) MUST refuse writes — either via
 * NotLeaderException, election-loop timeout, or connection error.
 * After the partition heals, the isolated node MUST catch up via log
 * replication with zero data loss on the majority side and zero stale
 * "ghost" writes from the minority side bleeding into the canonical history.
 *
 * Two scenarios:
 *   1. Isolate a follower — majority intact, no leader election needed.
 *   2. Isolate the leader — majority must elect a new leader; the stale
 *      leader on the minority side must NOT commit writes that survive heal.
 *
 * Opt-in: STRESS_TEST=1. Docker compose lifecycle adds significant time.
 *
 * Helpers below are inlined verbatim from stress-3node-cluster.test.ts to
 * keep that file untouched (its conventions: compose/getStatus/waitForLeader/
 * writeWithLeaderRedirect/ddbPost, 180s timeouts, STRESS_TEST gating).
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

const TEST = 'network-partition';

const STRESS = process.env['STRESS_TEST'] === '1';
const NODE_COUNT = parseInt(process.env['CLUSTER_SIZE'] ?? '3', 10);
const COMPOSE_FILE = 'docker-compose-cluster.example.yml';
const IMAGE = 'managed-nosql-store:stress-test';
const PORTS = nodePorts(NODE_COUNT);
const CONTAINERS = nodeNames(NODE_COUNT);

interface ClusterStatus { nodeId: string; role: 'leader' | 'follower' | 'candidate'; leader: string | null; term: number }

function compose(args: string): string {
  if (NODE_COUNT === 3) {
    return execSync(`docker compose -f ${COMPOSE_FILE} ${args}`, {
      env: { ...process.env, MNS_IMAGE: IMAGE },
      encoding: 'utf8',
      stdio: ['inherit', 'pipe', 'pipe'],
    });
  }
  const yaml = createComposeYaml({ nodeCount: NODE_COUNT, image: IMAGE });
  const tmpFile = os.tmpdir() + `/docker-compose-netpart-n${NODE_COUNT}.yml`;
  fs.writeFileSync(tmpFile, yaml);
  return execSync(`docker compose -f ${tmpFile} ${args}`, {
    env: { ...process.env, MNS_IMAGE: IMAGE },
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'pipe'],
  });
}

/**
 * Resolve the actual Docker network name. compose prefixes the network
 * with the project directory name by default (e.g. `managed-nosql-store_ddb-cluster`).
 * Detect dynamically so the test isn't sensitive to where the repo lives.
 */
function findClusterNetwork(): string {
  const out = execSync(`docker network ls --format "{{.Name}}"`, { encoding: 'utf8' });
  const names = out.split('\n').map(s => s.trim()).filter(Boolean);
  const match = names.find(n => n.endsWith('_ddb-cluster') || n === 'ddb-cluster');
  if (!match) throw new Error(`could not find ddb-cluster docker network. Found: ${names.join(', ')}`);
  return match;
}

async function getStatus(port: number): Promise<ClusterStatus> {
  return new Promise((resolve, reject) => {
    const req = http.get(`http://127.0.0.1:${port}/cluster/status`, res => {
      let raw = '';
      res.on('data', (d: Buffer) => { raw += d; });
      res.on('end', () => {
        try { resolve(JSON.parse(raw) as ClusterStatus); }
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
  maxAttempts = 30,
  /**
   * Ports to permanently exclude from probing/hint-following. Used to
   * route around an isolated minority node whose published host port is
   * still reachable but whose self-promoted "leader" claim is bogus.
   * Empty by default — matches the inlined helper's behavior.
   */
  excludePorts: Set<number> = new Set(),
): Promise<DdbResponse> {
  let port = startPort;
  let lastObserved = 'none';
  // Ports that recently failed to connect — used to skip stale hints that
  // keep pointing at a partitioned/dead node. Cleared whenever any probe
  // succeeds against that port.
  const unreachable = new Set<number>();
  const blocked = (p: number): boolean => excludePorts.has(p) || unreachable.has(p);
  const probeFiltered = async (): Promise<number | null> => {
    for (const p of PORTS) {
      if (blocked(p)) continue;
      try {
        const s = await getStatus(p);
        if (s.role === 'leader') return p;
      } catch { /* unreachable */ }
    }
    return null;
  };
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    if (blocked(port)) {
      const probed = await probeFiltered();
      if (probed !== null) { port = probed; }
      else { await new Promise(r => setTimeout(r, 250)); continue; }
    }
    let res: DdbResponse | undefined;
    try {
      res = await ddbPost(port, target, body, 3000);
      unreachable.delete(port);
    } catch (e) {
      lastObserved = `error(${e instanceof Error ? e.message : String(e)})`;
      unreachable.add(port);
      const probed = await probeFiltered();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 250));
      continue;
    }
    if (res.status === 200) return res;
    lastObserved = `${res.status}:${res.data?.__type ?? 'unknown'}`;
    if (res.data?.__type === 'NotLeaderException') {
      const hintedLeaderId = res.data.leader as string | undefined;
      if (hintedLeaderId) {
        const idx = CONTAINERS.indexOf(hintedLeaderId);
        if (idx >= 0 && !blocked(PORTS[idx])) { port = PORTS[idx]; continue; }
      }
      const probed = await probeFiltered();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 250));
      continue;
    }
    if (res.status >= 500) {
      const probed = await probeFiltered();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 250));
      continue;
    }
    return res;
  }
  throw new Error(`writeWithLeaderRedirect exhausted ${maxAttempts} attempts (last observed: ${lastObserved})`);
}

const TIMEOUT = 180000;

/**
 * Track per-attempt outcome for the isolated-node writes so the
 * assertions can describe exactly what the minority side did. The Raft
 * safety invariant is: nothing in this list should be a 200-OK.
 */
interface IsolatedAttempt {
  status: number | 'error';
  type?: string;
  message?: string;
}

/**
 * GetItem with small retry to absorb transient HTTP/socket-level hiccups
 * during heal/catchup (the rejoined node sometimes briefly resets
 * connections as the keep-alive pool churns). Returns the final response
 * or null on persistent failure.
 */
async function getItemRetry(port: number, key: string, table: string, maxAttempts = 4): Promise<DdbResponse | null> {
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    try {
      const r = await ddbPost(port, 'GetItem', { TableName: table, Key: { pk: { S: key } } }, 3000);
      return r;
    } catch {
      await new Promise(r => setTimeout(r, 200));
    }
  }
  return null;
}

async function tryIsolatedWrite(port: number, key: string, table: string): Promise<IsolatedAttempt> {
  try {
    const res = await ddbPost(port, 'PutItem', {
      TableName: table,
      Item: { pk: { S: key }, marker: { S: 'minority-side' } },
    }, 3000);
    return {
      status: res.status,
      type: res.data?.__type,
      message: res.data?.message,
    };
  } catch (e) {
    return { status: 'error', message: e instanceof Error ? e.message : String(e) };
  }
}

describe.skipIf(!STRESS)(`${NODE_COUNT}-node Raft cluster — network partition safety`, () => {
  let clusterNetwork = '';

  beforeAll(async () => {
    progress(TEST, 'setup-start');
    // Build the image only if it's missing — speeds up iteration.
    let needBuild = false;
    try {
      execSync(`docker image inspect ${IMAGE}`, { stdio: 'pipe' });
    } catch {
      needBuild = true;
    }
    if (needBuild) {
      console.log('Building image (cold cache)...');
      execSync(`docker build -t ${IMAGE} .`, { stdio: 'inherit' });
    } else {
      console.log(`Reusing existing image ${IMAGE}`);
    }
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
    clusterNetwork = findClusterNetwork();
    console.log(`Cluster network: ${clusterNetwork}`);

    // Give Raft a moment to fully stabilize (initial heartbeats settle,
    // peer state machines complete startup). Without this, CreateTable
    // sometimes races a not-yet-ready commit path and 500's.
    await new Promise(r => setTimeout(r, 5000));

    // Create the shared table once. PutItem on a missing table 400's.
    // CreateTable goes directly to the leader (mirrors stress-3node-cluster).
    // Retry on transient 500s (cluster may still be settling).
    let cr: DdbResponse | undefined;
    for (let attempt = 0; attempt < 15; attempt++) {
      const port = await waitForLeader(15_000);
      cr = await ddbPost(port, 'CreateTable', {
        TableName: 'partition',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      }, 10_000);
      if (cr.status === 200) break;
      // TableAlreadyExistsException = already created on a previous attempt that 500'd post-commit.
      if (cr.data?.__type === 'TableAlreadyExistsException' || cr.data?.__type === 'ResourceInUseException') { cr.status = 200; break; }
      console.warn(`CreateTable attempt ${attempt + 1} failed: ${cr.status} ${JSON.stringify(cr.data)}; retrying`);
      await new Promise(r => setTimeout(r, 2000));
    }
    if (!cr || cr.status !== 200) {
      console.error('CreateTable exhausted retries:', cr?.status, JSON.stringify(cr?.data));
    }
    expect(cr?.status).toBe(200);

    // Wait until GetItem against the table succeeds (200) on EVERY node —
    // confirms CreateTable replicated to all followers' state machines.
    const replicationDeadline = Date.now() + 30_000;
    let allReady = false;
    while (Date.now() < replicationDeadline) {
      let ready = 0;
      for (const port of PORTS) {
        try {
          const g = await ddbPost(port, 'GetItem', {
            TableName: 'partition',
            Key: { pk: { S: '__probe__' } },
          }, 2000);
          if (g.status === 200) ready++;
        } catch { /* node not ready yet */ }
      }
      if (ready === NODE_COUNT) { allReady = true; break; }
      await new Promise(r => setTimeout(r, 500));
    }
    expect(allReady).toBe(true);
  }, TIMEOUT);

  afterAll(async () => {
    progress(TEST, 'teardown');
    writeSummary();
    console.log('Tearing down cluster...');
    try { compose('down -v'); } catch (e) { console.error('teardown error:', e); }
  }, TIMEOUT);

  it('isolates a follower — majority commits, minority refuses, post-heal converges', async () => {
    progress(TEST, 'test-start', { scenario: 'isolate-follower' });
    const leaderPort = await waitForLeader(30_000);
    const leaderStatus = await getStatus(leaderPort);
    const leaderId = leaderStatus.nodeId;
    console.log(`Initial leader: ${leaderId} (port ${leaderPort}, term ${leaderStatus.term})`);

    // Step 1 — baseline writes (200 items).
    const phase1Keys: string[] = [];
    for (let i = 0; i < 200; i++) {
      const key = `f-p1-${i}`;
      const res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
        TableName: 'partition',
        Item: { pk: { S: key }, phase: { S: 'phase1' }, i: { N: String(i) } },
      });
      expect(res.status).toBe(200);
      phase1Keys.push(key);
    }
    progress(TEST, 'writes-acknowledged', { phase: 1, count: phase1Keys.length });
    console.log(`Phase 1: ${phase1Keys.length} writes acked.`);

    // Step 2 — pick a follower to isolate.
    let followerId: string | null = null;
    let otherFollowerId: string | null = null;
    for (const c of CONTAINERS) {
      if (c === leaderId) continue;
      if (followerId === null) followerId = c;
      else otherFollowerId = c;
    }
    expect(followerId).not.toBeNull();
    expect(otherFollowerId).not.toBeNull();
    const isolatedIdx = CONTAINERS.indexOf(followerId!);
    const isolatedPort = PORTS[isolatedIdx];
    console.log(`Isolating follower ${followerId} (port ${isolatedPort})`);
    progress(TEST, 'network-blocked', { nodeId: followerId, port: isolatedPort });

    // Step 3 — disconnect from cluster network.
    execSync(`docker network disconnect ${clusterNetwork} ${followerId}`, { stdio: 'inherit' });

    // Step 4 — find the MAJORITY-side leader. CRITICAL: the isolated
    // node's published host port is still reachable, and the isolated
    // node may self-promote (election-timeout, increment term, transition
    // through candidate to leader without quorum confirmation depending
    // on Raft impl details). Exclude its port from the search so we
    // don't mistake a quorumless self-elected leader for the real one.
    // Require observation stability so a churning election doesn't pick
    // a transient candidate.
    const reachablePorts = PORTS.filter(p => p !== isolatedPort);
    const findMajorityLeader = async (): Promise<{ port: number; status: ClusterStatus } | null> => {
      for (const port of reachablePorts) {
        try {
          const s = await getStatus(port);
          if (s.role === 'leader') return { port, status: s };
        } catch { /* unreachable */ }
      }
      return null;
    };
    let majorityLeaderPort: number | null = null;
    let majorityLeader: ClusterStatus | null = null;
    let stableObservations = 0;
    let stableLeaderId: string | null = null;
    const stableDeadline = Date.now() + 30_000;
    while (Date.now() < stableDeadline && stableObservations < 3) {
      const obs = await findMajorityLeader();
      if (obs && obs.status.nodeId !== followerId) {
        if (stableLeaderId === obs.status.nodeId) stableObservations++;
        else { stableLeaderId = obs.status.nodeId; stableObservations = 1; }
        majorityLeaderPort = obs.port;
        majorityLeader = obs.status;
      } else {
        stableObservations = 0;
      }
      await new Promise(r => setTimeout(r, 400));
    }
    expect(majorityLeaderPort).not.toBeNull();
    expect(majorityLeader).not.toBeNull();
    console.log(`Post-isolation majority leader (stable): ${majorityLeader!.nodeId} (port ${majorityLeaderPort}, term ${majorityLeader!.term})`);
    expect(majorityLeader!.nodeId).not.toBe(followerId);

    // Give the leader time to finish dead-peer detection before Phase 2 writes.
    // deadTimeoutMs = electionTimeoutMaxMs × 5. With the production default
    // electionTimeoutMaxMs = 2 000 ms that is 10 000 ms. Without this wait the
    // leader's event loop is saturated by TCP-retry callbacks for the isolated
    // node, making HTTP responses take > 3 000 ms and causing
    // writeWithLeaderRedirect to exhaust its attempt budget at 5+ nodes.
    // 12 000 ms > 10 000 ms dead-timeout; safe 20% slack.
    console.log(`Waiting for dead-peer detection to complete (~12s)...`);
    const cancelDeadPeer = startHeartbeat(TEST, 'waiting for dead-peer detection');
    await new Promise(r => setTimeout(r, 12_000));
    cancelDeadPeer();

    // Step 5 — majority continues writing (300 items). Exclude the
    // isolated port so redirect never lands on the minority side.
    const excludeIsolated = new Set<number>([isolatedPort]);
    const phase2Keys: string[] = [];
    for (let i = 0; i < 300; i++) {
      const key = `f-p2-${i}`;
      const res = await writeWithLeaderRedirect(majorityLeaderPort!, 'PutItem', {
        TableName: 'partition',
        Item: { pk: { S: key }, phase: { S: 'phase2' }, i: { N: String(i) } },
      }, 30, excludeIsolated);
      expect(res.status).toBe(200);
      phase2Keys.push(key);
    }
    progress(TEST, 'writes-acknowledged', { phase: 2, count: phase2Keys.length });
    console.log(`Phase 2 (during isolation): ${phase2Keys.length} writes acked on majority.`);

    // Step 6 — minority must refuse writes.
    const minorityAttempts: IsolatedAttempt[] = [];
    for (let i = 0; i < 5; i++) {
      const a = await tryIsolatedWrite(isolatedPort, `f-minority-${i}`, 'partition');
      minorityAttempts.push(a);
    }
    console.log('Minority attempts:', JSON.stringify(minorityAttempts));

    const minoritySucceeded = minorityAttempts.filter(a => a.status === 200);
    if (minoritySucceeded.length > 0) {
      console.error('CRITICAL: minority side committed writes during partition:', minoritySucceeded);
    }

    // Step 7 — heal.
    progress(TEST, 'recover', { nodeId: followerId });
    console.log(`Healing: reconnecting ${followerId}`);
    execSync(`docker network connect ${clusterNetwork} ${followerId}`, { stdio: 'inherit' });

    // Step 8 — wait for the isolated node to catch up. Convergence proxy:
    // its term must catch up to peers' term, and it must be reachable.
    const cancelCatchup = startHeartbeat(TEST, `waiting for ${followerId} to catch up after heal`);
    const catchupStart = Date.now();
    const catchupDeadline = catchupStart + 60_000;
    let converged = false;
    let lastIsolatedStatus: ClusterStatus | null = null;
    let lastMajorityStatus: ClusterStatus | null = null;
    while (Date.now() < catchupDeadline) {
      try {
        lastIsolatedStatus = await getStatus(isolatedPort);
        lastMajorityStatus = await getStatus(majorityLeaderPort);
        if (
          lastIsolatedStatus.term >= lastMajorityStatus.term &&
          (lastIsolatedStatus.role === 'follower' || lastIsolatedStatus.role === 'leader') &&
          lastIsolatedStatus.leader !== null
        ) {
          converged = true;
          break;
        }
      } catch { /* node may not be reachable for a moment */ }
      await new Promise(r => setTimeout(r, 500));
    }
    const catchupMs = Date.now() - catchupStart;
    cancelCatchup();
    console.log(`Catchup (term): converged=${converged} in ${catchupMs}ms. isolated=${JSON.stringify(lastIsolatedStatus)} majority=${JSON.stringify(lastMajorityStatus)}`);
    expect(converged).toBe(true);

    // Term convergence only signals the rejoined node has acknowledged the
    // current leader. Log replication of the 300 phase-2 writes lags
    // behind. Poll a sentinel key (last phase-2 write) until it appears
    // on the rejoined node — that proves the AppendEntries pipeline has
    // drained.
    const sentinelKey = phase2Keys[phase2Keys.length - 1];
    const dataConvergeDeadline = Date.now() + 30_000;
    let sentinelArrived = false;
    while (Date.now() < dataConvergeDeadline) {
      const gi = await getItemRetry(isolatedPort, sentinelKey, 'partition');
      if (gi && gi.status === 200 && gi.data?.Item) { sentinelArrived = true; break; }
      await new Promise(r => setTimeout(r, 300));
    }
    progress(TEST, 'verify-durability', { scenario: 'follower-isolate', converged, sentinelArrived, catchupMs });
    console.log(`Data convergence sentinel ${sentinelKey} arrived on rejoined node: ${sentinelArrived}`);
    expect(sentinelArrived).toBe(true);

    // Assertion A — majority retained every phase 2 write (read from leader).
    let majorityMissing = 0;
    for (const k of phase2Keys) {
      const gi = await getItemRetry(majorityLeaderPort, k, 'partition');
      if (!gi || gi.status !== 200 || !gi.data?.Item) majorityMissing++;
    }
    if (majorityMissing > 0) {
      console.error(`CRITICAL: ${majorityMissing}/${phase2Keys.length} phase-2 writes missing on majority leader.`);
    }
    expect(majorityMissing).toBe(0);

    // Assertion B — minority refused every write.
    expect(minoritySucceeded.length).toBe(0);

    // Assertion C — every phase-1 + phase-2 write is now readable on the
    // rejoined node.
    let rejoinedMissingP1 = 0;
    let rejoinedMissingP2 = 0;
    for (const k of phase1Keys) {
      const gi = await getItemRetry(isolatedPort, k, 'partition');
      if (!gi || gi.status !== 200 || !gi.data?.Item) rejoinedMissingP1++;
    }
    for (const k of phase2Keys) {
      const gi = await getItemRetry(isolatedPort, k, 'partition');
      if (!gi || gi.status !== 200 || !gi.data?.Item) rejoinedMissingP2++;
    }
    if (rejoinedMissingP1 > 0 || rejoinedMissingP2 > 0) {
      console.error(`CRITICAL: rejoined node missing writes after heal — phase1=${rejoinedMissingP1}/${phase1Keys.length} phase2=${rejoinedMissingP2}/${phase2Keys.length}`);
    }
    expect(rejoinedMissingP1).toBe(0);
    expect(rejoinedMissingP2).toBe(0);
    progress(TEST, 'done', { scenario: 'follower-isolate' });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);

  it('isolates the leader — majority elects new leader, stale leader cannot commit, post-heal converges', async () => {
    progress(TEST, 'test-start', { scenario: 'isolate-leader' });
    // Wait for the cluster to fully quiesce after test 1's heal: all
    // three nodes must agree on the same leader. Without this, test 2's
    // initial PutItem can hit a follower mid-reconciliation and 503.
    const quiesceDeadline = Date.now() + 30_000;
    let oldLeaderId = '';
    let oldLeaderTerm = 0;
    let leaderPort = 0;
    while (Date.now() < quiesceDeadline) {
      const statuses: ClusterStatus[] = [];
      for (const port of PORTS) {
        try { statuses.push(await getStatus(port)); } catch { /* skip */ }
      }
      if (statuses.length === NODE_COUNT) {
        const leaders = new Set(statuses.map(s => s.leader));
        const roles = statuses.map(s => s.role);
        const leaderObs = statuses.find(s => s.role === 'leader');
        if (leaders.size === 1 && !leaders.has(null) && roles.filter(r => r === 'leader').length === 1 && leaderObs) {
          oldLeaderId = leaderObs.nodeId;
          oldLeaderTerm = leaderObs.term;
          leaderPort = PORTS[CONTAINERS.indexOf(oldLeaderId)];
          break;
        }
      }
      await new Promise(r => setTimeout(r, 500));
    }
    expect(oldLeaderId).not.toBe('');
    console.log(`Initial leader (quiesced): ${oldLeaderId} (port ${leaderPort}, term ${oldLeaderTerm})`);

    // Phase 1 — baseline writes (200 items).
    const phase1Keys: string[] = [];
    for (let i = 0; i < 200; i++) {
      const key = `l-p1-${i}`;
      const res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
        TableName: 'partition',
        Item: { pk: { S: key }, phase: { S: 'leader-p1' }, i: { N: String(i) } },
      });
      expect(res.status).toBe(200);
      phase1Keys.push(key);
    }
    progress(TEST, 'writes-acknowledged', { phase: 1, count: phase1Keys.length });
    console.log(`Phase 1: ${phase1Keys.length} writes acked.`);

    // Isolate the leader.
    console.log(`Isolating leader ${oldLeaderId}`);
    progress(TEST, 'network-blocked', { nodeId: oldLeaderId, role: 'leader' });
    const electionStart = Date.now();
    execSync(`docker network disconnect ${clusterNetwork} ${oldLeaderId}`, { stdio: 'inherit' });

    // Find the new MAJORITY-side leader. The isolated old leader's
    // published port is still reachable from host but the OTHER two nodes
    // (now majority) need to elect among themselves. Exclude the isolated
    // port from the search so a stale self-reported "leader" claim from
    // the partitioned old leader can't be mistaken for the new one.
    const oldLeaderIdx = CONTAINERS.indexOf(oldLeaderId);
    const oldLeaderPortHost = PORTS[oldLeaderIdx];
    const majoritySearchPorts = PORTS.filter(p => p !== oldLeaderPortHost);
    const electionDeadline = Date.now() + 30_000;
    let newLeaderPort: number | null = null;
    let newLeaderId: string | null = null;
    let newLeaderTerm: number | null = null;
    let stableCount = 0;
    while (Date.now() < electionDeadline && stableCount < 3) {
      let observed: { port: number; id: string; term: number } | null = null;
      for (const port of majoritySearchPorts) {
        try {
          const s = await getStatus(port);
          if (s.role === 'leader' && s.nodeId !== oldLeaderId && s.term > oldLeaderTerm) {
            observed = { port, id: s.nodeId, term: s.term };
            break;
          }
        } catch { /* container may be in transition */ }
      }
      if (observed && observed.id === newLeaderId) {
        stableCount++;
      } else if (observed) {
        newLeaderPort = observed.port;
        newLeaderId = observed.id;
        newLeaderTerm = observed.term;
        stableCount = 1;
      } else {
        stableCount = 0;
      }
      await new Promise(r => setTimeout(r, 300));
    }
    const electionMs = Date.now() - electionStart;
    progress(TEST, 'leader-elected', { nodeId: newLeaderId, port: newLeaderPort, term: newLeaderTerm, electionMs });
    console.log(`New majority leader: ${newLeaderId} (port ${newLeaderPort}, term ${newLeaderTerm}) elected+stable in ${electionMs}ms`);
    expect(newLeaderPort).not.toBeNull();
    expect(newLeaderId).not.toBe(oldLeaderId);

    // Wait for the surviving follower's heartbeat state to catch up so it
    // stops returning stale NotLeaderException hints pointing to the
    // isolated old leader. Probe until at least one other reachable node
    // agrees `newLeaderId` is the leader.
    const heartbeatDeadline = Date.now() + 10_000;
    let followerAgrees = false;
    while (Date.now() < heartbeatDeadline) {
      for (const port of PORTS) {
        if (port === newLeaderPort) continue;
        try {
          const s = await getStatus(port);
          if (s.leader === newLeaderId) { followerAgrees = true; break; }
        } catch { /* unreachable */ }
      }
      if (followerAgrees) break;
      await new Promise(r => setTimeout(r, 200));
    }
    console.log(`Surviving follower agrees on new leader: ${followerAgrees}`);

    // Phase 2 — write 300 more via the new leader. Exclude the isolated
    // old leader's port from redirect targets.
    const excludeOldLeader = new Set<number>([oldLeaderPortHost]);
    const phase2Keys: string[] = [];
    for (let i = 0; i < 300; i++) {
      const key = `l-p2-${i}`;
      const res = await writeWithLeaderRedirect(newLeaderPort!, 'PutItem', {
        TableName: 'partition',
        Item: { pk: { S: key }, phase: { S: 'leader-p2' }, i: { N: String(i) } },
      }, 30, excludeOldLeader);
      expect(res.status).toBe(200);
      phase2Keys.push(key);
    }
    progress(TEST, 'writes-acknowledged', { phase: 2, count: phase2Keys.length });
    console.log(`Phase 2 (after re-election): ${phase2Keys.length} writes acked.`);

    // Try writes against the isolated old leader. Whatever it does, none
    // of these writes should survive heal (no quorum was ever achieved).
    const isolatedWriteResults: { key: string; result: IsolatedAttempt }[] = [];
    for (let i = 0; i < 5; i++) {
      const key = `l-ghost-${i}`;
      const r = await tryIsolatedWrite(oldLeaderPortHost, key, 'partition');
      isolatedWriteResults.push({ key, result: r });
    }
    console.log('Isolated old-leader writes:', JSON.stringify(isolatedWriteResults));
    const isolatedAcked = isolatedWriteResults.filter(r => r.result.status === 200).map(r => r.key);

    // Heal.
    progress(TEST, 'recover', { nodeId: oldLeaderId });
    console.log(`Healing: reconnecting ${oldLeaderId}`);
    execSync(`docker network connect ${clusterNetwork} ${oldLeaderId}`, { stdio: 'inherit' });

    // Wait for convergence — old leader must step down to follower and
    // adopt the new leader's term.
    const cancelHealHb = startHeartbeat(TEST, `waiting for old leader ${oldLeaderId} to converge after heal`);
    const catchupStart = Date.now();
    const catchupDeadline = catchupStart + 60_000;
    let converged = false;
    let lastOldLeaderStatus: ClusterStatus | null = null;
    let lastNewLeaderStatus: ClusterStatus | null = null;
    while (Date.now() < catchupDeadline) {
      try {
        lastOldLeaderStatus = await getStatus(oldLeaderPortHost);
        lastNewLeaderStatus = await getStatus(newLeaderPort!);
        if (
          lastOldLeaderStatus.term >= lastNewLeaderStatus.term &&
          lastOldLeaderStatus.role !== 'candidate' &&
          lastOldLeaderStatus.leader !== null
        ) {
          converged = true;
          break;
        }
      } catch { /* old leader may be in transition */ }
      await new Promise(r => setTimeout(r, 500));
    }
    const catchupMs = Date.now() - catchupStart;
    cancelHealHb();
    console.log(`Catchup (term): converged=${converged} in ${catchupMs}ms. oldLeader=${JSON.stringify(lastOldLeaderStatus)} newLeader=${JSON.stringify(lastNewLeaderStatus)}`);
    expect(converged).toBe(true);

    // Poll a sentinel key until the rejoined old leader has it — proves
    // the AppendEntries pipeline drained the phase-2 backlog.
    const sentinelKey = phase2Keys[phase2Keys.length - 1];
    const dataConvergeDeadline = Date.now() + 30_000;
    let sentinelArrived = false;
    while (Date.now() < dataConvergeDeadline) {
      const gi = await getItemRetry(oldLeaderPortHost, sentinelKey, 'partition');
      if (gi && gi.status === 200 && gi.data?.Item) { sentinelArrived = true; break; }
      await new Promise(r => setTimeout(r, 300));
    }
    console.log(`Data convergence sentinel ${sentinelKey} arrived on rejoined old leader: ${sentinelArrived}`);
    expect(sentinelArrived).toBe(true);

    progress(TEST, 'verify-durability', { scenario: 'leader-isolate', converged, sentinelArrived, catchupMs });
    // Assertion A — phase1 + phase2 writes visible on ALL nodes.
    let perNodeMissing: Record<string, number> = {};
    for (const port of PORTS) {
      let missing = 0;
      for (const k of [...phase1Keys, ...phase2Keys]) {
        const gi = await getItemRetry(port, k, 'partition');
        if (!gi || gi.status !== 200 || !gi.data?.Item) missing++;
      }
      perNodeMissing[`port-${port}`] = missing;
    }
    console.log('Per-node missing keys post-heal:', perNodeMissing);
    for (const port of PORTS) {
      if (perNodeMissing[`port-${port}`] > 0) {
        console.error(`CRITICAL: data loss on port ${port}: ${perNodeMissing[`port-${port}`]} writes missing.`);
      }
      expect(perNodeMissing[`port-${port}`]).toBe(0);
    }

    // Assertion B — any "ghost" writes the isolated leader acked must NOT
    // be present anywhere in the cluster. They were never committed by quorum.
    let ghostsFound = 0;
    for (const key of isolatedAcked) {
      for (const port of PORTS) {
        const gi = await getItemRetry(port, key, 'partition');
        if (gi && gi.status === 200 && gi.data?.Item) {
          console.error(`CRITICAL: ghost write ${key} present on port ${port} after heal — split-brain.`);
          ghostsFound++;
        }
      }
    }
    if (isolatedAcked.length > 0) {
      console.warn(`Note: isolated old-leader returned 200 for ${isolatedAcked.length} writes during partition (it had no quorum). Ghosts surviving heal: ${ghostsFound}.`);
    }
    expect(ghostsFound).toBe(0);
    progress(TEST, 'done', { scenario: 'leader-isolate', ghostsFound });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);
});
