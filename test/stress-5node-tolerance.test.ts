/**
 * 5-node Raft cluster — tolerance=2 stress test.
 *
 * Demonstrates and validates the primary advantage of a 5-node cluster over
 * a 3-node cluster: two simultaneous node failures are tolerated.
 *
 * Assertions:
 *   1. Kill 2 followers simultaneously. Cluster maintains quorum (3 of 5).
 *      Writes still succeed on the leader.
 *   2. The 3 surviving nodes continue to service writes without interruption.
 *   3. Restart the 2 killed nodes. They rejoin via Raft log replication and
 *      pick up all missed writes (sentinel-key convergence).
 *
 * Only runs when CLUSTER_SIZE >= 5 (or CLUSTER_SIZE is unset and default is 5+).
 * Skipped otherwise — skipping the test with a clear message is better than
 * letting an under-sized cluster produce misleading results.
 *
 * Opt-in: STRESS_TEST=1. Requires Docker.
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
  getStatus as fixtureGetStatus,
  findLeaderPort as fixtureFindLeaderPort,
  waitForLeader as fixtureWaitForLeader,
  type ClusterStatus,
  progress,
  startHeartbeat,
  markOutcome,
  writeSummary,
} from './fixtures/cluster';

const TEST = '5node-tolerance';

const STRESS = process.env['STRESS_TEST'] === '1';
const NODE_COUNT = parseInt(process.env['CLUSTER_SIZE'] ?? '5', 10);
// This test is meaningful only when tolerance >= 2, i.e., N >= 5.
const SKIP = !STRESS || NODE_COUNT < 5;

const IMAGE = 'managed-nosql-store:stress-test';
const PROJECT = 'mns-5node-tolerance';
const BASE_PORT = 8200; // distinct range to avoid collision with other stress suites
const PORTS = nodePorts(NODE_COUNT, BASE_PORT);
const SERVICES = nodeNames(NODE_COUNT);
const CONTAINERS = SERVICES.map(s => `${PROJECT}-${s}`);
const COMPOSE_FILE = path.join(os.tmpdir(), `docker-compose-${PROJECT}.yml`);

// Quorum math for an N-node cluster.
const QUORUM = Math.floor(NODE_COUNT / 2) + 1; // majority
const MAX_FAILURES = Math.floor(NODE_COUNT / 2); // nodes we can kill and still hold quorum

function writeComposeFile(): void {
  const yaml = createComposeYaml({
    nodeCount: NODE_COUNT,
    basePort: BASE_PORT,
    image: '${MNS_IMAGE}',
  });
  // Patch container_name to use project prefix (avoids collision with other suites).
  const patched = yaml.replace(/container_name: (ddb-\d+)/g, `container_name: ${PROJECT}-$1`);
  fs.writeFileSync(COMPOSE_FILE, patched);
}

function compose(args: string): string {
  return execSync(`docker compose -p ${PROJECT} -f ${COMPOSE_FILE} ${args}`, {
    env: { ...process.env, MNS_IMAGE: IMAGE },
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'pipe'],
  });
}

async function getStatus(port: number, timeoutMs = 2000): Promise<ClusterStatus> {
  return fixtureGetStatus(port, timeoutMs);
}

async function findLeaderPort(): Promise<number | null> {
  return fixtureFindLeaderPort(PORTS);
}

async function waitForLeader(timeoutMs: number): Promise<number> {
  return fixtureWaitForLeader(PORTS, timeoutMs);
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
      res.on('data', (d: Buffer) => { raw += d; });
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
): Promise<DdbResponse> {
  let port = startPort;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    let res: DdbResponse | undefined;
    try {
      res = await ddbPost(port, target, body, 3000);
    } catch {
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 200));
      continue;
    }
    if (res.status === 200) return res;
    if (res.data?.__type === 'NotLeaderException') {
      const hintedLeaderId = res.data.leader as string | undefined;
      if (hintedLeaderId) {
        const idx = SERVICES.indexOf(hintedLeaderId);
        if (idx >= 0) { port = PORTS[idx]; continue; }
      }
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 200));
      continue;
    }
    if (res.status >= 500) {
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 200));
      continue;
    }
    return res;
  }
  throw new Error(`writeWithLeaderRedirect exhausted ${maxAttempts} attempts`);
}

const TIMEOUT = 240_000;

describe.skipIf(SKIP)(
  `${NODE_COUNT}-node Raft — tolerance=${MAX_FAILURES} simultaneous-failure test`,
  () => {
    beforeAll(async () => {
      progress(TEST, 'setup-start', { nodeCount: NODE_COUNT });
      // Build the image only if missing.
      try {
        execSync(`docker image inspect ${IMAGE}`, { stdio: 'ignore' });
        console.log(`[5node] Image ${IMAGE} already present.`);
      } catch {
        console.log(`[5node] Building ${IMAGE}...`);
        execSync(`docker build -t ${IMAGE} .`, { stdio: 'inherit' });
      }

      writeComposeFile();
      console.log(`[5node] Compose project=${PROJECT} file=${COMPOSE_FILE} ports=${PORTS.join(',')}`);

      try { compose('down -v'); } catch { /* nothing to clean */ }
      console.log('[5node] Bringing up cluster...');
      compose('up -d');
      progress(TEST, 'cluster-up', { nodeCount: NODE_COUNT });
      console.log('[5node] Waiting for leader election...');
      const cancelHb = startHeartbeat(TEST, 'waiting for initial leader election (5-node)');
      const leaderPort = await waitForLeader(90_000);
      cancelHb();
      progress(TEST, 'leader-elected', { leaderPort });
      console.log(`[5node] Initial leader on port ${leaderPort}`);

      // Let the cluster fully stabilize (heartbeats settle, all followers
      // receive at least one AppendEntries round).
      await new Promise(r => setTimeout(r, 5_000));
    }, TIMEOUT);

    afterAll(async () => {
      progress(TEST, 'teardown');
      writeSummary();
      console.log('[5node] Tearing down cluster...');
      try { compose('down -v'); } catch (e) { console.error('teardown error:', e); }
    }, TIMEOUT);

    it(
      `kill ${MAX_FAILURES} followers simultaneously — quorum=${QUORUM} survives, writes succeed`,
      async () => {
        progress(TEST, 'test-start', { maxFailures: MAX_FAILURES, quorum: QUORUM });
        const leaderPort = await waitForLeader(30_000);
        const leaderStatus = await getStatus(leaderPort);
        const leaderId = leaderStatus.nodeId;
        console.log(`[5node] Leader: ${leaderId} (port ${leaderPort}, term ${leaderStatus.term})`);

        // Create table.
        const TABLE = 'tol5node';
        const cr = await writeWithLeaderRedirect(leaderPort, 'CreateTable', {
          TableName: TABLE,
          KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
          AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        });
        expect(cr.status).toBe(200);
        await new Promise(r => setTimeout(r, 1_000)); // let table replicate to all nodes

        // Phase 1 — baseline writes before any kills.
        const PHASE1_COUNT = 100;
        const phase1Keys: string[] = [];
        for (let i = 0; i < PHASE1_COUNT; i++) {
          const key = `pre-${i}`;
          const res = await writeWithLeaderRedirect(leaderPort, 'PutItem', {
            TableName: TABLE,
            Item: { pk: { S: key }, phase: { S: 'pre' }, i: { N: String(i) } },
          });
          expect(res.status).toBe(200);
          phase1Keys.push(key);
        }
        progress(TEST, 'writes-acknowledged', { phase: 1, count: phase1Keys.length });
        console.log(`[5node] Phase 1: ${phase1Keys.length} writes acked.`);

        // Identify MAX_FAILURES followers to kill (never kill the leader).
        const followerIndices: number[] = [];
        for (let i = 0; i < NODE_COUNT && followerIndices.length < MAX_FAILURES; i++) {
          if (SERVICES[i] === leaderId) continue;
          followerIndices.push(i);
        }
        expect(followerIndices.length).toBe(MAX_FAILURES);

        const killedContainers = followerIndices.map(i => CONTAINERS[i]);
        const killedPorts = followerIndices.map(i => PORTS[i]);
        console.log(`[5node] Killing ${MAX_FAILURES} followers simultaneously: ${killedContainers.join(', ')}`);
        progress(TEST, 'sigkill', { nodeIds: killedContainers, count: MAX_FAILURES });

        // Kill them all at once.
        for (const c of killedContainers) {
          execSync(`docker kill --signal=SIGKILL ${c}`, { stdio: 'inherit' });
        }

        // Phase 2 — writes must still succeed on the surviving quorum.
        // The leader is still up + (NODE_COUNT - MAX_FAILURES - 1) other followers
        // are alive = quorum-1 followers still serving. Total surviving = QUORUM.
        const survivorPorts = PORTS.filter(p => !killedPorts.includes(p));
        expect(survivorPorts.length).toBe(QUORUM);

        // Give the leader one heartbeat cycle to confirm quorum is still live.
        await new Promise(r => setTimeout(r, 500));

        const PHASE2_COUNT = 200;
        const phase2Keys: string[] = [];
        let phase2LeaderPort = leaderPort;
        for (let i = 0; i < PHASE2_COUNT; i++) {
          const key = `dur-${i}`;
          const res = await writeWithLeaderRedirect(phase2LeaderPort, 'PutItem', {
            TableName: TABLE,
            Item: { pk: { S: key }, phase: { S: 'during' }, i: { N: String(i) } },
          });
          // Track the port we actually hit in case of leader redirect.
          if (res.status === 200) {
            phase2Keys.push(key);
          } else {
            console.warn(`[5node] Phase 2 write ${key}: status=${res.status}`);
          }
          expect(res.status).toBe(200);
        }
        progress(TEST, 'writes-acknowledged', { phase: 2, count: phase2Keys.length, killedCount: MAX_FAILURES });
        console.log(`[5node] Phase 2 (${MAX_FAILURES} nodes down): ${phase2Keys.length} writes acked on surviving quorum.`);

        // ASSERTION A — all phase2 writes readable on surviving leader.
        const currentLeaderPort = await waitForLeader(15_000);
        let missingOnLeader = 0;
        for (const key of phase2Keys) {
          const gi = await ddbPost(currentLeaderPort, 'GetItem', {
            TableName: TABLE,
            Key: { pk: { S: key } },
          }, 3000);
          if (gi.status !== 200 || !gi.data?.Item) missingOnLeader++;
        }
        if (missingOnLeader > 0) {
          console.error(`[5node] CRITICAL: ${missingOnLeader}/${phase2Keys.length} phase-2 writes missing on leader.`);
        }
        expect(missingOnLeader).toBe(0);

        // --- Restart the killed nodes and verify catchup ---

        progress(TEST, 'recover', { nodeIds: killedContainers });
        console.log(`[5node] Restarting killed nodes: ${killedContainers.join(', ')}`);
        for (const c of killedContainers) {
          let started = false;
          for (let attempt = 0; attempt < 5 && !started; attempt++) {
            try {
              execSync(`docker start ${c}`, { stdio: 'inherit' });
              started = true;
            } catch {
              await new Promise(r => setTimeout(r, 1000));
            }
          }
          if (!started) throw new Error(`docker start failed for ${c}`);
        }

        // Wait for each killed node to rejoin (leader becomes known).
        const REJOIN_TIMEOUT_MS = 90_000;
        for (let fi = 0; fi < followerIndices.length; fi++) {
          const _nodeIdx = followerIndices[fi]; // kept for debugging — index into SERVICES/PORTS
          const port = killedPorts[fi];
          const container = killedContainers[fi];
          const deadline = Date.now() + REJOIN_TIMEOUT_MS;
          let rejoined = false;
          let lastErr = '';
          const cancelRejoinHb = startHeartbeat(TEST, `waiting for ${container} to rejoin`);
          while (Date.now() < deadline) {
            try {
              const s = await getStatus(port);
              if (s.leader !== null) { rejoined = true; break; }
            } catch (e) {
              lastErr = e instanceof Error ? e.message : String(e);
            }
            await new Promise(r => setTimeout(r, 500));
          }
          cancelRejoinHb();
          if (!rejoined) {
            console.error(`[5node] ${container} (port ${port}) failed to rejoin. last: ${lastErr}`);
            // Diagnostic: dump survivor states.
            for (const sp of survivorPorts) {
              try {
                const s = await getStatus(sp, 2000);
                console.error(`[5node]   survivor port ${sp}: role=${s.role} term=${s.term} leader=${s.leader}`);
              } catch { /* */ }
            }
            // Dump container logs.
            try {
              const logs = execSync(`docker logs --tail 60 ${container} 2>&1`, { encoding: 'utf8' });
              console.error(`[5node] ${container} log tail:\n${logs}`);
            } catch { /* */ }
          }
          expect(rejoined, `${container} failed to rejoin in ${REJOIN_TIMEOUT_MS}ms`).toBe(true);
          progress(TEST, 'leader-elected', { nodeId: container, rejoined: true });
          console.log(`[5node] ${container} rejoined.`);
        }

        // Write a sentinel through the leader, then poll each rejoined node
        // until the sentinel appears. Raft log replication is prefix-ordered:
        // once the sentinel is applied, all prior entries are applied too.
        const sentinelKey = `sentinel-${Date.now()}`;
        const sentinelVal = `sv-${Date.now()}`;
        const sentinelLeader = await waitForLeader(15_000);
        const sw = await writeWithLeaderRedirect(sentinelLeader, 'PutItem', {
          TableName: TABLE,
          Item: { pk: { S: sentinelKey }, value: { S: sentinelVal } },
        });
        expect(sw.status, `sentinel write failed: ${JSON.stringify(sw)}`).toBe(200);

        for (let fi = 0; fi < followerIndices.length; fi++) {
          const port = killedPorts[fi];
          const container = killedContainers[fi];
          const SENTINEL_MS = 90_000;
          const sentinelDeadline = Date.now() + SENTINEL_MS;
          let sentinelArrived = false;
          const cancelSentinelHb = startHeartbeat(TEST, `waiting for sentinel to arrive on ${container}`);
          while (Date.now() < sentinelDeadline) {
            try {
              const gi = await ddbPost(port, 'GetItem', {
                TableName: TABLE,
                Key: { pk: { S: sentinelKey } },
              }, 2000);
              if (gi.status === 200 && gi.data?.Item?.value?.S === sentinelVal) {
                sentinelArrived = true;
                break;
              }
            } catch { /* transient */ }
            await new Promise(r => setTimeout(r, 300));
          }
          cancelSentinelHb();
          console.log(`[5node] Sentinel arrived on ${container}: ${sentinelArrived}`);
          if (!sentinelArrived) {
            try {
              const logs = execSync(`docker logs --tail 80 ${container} 2>&1`, { encoding: 'utf8' });
              console.error(`[5node] ${container} log tail:\n${logs}`);
            } catch { /* */ }
          }
          expect(
            sentinelArrived,
            `sentinel never reached rejoined node ${container} — replication stalled`,
          ).toBe(true);
        }

        // ASSERTION B — every phase-2 (during-downtime) write is present on
        // each rejoined node now that sentinel has confirmed catchup.
        for (let fi = 0; fi < followerIndices.length; fi++) {
          const port = killedPorts[fi];
          const container = killedContainers[fi];
          let missing = 0;
          for (const key of phase2Keys) {
            const gi = await ddbPost(port, 'GetItem', {
              TableName: TABLE,
              Key: { pk: { S: key } },
            }, 2000).catch(() => ({ status: -1, data: {} }));
            if (gi.status !== 200 || !gi.data?.Item) missing++;
          }
          if (missing > 0) {
            console.error(`[5node] CRITICAL: ${missing}/${phase2Keys.length} phase-2 writes missing on rejoined ${container}`);
          }
          expect(
            missing,
            `rejoined ${container} missing ${missing}/${phase2Keys.length} phase-2 writes`,
          ).toBe(0);
        }

        progress(TEST, 'verify-durability', { maxFailures: MAX_FAILURES, phase2Count: phase2Keys.length });
        console.log(`[5node] All ${MAX_FAILURES} killed nodes rejoined and caught up. Cluster tolerance=${MAX_FAILURES} validated.`);
        progress(TEST, 'done', { maxFailures: MAX_FAILURES });
        markOutcome(TEST, 'pass');
      },
      TIMEOUT,
    );
  },
);
