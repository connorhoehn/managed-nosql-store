/**
 * SIGKILL leader stress test — closest validation of the fsync fixes in
 * distributed-core v0.18.1 (term/votedFor + snapshot fsync).
 *
 * Unlike `docker stop` (which sends SIGTERM and triggers the graceful
 * drain), `docker kill --signal=SIGKILL` removes the leader process
 * immediately, bypassing every shutdown hook. Anything that wasn't
 * fsynced AT THE TIME each write was acked is gone.
 *
 * Assertions:
 *   - A new leader is elected within 10s.
 *   - Every locally-acked write is readable from a survivor with the
 *     correct value.
 *   - The two survivor containers stay up (compose ps reports them
 *     running, no exits).
 *   - Survivor logs contain no unhandledRejection / uncaughtException
 *     lines referencing ECONNREFUSED / ECONNRESET — the process guard
 *     in main.ts is supposed to absorb peer-disconnect noise.
 *
 * Variant: restart the killed node and verify its state catches up to
 * the survivors (sampled).
 *
 * Opt-in via STRESS_TEST=1. Skipped otherwise — full Docker lifecycle.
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
  getStatus as fixtureGetStatus,
  findLeaderPort as fixtureFindLeaderPort,
  waitForLeader as fixtureWaitForLeader,
  progress,
  startHeartbeat,
  markOutcome,
  writeSummary,
} from './fixtures/cluster';

const TEST = 'sigkill-leader';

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
    // Use the static example file for the default 3-node case (no-regress path).
    return execSync(`docker compose -f ${COMPOSE_FILE} ${args}`, {
      env: { ...process.env, MNS_IMAGE: IMAGE },
      encoding: 'utf8',
      stdio: ['inherit', 'pipe', 'pipe'],
    });
  }
  // For non-default sizes, use a generated compose file written to tmp.
  const yaml = createComposeYaml({ nodeCount: NODE_COUNT, image: IMAGE });
  const tmpFile = os.tmpdir() + `/docker-compose-sigkill-n${NODE_COUNT}.yml`;
  fs.writeFileSync(tmpFile, yaml);
  return execSync(`docker compose -f ${tmpFile} ${args}`, {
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
): Promise<DdbResponse> {
  let port = startPort;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    let res: DdbResponse | undefined;
    try {
      res = await ddbPost(port, target, body, 2000);
    } catch {
      const probed = await findLeaderPort();
      if (probed !== null) { port = probed; continue; }
      await new Promise(r => setTimeout(r, 150));
      continue;
    }
    if (res.status === 200) return res;
    if (res.data?.__type === 'NotLeaderException') {
      const hintedLeaderId = res.data.leader as string | undefined;
      if (hintedLeaderId) {
        const idx = CONTAINERS.indexOf(hintedLeaderId);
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

const TIMEOUT = 180000;

// Module-scoped state shared between the SIGKILL test and the rejoin
// variant (variant runs second and needs to know which keys to sample,
// and which node was killed).
const ackedWrites = new Map<string, string>(); // key → value-token
let killedContainer: string | null = null;
let killTimestamp = 0;
let newLeaderElectedAt = 0;

describe.skipIf(!STRESS)('SIGKILL leader — fsync / drain bypass stress', () => {
  beforeAll(async () => {
    progress(TEST, 'setup-start');
    console.log('[sigkill] Building image (cached if unchanged)...');
    try {
      execSync(`docker image inspect ${IMAGE}`, { stdio: 'ignore' });
      console.log(`[sigkill] Image ${IMAGE} already present.`);
    } catch {
      execSync(`docker build -t ${IMAGE} .`, { stdio: 'inherit' });
    }
    try { compose('down -v'); } catch { /* nothing to clean */ }
    console.log('[sigkill] Bringing up cluster...');
    compose('up -d');
    progress(TEST, 'cluster-up');
    console.log('[sigkill] Waiting for leader election...');
    const cancelHb = startHeartbeat(TEST, 'waiting for initial leader election');
    const leaderPort = await waitForLeader(60_000);
    cancelHb();
    progress(TEST, 'leader-elected', { leaderPort });
    console.log(`[sigkill] Initial leader on port ${leaderPort}`);
  }, TIMEOUT);

  afterAll(async () => {
    progress(TEST, 'teardown');
    writeSummary();
    console.log('[sigkill] Tearing down cluster...');
    try { compose('down -v'); } catch (e) { console.error('teardown error:', e); }
  }, TIMEOUT);

  it('SIGKILL leader mid-load — acked writes survive, survivors stay up', async () => {
    progress(TEST, 'test-start', { test: 'sigkill-mid-load' });
    const leaderPort = await waitForLeader(30_000);

    // Create the table on the current leader.
    const cr = await writeWithLeaderRedirect(leaderPort, 'CreateTable', {
      TableName: 'sigkill',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
    });
    expect(cr.status).toBe(200);
    progress(TEST, 'table-created', { table: 'sigkill' });
    // Let CreateTable replicate.
    await new Promise(r => setTimeout(r, 1000));

    const DURATION_MS = 30_000;
    // 8 workers is what the task asked for. The point of this test is
    // to be aggressive — if the cluster can't survive 8 concurrent
    // writers + a SIGKILL, that's the finding.
    const CONCURRENCY = 8;
    const KILL_AT_MS = 5_000;
    // Tiny inter-write pause keeps the HTTP listener responsive enough
    // for the /cluster/status endpoint to answer the killer + the
    // post-failover readback. Without it, /cluster/status queues
    // behind PutItem and the test can't even observe the cluster.
    const PER_WRITE_PAUSE_MS = 5;
    const start = Date.now();

    let stop = false;
    let killed = false;
    const writerErrors: string[] = [];

    // Shared observation of the current leader, updated whenever any
    // worker resolves a NotLeaderException hint. The killer reads this
    // to pick a kill target — avoids needing to issue /cluster/status
    // calls that queue behind the write load.
    const observedLeaderPort: { value: number } = { value: leaderPort };

    const workers = Array.from({ length: CONCURRENCY }, async (_, wid) => {
      let seq = 0;
      while (!stop && Date.now() - start < DURATION_MS) {
        const key = `key-${wid}-${seq}`;
        const value = `v-${wid}-${seq}-${Date.now()}`;
        // Always use the latest observed leader port so each worker
        // catches failovers eagerly.
        const port = observedLeaderPort.value;
        try {
          const res = await writeWithLeaderRedirect(port, 'PutItem', {
            TableName: 'sigkill',
            Item: {
              pk: { S: key },
              value: { S: value },
              wid: { N: String(wid) },
              seq: { N: String(seq) },
            },
          });
          if (res.status === 200) {
            // Local ack record — the server confirmed durability.
            ackedWrites.set(key, value);
            // The port that returned 200 is (presumed) the leader.
            // Cheap update; no contention since JS is single-threaded.
            observedLeaderPort.value = port;
          } else {
            writerErrors.push(`worker ${wid} key ${key}: status=${res.status} body=${JSON.stringify(res.data).slice(0, 120)}`);
          }
        } catch (e) {
          writerErrors.push(`worker ${wid} key ${key}: ${e instanceof Error ? e.message : String(e)}`);
        }
        seq++;
        if (PER_WRITE_PAUSE_MS > 0) await new Promise(r => setTimeout(r, PER_WRITE_PAUSE_MS));
      }
    });

    // Killer: at t=KILL_AT_MS, identify current leader and SIGKILL it.
    const killer = (async () => {
      while (Date.now() - start < KILL_AT_MS) {
        await new Promise(r => setTimeout(r, 100));
      }
      // First preference: the leader port the workers are currently
      // hitting successfully. Under heavy load /cluster/status calls
      // can queue behind PutItems, so the workers' observation is the
      // most reliable signal.
      let currentLeaderId: string | null = null;
      const observedPort = observedLeaderPort.value;
      const observedIdx = PORTS.indexOf(observedPort);
      if (observedIdx >= 0) currentLeaderId = CONTAINERS[observedIdx];

      // Sanity-check by asking that node what role it thinks it has.
      // If it's no longer leader, fall back to a probe via docker exec
      // (bypasses host port queueing).
      try {
        const s = await getStatus(observedPort, 3000);
        if (s.role !== 'leader') currentLeaderId = null;
      } catch { /* keep currentLeaderId from observedLeaderPort */ }

      if (!currentLeaderId) {
        const findDeadline = Date.now() + 15_000;
        while (Date.now() < findDeadline && !currentLeaderId) {
          for (let i = 0; i < CONTAINERS.length; i++) {
            const port = PORTS[i];
            const id = CONTAINERS[i];
            try {
              const s = await getStatus(port, 5000);
              if (s.role === 'leader') { currentLeaderId = s.nodeId; break; }
            } catch {
              try {
                const raw = execSync(
                  `docker exec ${id} wget -qO- --timeout=3 http://localhost:8000/cluster/status`,
                  { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 6000 }
                );
                const s = JSON.parse(raw) as ClusterStatus;
                if (s.role === 'leader') { currentLeaderId = s.nodeId; break; }
              } catch { /* keep looking */ }
            }
          }
          if (!currentLeaderId) await new Promise(r => setTimeout(r, 250));
        }
      }
      if (!currentLeaderId) {
        console.error('[sigkill] No leader found at kill time!');
        return;
      }
      killedContainer = currentLeaderId;
      console.log(`[sigkill] t=${Date.now() - start}ms — SIGKILL leader ${currentLeaderId}`);
      killTimestamp = Date.now();
      progress(TEST, 'sigkill', { nodeId: currentLeaderId });
      execSync(`docker kill --signal=SIGKILL ${currentLeaderId}`, { stdio: 'inherit' });
      killed = true;

      // Watch for a new leader to be elected (a leader on a different node).
      const electionDeadline = Date.now() + 30_000;
      while (Date.now() < electionDeadline) {
        for (const port of PORTS) {
          try {
            const s = await getStatus(port);
            if (s.role === 'leader' && s.nodeId !== currentLeaderId) {
              newLeaderElectedAt = Date.now();
              const electionMs = newLeaderElectedAt - killTimestamp;
              progress(TEST, 'leader-elected', { nodeId: s.nodeId, port, electionMs });
              console.log(`[sigkill] New leader elected: ${s.nodeId} on port ${port} (took ${electionMs}ms)`);
              return;
            }
          } catch { /* expected for killed node */ }
        }
        await new Promise(r => setTimeout(r, 100));
      }
      console.error('[sigkill] No new leader within 30s of kill!');
    })();

    await Promise.all([...workers, killer]);
    stop = true;

    progress(TEST, 'writes-acknowledged', { count: ackedWrites.size, errors: writerErrors.length });

    expect(killed, 'killer never sent SIGKILL — could not identify a leader to kill').toBe(true);
    expect(killedContainer, 'killedContainer not recorded').not.toBeNull();
    expect(
      newLeaderElectedAt,
      'no new leader elected within 30s of SIGKILL — survivors lost quorum',
    ).toBeGreaterThan(0);

    const electionTimeMs = newLeaderElectedAt - killTimestamp;
    console.log(`[sigkill] Acked writes: ${ackedWrites.size}, writer errors: ${writerErrors.length}, election time: ${electionTimeMs}ms`);
    if (writerErrors.length > 0) console.log('[sigkill] first 3 writer errors:', writerErrors.slice(0, 3));

    // ASSERTION 1: new leader elected within 10s of kill.
    expect(electionTimeMs).toBeLessThan(10_000);

    // Stabilize on the new leader for the read phase. If this fails,
    // capture diagnostic info on the survivors before throwing — the
    // failure itself is a finding worth reporting.
    try {
      const cancelStabilize = startHeartbeat(TEST, 'waiting for post-kill leader to stabilize');
      await waitForLeader(30_000);
      cancelStabilize();
    } catch (e) {
      console.error('[sigkill] Post-kill leader never stabilized!');
      for (const c of CONTAINERS) {
        if (c === killedContainer) continue;
        try {
          const s = await getStatus(PORTS[CONTAINERS.indexOf(c)], 3000);
          console.error(`[sigkill]   ${c}: role=${s.role} term=${s.term} leader=${s.leader}`);
        } catch (err) {
          console.error(`[sigkill]   ${c}: status fetch failed: ${err instanceof Error ? err.message : err}`);
        }
      }
      throw e;
    }
    // Small extra settle for any straggler replications to apply.
    await new Promise(r => setTimeout(r, 2000));

    // Determine which ports correspond to survivors.
    const killedIdx = CONTAINERS.indexOf(killedContainer!);
    const survivorPorts = PORTS.filter((_, i) => i !== killedIdx);

    // ASSERTION 2: every acked write must be readable with the correct
    // value from at least one survivor. Capture raw responses for the
    // first few misses so a debugger can tell whether the table is
    // missing entirely vs the row vs a schema mismatch.
    const missing: string[] = [];
    const valueMismatch: string[] = [];
    const sampleMissResponses: Array<{ key: string; port: number; status: number; data: any }> = [];
    let checked = 0;
    for (const [key, expectedValue] of ackedWrites) {
      checked++;
      let found = false;
      let observed: string | undefined;
      const perPortResponses: Array<{ port: number; status: number; data: any }> = [];
      for (const port of survivorPorts) {
        try {
          const gi = await ddbPost(port, 'GetItem', {
            TableName: 'sigkill',
            Key: { pk: { S: key } },
          }, 3000);
          perPortResponses.push({ port, status: gi.status, data: gi.data });
          if (gi.status === 200 && gi.data?.Item?.value?.S) {
            found = true;
            observed = gi.data.Item.value.S;
            break;
          }
        } catch (e) {
          perPortResponses.push({ port, status: -1, data: String(e) });
        }
      }
      if (!found) {
        missing.push(key);
        if (sampleMissResponses.length < 3) {
          for (const r of perPortResponses) sampleMissResponses.push({ key, ...r });
        }
      } else if (observed !== expectedValue) valueMismatch.push(`${key}: expected=${expectedValue} got=${observed}`);
    }
    if (sampleMissResponses.length > 0) {
      console.log('[sigkill] sample miss responses:', JSON.stringify(sampleMissResponses, null, 2));
      // Also dump cluster status from every survivor — if the table is
      // missing, we want to see the survivors' role/term/leader at the
      // moment of the read-back.
      for (const c of CONTAINERS) {
        if (c === killedContainer) continue;
        const port = PORTS[CONTAINERS.indexOf(c)];
        try {
          const s = await getStatus(port, 3000);
          console.log(`[sigkill]   survivor ${c} status: role=${s.role} term=${s.term} leader=${s.leader}`);
        } catch (e) {
          console.log(`[sigkill]   survivor ${c} status: ERROR ${e instanceof Error ? e.message : e}`);
        }
      }
      // Try ListTables on each survivor — confirms whether the table
      // exists in the survivor's catalog at all.
      for (const c of CONTAINERS) {
        if (c === killedContainer) continue;
        const port = PORTS[CONTAINERS.indexOf(c)];
        try {
          const lt = await ddbPost(port, 'ListTables', {}, 3000);
          console.log(`[sigkill]   survivor ${c} ListTables: status=${lt.status} body=${JSON.stringify(lt.data).slice(0, 200)}`);
        } catch (e) {
          console.log(`[sigkill]   survivor ${c} ListTables: ERROR ${e instanceof Error ? e.message : e}`);
        }
      }
    }
    progress(TEST, 'verify-durability', { checked, missing: missing.length, mismatched: valueMismatch.length });
    console.log(`[sigkill] Read-back: checked=${checked} missing=${missing.length} mismatched=${valueMismatch.length}`);
    if (missing.length > 0) console.log('[sigkill] first 5 missing keys:', missing.slice(0, 5));
    if (valueMismatch.length > 0) console.log('[sigkill] first 5 mismatches:', valueMismatch.slice(0, 5));
    expect(missing).toEqual([]);
    expect(valueMismatch).toEqual([]);

    // ASSERTION 3: survivor containers are still running.
    const psOut = compose('ps');
    console.log('[sigkill] compose ps:\n' + psOut);
    for (const c of CONTAINERS) {
      if (c === killedContainer) continue;
      // We expect each survivor's name to appear on a line that does
      // NOT say "Exited" / "exited".
      const lines = psOut.split('\n').filter(l => l.includes(c));
      expect(lines.length).toBeGreaterThan(0);
      for (const line of lines) {
        const lower = line.toLowerCase();
        expect(lower.includes('exited')).toBe(false);
        expect(lower.includes('dead')).toBe(false);
      }
    }

    // ASSERTION 4: no unhandledRejection / uncaughtException lines in
    // survivor logs referencing ECONNREFUSED / ECONNRESET — main.ts
    // process guard should have absorbed those.
    const badLogPatterns = /(unhandledRejection|uncaughtException).*(ECONNREFUSED|ECONNRESET)/i;
    const survivorIds = CONTAINERS.filter(c => c !== killedContainer);
    const offendingLines: string[] = [];
    for (const id of survivorIds) {
      let logs = '';
      try {
        logs = execSync(`docker logs ${id} 2>&1`, { encoding: 'utf8', maxBuffer: 100 * 1024 * 1024 });
      } catch (e) {
        console.warn(`[sigkill] could not collect logs for ${id}:`, e);
        continue;
      }
      for (const line of logs.split('\n')) {
        if (badLogPatterns.test(line)) offendingLines.push(`${id}: ${line}`);
      }
    }
    if (offendingLines.length > 0) {
      console.log('[sigkill] unhandled-error lines:', offendingLines.slice(0, 10));
    }
    expect(offendingLines).toEqual([]);
    progress(TEST, 'done', { test: 'sigkill-mid-load' });
    markOutcome(TEST, 'pass');
  }, TIMEOUT);

  it('killed node rejoins and catches up to survivor state on sampled keys', async () => {
    // Guard: this test depends on the prior test running and recording
    // killedContainer. If the prior test errored before setting it,
    // skip cleanly rather than producing a confusing failure.
    if (!killedContainer) {
      console.warn('[sigkill] No killedContainer recorded — skipping rejoin variant.');
      return;
    }

    progress(TEST, 'recover', { nodeId: killedContainer });
    console.log(`[sigkill] Restarting killed node ${killedContainer}...`);
    // docker start can race with the daemon's reaping of the killed
    // container's state — retry briefly.
    let started = false;
    let startErr: unknown;
    for (let attempt = 0; attempt < 5 && !started; attempt++) {
      try {
        execSync(`docker start ${killedContainer}`, { stdio: 'inherit' });
        started = true;
      } catch (e) {
        startErr = e;
        await new Promise(r => setTimeout(r, 1000));
      }
    }
    if (!started) throw startErr instanceof Error ? startErr : new Error('docker start failed');

    // Wait for the killed node to be reachable AND for it to know the
    // cluster's current leader (i.e. it has rejoined). Replaying a large
    // Raft log on startup can take a while; 90s gives headroom and avoids
    // flaking on slower disks or larger workloads.
    const REJOIN_DEADLINE_MS = 90_000;
    const rejoinDeadline = Date.now() + REJOIN_DEADLINE_MS;
    const killedIdx = CONTAINERS.indexOf(killedContainer);
    const restartedPort = PORTS[killedIdx];
    let rejoined = false;
    const cancelRejoinHb = startHeartbeat(TEST, `waiting for ${killedContainer} to rejoin`);
    let lastObserved: { reachable: boolean; status?: ClusterStatus; err?: string } = { reachable: false };
    let nextLogAt = Date.now() + 5_000;
    while (Date.now() < rejoinDeadline) {
      try {
        const s = await getStatus(restartedPort);
        lastObserved = { reachable: true, status: s };
        if (s.leader !== null) {
          rejoined = true;
          cancelRejoinHb();
          progress(TEST, 'recover', { nodeId: killedContainer, role: s.role, leader: s.leader, term: s.term });
          console.log(`[sigkill] ${killedContainer} rejoined: role=${s.role} leader=${s.leader} term=${s.term}`);
          break;
        }
      } catch (e) {
        lastObserved = { reachable: false, err: e instanceof Error ? e.message : String(e) };
      }
      if (Date.now() >= nextLogAt) {
        console.log(`[sigkill] still waiting for ${killedContainer} rejoin: ${JSON.stringify(lastObserved)}`);
        nextLogAt = Date.now() + 5_000;
      }
      await new Promise(r => setTimeout(r, 500));
    }
    if (!rejoined) {
      cancelRejoinHb();
      console.error(`[sigkill] ${killedContainer} failed to rejoin in ${REJOIN_DEADLINE_MS}ms. Last: ${JSON.stringify(lastObserved)}`);
      // Survivor view of the rejoined node — distinguishes Raft liveness
      // (survivors think rejoined node is unreachable/lagging) from a
      // network re-attachment issue (survivors don't see it at all).
      for (const c of CONTAINERS) {
        if (c === killedContainer) continue;
        const port = PORTS[CONTAINERS.indexOf(c)];
        try {
          const s = await getStatus(port, 3000);
          console.error(`[sigkill]   survivor ${c}: role=${s.role} term=${s.term} leader=${s.leader}`);
        } catch (e) {
          console.error(`[sigkill]   survivor ${c}: status fetch failed: ${e instanceof Error ? e.message : e}`);
        }
        // SWIM membership view per survivor: shows the actual DEAD/ALIVE
        // state of the restarted peer in this survivor's gossip table.
        try {
          const raw = execSync(
            `curl -sS --max-time 3 http://127.0.0.1:${port}/cluster/members`,
            { encoding: 'utf8' }
          );
          console.error(`[sigkill]   survivor ${c} members: ${raw.trim().slice(0, 600)}`);
        } catch (e) {
          console.error(`[sigkill]   survivor ${c} members fetch failed: ${e instanceof Error ? e.message : e}`);
        }
      }
      // Also dump the rejoined node's own membership view — useful to see
      // if it gossiped any peers in or if it's totally isolated.
      try {
        const raw = execSync(
          `curl -sS --max-time 3 http://127.0.0.1:${restartedPort}/cluster/members`,
          { encoding: 'utf8' }
        );
        console.error(`[sigkill]   rejoined ${killedContainer} members: ${raw.trim().slice(0, 600)}`);
      } catch (e) {
        console.error(`[sigkill]   rejoined ${killedContainer} members fetch failed: ${e instanceof Error ? e.message : e}`);
      }
      // Network attachment check: is the rejoined container on the cluster
      // network? If not, this is a docker / compose problem, not Raft.
      try {
        const nets = execSync(`docker inspect ${killedContainer} --format '{{json .NetworkSettings.Networks}}'`, { encoding: 'utf8' });
        console.error(`[sigkill] ${killedContainer} networks: ${nets.trim()}`);
      } catch (e) { console.error(`[sigkill] docker inspect failed: ${e instanceof Error ? e.message : e}`); }
      // In-cluster reachability check: can the rejoined node actually
      // reach a survivor over the docker network?
      const otherId = CONTAINERS.find(c => c !== killedContainer);
      if (otherId) {
        try {
          const ping = execSync(
            `docker exec ${killedContainer} wget -qO- --timeout=2 http://${otherId}:8000/cluster/status 2>&1 || true`,
            { encoding: 'utf8', timeout: 5000 }
          );
          console.error(`[sigkill] ${killedContainer} → ${otherId} (in-cluster): ${ping.trim().slice(0, 200)}`);
        } catch (e) { console.error(`[sigkill] in-cluster reachability failed: ${e instanceof Error ? e.message : e}`); }
      }
      try {
        const logs = execSync(`docker logs --tail 80 ${killedContainer}`, { encoding: 'utf8' });
        console.error(`[sigkill] tail of ${killedContainer} logs:\n${logs}`);
      } catch { /* container may be gone */ }
      // Survivor logs — useful for diagnosing election thrashing.
      for (const c of CONTAINERS) {
        if (c === killedContainer) continue;
        try {
          const logs = execSync(`docker logs --tail 60 ${c} 2>&1 | tail -40`, { encoding: 'utf8' });
          console.error(`[sigkill] tail of survivor ${c} logs:\n${logs}`);
        } catch { /* */ }
      }
    }
    expect(rejoined).toBe(true);

    const survivorPorts = PORTS.filter((_, i) => i !== killedIdx);

    // Sanity: the table must exist on the rejoined cluster, else the
    // comparison below is vacuous (`undefined === undefined`).
    const lt = await ddbPost(restartedPort, 'ListTables', {}, 3000);
    expect(lt.status).toBe(200);
    expect(lt.data?.TableNames, `rejoined cluster missing 'sigkill' table — list=${JSON.stringify(lt.data)}`)
      .toContain('sigkill');

    // Sample 20 random acked keys; verify the restarted node has them
    // with the same value the survivors had.
    const allKeys = Array.from(ackedWrites.keys());
    const sample: string[] = [];
    for (let i = 0; i < 20 && allKeys.length > 0; i++) {
      const idx = Math.floor(Math.random() * allKeys.length);
      sample.push(allKeys[idx]);
    }

    const readOnce = async (port: number, key: string): Promise<string | undefined> => {
      try {
        const r = await ddbPost(port, 'GetItem', {
          TableName: 'sigkill',
          Key: { pk: { S: key } },
        }, 3000);
        if (r.status === 200) return r.data?.Item?.value?.S;
      } catch { /* transient */ }
      return undefined;
    };

    // Convergence proxy (sentinel pattern, same as partition test): write a
    // fresh key through the current leader, then poll the rejoined node
    // until that key appears. Raft log replication is prefix-ordered, so
    // once the sentinel is applied locally every prior log entry must
    // already be applied too — meaning all sampled keys (written before
    // the sentinel) should be readable single-shot.
    const sentinelKey = `sentinel-${Date.now()}`;
    const sentinelVal = `sv-${Date.now()}`;
    const leaderForSentinel = await findLeaderPort();
    if (leaderForSentinel === null) throw new Error('no leader to write sentinel through');
    const sw = await writeWithLeaderRedirect(leaderForSentinel, 'PutItem', {
      TableName: 'sigkill',
      Item: { pk: { S: sentinelKey }, value: { S: sentinelVal } },
    });
    expect(sw.status, `sentinel write failed: ${JSON.stringify(sw)}`).toBe(200);

    const SENTINEL_DEADLINE_MS = 90_000;
    const sentinelDeadline = Date.now() + SENTINEL_DEADLINE_MS;
    let sentinelArrived = false;
    // Diagnostic: sample cluster state during the wait to distinguish
    // (a) cluster still re-electing (leader churn), (b) cluster stable
    // but replication to rejoined node stalled, (c) rejoined node
    // somehow lost or transitioned again.
    let nextStatusSampleAt = Date.now() + 5_000;
    const stateHistory: Array<{ t: number; nodes: Array<{ id: string; role: string; term: number; leader: string | null }> }> = [];
    while (Date.now() < sentinelDeadline) {
      const v = await readOnce(restartedPort, sentinelKey);
      if (v === sentinelVal) { sentinelArrived = true; break; }
      if (Date.now() >= nextStatusSampleAt) {
        const snapshot = await Promise.all(CONTAINERS.map(async (c, i) => {
          try {
            const s = await getStatus(PORTS[i], 1500);
            return { id: c, role: s.role, term: s.term, leader: s.leader };
          } catch (e) {
            return { id: c, role: 'unreachable', term: -1, leader: null };
          }
        }));
        stateHistory.push({ t: Date.now(), nodes: snapshot });
        console.log(`[sigkill][sentinel-wait+${Math.round((Date.now() - (sentinelDeadline - SENTINEL_DEADLINE_MS)) / 1000)}s] ${snapshot.map(n => `${n.id}=${n.role}/t${n.term}/L:${n.leader}`).join(' ')}`);
        nextStatusSampleAt = Date.now() + 5_000;
      }
      await new Promise(r => setTimeout(r, 300));
    }
    console.log(`[sigkill] Sentinel ${sentinelKey} arrived on ${killedContainer}: ${sentinelArrived}`);
    if (!sentinelArrived) {
      // Dump all survivor + rejoined-node logs — last 100 lines each.
      for (const c of CONTAINERS) {
        try {
          const logs = execSync(`docker logs --tail 100 ${c} 2>&1`, { encoding: 'utf8' });
          console.log(`[sigkill] --- ${c} log tail (last 100 lines) ---\n${logs}\n--- end ${c} ---`);
        } catch (e) {
          console.log(`[sigkill] could not fetch logs for ${c}: ${e instanceof Error ? e.message : e}`);
        }
      }
    }
    expect(sentinelArrived, `sentinel ${sentinelKey} never reached rejoined node — replication catchup stalled`).toBe(true);

    const divergent: string[] = [];
    for (const key of sample) {
      const expectedVal = ackedWrites.get(key);
      const restartedVal = await readOnce(restartedPort, key);

      // Read from a survivor (survivors are known-current; if value is
      // missing there too, that's a real safety issue).
      let survivorVal: string | undefined;
      for (const sport of survivorPorts) {
        const v = await readOnce(sport, key);
        if (v !== undefined) { survivorVal = v; break; }
      }

      // Three forms of divergence to catch:
      //   1. restarted node disagrees with survivor (consistency break).
      //   2. neither has the value (vacuous-passing trap).
      //   3. either disagrees with what the writer believes it acked.
      if (restartedVal !== survivorVal) {
        divergent.push(`${key}: restarted=${restartedVal} survivor=${survivorVal}`);
      } else if (restartedVal === undefined) {
        divergent.push(`${key}: neither restarted nor survivor has the row (acked=${expectedVal})`);
      } else if (restartedVal !== expectedVal) {
        divergent.push(`${key}: agreed value=${restartedVal} but writer acked=${expectedVal}`);
      }
    }

    console.log(`[sigkill] Rejoin sample: ${sample.length} keys, ${divergent.length} divergent`);
    if (divergent.length > 0) console.log('[sigkill] first 5 divergent:', divergent.slice(0, 5));
    expect(divergent).toEqual([]);
    progress(TEST, 'done', { test: 'rejoin-catchup', divergent: divergent.length });
  }, TIMEOUT);
});
