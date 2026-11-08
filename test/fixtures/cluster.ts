/**
 * Reusable cluster fixture for N-node Raft stress tests.
 *
 * Provides:
 *   - createComposeYaml(cfg)  — generate a docker-compose YAML for N nodes.
 *   - up / down               — lifecycle helpers.
 *   - getStatus               — GET /cluster/status.
 *   - findLeaderPort          — probe every port until exactly one is leader.
 *   - killNode                — docker kill <projectName>-ddb-<i>.
 *   - blockNetwork            — docker network disconnect to simulate partition.
 *   - unblockNetwork          — docker network connect to heal partition.
 *   - findClusterNetwork      — resolve the compose-prefixed network name.
 *
 * ─── Structured Progress / Heartbeat Contract ───────────────────────────────
 *
 * Two helpers emit structured JSONL lines so a long Docker stress run can be
 * monitored in real time without waiting for vitest to finish:
 *
 *   progress(test, phase, data?)
 *     Appends one JSON line to BOTH:
 *       • process.stdout   (vitest console captures it)
 *       • /tmp/mns-stress-status.jsonl  (append-only; safe across parallel suites)
 *     Line shape: {"t":<ms>,"test":"<name>","phase":"<phase>","elapsedMs":<ms>,...data}
 *     elapsedMs is relative to the first progress() call for that test name.
 *
 *     To tail in real time:
 *       tail -F /tmp/mns-stress-status.jsonl | jq -c
 *
 *   startHeartbeat(test, reason, intervalMs?)
 *     Emits progress(test, 'heartbeat', {reason}) every intervalMs (default 15 000 ms).
 *     Returns a cancel function — call it when the wait is over.
 *     Use inside long waits (>30 s) so an observer sees "still alive" ticks.
 *
 * A per-test summary is written to /tmp/mns-stress-summary.json when each test
 * file exits (via afterAll or process 'exit'). Format:
 *   { "<testName>": { phases: [...], outcome: "pass"|"fail"|"incomplete", totalMs: N } }
 * The write is best-effort — failure does not fail the test.
 * ────────────────────────────────────────────────────────────────────────────
 */
import { execSync } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import http from 'http';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface ClusterConfig {
  nodeCount: number;
  /** Host port assigned to node 0; node i gets basePort+i. Default 8000. */
  basePort?: number;
  /** Raft port inside every container (constant). Default 9000. */
  raftPort?: number;
  /** docker-compose project name prefix. Default 'mns'. */
  clusterPrefix?: string;
  /** Docker image to use. Default managed-nosql-store:stress-test. */
  image?: string;
}

export interface ClusterStatus {
  nodeId: string;
  role: 'leader' | 'follower' | 'candidate';
  leader: string | null;
  term: number;
}

// ---------------------------------------------------------------------------
// Progress / heartbeat helpers
// ---------------------------------------------------------------------------

/** Path of the live-tail status file. One JSONL line per phase event. */
const STATUS_FILE = '/tmp/mns-stress-status.jsonl';

/** Path of the per-test outcome summary. Written on process exit or afterAll. */
const SUMMARY_FILE = '/tmp/mns-stress-summary.json';

// Track the first progress() timestamp per test so elapsedMs is relative.
const _testStartTimes = new Map<string, number>();

// Accumulate recorded phases in memory for the summary writer.
interface PhaseRecord {
  phase: string;
  t: number;
  elapsedMs: number;
  data?: Record<string, unknown>;
}
const _testPhases = new Map<string, PhaseRecord[]>();
const _testOutcomes = new Map<string, 'pass' | 'fail' | 'incomplete'>();

/**
 * Emit a structured progress event for a running test.
 *
 * Writes sync (fs.appendFileSync) — tiny, sub-millisecond cost even on slow
 * disks. Callers should NOT call this in tight inner loops.
 */
export function progress(
  test: string,
  phase: string,
  data?: Record<string, unknown>,
): void {
  const now = Date.now();
  if (!_testStartTimes.has(test)) {
    _testStartTimes.set(test, now);
  }
  const elapsedMs = now - _testStartTimes.get(test)!;

  const record: PhaseRecord = { phase, t: now, elapsedMs, ...(data ? { data } : {}) };
  const phases = _testPhases.get(test) ?? [];
  phases.push(record);
  _testPhases.set(test, phases);
  _testOutcomes.set(test, 'incomplete'); // upgraded to pass/fail by markOutcome

  const line = JSON.stringify({ t: now, test, phase, elapsedMs, ...data });

  // Write to stdout so vitest captures it alongside test output.
  process.stdout.write(line + '\n');

  // Append to the live-tail file; ignore errors (e.g. /tmp not writable in CI).
  try {
    fs.appendFileSync(STATUS_FILE, line + '\n');
  } catch { /* best-effort */ }
}

/**
 * Start an interval heartbeat for a long-running wait.
 * Returns a cancel function — call it when the wait completes.
 *
 * @param test       — test name (same string passed to progress())
 * @param reason     — human-readable description of what we're waiting for
 * @param intervalMs — how often to emit; default 15 000 ms
 */
export function startHeartbeat(
  test: string,
  reason: string,
  intervalMs = 15_000,
): () => void {
  const id = setInterval(() => {
    progress(test, 'heartbeat', { reason });
  }, intervalMs);
  return () => clearInterval(id);
}

/**
 * Mark a test as passed or failed in the in-memory outcome map.
 * Called from afterAll hooks in each stress test file.
 */
export function markOutcome(test: string, outcome: 'pass' | 'fail'): void {
  _testOutcomes.set(test, outcome);
}

/**
 * Write /tmp/mns-stress-summary.json (merge-style, best-effort).
 * Call from afterAll or register once via process.on('exit').
 */
export function writeSummary(): void {
  try {
    let existing: Record<string, unknown> = {};
    try {
      existing = JSON.parse(fs.readFileSync(SUMMARY_FILE, 'utf8'));
    } catch { /* file missing or corrupt — start fresh */ }

    for (const [testName, phases] of _testPhases) {
      const outcome = _testOutcomes.get(testName) ?? 'incomplete';
      const totalMs = phases.length > 0
        ? phases[phases.length - 1].elapsedMs
        : 0;
      existing[testName] = { phases, outcome, totalMs };
    }

    fs.writeFileSync(SUMMARY_FILE, JSON.stringify(existing, null, 2));
  } catch { /* best-effort */ }
}

// Register a low-priority exit hook so the summary is written even if the
// test author forgets to call writeSummary() from afterAll.
process.on('exit', writeSummary);

// ---------------------------------------------------------------------------
// Helpers to derive port/name lists from a config
// ---------------------------------------------------------------------------

export function nodeNames(nodeCount: number): string[] {
  return Array.from({ length: nodeCount }, (_, i) => `ddb-${i}`);
}

export function nodePorts(nodeCount: number, basePort = 8000): number[] {
  return Array.from({ length: nodeCount }, (_, i) => basePort + i);
}

export function containerNames(nodeCount: number, prefix: string): string[] {
  return nodeNames(nodeCount).map(n => `${prefix}-${n}`);
}

// ---------------------------------------------------------------------------
// YAML generation
// ---------------------------------------------------------------------------

/**
 * Generate a docker-compose YAML that mirrors the structure of
 * docker-compose-cluster.example.yml exactly — same image, healthcheck,
 * volume mounts — just repeated N times.
 */
export function createComposeYaml(cfg: ClusterConfig): string {
  const nodeCount = cfg.nodeCount;
  const basePort = cfg.basePort ?? 8000;
  const raftPort = cfg.raftPort ?? 9000;
  const image = cfg.image ?? '${MNS_IMAGE:-ghcr.io/connorhoehn/managed-nosql-store:latest}';

  const names = nodeNames(nodeCount);
  const clusterNodes = names.join(',');
  const clusterSeeds = names.map(n => `${n}:${raftPort}`).join(',');

  const serviceBlocks = names.map((name, i) => {
    const hostPort = basePort + i;
    return `  ${name}:
    image: ${image}
    container_name: ${name}
    hostname: ${name}
    ports:
      - "127.0.0.1:${hostPort}:8000"
    environment:
      PORT: "8000"
      HOST: "0.0.0.0"
      NODE_ID: "${name}"
      MNS_ADMIN_TOKEN: "\${MNS_ADMIN_TOKEN:-stress-test-admin-token}"
      INSECURE_DEV_MODE: "true"
      NODE_ENV: "development"
      ANNOUNCE_ADDRESS: "${name}"
      CLUSTER_NODES: "${clusterNodes}"
      CLUSTER_PORT: "${raftPort}"
      CLUSTER_SEEDS: "${clusterSeeds}"
      DATA_DIR: "/var/lib/ddb/raft"
    volumes:
      - ${name}-data:/var/lib/ddb
    networks:
      - ddb-cluster
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://localhost:8000/cluster/status || exit 1"]
      interval: 5s
      timeout: 3s
      retries: 10`;
  });

  const volumeBlock = names.map(n => `  ${n}-data:`).join('\n');

  return `services:
${serviceBlocks.join('\n\n')}

volumes:
${volumeBlock}

networks:
  ddb-cluster:
    driver: bridge
`;
}

// ---------------------------------------------------------------------------
// Lifecycle helpers
// ---------------------------------------------------------------------------

/** Write yaml to a tmp file and run `docker compose -p <project> -f <file> up -d`. */
export async function up(yaml: string, projectName: string, image?: string): Promise<void> {
  const file = path.join(os.tmpdir(), `docker-compose-${projectName}.yml`);
  fs.writeFileSync(file, yaml);
  const env: NodeJS.ProcessEnv = { ...process.env };
  if (image) env['MNS_IMAGE'] = image;
  execSync(`docker compose -p ${projectName} -f ${file} up -d`, {
    env,
    stdio: 'inherit',
  });
}

/** Run `docker compose -p <project> -f <file> down -v`. */
export async function down(projectName: string): Promise<void> {
  const file = path.join(os.tmpdir(), `docker-compose-${projectName}.yml`);
  execSync(`docker compose -p ${projectName} -f ${file} down -v`, {
    stdio: 'inherit',
  });
}

// ---------------------------------------------------------------------------
// Status / leader helpers
// ---------------------------------------------------------------------------

export function getStatus(port: number, timeoutMs = 2000): Promise<ClusterStatus> {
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
    req.setTimeout(timeoutMs, () => req.destroy(new Error('status timeout')));
  });
}

export async function findLeaderPort(ports: number[]): Promise<number | null> {
  for (const port of ports) {
    try {
      const s = await getStatus(port);
      if (s.role === 'leader') return port;
    } catch { /* node not up yet */ }
  }
  return null;
}

export async function waitForLeader(ports: number[], timeoutMs: number): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const port = await findLeaderPort(ports);
    if (port !== null) return port;
    await new Promise(r => setTimeout(r, 250));
  }
  throw new Error(`No leader elected within ${timeoutMs}ms`);
}

// ---------------------------------------------------------------------------
// Node management helpers
// ---------------------------------------------------------------------------

/**
 * SIGKILL a node by index. The container name is `<projectName>-ddb-<i>`.
 */
export function killNode(projectName: string, nodeIndex: number): void {
  const container = `${projectName}-ddb-${nodeIndex}`;
  execSync(`docker kill --signal=SIGKILL ${container}`, { stdio: 'inherit' });
}

/**
 * Start (restart) a node by index.
 */
export function startNode(projectName: string, nodeIndex: number): void {
  const container = `${projectName}-ddb-${nodeIndex}`;
  execSync(`docker start ${container}`, { stdio: 'inherit' });
}

/**
 * Resolve the actual Docker network name for a given project/cluster.
 * compose prefixes the network with the project name, e.g. `<project>_ddb-cluster`.
 */
export function findClusterNetwork(projectName?: string): string {
  const out = execSync(`docker network ls --format "{{.Name}}"`, { encoding: 'utf8' });
  const names = out.split('\n').map(s => s.trim()).filter(Boolean);
  const prefix = projectName ? `${projectName}_` : '';
  const match = names.find(n =>
    n === `${prefix}ddb-cluster` ||
    n.endsWith('_ddb-cluster') ||
    n === 'ddb-cluster',
  );
  if (!match) throw new Error(`Could not find ddb-cluster docker network. Found: ${names.join(', ')}`);
  return match;
}

/**
 * Disconnect a container from the cluster network (partition / block).
 * Uses docker network disconnect — portable, no iptables needed.
 */
export function blockNetwork(
  projectName: string,
  nodeIndex: number,
  network?: string,
): void {
  const container = `${projectName}-ddb-${nodeIndex}`;
  const net = network ?? findClusterNetwork(projectName);
  execSync(`docker network disconnect ${net} ${container}`, { stdio: 'inherit' });
}

/**
 * Reconnect a previously disconnected container to the cluster network (heal).
 */
export function unblockNetwork(
  projectName: string,
  nodeIndex: number,
  network?: string,
): void {
  const container = `${projectName}-ddb-${nodeIndex}`;
  const net = network ?? findClusterNetwork(projectName);
  execSync(`docker network connect ${net} ${container}`, { stdio: 'inherit' });
}
