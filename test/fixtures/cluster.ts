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
      - "${hostPort}:8000"
    environment:
      PORT: "8000"
      HOST: "0.0.0.0"
      NODE_ID: "${name}"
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
