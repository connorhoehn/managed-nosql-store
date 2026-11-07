/**
 * Cluster-mode admin auth (security fix package 18).
 *
 *  - A networked cluster refuses to start without MNS_ADMIN_TOKEN, both
 *    through RaftClusterServer.start() and through the real entry point.
 *  - /replication/inbound answers 401 without the token; the admin routes
 *    (including /backup/prune, previously open) answer 400 AccessDenied.
 *  - The comparison is timing-safe and does not treat padding as a match.
 *  - HttpReplicationTransport sends the token, so peers still get through.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { spawnSync } from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { safeCompare } from '../src/cluster/raft/safeCompare';
import { makeHttpReplicationTransport } from '../src/global-tables/HttpReplicationTransport';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';

const REPO = path.resolve(__dirname, '..');
const TOKEN = 'cluster-admin-secret';

let servers: RaftClusterServer[] = [];
let tmpDirs: string[] = [];

afterEach(async () => {
  for (const s of servers) await s.stop().catch(() => undefined);
  servers = [];
  for (const d of tmpDirs) fs.rmSync(d, { recursive: true, force: true });
  tmpDirs = [];
});

function getPort(s: RaftClusterServer): number {
  const addr = s.httpServer?.address();
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function startSingleNode(adminToken: string): Promise<RaftClusterServer> {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-admin-auth-'));
  tmpDirs.push(dataDir);
  const server = new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    adminToken,
    raft: {
      nodeId: `auth-${path.basename(dataDir)}`,
      peers: [],
      useInMemoryTransport: true,
      dataDir,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  });
  servers.push(server);
  await server.start();
  return server;
}

async function post(port: number, url: string, body: string, auth?: string): Promise<{ status: number; body: any }> {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  if (auth !== undefined) headers['Authorization'] = auth;
  const res = await fetch(`http://127.0.0.1:${port}${url}`, { method: 'POST', headers, body });
  const text = await res.text();
  let parsed: unknown = text;
  try { parsed = JSON.parse(text); } catch { /* not JSON */ }
  return { status: res.status, body: parsed };
}

describe('cluster mode requires MNS_ADMIN_TOKEN', () => {
  it('RaftClusterServer.start() rejects on the TCP transport when no token is configured', async () => {
    const saved = process.env['MNS_ADMIN_TOKEN'];
    delete process.env['MNS_ADMIN_TOKEN'];
    try {
      const server = new RaftClusterServer({
        httpPort: 0,
        httpHost: '127.0.0.1',
        raft: { nodeId: 'no-token', peers: [], dataDir: path.join(os.tmpdir(), 'mns-no-token-never-created') },
      });
      await expect(server.start()).rejects.toThrow(/MNS_ADMIN_TOKEN is required in cluster mode/);
      // It refused before binding anything.
      expect(server.httpServer).toBeFalsy();
    } finally {
      if (saved !== undefined) process.env['MNS_ADMIN_TOKEN'] = saved;
    }
  });

  it('the entry point exits non-zero with a clear error when NODE_ID is set and the token is not', () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-main-no-token-'));
    tmpDirs.push(dataDir);
    const env: NodeJS.ProcessEnv = { ...process.env, NODE_ID: 'main-no-token', CLUSTER_NODES: '', DATA_DIR: dataDir, PORT: '0' };
    delete env['MNS_ADMIN_TOKEN'];
    const run = spawnSync(path.join(REPO, 'node_modules/.bin/tsx'), ['src/main.ts'], {
      cwd: REPO,
      env,
      encoding: 'utf8',
      timeout: 30_000,
    });
    expect(run.error).toBeUndefined();
    expect(run.status).toBe(1);
    expect(run.stderr).toMatch(/Failed to start: .*MNS_ADMIN_TOKEN is required in cluster mode/);
  }, 40_000);
});

describe('admin and replication routes check the token', () => {
  it('/replication/inbound without the token is 401, with a wrong token 401, with the token passes auth', async () => {
    const server = await startSingleNode(TOKEN);
    const port = getPort(server);

    const none = await post(port, '/replication/inbound', '{}');
    expect(none.status).toBe(401);
    expect(none.body.__type).toBe('AccessDeniedException');

    const wrong = await post(port, '/replication/inbound', '{}', 'Bearer not-the-token');
    expect(wrong.status).toBe(401);

    // Correct token reaches the handler (no Global Tables registry here → 404).
    const ok = await post(port, '/replication/inbound', '{}', `Bearer ${TOKEN}`);
    expect(ok.status).toBe(404);
    expect(ok.body.error).toBe('global-tables-not-enabled');
  }, 20_000);

  it('membership, snapshot and prune routes reject a missing token with AccessDeniedException', async () => {
    const server = await startSingleNode(TOKEN);
    const port = getPort(server);
    for (const url of ['/cluster/membership/add', '/backup/snapshot-replicate', '/backup/prune', '/backup/import']) {
      const res = await post(port, url, '{}');
      expect(res.status, url).toBe(400);
      expect(res.body.__type, url).toBe('AccessDeniedException');
    }
    const fetchRes = await fetch(`http://127.0.0.1:${port}/backup/snapshot/some-id`);
    expect(fetchRes.status).toBe(400);
  }, 20_000);
});

describe('safeCompare', () => {
  it('matches only identical strings, including when one is a zero-padded prefix', () => {
    expect(safeCompare('Bearer abc', 'Bearer abc')).toBe(true);
    expect(safeCompare('Bearer abc', 'Bearer abd')).toBe(false);
    expect(safeCompare('Bearer abc', 'Bearer abc\0')).toBe(false);
    expect(safeCompare('Bearer ab', 'Bearer abc')).toBe(false);
    expect(safeCompare('', '')).toBe(false);
  });
});

describe('HttpReplicationTransport sends the shared token', () => {
  it('a standalone server with MNS_ADMIN_TOKEN accepts the transport and rejects a bare POST', async () => {
    const saved = process.env['MNS_ADMIN_TOKEN'];
    process.env['MNS_ADMIN_TOKEN'] = TOKEN;
    const server = new HttpServer(new ItemStore(), { port: 0 });
    await server.start();
    try {
      const addr = server.server.address();
      if (!addr || typeof addr === 'string') throw new Error('no addr');
      const endpoint = `http://127.0.0.1:${addr.port}`;

      const bare = await fetch(`${endpoint}/replication/inbound`, { method: 'POST', body: '{}' });
      expect(bare.status).toBe(401);

      // The transport authenticates; the server then answers 404 (no
      // registry), which the transport surfaces as a non-2xx rejection.
      const send = makeHttpReplicationTransport('peer', endpoint, { timeoutMs: 5_000 });
      await expect(send('peer', {} as never)).rejects.toThrow(/returned 404/);
    } finally {
      await server.stop();
      if (saved === undefined) delete process.env['MNS_ADMIN_TOKEN'];
      else process.env['MNS_ADMIN_TOKEN'] = saved;
    }
  }, 20_000);
});
