/**
 * Integration tests for mns-admin CLI.
 *
 * Spins up an in-memory 3-node RaftClusterServer, then invokes the CLI
 * as a child process (via vite-node or compiled JS) against the leader or follower ports.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { spawn } from 'child_process';
import fs from 'fs';
import path from 'path';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

const TIMEOUT_MS = 30_000;
let testCounter = 7000;

// ─── Cluster helpers ──────────────────────────────────────────────────────────

function createCluster(count = 3, adminToken?: string): RaftClusterServer[] {
  const prefix = `cli-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    ...(adminToken ? { adminToken } : {}),
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-cli-test-${Date.now()}-${prefix}-${nodeId}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

function getPort(s: RaftClusterServer): number {
  const srv = s.httpServer;
  if (!srv) throw new Error('not started');
  const addr = srv.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[], timeoutMs = 10_000): Promise<RaftClusterServer> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await pause(100);
  }
  throw new Error('no leader elected');
}

function pause(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

// ─── CLI invocation helper ────────────────────────────────────────────────────

/**
 * Resolve the CLI runner binary.
 *
 * Prefer vite-node (ships as a vitest dev dependency) so the CLI TypeScript
 * source can be executed directly without a separate build step.  Fall back to
 * node + the pre-built JS if vite-node is absent.
 */
function resolveRunner(): { bin: string; args: string[] } {
  // Walk up from the worktree to find vite-node (may be in parent repo's
  // node_modules when the worktree has a sparse node_modules directory).
  const candidates = [
    path.resolve(__dirname, '../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../../node_modules/.bin/vite-node'),
    path.resolve(__dirname, '../../../../../node_modules/.bin/vite-node'),
  ];
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      return { bin: c, args: [path.resolve(__dirname, '../src/cli/mns-admin.ts')] };
    } catch { /* try next */ }
  }
  // Fallback: run the compiled JS (requires a prior `npm run build`)
  return { bin: process.execPath, args: [path.resolve(__dirname, '../dist/cli/mns-admin.js')] };
}

const { bin: RUNNER_BIN, args: RUNNER_PREFIX_ARGS } = resolveRunner();

interface CliResult {
  exitCode: number;
  stdout: string;
  stderr: string;
}

function runCli(args: string[], env?: NodeJS.ProcessEnv): Promise<CliResult> {
  return new Promise((resolve) => {
    const proc = spawn(RUNNER_BIN, [...RUNNER_PREFIX_ARGS, ...args], {
      env: { ...process.env, ...env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    let stdout = '';
    let stderr = '';
    proc.stdout.on('data', (d: Buffer) => { stdout += d.toString(); });
    proc.stderr.on('data', (d: Buffer) => { stderr += d.toString(); });

    proc.on('close', (code: number | null) => {
      resolve({ exitCode: code ?? 1, stdout, stderr });
    });
  });
}

// ─── Tests ────────────────────────────────────────────────────────────────────

describe('mns-admin CLI', () => {
  let servers: RaftClusterServer[] = [];

  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  // ── Test 1: status against leader shows Role: leader ─────────────────────
  it('status against leader returns Role: leader', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'status']);

    expect(result.exitCode).toBe(0);
    expect(result.stdout).toContain('Role:');
    expect(result.stdout).toContain('leader');
  }, TIMEOUT_MS);

  // ── Test 2: status against follower shows Role: follower ─────────────────
  it('status against follower returns Role: follower', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    await findLeader(servers); // ensure leader elected

    const follower = servers.find(s => !s.getRaftNode().isLeader());
    if (!follower) throw new Error('no follower found');
    const port = getPort(follower);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'status']);

    expect(result.exitCode).toBe(0);
    expect(result.stdout).toContain('Role:');
    expect(result.stdout).toContain('follower');
  }, TIMEOUT_MS);

  // ── Test 3: add-node against leader — success or clean error ─────────────
  it('add-node bogus-id returns success or clean error (no crash)', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'add-node', 'bogus-id-999']);

    // Either succeeds (membership change proposed) or returns a clean error message.
    // It must NOT crash with an unhandled exception (no stack trace on stdout).
    expect(result.stdout).not.toContain('TypeError');
    expect(result.stdout).not.toContain('at Object');

    if (result.exitCode === 0) {
      // Success path: a confirmation line
      expect(result.stdout.length).toBeGreaterThan(0);
    } else {
      // Error path: a clean one-line error on stderr
      expect(result.stderr).toMatch(/error:/i);
    }
  }, TIMEOUT_MS);

  // ── Test 4: backups list on empty cluster returns "No backups." ───────────
  it('backups list on empty cluster returns "No backups."', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'backups', 'list']);

    expect(result.exitCode).toBe(0);
    expect(result.stdout.trim()).toBe('No backups.');
  }, TIMEOUT_MS);

  // ── Test 5: --json flag emits valid JSON ──────────────────────────────────
  it('--json flag on status emits valid JSON', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, '--json', 'status']);

    expect(result.exitCode).toBe(0);

    let parsed: unknown;
    expect(() => { parsed = JSON.parse(result.stdout); }).not.toThrow();
    expect(parsed).toMatchObject({ role: 'leader' });
  }, TIMEOUT_MS);

  // ── Test 6: --json flag on backups list emits valid JSON ──────────────────
  it('--json flag on backups list emits valid JSON', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    const result = await runCli([`--endpoint=http://127.0.0.1:${port}`, '--json', 'backups', 'list']);

    expect(result.exitCode).toBe(0);

    let parsed: unknown;
    expect(() => { parsed = JSON.parse(result.stdout); }).not.toThrow();
    // DynamoDB ListBackups response shape
    expect(parsed).toHaveProperty('BackupSummaries');
  }, TIMEOUT_MS);

  // ── Test 7: connection refused returns clean error message ────────────────
  it('connection refused returns clean error on stderr, exits 1', async () => {
    const result = await runCli(['--endpoint=http://127.0.0.1:1', 'status']);

    expect(result.exitCode).toBe(1);
    expect(result.stderr).toMatch(/error:/i);
    // No stack trace in stderr
    expect(result.stderr).not.toContain('at Object.<anonymous>');
  }, 10_000);

  // ── Test 8: admin-token auth — 401 without token; success with token ──────
  it('add-node without --admin-token exits 1 with auth error; with correct token succeeds', async () => {
    servers = createCluster(3, 'cli-test-token');
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const port = getPort(leader);

    // Without the token: must exit 1 with auth error message.
    const noToken = await runCli([`--endpoint=http://127.0.0.1:${port}`, 'add-node', 'bogus-cli-node']);
    expect(noToken.exitCode).toBe(1);
    expect(noToken.stderr).toMatch(/admin endpoint rejected the token/i);

    // With the correct token: must succeed or return a clean membership error
    // (no auth rejection — addServer may still fail if the node isn't reachable).
    const withToken = await runCli(
      [`--endpoint=http://127.0.0.1:${port}`, `--admin-token=cli-test-token`, 'add-node', 'bogus-cli-node'],
    );
    // If it passes auth, we get either success (0) or a membership/timeout
    // error (1) — but NOT the auth-specific rejection message.
    expect(withToken.stderr).not.toMatch(/admin endpoint rejected the token/i);
  }, TIMEOUT_MS);
});
