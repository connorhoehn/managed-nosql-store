/**
 * The one-flag dev convention: INSECURE_DEV_MODE=true (and NODE_ENV not
 * production) is the only env var that opens a security default, and only
 * src/main.ts reads it.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { spawnSync } from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  insecureDevMode,
  assertDevShortcutAllowed,
  announceInsecureDevMode,
  assertRetiredInsecureClusterUnset,
  isLoopbackHost,
} from '../src/config/insecureDevMode';
import { DistributedRaftNode } from '../src/cluster/raft/DistributedRaftNode';
import { RaftReplicationLayer } from '../src/cluster/RaftIntegration';
import { HttpAntiEntropyServer } from '../src/cluster/antientropy/HttpAntiEntropyServer';
import { ItemStore } from '../src/store/ItemStore';

const REPO = path.resolve(__dirname, '..');

describe('insecureDevMode helper', () => {
  it('needs the flag; NODE_ENV=production vetoes it; an unset NODE_ENV does not (same rule as service-runtime)', () => {
    expect(insecureDevMode({})).toBe(false);
    expect(insecureDevMode({ NODE_ENV: 'development' })).toBe(false);
    expect(insecureDevMode({ INSECURE_DEV_MODE: 'true' })).toBe(true);
    expect(insecureDevMode({ INSECURE_DEV_MODE: 'true', NODE_ENV: 'production' })).toBe(false);
    expect(insecureDevMode({ INSECURE_DEV_MODE: ' TRUE ', NODE_ENV: 'development' })).toBe(true);
    expect(insecureDevMode({ INSECURE_DEV_MODE: '1', NODE_ENV: 'development' })).toBe(false);
  });

  it('assertDevShortcutAllowed throws unless the flag is on', () => {
    expect(() => assertDevShortcutAllowed('X', {})).not.toThrow();
    expect(() => assertDevShortcutAllowed('X', { X: 'false' })).not.toThrow();
    expect(() => assertDevShortcutAllowed('X', { X: 'true', NODE_ENV: 'development' })).toThrow(/requires INSECURE_DEV_MODE=true/);
    expect(() => assertDevShortcutAllowed('X', { X: 'true', INSECURE_DEV_MODE: 'true', NODE_ENV: 'production' })).toThrow(/production/);
    expect(() => assertDevShortcutAllowed('X', { X: 'true', INSECURE_DEV_MODE: 'true' })).not.toThrow();
    expect(() => assertDevShortcutAllowed('X', { X: 'true', INSECURE_DEV_MODE: 'true', NODE_ENV: 'development' })).not.toThrow();
  });

  it('announceInsecureDevMode logs once and only when on', () => {
    const lines: string[] = [];
    expect(announceInsecureDevMode({}, (l) => lines.push(l))).toBe(false);
    const on = { INSECURE_DEV_MODE: 'true', NODE_ENV: 'development' };
    expect(announceInsecureDevMode(on, (l) => lines.push(l))).toBe(true);
    expect(announceInsecureDevMode(on, (l) => lines.push(l))).toBe(true);
    expect(lines.filter((l) => l.includes('INSECURE_DEV_MODE')).length).toBe(1);
  });

  it('isLoopbackHost', () => {
    for (const h of ['127.0.0.1', '127.1.2.3', 'localhost', '::1', '[::1]']) expect(isLoopbackHost(h)).toBe(true);
    for (const h of ['0.0.0.0', '::', '10.0.0.5', 'example.com']) expect(isLoopbackHost(h)).toBe(false);
  });
});

describe('MNS_INSECURE_CLUSTER is retired', () => {
  const tmpDirs: string[] = [];
  afterEach(() => {
    for (const d of tmpDirs.splice(0)) fs.rmSync(d, { recursive: true, force: true });
  });

  it('assertRetiredInsecureClusterUnset refuses any set value and points at INSECURE_DEV_MODE', () => {
    expect(() => assertRetiredInsecureClusterUnset({})).not.toThrow();
    expect(() => assertRetiredInsecureClusterUnset({ MNS_INSECURE_CLUSTER: '' })).not.toThrow();
    for (const v of ['true', '1', 'false']) {
      expect(() => assertRetiredInsecureClusterUnset({ MNS_INSECURE_CLUSTER: v })).toThrow(/INSECURE_DEV_MODE=true/);
    }
  });

  it('the entry point refuses to start with it set, even with INSECURE_DEV_MODE on', () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-retired-'));
    tmpDirs.push(dataDir);
    const run = spawnSync(path.join(REPO, 'node_modules/.bin/tsx'), ['src/main.ts'], {
      cwd: REPO,
      env: {
        ...process.env,
        MNS_INSECURE_CLUSTER: 'true',
        INSECURE_DEV_MODE: 'true',
        NODE_ENV: 'development',
        DATA_DIR: dataDir,
        PORT: '0',
      },
      encoding: 'utf8',
      timeout: 30_000,
    });
    expect(run.status).toBe(1);
    expect(run.stderr).toMatch(/Failed to start: .*MNS_INSECURE_CLUSTER is retired.*INSECURE_DEV_MODE=true/);
  }, 40_000);

  it('single-node loopback with nothing set still starts', () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-local-'));
    tmpDirs.push(dataDir);
    const env: NodeJS.ProcessEnv = { ...process.env, DATA_DIR: dataDir, PORT: '0' };
    for (const k of ['MNS_INSECURE_CLUSTER', 'INSECURE_DEV_MODE', 'NODE_ENV', 'NODE_ID', 'HOST', 'MNS_ADMIN_TOKEN', 'MNS_ENCRYPTION_KEY']) delete env[k];
    const run = spawnSync(
      path.join(REPO, 'node_modules/.bin/tsx'),
      ['-e', "process.argv[1]='src/main.ts'; import('./src/main.ts'); setTimeout(()=>process.exit(0), 4000)"],
      { cwd: REPO, env, encoding: 'utf8', timeout: 30_000 },
    );
    expect(run.stdout).toMatch(/managed-nosql-store listening on 127\.0\.0\.1/);
    expect(run.stderr).not.toMatch(/Failed to start/);
  }, 40_000);

  it('a non-loopback standalone start without credentials or key refuses', () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-exposed-'));
    tmpDirs.push(dataDir);
    const env: NodeJS.ProcessEnv = { ...process.env, DATA_DIR: dataDir, PORT: '0', HOST: '0.0.0.0' };
    for (const k of ['MNS_INSECURE_CLUSTER', 'INSECURE_DEV_MODE', 'NODE_ID', 'MNS_ADMIN_TOKEN', 'MNS_ENCRYPTION_KEY']) delete env[k];
    env['NODE_ENV'] = 'production';
    const run = spawnSync(path.join(REPO, 'node_modules/.bin/tsx'), ['src/main.ts'], { cwd: REPO, env, encoding: 'utf8', timeout: 30_000 });
    expect(run.status).toBe(1);
    expect(run.stderr).toMatch(/Failed to start: .*MNS_ENCRYPTION_KEY is required/);
  }, 40_000);
});

describe('the library never reads the environment for security defaults', () => {
  it('DistributedRaftNode still refuses plaintext multi-node with MNS_INSECURE_CLUSTER / INSECURE_DEV_MODE in process.env', async () => {
    const saved = { a: process.env['MNS_INSECURE_CLUSTER'], b: process.env['INSECURE_DEV_MODE'], c: process.env['NODE_ENV'] };
    process.env['MNS_INSECURE_CLUSTER'] = 'true';
    process.env['INSECURE_DEV_MODE'] = 'true';
    process.env['NODE_ENV'] = 'development';
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-lib-env-'));
    try {
      const node = new DistributedRaftNode({
        nodeId: 'env-0',
        peers: ['env-1'],
        seedNodes: ['127.0.0.1:1'],
        clusterPort: 0,
        dataDir,
      });
      await expect(node.start()).rejects.toThrow(/Raft traffic between nodes must use TLS/);
    } finally {
      for (const [k, v] of [['MNS_INSECURE_CLUSTER', saved.a], ['INSECURE_DEV_MODE', saved.b], ['NODE_ENV', saved.c]] as const) {
        if (v === undefined) delete process.env[k]; else process.env[k] = v;
      }
      fs.rmSync(dataDir, { recursive: true, force: true });
    }
  });

  it('DistributedRaftNode accepts the plain insecureTransport option (no env involved)', async () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-lib-opt-'));
    const node = new DistributedRaftNode({
      nodeId: 'opt-0',
      peers: ['opt-1'],
      seedNodes: ['127.0.0.1:1'],
      clusterPort: 0,
      dataDir,
      insecureTransport: true,
    });
    try {
      await node.start();
    } finally {
      await node.stop().catch(() => undefined);
      fs.rmSync(dataDir, { recursive: true, force: true });
    }
  }, 20_000);

  it('RaftReplicationLayer TCP start goes through buildTcpTransportConfig and refuses plaintext peers', async () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-rl-'));
    try {
      const layer = new RaftReplicationLayer({ nodeId: 'rl-0', peers: ['rl-1'], dataDir });
      await expect(layer.start()).rejects.toThrow(/must use TLS/);
    } finally {
      fs.rmSync(dataDir, { recursive: true, force: true });
    }
  });
});

describe('HttpAntiEntropyServer listen', () => {
  it('refuses a non-loopback host without authorize unless insecure; loopback is fine', async () => {
    const store = new ItemStore();
    await expect(new HttpAntiEntropyServer({ store }).listen(0, '0.0.0.0')).rejects.toThrow(/without an authorize hook/);

    const withAuth = new HttpAntiEntropyServer({ store, authorize: () => true });
    expect(await withAuth.listen(0, '0.0.0.0')).toBeGreaterThan(0);
    await withAuth.close();

    const insecure = new HttpAntiEntropyServer({ store, insecure: true });
    expect(await insecure.listen(0, '0.0.0.0')).toBeGreaterThan(0);
    await insecure.close();

    const local = new HttpAntiEntropyServer({ store });
    expect(await local.listen(0)).toBeGreaterThan(0);
    await local.close();
  });
});
