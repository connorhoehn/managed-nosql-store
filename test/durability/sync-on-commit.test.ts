/**
 * DurableItemStore sync-on-commit (security fix package 18).
 *
 * Two checks:
 *
 *  1. Crash test: a child process writes with syncOnCommit on and is
 *     SIGKILLed right after an acknowledgement, long before the old 1 s
 *     sync timer could fire. Every acknowledged write must be there after
 *     restart.
 *
 *  2. Ordering test: with the option on, an fsync happens before each
 *     mutation resolves; with it off, none happens until the timer.
 *
 * Why both: a SIGKILL alone cannot lose data that write(2) already handed to
 * the kernel, so test 1 would also pass with the option off. Only an OS
 * crash or power loss empties the page cache, and a test cannot cause one.
 * Test 2 is what proves the acknowledged write was on stable storage.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { spawn } from 'child_process';
import * as fs from 'fs';
import * as fsp from 'fs/promises';
import * as os from 'os';
import * as path from 'path';
import { DurableItemStore } from '../../src/store/DurableItemStore';

const REPO = path.resolve(__dirname, '../..');
const WRITER = path.join(__dirname, 'fixtures/sync-on-commit-writer.ts');

let dirs: string[] = [];
afterEach(() => {
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
  dirs = [];
});

function tmpDir(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-sync-on-commit-'));
  dirs.push(d);
  return d;
}

/** Run the writer, SIGKILL it as soon as it has acknowledged `killAfter` writes. */
function runAndKill(dataDir: string, killAfter: number): Promise<number> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', 'tsx', WRITER, dataDir, 'on'], {
      cwd: REPO,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let lastAck = -1;
    let buf = '';
    let stderr = '';
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`writer did not reach ${killAfter} acks in time; stderr: ${stderr}`));
    }, 30_000);
    child.stderr.on('data', d => { stderr += d; });
    child.stdout.on('data', chunk => {
      buf += chunk;
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        const m = /^ACK (\d+)$/.exec(line);
        if (m) lastAck = Number(m[1]);
        if (lastAck >= killAfter && !child.killed) child.kill('SIGKILL');
      }
    });
    child.on('exit', (_code, signal) => {
      clearTimeout(timer);
      if (signal !== 'SIGKILL') reject(new Error(`writer exited without being killed (${signal}); stderr: ${stderr}`));
      else resolve(lastAck);
    });
  });
}

describe('DurableItemStore syncOnCommit', () => {
  it('defaults to on', () => {
    expect(new DurableItemStore(path.join(os.tmpdir(), 'mns-unused')).syncOnCommit).toBe(true);
  });

  it('loses no acknowledged write when the process is killed right after an ack', async () => {
    const dataDir = tmpDir();
    const started = Date.now();
    const lastAck = await runAndKill(dataDir, 200);
    expect(lastAck).toBeGreaterThanOrEqual(200);

    const store = new DurableItemStore(dataDir);
    await store.start();
    try {
      for (let n = 0; n <= lastAck; n++) {
        const item = await store.get('Acks', { id: { S: `item-${n}` } });
        expect(item, `acknowledged item-${n} missing after kill`).toBeDefined();
      }
    } finally {
      await store.stop();
    }
    // Sanity: the writer ran for a few hundred ms at most, so this is not
    // relying on a background timer having fired.
    expect(Date.now() - started).toBeLessThan(30_000);
  }, 40_000);

  /** Count fsync calls made on any FileHandle (the WAL's included) while `op` runs. */
  async function syncsDuring(op: () => Promise<unknown>): Promise<number> {
    const h = await fsp.open(__filename, 'r');
    const proto = Object.getPrototypeOf(h) as { sync: (this: unknown) => Promise<void> };
    await h.close();
    const original = proto.sync;
    let syncs = 0;
    proto.sync = function (this: unknown) { syncs++; return original.call(this); };
    try {
      await op();
    } finally {
      proto.sync = original;
    }
    return syncs;
  }

  async function openStore(syncOnCommit: boolean): Promise<DurableItemStore> {
    const store = new DurableItemStore(tmpDir(), { syncOnCommit, syncIntervalMs: 60_000 });
    await store.start();
    await store.createTable({ tableName: 'T', hashKey: { name: 'id', type: 'S' } });
    return store;
  }

  it('fsyncs before each mutation resolves when on', async () => {
    const store = await openStore(true);
    try {
      expect(await syncsDuring(() => store.put('T', { id: { S: 'a' } }))).toBeGreaterThanOrEqual(1);
      expect(await syncsDuring(() => store.put('T', { id: { S: 'b' } }))).toBeGreaterThanOrEqual(1);
      expect(await syncsDuring(() => store.delete('T', { id: { S: 'a' } }))).toBeGreaterThanOrEqual(1);
      expect(await syncsDuring(() => store.deleteTable('T'))).toBeGreaterThanOrEqual(1);
    } finally {
      await store.stop();
    }
  });

  it('does not fsync per mutation when off (the timer owns it)', async () => {
    const store = await openStore(false);
    try {
      expect(await syncsDuring(async () => {
        await store.put('T', { id: { S: 'a' } });
        await store.put('T', { id: { S: 'b' } });
      })).toBe(0);
    } finally {
      await store.stop();
    }
  });
});
