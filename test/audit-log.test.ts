/**
 * Audit log tests.
 *
 * Validates:
 * 1. MNS_AUDIT_LOG_PATH set → PutItem writes a line; valid JSON; fields correct.
 * 2. MNS_AUDIT_LOG_PATH unset → no file created, no errors.
 * 3. BatchWriteItem with 3 items → 3 audit lines.
 * 4. TransactWriteItems with 2 items → 2 audit lines sharing a txnId.
 * 5. Reads (GetItem, Query, Scan) → 0 audit lines.
 * 6. Failed write (4xx) → still audited, status reflects failure.
 * 7. Admin op (CreateTable, DeleteTable) → audited.
 * 8. GET /audit/tail returns recent events; since= filters; lines= caps.
 * 9. CLI `mns-admin audit tail` smoke test.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import http from 'http';
import fs from 'fs';
import os from 'os';
import path from 'path';
import { spawn } from 'child_process';
import { HttpServer } from '../src/server/HttpServer';
import { AuditLog } from '../src/audit/AuditLog';
import { readAuditTail } from '../src/audit/auditTail';
import type { AuditEvent } from '../src/audit/AuditLog';

const TIMEOUT_MS = 20_000;

// ─── HTTP helpers ─────────────────────────────────────────────────────────────

function ddbPost(
  port: number,
  target: string,
  body: object,
  extraHeaders?: Record<string, string>,
): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const opts: http.RequestOptions = {
      hostname: '127.0.0.1',
      port,
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
        ...(extraHeaders ?? {}),
      },
    };
    const req = http.request(opts, res => {
      let raw = '';
      res.on('data', (d: string) => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

const ADMIN_TOKEN = 'audit-test-admin-token';
const AUTH = { Authorization: `Bearer ${ADMIN_TOKEN}` };

function getJson(
  port: number,
  urlPath: string,
  headers?: Record<string, string>,
): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const opts: http.RequestOptions = {
      hostname: '127.0.0.1',
      port,
      path: urlPath,
      method: 'GET',
      headers: headers ?? {},
    };
    const req = http.request(opts, res => {
      let raw = '';
      res.on('data', (d: string) => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

function pause(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

// ─── Server factory ───────────────────────────────────────────────────────────

function makeServer(auditPath?: string): HttpServer {
  if (auditPath) {
    process.env['MNS_AUDIT_LOG_PATH'] = auditPath;
  } else {
    delete process.env['MNS_AUDIT_LOG_PATH'];
  }
  return new HttpServer(undefined, {
    port: 0,
    host: '127.0.0.1',
    adminToken: ADMIN_TOKEN,
    throttle: { enabled: false },
    ttlSweepIntervalSeconds: 0,
  });
}

function getPort(s: HttpServer): number {
  const addr = s.server.address();
  if (!addr || typeof addr === 'string') throw new Error('no address');
  return (addr as { port: number }).port;
}

// ─── Audit file helpers ───────────────────────────────────────────────────────

function readLines(filePath: string): AuditEvent[] {
  if (!fs.existsSync(filePath)) return [];
  return fs
    .readFileSync(filePath, 'utf8')
    .split('\n')
    .filter(l => l.trim().length > 0)
    .map(l => JSON.parse(l) as AuditEvent);
}

// ─── CLI helpers ──────────────────────────────────────────────────────────────

function resolveRunner(): { bin: string; args: string[] } {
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
  return { bin: process.execPath, args: [path.resolve(__dirname, '../dist/cli/mns-admin.js')] };
}

const { bin: RUNNER_BIN, args: RUNNER_PREFIX } = resolveRunner();

function runCli(args: string[], env?: NodeJS.ProcessEnv): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  return new Promise(resolve => {
    const proc = spawn(RUNNER_BIN, [...RUNNER_PREFIX, ...args], {
      env: { ...process.env, ...env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    proc.stdout.on('data', (d: Buffer) => { stdout += d.toString(); });
    proc.stderr.on('data', (d: Buffer) => { stderr += d.toString(); });
    proc.on('close', (code: number | null) => resolve({ exitCode: code ?? 1, stdout, stderr }));
  });
}

// ─── Tests ────────────────────────────────────────────────────────────────────

describe('AuditLog unit', () => {
  let tmpDir: string;
  let auditPath: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-audit-'));
    auditPath = path.join(tmpDir, 'audit.jsonl');
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('AuditLog disabled when enabled=false → no file created', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: false });
    log.record({ t: Date.now(), op: 'PutItem', table: 'users', status: 200 });
    log.close();
    expect(fs.existsSync(auditPath)).toBe(false);
  });

  it('AuditLog disabled when no filePath → no-op', () => {
    const log = new AuditLog({ filePath: undefined, enabled: true });
    log.record({ t: Date.now(), op: 'PutItem', table: 'users', status: 200 });
    log.close();
    // Nothing to assert except no throw.
  });

  it('AuditLog enabled → writes valid JSON line', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    log.record({ t: 1000, op: 'PutItem', table: 'users', key: { pk: { S: 'u1' } }, status: 200, latencyMs: 1.4 });
    log.close();

    const lines = fs.readFileSync(auditPath, 'utf8').trim().split('\n');
    expect(lines).toHaveLength(1);
    const evt = JSON.parse(lines[0]) as AuditEvent;
    expect(evt.t).toBe(1000);
    expect(evt.op).toBe('PutItem');
    expect(evt.table).toBe('users');
    expect(evt.status).toBe(200);
    expect(evt.latencyMs).toBe(1.4);
    expect((evt.key as any)?.pk?.S).toBe('u1');
  });

  it('recordWrite convenience method', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    log.recordWrite({ op: 'DeleteItem', table: 't1', key: { pk: { S: 'k1' } }, status: 200, latencyMs: 5, nodeId: 'n1' });
    log.close();
    const lines = readLines(auditPath);
    expect(lines).toHaveLength(1);
    expect(lines[0].op).toBe('DeleteItem');
    expect(lines[0].nodeId).toBe('n1');
  });

  it('recordAdmin convenience method', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    log.recordAdmin({ op: 'CreateTable', target: 'my-table', status: 200 });
    log.close();
    const lines = readLines(auditPath);
    expect(lines).toHaveLength(1);
    expect(lines[0].op).toBe('CreateTable');
    expect(lines[0].table).toBe('my-table');
  });

  it('recordTransactWrite fans out one line per item with shared txnId', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    log.recordTransactWrite({
      txnId: 'txn-abc',
      items: [
        { op: 'PutItem', table: 'orders', key: { pk: { S: 'o1' } } },
        { op: 'UpdateItem', table: 'inventory', key: { pk: { S: 'i1' } } },
      ],
      status: 200,
    });
    log.close();

    const lines = readLines(auditPath);
    expect(lines).toHaveLength(2);
    for (const l of lines) {
      expect(l.txnId).toBe('txn-abc');
      expect(l.status).toBe(200);
    }
    expect(lines[0].op).toBe('PutItem');
    expect(lines[1].op).toBe('UpdateItem');
  });

  it('readAuditTail returns all lines when file is small', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    for (let i = 0; i < 5; i++) {
      log.record({ t: 1000 + i, op: 'PutItem', table: 'tbl', status: 200 });
    }
    log.close();

    const events = readAuditTail(auditPath, { lines: 100 });
    expect(events).toHaveLength(5);
    // Chronological order: oldest first.
    expect(events[0].t).toBe(1000);
    expect(events[4].t).toBe(1004);
  });

  it('readAuditTail respects lines cap', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    for (let i = 0; i < 10; i++) {
      log.record({ t: 1000 + i, op: 'PutItem', table: 'tbl', status: 200 });
    }
    log.close();

    const events = readAuditTail(auditPath, { lines: 3 });
    expect(events).toHaveLength(3);
    // Should be the LAST 3 events (newest), returned in chronological order.
    expect(events[0].t).toBe(1007);
    expect(events[2].t).toBe(1009);
  });

  it('readAuditTail filters by since', () => {
    const log = new AuditLog({ filePath: auditPath, enabled: true });
    for (let i = 0; i < 5; i++) {
      log.record({ t: 1000 + i * 100, op: 'PutItem', table: 'tbl', status: 200 });
    }
    log.close();

    const events = readAuditTail(auditPath, { since: 1200 });
    // t values: 1000, 1100, 1200, 1300, 1400 → since=1200 → include 1200, 1300, 1400
    expect(events.length).toBeGreaterThanOrEqual(3);
    for (const e of events) {
      expect(e.t).toBeGreaterThanOrEqual(1200);
    }
  });

  it('readAuditTail returns empty array when file does not exist', () => {
    const events = readAuditTail(path.join(tmpDir, 'nonexistent.jsonl'));
    expect(events).toEqual([]);
  });
});

describe('AuditLog HTTP server integration', () => {
  let server: HttpServer;
  let port: number;
  let auditPath: string;
  let tmpDir: string;

  beforeEach(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-audit-srv-'));
    auditPath = path.join(tmpDir, 'audit.jsonl');
    server = makeServer(auditPath);
    await server.start();
    port = getPort(server);

    // Create required test table.
    await ddbPost(port, 'CreateTable', {
      TableName: 'audit-test',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
  });

  afterEach(async () => {
    delete process.env['MNS_AUDIT_LOG_PATH'];
    await server.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  // Test 1: PutItem → one audit line with correct fields
  it('PutItem writes one audit line with correct fields', async () => {
    await ddbPost(port, 'PutItem', {
      TableName: 'audit-test',
      Item: { pk: { S: 'u1' }, name: { S: 'Alice' } },
    });

    await pause(50); // give sync write time to flush (it's sync, but be safe)

    const lines = readLines(auditPath);
    // Filter out the CreateTable line from beforeEach
    const putLines = lines.filter(l => l.op === 'PutItem');
    expect(putLines.length).toBeGreaterThanOrEqual(1);
    const evt = putLines[putLines.length - 1];
    expect(evt.op).toBe('PutItem');
    expect(evt.table).toBe('audit-test');
    expect(evt.status).toBe(200);
    expect(typeof evt.t).toBe('number');
    expect(evt.t).toBeGreaterThan(0);
    expect(typeof evt.latencyMs).toBe('number');
    expect(evt.nodeId).toBe('standalone');
  }, TIMEOUT_MS);

  // Test 2: MNS_AUDIT_LOG_PATH unset → no file
  it('MNS_AUDIT_LOG_PATH unset → no audit file created', async () => {
    // Make a new server WITHOUT the audit path
    delete process.env['MNS_AUDIT_LOG_PATH'];
    const noAuditPath = path.join(tmpDir, 'no-audit.jsonl');
    const s2 = new HttpServer(undefined, { port: 0, host: '127.0.0.1', throttle: { enabled: false }, ttlSweepIntervalSeconds: 0 });
    await s2.start();
    const p2 = getPort(s2);
    try {
      await ddbPost(p2, 'CreateTable', {
        TableName: 'no-audit-tbl',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      });
      await ddbPost(p2, 'PutItem', {
        TableName: 'no-audit-tbl',
        Item: { pk: { S: 'x1' } },
      });
    } finally {
      await s2.stop();
    }
    expect(fs.existsSync(noAuditPath)).toBe(false);
  }, TIMEOUT_MS);

  // Test 3: BatchWriteItem with 3 items → 3 audit lines
  it('BatchWriteItem with 3 items → 3 PutItem audit lines', async () => {
    const before = readLines(auditPath).length;
    await ddbPost(port, 'BatchWriteItem', {
      RequestItems: {
        'audit-test': [
          { PutRequest: { Item: { pk: { S: 'b1' } } } },
          { PutRequest: { Item: { pk: { S: 'b2' } } } },
          { PutRequest: { Item: { pk: { S: 'b3' } } } },
        ],
      },
    });

    const lines = readLines(auditPath);
    const newLines = lines.slice(before);
    expect(newLines.length).toBe(3);
    for (const l of newLines) {
      expect(l.op).toBe('PutItem');
      expect(l.table).toBe('audit-test');
      expect(l.status).toBe(200);
    }
  }, TIMEOUT_MS);

  // Test 4: TransactWriteItems with 2 items → 2 lines sharing txnId
  it('TransactWriteItems with 2 items → 2 audit lines sharing txnId', async () => {
    const before = readLines(auditPath).length;
    const txnToken = `txn-test-${Date.now()}`;
    await ddbPost(port, 'TransactWriteItems', {
      ClientRequestToken: txnToken,
      TransactItems: [
        { Put: { TableName: 'audit-test', Item: { pk: { S: 'tx1' } } } },
        { Put: { TableName: 'audit-test', Item: { pk: { S: 'tx2' } } } },
      ],
    });

    const lines = readLines(auditPath);
    const newLines = lines.slice(before);
    expect(newLines.length).toBe(2);
    const txnId = newLines[0].txnId;
    expect(typeof txnId).toBe('string');
    expect(newLines[1].txnId).toBe(txnId);
    for (const l of newLines) {
      expect(l.status).toBe(200);
    }
  }, TIMEOUT_MS);

  // Test 5: Reads → 0 audit lines
  it('GetItem, Query, Scan → no audit lines', async () => {
    // Put an item first so reads have something to find
    await ddbPost(port, 'PutItem', {
      TableName: 'audit-test',
      Item: { pk: { S: 'read-me' } },
    });
    const before = readLines(auditPath).length;

    await ddbPost(port, 'GetItem', { TableName: 'audit-test', Key: { pk: { S: 'read-me' } } });
    await ddbPost(port, 'Scan', { TableName: 'audit-test' });
    await ddbPost(port, 'Query', {
      TableName: 'audit-test',
      KeyConditionExpression: 'pk = :v',
      ExpressionAttributeValues: { ':v': { S: 'read-me' } },
    });

    const after = readLines(auditPath).length;
    expect(after).toBe(before); // no new lines from reads
  }, TIMEOUT_MS);

  // Test 6: Failed write (4xx) → still audited with error status
  it('failed PutItem (missing table) → audited with 4xx status', async () => {
    const before = readLines(auditPath).length;
    const res = await ddbPost(port, 'PutItem', {
      TableName: 'nonexistent-table',
      Item: { pk: { S: 'err1' } },
    });
    expect(res.status).toBeGreaterThanOrEqual(400);

    const lines = readLines(auditPath);
    const newLines = lines.slice(before);
    expect(newLines.length).toBeGreaterThanOrEqual(1);
    const errLine = newLines[newLines.length - 1];
    expect(errLine.op).toBe('PutItem');
    expect(errLine.status).toBeGreaterThanOrEqual(400);
  }, TIMEOUT_MS);

  // Test 7: Admin ops → audited
  it('CreateTable and DeleteTable are audited', async () => {
    const before = readLines(auditPath).length;
    await ddbPost(port, 'CreateTable', {
      TableName: 'admin-audit-tbl',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    await ddbPost(port, 'DeleteTable', { TableName: 'admin-audit-tbl' });

    const lines = readLines(auditPath);
    const newLines = lines.slice(before);
    const createLine = newLines.find(l => l.op === 'CreateTable');
    const deleteLine = newLines.find(l => l.op === 'DeleteTable');
    expect(createLine).toBeDefined();
    expect(deleteLine).toBeDefined();
    expect(createLine?.table).toBe('admin-audit-tbl');
    expect(deleteLine?.table).toBe('admin-audit-tbl');
  }, TIMEOUT_MS);

  // Test 8: GET /audit/tail endpoint
  it('GET /audit/tail returns recent events; lines= caps; since= filters', async () => {
    // Write known events.
    const t0 = Date.now();
    for (let i = 0; i < 5; i++) {
      await ddbPost(port, 'PutItem', {
        TableName: 'audit-test',
        Item: { pk: { S: `tail-${i}` } },
      });
    }

    // Default tail
    const r1 = await getJson(port, '/audit/tail', AUTH);
    expect(r1.status).toBe(200);
    expect(Array.isArray(r1.data.events)).toBe(true);
    expect(r1.data.events.length).toBeGreaterThanOrEqual(1);

    // lines=2 cap
    const r2 = await getJson(port, '/audit/tail?lines=2', AUTH);
    expect(r2.status).toBe(200);
    expect(r2.data.events.length).toBeLessThanOrEqual(2);

    // since= filter: request only events from t0 onward
    const r3 = await getJson(port, `/audit/tail?since=${t0}&lines=100`, AUTH);
    expect(r3.status).toBe(200);
    for (const evt of r3.data.events as AuditEvent[]) {
      expect(evt.t).toBeGreaterThanOrEqual(t0);
    }
  }, TIMEOUT_MS);
});

// Test 9: CLI `mns-admin audit tail` smoke test
describe('CLI audit tail smoke test', () => {
  let server: HttpServer;
  let port: number;
  let auditPath: string;
  let tmpDir: string;

  beforeEach(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mns-audit-cli-'));
    auditPath = path.join(tmpDir, 'audit.jsonl');
    server = makeServer(auditPath);
    await server.start();
    port = getPort(server);

    await ddbPost(port, 'CreateTable', {
      TableName: 'cli-audit-tbl',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
    await ddbPost(port, 'PutItem', {
      TableName: 'cli-audit-tbl',
      Item: { pk: { S: 'cli-1' } },
    });
  });

  afterEach(async () => {
    delete process.env['MNS_AUDIT_LOG_PATH'];
    await server.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('mns-admin audit tail exits 0 and prints JSON lines', async () => {
    const result = await runCli(
      [`--endpoint=http://127.0.0.1:${port}`, `--admin-token=${ADMIN_TOKEN}`, 'audit', 'tail', '--lines=10'],
      { MNS_AUDIT_LOG_PATH: auditPath },
    );

    expect(result.exitCode).toBe(0);
    // Output should contain at least one JSON line.
    const lines = result.stdout.trim().split('\n').filter(l => l.trim().length > 0);
    expect(lines.length).toBeGreaterThanOrEqual(1);
    // Every non-empty line should parse as JSON with an `op` field.
    for (const line of lines) {
      const evt = JSON.parse(line) as AuditEvent;
      expect(typeof evt.op).toBe('string');
      expect(typeof evt.t).toBe('number');
    }
  }, TIMEOUT_MS);
});
