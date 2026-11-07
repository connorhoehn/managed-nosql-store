#!/usr/bin/env node
/**
 * mns-admin — operator CLI for managed-nosql-store cluster + backups.
 *
 * Commands:
 *   status                           — node role, leader id, current term
 *   add-node <node-id>               — add a Raft member via joint consensus
 *   remove-node <node-id>            — remove a Raft member
 *   backups list [--table=<name>]    — list backups (optional table filter)
 *   backups describe <backup-arn>    — describe a specific backup
 *   backups restore <backup-arn> --target=<new-table-name>  — restore backup
 *   backups prune                    — trigger retention sweep on the leader
 *   audit tail [--since=<iso-or-ms>] [--lines=N]  — tail the audit log
 *
 * Global flags:
 *   --endpoint=<url>   API endpoint (default: $DDB_ENDPOINT or http://localhost:8000)
 *   --json             emit raw JSON instead of human-readable output
 *
 * Exit codes: 0 on success, 1 on error.
 */

import http from 'http';
import https from 'https';
import { URL } from 'url';

// ─── Arg parsing ──────────────────────────────────────────────────────────────

interface ParsedArgs {
  endpoint: string;
  json: boolean;
  adminToken: string;
  command: string[];
}

function parseArgs(argv: string[]): ParsedArgs {
  const raw = argv.slice(2); // drop 'node' and script path
  let endpoint = process.env['DDB_ENDPOINT'] ?? 'http://localhost:8000';
  let json = false;
  // Falls back to MNS_ADMIN_TOKEN env so operators can set it once per shell.
  let adminToken = process.env['MNS_ADMIN_TOKEN'] ?? '';
  const command: string[] = [];

  for (const arg of raw) {
    if (arg.startsWith('--endpoint=')) {
      endpoint = arg.slice('--endpoint='.length);
    } else if (arg === '--json') {
      json = true;
    } else if (arg.startsWith('--admin-token=')) {
      adminToken = arg.slice('--admin-token='.length);
    } else {
      command.push(arg);
    }
  }

  return { endpoint, json, adminToken, command };
}

// ─── HTTP helpers ─────────────────────────────────────────────────────────────

interface HttpResponse {
  status: number;
  body: unknown;
}

function httpRequest(
  endpointBase: string,
  method: string,
  path: string,
  headers: Record<string, string>,
  body?: string,
): Promise<HttpResponse> {
  return new Promise((resolve, reject) => {
    let url: URL;
    try {
      url = new URL(path, endpointBase);
    } catch (e) {
      reject(new Error(`Invalid endpoint URL: ${endpointBase}`));
      return;
    }

    const isHttps = url.protocol === 'https:';
    const port = url.port
      ? parseInt(url.port, 10)
      : isHttps ? 443 : 80;

    const options: http.RequestOptions = {
      hostname: url.hostname,
      port,
      method,
      path: url.pathname + url.search,
      headers: {
        ...headers,
        ...(body !== undefined ? { 'Content-Length': String(Buffer.byteLength(body)) } : {}),
      },
    };

    const transport = isHttps ? https : http;
    const req = transport.request(options, (res) => {
      let raw = '';
      res.on('data', (chunk: string) => { raw += chunk; });
      res.on('end', () => {
        let parsed: unknown = raw;
        try { parsed = JSON.parse(raw); } catch { /* keep as string */ }
        resolve({ status: res.statusCode ?? 0, body: parsed });
      });
    });

    req.on('error', (err: NodeJS.ErrnoException) => {
      if (err.code === 'ECONNREFUSED') {
        reject(new Error(`Connection refused: ${endpointBase} — is the server running?`));
      } else if (err.code === 'ENOTFOUND') {
        reject(new Error(`Host not found: ${url.hostname}`));
      } else {
        reject(new Error(`Network error: ${err.message}`));
      }
    });

    if (body !== undefined) {
      req.write(body);
    }
    req.end();
  });
}

function getRequest(endpoint: string, path: string): Promise<HttpResponse> {
  return httpRequest(endpoint, 'GET', path, {});
}

function postJson(endpoint: string, path: string, body: unknown, extraHeaders?: Record<string, string>): Promise<HttpResponse> {
  const data = JSON.stringify(body);
  return httpRequest(endpoint, 'POST', path, { 'Content-Type': 'application/json', ...(extraHeaders ?? {}) }, data);
}

/** Build the Authorization header when a token is provided. */
function authHeader(adminToken: string): Record<string, string> {
  return adminToken ? { Authorization: `Bearer ${adminToken}` } : {};
}

/** Handle an auth-rejection response from an admin endpoint with a clear error.
 *  Server returns 400 + __type: AccessDeniedException per AWS; legacy 401 also accepted. */
function check401(res: HttpResponse): void {
  const typeStr = (res.body as { __type?: string } | null)?.__type;
  const isAuthReject = res.status === 401 || (res.status === 400 && typeStr === 'AccessDeniedException');
  if (isAuthReject) {
    die('admin endpoint rejected the token (check --admin-token or $MNS_ADMIN_TOKEN)');
  }
}

function ddbRequest(endpoint: string, target: string, body: unknown): Promise<HttpResponse> {
  const data = JSON.stringify(body);
  return httpRequest(endpoint, 'POST', '/', {
    'Content-Type': 'application/x-amz-json-1.0',
    'X-Amz-Target': `DynamoDB_20120810.${target}`,
  }, data);
}

// ─── Error handling ───────────────────────────────────────────────────────────

function extractErrorMessage(body: unknown): string {
  if (body && typeof body === 'object') {
    const b = body as Record<string, unknown>;
    if (typeof b['__type'] === 'string') {
      const type = b['__type'] as string;
      const msg = typeof b['message'] === 'string' ? b['message'] : '';
      return msg ? `${type}: ${msg}` : type;
    }
    if (typeof b['error'] === 'string') return b['error'] as string;
    if (typeof b['message'] === 'string') return b['message'] as string;
  }
  if (typeof body === 'string' && body.length > 0) return body;
  return 'Unknown error';
}

function die(msg: string): never {
  process.stderr.write(`error: ${msg}\n`);
  process.exit(1);
}

// ─── Output formatting ────────────────────────────────────────────────────────

function padRight(s: string, n: number): string {
  return s.length >= n ? s : s + ' '.repeat(n - s.length);
}

function formatTable(
  rows: string[][],
  headers: string[],
): string {
  const colWidths = headers.map((h, i) => {
    const maxData = Math.max(...rows.map(r => (r[i] ?? '').length));
    return Math.max(h.length, maxData);
  });

  const sep = colWidths.map(w => '-'.repeat(w)).join('  ');
  const headerRow = headers.map((h, i) => padRight(h, colWidths[i])).join('  ');
  const dataRows = rows.map(r =>
    r.map((c, i) => padRight(c ?? '', colWidths[i])).join('  ')
  );

  return [headerRow, sep, ...dataRows].join('\n');
}

// ─── Commands ─────────────────────────────────────────────────────────────────

async function cmdStatus(endpoint: string, jsonMode: boolean): Promise<void> {
  const res = await getRequest(endpoint, '/cluster/status');
  if (res.status !== 200) {
    die(`status returned HTTP ${res.status}: ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const role = String(body['role'] ?? 'unknown');
  const leader = String(body['leader'] ?? 'unknown');
  const term = String(body['term'] ?? 'unknown');
  const nodeId = String(body['nodeId'] ?? 'unknown');

  const labelW = 10;
  process.stdout.write(
    `${padRight('Role:', labelW)}${role}\n` +
    `${padRight('NodeId:', labelW)}${nodeId}\n` +
    `${padRight('Leader:', labelW)}${leader}\n` +
    `${padRight('Term:', labelW)}${term}\n` +
    `${padRight('Endpoint:', labelW)}${endpoint}\n`
  );
}

async function cmdAddNode(endpoint: string, nodeId: string, jsonMode: boolean, adminToken = ''): Promise<void> {
  const res = await postJson(endpoint, '/cluster/membership/add', { nodeId }, authHeader(adminToken));
  check401(res);
  if (res.status !== 200) {
    die(`add-node failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  process.stdout.write(`Node added: ${body['added'] ?? nodeId}\n`);
  const cfg = body['config'] as Record<string, unknown> | undefined;
  if (cfg && Array.isArray(cfg['members'])) {
    process.stdout.write(`Cluster members: ${(cfg['members'] as string[]).join(', ')}\n`);
  }
}

async function cmdRemoveNode(endpoint: string, nodeId: string, jsonMode: boolean, adminToken = ''): Promise<void> {
  const res = await postJson(endpoint, '/cluster/membership/remove', { nodeId }, authHeader(adminToken));
  check401(res);
  if (res.status !== 200) {
    die(`remove-node failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  process.stdout.write(`Node removed: ${body['removed'] ?? nodeId}\n`);
  const cfg = body['config'] as Record<string, unknown> | undefined;
  if (cfg && Array.isArray(cfg['members'])) {
    process.stdout.write(`Cluster members: ${(cfg['members'] as string[]).join(', ')}\n`);
  }
}

async function cmdBackupsList(
  endpoint: string,
  tableName: string | undefined,
  jsonMode: boolean,
): Promise<void> {
  const reqBody: Record<string, unknown> = {};
  if (tableName) reqBody['TableName'] = tableName;

  const res = await ddbRequest(endpoint, 'ListBackups', reqBody);

  // ResourceNotFoundException means backups are not yet enabled / none exist —
  // treat it as an empty list rather than a hard error.
  if (res.status !== 200) {
    const errType = res.body && typeof res.body === 'object'
      ? (res.body as Record<string, unknown>)['__type']
      : undefined;
    if (errType === 'ResourceNotFoundException') {
      if (jsonMode) {
        process.stdout.write(JSON.stringify({ BackupSummaries: [] }, null, 2) + '\n');
      } else {
        process.stdout.write('No backups.\n');
      }
      return;
    }
    die(`backups list failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const summaries = body['BackupSummaries'] as unknown[] | undefined;
  if (!summaries || summaries.length === 0) {
    process.stdout.write('No backups.\n');
    return;
  }

  const rows = summaries.map((s) => {
    const summary = s as Record<string, unknown>;
    const arn = String(summary['BackupArn'] ?? '');
    const name = String(summary['BackupName'] ?? '');
    const status = String(summary['BackupStatus'] ?? '');
    const size = summary['BackupSizeBytes'] != null
      ? String(summary['BackupSizeBytes'])
      : '-';
    const created = summary['BackupCreationDateTime'] != null
      ? new Date(Number(summary['BackupCreationDateTime']) * 1000).toISOString()
      : '-';
    return [arn, name, status, size, created];
  });

  const table = formatTable(rows, ['BackupArn', 'BackupName', 'Status', 'Size', 'Created']);
  process.stdout.write(table + '\n');
}

async function cmdBackupsDescribe(
  endpoint: string,
  backupArn: string,
  jsonMode: boolean,
): Promise<void> {
  const res = await ddbRequest(endpoint, 'DescribeBackup', { BackupArn: backupArn });
  if (res.status !== 200) {
    die(`backups describe failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const desc = body['BackupDescription'] as Record<string, unknown> | undefined;
  if (!desc) {
    process.stdout.write(JSON.stringify(body, null, 2) + '\n');
    return;
  }

  const details = desc['BackupDetails'] as Record<string, unknown> | undefined ?? {};
  const tableDetails = desc['SourceTableDetails'] as Record<string, unknown> | undefined ?? {};

  const labelW = 22;
  process.stdout.write(
    `${padRight('BackupArn:', labelW)}${details['BackupArn'] ?? backupArn}\n` +
    `${padRight('BackupName:', labelW)}${details['BackupName'] ?? '-'}\n` +
    `${padRight('BackupStatus:', labelW)}${details['BackupStatus'] ?? '-'}\n` +
    `${padRight('BackupSizeBytes:', labelW)}${details['BackupSizeBytes'] ?? '-'}\n` +
    `${padRight('TableName:', labelW)}${tableDetails['TableName'] ?? '-'}\n` +
    `${padRight('TableSizeBytes:', labelW)}${tableDetails['TableSizeBytes'] ?? '-'}\n`
  );
}

async function cmdBackupsRestore(
  endpoint: string,
  backupArn: string,
  targetTable: string,
  jsonMode: boolean,
): Promise<void> {
  const res = await ddbRequest(endpoint, 'RestoreTableFromBackup', {
    BackupArn: backupArn,
    TargetTableName: targetTable,
  });
  if (res.status !== 200) {
    die(`backups restore failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const desc = body['TableDescription'] as Record<string, unknown> | undefined;
  const tableName = desc?.['TableName'] ?? targetTable;
  const status = desc?.['TableStatus'] ?? 'RESTORING';
  process.stdout.write(`Restore initiated: ${tableName} (status: ${status})\n`);
}

async function cmdBackupsPrune(
  endpoint: string,
  jsonMode: boolean,
  adminToken = '',
): Promise<void> {
  const res = await postJson(endpoint, '/backup/prune', {}, authHeader(adminToken));
  if (res.status !== 200) {
    die(`backups prune failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const pruned = typeof body['pruned'] === 'number' ? body['pruned'] : 0;
  process.stdout.write(`Pruned ${pruned} backup(s).\n`);
}

async function cmdAuditTail(
  endpoint: string,
  lines: number,
  since: string | undefined,
  jsonMode: boolean,
  adminToken: string,
): Promise<void> {
  const params = new URLSearchParams();
  params.set('lines', String(lines));
  if (since) params.set('since', since);

  const res = await httpRequest(
    endpoint,
    'GET',
    `/audit/tail?${params.toString()}`,
    authHeader(adminToken),
  );
  check401(res);
  if (res.status === 404) {
    die('audit log not enabled on this server (set MNS_AUDIT_LOG_PATH on the server)');
  }
  if (res.status !== 200) {
    die(`audit tail failed (HTTP ${res.status}): ${extractErrorMessage(res.body)}`);
  }

  if (jsonMode) {
    process.stdout.write(JSON.stringify(res.body, null, 2) + '\n');
    return;
  }

  const body = res.body as Record<string, unknown>;
  const events = body['events'];
  if (!Array.isArray(events) || events.length === 0) {
    process.stdout.write('No audit events.\n');
    return;
  }

  // Print one event per line as compact JSON (same as the raw file format).
  for (const evt of events) {
    process.stdout.write(JSON.stringify(evt) + '\n');
  }
}

// ─── Usage ────────────────────────────────────────────────────────────────────

function usage(): never {
  process.stderr.write(
    'Usage: mns-admin [--endpoint=<url>] [--json] [--admin-token=<token>] <command> [args]\n' +
    '\n' +
    'Commands:\n' +
    '  status                                     show node role, leader, term\n' +
    '  add-node <node-id>                         add a Raft member\n' +
    '  remove-node <node-id>                      remove a Raft member\n' +
    '  backups list [--table=<name>]              list backups\n' +
    '  backups describe <backup-arn>              describe a backup\n' +
    '  backups restore <backup-arn> --target=<t>  restore a backup to new table\n' +
    '  backups prune                              trigger retention sweep on leader\n' +
    '  audit tail [--since=<iso-or-ms>] [--lines=N]  tail the audit log\n' +
    '\n' +
    'Flags:\n' +
    '  --endpoint=<url>      API base URL (default: $DDB_ENDPOINT or http://localhost:8000)\n' +
    '  --json                emit raw JSON output\n' +
    '  --admin-token=<token> Bearer token for admin endpoints (default: $MNS_ADMIN_TOKEN)\n'
  );
  process.exit(1);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  const { endpoint, json, adminToken, command } = parseArgs(process.argv);

  if (command.length === 0) usage();

  const cmd = command[0];

  if (cmd === 'status') {
    await cmdStatus(endpoint, json);
    return;
  }

  if (cmd === 'add-node') {
    const nodeId = command[1];
    if (!nodeId) die('add-node requires a <node-id> argument');
    await cmdAddNode(endpoint, nodeId, json, adminToken);
    return;
  }

  if (cmd === 'remove-node') {
    const nodeId = command[1];
    if (!nodeId) die('remove-node requires a <node-id> argument');
    await cmdRemoveNode(endpoint, nodeId, json, adminToken);
    return;
  }

  if (cmd === 'audit') {
    const sub = command[1];

    if (sub === 'tail') {
      let lines = 100;
      let since: string | undefined;
      for (const arg of command.slice(2)) {
        if (arg.startsWith('--lines=')) {
          lines = Math.max(1, parseInt(arg.slice('--lines='.length), 10) || 100);
        } else if (arg.startsWith('--since=')) {
          since = arg.slice('--since='.length);
        }
      }
      await cmdAuditTail(endpoint, lines, since, json, adminToken);
      return;
    }

    process.stderr.write(`Unknown audit sub-command: ${sub ?? '(none)'}\n`);
    usage();
  }

  if (cmd === 'backups') {
    const sub = command[1];

    if (sub === 'list') {
      // Extract --table= from remaining args
      let tableName: string | undefined;
      for (const arg of command.slice(2)) {
        if (arg.startsWith('--table=')) {
          tableName = arg.slice('--table='.length);
        }
      }
      await cmdBackupsList(endpoint, tableName, json);
      return;
    }

    if (sub === 'describe') {
      const backupArn = command[2];
      if (!backupArn) die('backups describe requires a <backup-arn> argument');
      await cmdBackupsDescribe(endpoint, backupArn, json);
      return;
    }

    if (sub === 'restore') {
      const backupArn = command[2];
      if (!backupArn) die('backups restore requires a <backup-arn> argument');
      // Find --target= in remaining args (could be after or before backupArn in remaining)
      let target: string | undefined;
      for (const arg of command.slice(2)) {
        if (arg.startsWith('--target=')) {
          target = arg.slice('--target='.length);
        }
      }
      if (!target) die('backups restore requires --target=<new-table-name>');
      await cmdBackupsRestore(endpoint, backupArn, target, json);
      return;
    }

    if (sub === 'prune') {
      await cmdBackupsPrune(endpoint, json, adminToken);
      return;
    }

    process.stderr.write(`Unknown backups sub-command: ${sub ?? '(none)'}\n`);
    usage();
  }

  process.stderr.write(`Unknown command: ${cmd}\n`);
  usage();
}

main().catch((err: unknown) => {
  const msg = err instanceof Error ? err.message : String(err);
  process.stderr.write(`error: ${msg}\n`);
  process.exit(1);
});
