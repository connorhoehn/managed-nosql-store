/**
 * AuditLog — append-only structured write log for compliance, debugging, and
 * security forensics.
 *
 * One JSONL line per auditable event. Each line is a valid JSON object on a
 * single line so tools like `jq`, `grep`, `awk` can stream-process the file.
 *
 * Why sync writes: individual audit lines are small (< 1 KB typical). Sync
 * append is fast on modern kernels and survives crashes without a background
 * flush queue that could lose events. A failed write MUST NOT fail the caller;
 * errors are emitted to stderr so operators see them without interrupting
 * the data path.
 *
 * Enabled only when `MNS_AUDIT_LOG_PATH` is set — no-ops otherwise so
 * existing deployments are unaffected unless they opt in.
 */

import * as fs from 'fs';
import * as path from 'path';

export interface AuditEvent {
  /** Unix epoch milliseconds. */
  t: number;
  /** DynamoDB operation name (PutItem, CreateTable, etc.) or admin path. */
  op: string;
  /** Table name — present for table-scoped ops; omitted for non-table admin ops. */
  table?: string;
  /** Primary-key value(s) extracted from the item or key — present for item ops. */
  key?: Record<string, unknown>;
  /** TraceId from X-Amzn-Trace-Id or W3C traceparent. */
  traceId?: string;
  /** Caller IP: x-forwarded-for first entry, fallback to socket remote address. */
  callerIp?: string;
  /** Node identifier (nodeId in cluster mode, 'standalone' in single-node mode). */
  nodeId?: string;
  /** HTTP status code returned to the caller. */
  status?: number;
  /** Wall-clock latency in milliseconds for the operation. */
  latencyMs?: number;
  /** For TransactWriteItems items: shared transaction identifier. */
  txnId?: string;
  /** Freeform detail blob for admin ops (e.g. { addedNode: 'n2' }). */
  details?: unknown;
}

export interface RecordWriteArgs {
  op: string;
  table?: string;
  key?: Record<string, unknown>;
  status?: number;
  latencyMs?: number;
  traceId?: string;
  callerIp?: string;
  nodeId?: string;
}

export interface RecordAdminArgs {
  op: string;
  /** Target resource (table name, node id, etc.) */
  target?: string;
  status?: number;
  traceId?: string;
  callerIp?: string;
  nodeId?: string;
  details?: unknown;
}

export interface TransactWriteItem {
  op: string;
  table: string;
  key: Record<string, unknown>;
}

export interface RecordTransactWriteArgs {
  txnId: string;
  items: TransactWriteItem[];
  status?: number;
  traceId?: string;
  callerIp?: string;
  nodeId?: string;
}

export class AuditLog {
  private readonly enabled: boolean;
  private readonly filePath: string | undefined;
  /** Open file descriptor in append mode; created lazily on first write. */
  private fd: number | undefined;

  constructor(opts: { filePath?: string; enabled?: boolean }) {
    // Enabled only when there is a file path AND the caller has not
    // explicitly disabled it. An unset filePath → disabled even if
    // enabled=true so callers can just pass the env var directly.
    this.enabled = opts.enabled === true && typeof opts.filePath === 'string' && opts.filePath.length > 0;
    this.filePath = opts.filePath;
  }

  /** Write a single audit event. Best-effort: swallows errors to stderr. */
  record(event: AuditEvent): void {
    if (!this.enabled || !this.filePath) return;
    try {
      const line = JSON.stringify(event) + '\n';
      this.appendLine(line);
    } catch (err) {
      process.stderr.write(
        `[AuditLog] write failed: ${err instanceof Error ? err.message : String(err)}\n`,
      );
    }
  }

  /**
   * Convenience method for item-level write operations:
   * PutItem, UpdateItem, DeleteItem, BatchWriteItem (per item).
   */
  recordWrite(args: RecordWriteArgs): void {
    if (!this.enabled) return;
    this.record({
      t: Date.now(),
      op: args.op,
      table: args.table,
      key: args.key,
      traceId: args.traceId,
      callerIp: args.callerIp,
      nodeId: args.nodeId,
      status: args.status,
      latencyMs: args.latencyMs,
    });
  }

  /**
   * Convenience method for admin operations that don't map to a single key:
   * CreateTable, DeleteTable, UpdateTable, membership changes, etc.
   */
  recordAdmin(args: RecordAdminArgs): void {
    if (!this.enabled) return;
    this.record({
      t: Date.now(),
      op: args.op,
      table: args.target,
      traceId: args.traceId,
      callerIp: args.callerIp,
      nodeId: args.nodeId,
      status: args.status,
      details: args.details,
    });
  }

  /**
   * Fan out one audit line per item in a TransactWriteItems call, all sharing
   * a `txnId` so consumers can reconstruct the atomic unit.
   */
  recordTransactWrite(args: RecordTransactWriteArgs): void {
    if (!this.enabled) return;
    const t = Date.now();
    for (const item of args.items) {
      this.record({
        t,
        op: item.op,
        table: item.table,
        key: item.key,
        txnId: args.txnId,
        traceId: args.traceId,
        callerIp: args.callerIp,
        nodeId: args.nodeId,
        status: args.status,
      });
    }
  }

  /**
   * Fsync and close the open file handle. Called on graceful shutdown so
   * in-flight kernel buffers are flushed before process exit.
   */
  close(): void {
    if (this.fd === undefined) return;
    try {
      fs.fsyncSync(this.fd);
      fs.closeSync(this.fd);
    } catch {
      // Best-effort: if close fails (e.g. fd already closed) there is nothing
      // useful to do except swallow the error.
    } finally {
      this.fd = undefined;
    }
  }

  // ─── Internal helpers ──────────────────────────────────────────────────────

  /**
   * Append a pre-serialized line. Opens the file lazily on first write;
   * reopens if the descriptor was closed externally (e.g. log rotation).
   */
  private appendLine(line: string): void {
    if (!this.filePath) return;
    const buf = Buffer.from(line, 'utf8');

    // Lazy open + reopen on a stale fd (log rotation scenario).
    if (this.fd === undefined) {
      const dir = path.dirname(this.filePath);
      fs.mkdirSync(dir, { recursive: true });
      this.fd = fs.openSync(this.filePath, 'a');
    }

    try {
      fs.writeSync(this.fd, buf);
    } catch (writeErr) {
      // Descriptor may have gone stale (rotated / closed by signal).
      // Reopen once and retry.
      try { fs.closeSync(this.fd); } catch { /* ignore */ }
      this.fd = undefined;

      const dir = path.dirname(this.filePath);
      fs.mkdirSync(dir, { recursive: true });
      this.fd = fs.openSync(this.filePath, 'a');
      fs.writeSync(this.fd, buf);
    }
  }
}
