/**
 * Audit-event recording helper for RaftClusterServer. Extracted into a
 * separate module to keep the cluster server lean and to share logic with
 * the standalone HttpServer path (which has its own copy because it uses
 * different types for the request object).
 *
 * Same best-effort semantics: all errors should be caught by the caller.
 */

import type { AuditLog } from './AuditLog';
import { currentTraceId } from '../server/trace';
import type { AdmissionRequest } from 'distributed-core';

/** Write ops that fan out one audit line per item. */
const AUDIT_WRITE_OPS = new Set([
  'PutItem', 'UpdateItem', 'DeleteItem', 'BatchWriteItem', 'TransactWriteItems',
]);
const AUDIT_ADMIN_OPS = new Set([
  'CreateTable', 'DeleteTable', 'UpdateTable', 'UpdateTimeToLive',
  'TagResource', 'UntagResource',
  'CreateGlobalTable', 'UpdateGlobalTable', 'UpdateGlobalTableSettings',
  'CreateBackup', 'DeleteBackup', 'UpdateContinuousBackups',
  'RestoreTableFromBackup', 'RestoreTableToPointInTime',
]);

/** Extract caller IP — see HttpServer.ts for rationale. */
function extractCallerIp(req: AdmissionRequest | undefined): string | undefined {
  if (!req) return undefined;
  const fwd = req.headers['x-forwarded-for'];
  if (fwd) {
    const first = Array.isArray(fwd) ? fwd[0] : fwd;
    return first.split(',')[0]?.trim();
  }
  return (req as unknown as { socket?: { remoteAddress?: string } }).socket?.remoteAddress;
}

/**
 * Record an audit event for a write or admin operation in cluster mode.
 * Called from `RaftClusterServer.handleWrite` after `proposeWrite` returns.
 */
export function recordRaftAuditEvent(
  auditLog: AuditLog,
  opName: string,
  body: Record<string, unknown>,
  status: number,
  latencyMs: number,
  nodeId: string,
  req: AdmissionRequest | undefined,
): void {
  const traceId = currentTraceId();
  const callerIp = extractCallerIp(req);
  const b = body as any;

  if (AUDIT_WRITE_OPS.has(opName)) {
    if (opName === 'BatchWriteItem') {
      const reqItems: Record<string, any[]> = b.RequestItems ?? {};
      for (const [tableName, reqs] of Object.entries(reqItems)) {
        if (!Array.isArray(reqs)) continue;
        for (const r of reqs) {
          if (r?.PutRequest) {
            auditLog.recordWrite({ op: 'PutItem', table: tableName, key: r.PutRequest.Item, status, latencyMs, traceId, callerIp, nodeId });
          } else if (r?.DeleteRequest) {
            auditLog.recordWrite({ op: 'DeleteItem', table: tableName, key: r.DeleteRequest.Key, status, latencyMs, traceId, callerIp, nodeId });
          }
        }
      }
      return;
    }

    if (opName === 'TransactWriteItems') {
      const txnId = b.ClientRequestToken as string | undefined ?? `txn-${Date.now()}`;
      const rawItems: any[] = b.TransactItems ?? [];
      const items = rawItems.flatMap((t: any) => {
        if (t?.Put) return [{ op: 'PutItem', table: t.Put.TableName, key: t.Put.Item }];
        if (t?.Update) return [{ op: 'UpdateItem', table: t.Update.TableName, key: t.Update.Key }];
        if (t?.Delete) return [{ op: 'DeleteItem', table: t.Delete.TableName, key: t.Delete.Key }];
        return [];
      });
      auditLog.recordTransactWrite({ txnId, items, status, traceId, callerIp, nodeId });
      return;
    }

    // PutItem / UpdateItem / DeleteItem
    const key = b.Item ?? b.Key;
    auditLog.recordWrite({ op: opName, table: b.TableName, key, status, latencyMs, traceId, callerIp, nodeId });
    return;
  }

  if (AUDIT_ADMIN_OPS.has(opName)) {
    const target = b.TableName ?? b.GlobalTableName ?? b.ResourceArn ?? b.BackupArn;
    auditLog.recordAdmin({ op: opName, target, status, traceId, callerIp, nodeId });
  }
}
