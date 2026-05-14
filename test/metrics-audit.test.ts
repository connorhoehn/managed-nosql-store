/**
 * metrics-audit.test.ts — validates the Prometheus metrics surface after the
 * Phase 2 gap-close pass.
 *
 * Test plan:
 * 1. /metrics endpoint returns 200 with text/plain; version=0.0.4 content-type.
 * 2. Output contains HELP + TYPE lines for each new metric added in Phase 2.
 * 3. Counters increment correctly through a write-op cycle (PutItem × 2 → +2).
 * 4. Per-op error counter increments on a 400 ValidationException response.
 * 5. Backup CreateBackup increments mns_backup_snapshots_created_total.
 * 6. Cardinality cap: 1001 tables → the over-limit label appears.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import http from 'http';
import { StoreMetrics, OVER_CARDINALITY_LABEL, resolveCardinalityLimit } from '../src/metrics/StoreMetrics';
import { MetricsServer } from '../src/metrics/MetricsServer';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';

// ─── Helpers ──────────────────────────────────────────────────────────────────

function httpGet(url: string): Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: string }> {
  return new Promise((resolve, reject) => {
    const req = http.get(url, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => {
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers as Record<string, string | string[] | undefined>,
          body: Buffer.concat(chunks).toString('utf8'),
        });
      });
    });
    req.on('error', reject);
  });
}

// ─── Test 1 + 2: /metrics endpoint shape ─────────────────────────────────────

describe('/metrics HTTP endpoint', () => {
  let metricsServer: MetricsServer;
  let storeMetrics: StoreMetrics;

  beforeEach(async () => {
    storeMetrics = new StoreMetrics('test-node');
    metricsServer = new MetricsServer(storeMetrics, 0); // port 0 = OS-assigned
    await metricsServer.start();
  });

  afterEach(async () => {
    await metricsServer.stop();
  });

  it('returns 200 with text/plain; version=0.0.4 content-type', async () => {
    // Prime at least one metric so the registry is non-empty
    storeMetrics.recordPutItem(1);
    const res = await httpGet(`http://127.0.0.1:${metricsServer.port}/metrics`);
    expect(res.status).toBe(200);
    const ct = (res.headers['content-type'] as string) ?? '';
    expect(ct).toContain('text/plain');
    expect(ct).toContain('0.0.4');
  });

  it('output is non-empty after recording at least one metric', async () => {
    storeMetrics.recordPutItem(2);
    const res = await httpGet(`http://127.0.0.1:${metricsServer.port}/metrics`);
    expect(res.body.length).toBeGreaterThan(0);
  });

  it('contains TYPE lines for new Phase-2 metrics', async () => {
    // Trigger lazy allocation of the new metrics
    storeMetrics.recordBackupCreated(1024);
    storeMetrics.recordBackupDeleted();
    storeMetrics.recordBackupRetentionPruned(2);
    storeMetrics.recordBackupReplicationPush(true);
    storeMetrics.recordBackupReplicationPull(false);
    storeMetrics.recordMembershipAdd(true);
    storeMetrics.recordMembershipRemove(false);
    storeMetrics.recordTtlSweepCycle(5);
    storeMetrics.recordSnapshotInstall(200);
    storeMetrics.recordErrorByType('ValidationException');
    storeMetrics.recordHttpResponse(200);

    const res = await httpGet(`http://127.0.0.1:${metricsServer.port}/metrics`);
    const body = res.body;

    // Phase-2 metrics (Prometheus name after dot→underscore mangling, prefixed mns_)
    const expectedMetrics = [
      'mns_backup_snapshots_created_total',
      'mns_backup_snapshots_deleted_total',
      'mns_backup_retention_pruned_total',
      'mns_backup_replication_push_total',
      'mns_backup_replication_push_failed_total',
      'mns_backup_replication_pull_total',
      'mns_backup_replication_pull_failed_total',
      'mns_backup_snapshot_size_bytes',
      'mns_backup_restore_duration_ms',
      'mns_membership_add_total',
      'mns_membership_add_failed_total',
      'mns_membership_remove_total',
      'mns_membership_remove_failed_total',
      'mns_ttl_sweep_cycles_total',
      'mns_ttl_items_evicted_total',
      'mns_raft_snapshot_install_duration_ms',
      'mns_raft_snapshot_installs_total',
      'mns_errors_by_type_total',
      'mns_http_responses_total',
    ];

    for (const name of expectedMetrics) {
      expect(body, `Expected metric ${name} to appear in /metrics output`).toContain(name);
    }
  });

  it('HELP lines are present for Phase-2 metrics', async () => {
    storeMetrics.recordBackupCreated(512);
    storeMetrics.recordMembershipAdd(true);
    storeMetrics.recordTtlSweepCycle(0);

    const res = await httpGet(`http://127.0.0.1:${metricsServer.port}/metrics`);
    // At least some HELP lines should be present
    expect(res.body).toContain('# HELP mns_backup_snapshots_created_total');
    expect(res.body).toContain('# HELP mns_membership_add_total');
    expect(res.body).toContain('# HELP mns_ttl_sweep_cycles_total');
  });
});

// ─── Test 3: counters increment through write-op cycle ───────────────────────

describe('StoreMetrics counter accuracy', () => {
  it('PutItem counter increments by 2 after two recordPutItem calls', () => {
    const m = new StoreMetrics('test-counter');
    m.recordPutItem(1);
    m.recordPutItem(2);

    const snap = m.snapshot();
    const putCounter = snap.metrics.find(
      s => s.name === 'mns.operations_total' && (s.labels as Record<string, string>)['operation'] === 'PutItem',
    );
    expect(putCounter).toBeDefined();
    expect(putCounter!.value).toBe(2);
  });

  it('dashboardSnapshot opsTotal reflects increments', () => {
    const m = new StoreMetrics('test-dash');
    m.recordPutItem(1);
    m.recordPutItem(1);
    m.recordGetItem(5);

    const snap = m.dashboardSnapshot();
    expect(snap.opsTotal['PutItem']).toBe(2);
    expect(snap.opsTotal['GetItem']).toBe(1);
  });
});

// ─── Test 4: per-op error counter ─────────────────────────────────────────────

describe('per-op error recording', () => {
  it('recordErrorByType increments errors_by_type_total for the given __type', () => {
    const m = new StoreMetrics('test-error');
    m.recordErrorByType('ValidationException');
    m.recordErrorByType('ValidationException');
    m.recordErrorByType('ConditionalCheckFailedException');

    const snap = m.snapshot();
    const validationCounter = snap.metrics.find(
      s => s.name === 'mns.errors_by_type_total' &&
        (s.labels as Record<string, string>)['error_type'] === 'ValidationException',
    );
    const ccfCounter = snap.metrics.find(
      s => s.name === 'mns.errors_by_type_total' &&
        (s.labels as Record<string, string>)['error_type'] === 'ConditionalCheckFailedException',
    );

    expect(validationCounter).toBeDefined();
    expect(validationCounter!.value).toBe(2);
    expect(ccfCounter).toBeDefined();
    expect(ccfCounter!.value).toBe(1);
  });

  it('recordErrorByType also bumps the aggregate errors_total counter', () => {
    const m = new StoreMetrics('test-error-agg');
    m.recordErrorByType('ResourceNotFoundException');
    m.recordErrorByType('ResourceNotFoundException');

    const snap = m.snapshot();
    const errTotal = snap.metrics.find(s => s.name === 'mns.errors_total');
    expect(errTotal).toBeDefined();
    expect(errTotal!.value).toBe(2);
  });

  it('HttpServer wires error-by-type counter on 400 responses', async () => {
    // Stand up a full HttpServer + send a request that triggers a ValidationException
    const store = new ItemStore();
    const srv = new HttpServer(store, { port: 0, ttlSweepIntervalSeconds: 0 });
    await srv.start();
    const addr = srv.server.address() as { port: number };

    try {
      // CreateTable with a missing required field → ValidationException
      const body = JSON.stringify({ TableName: '', KeySchema: [], AttributeDefinitions: [] });
      await new Promise<void>((resolve, reject) => {
        const req = http.request({
          hostname: '127.0.0.1',
          port: addr.port,
          method: 'POST',
          headers: {
            'x-amz-target': 'DynamoDB_20120810.CreateTable',
            'content-type': 'application/x-amz-json-1.0',
            'content-length': Buffer.byteLength(body),
          },
        }, (res) => {
          // Drain the response
          res.resume();
          res.on('end', resolve);
        });
        req.on('error', reject);
        req.write(body);
        req.end();
      });

      // The per-error-type counter should have been bumped
      const snap = srv.metrics.snapshot();
      const errorByType = snap.metrics.filter(
        s => s.name === 'mns.errors_by_type_total',
      );
      // At least one error type was recorded
      expect(errorByType.length).toBeGreaterThan(0);
    } finally {
      await srv.stop();
    }
  });
});

// ─── Test 5: backup metrics ───────────────────────────────────────────────────

describe('backup metrics', () => {
  it('recordBackupCreated increments mns_backup_snapshots_created_total', () => {
    const m = new StoreMetrics('test-backup');
    m.recordBackupCreated(2048);
    m.recordBackupCreated(4096);

    const snap = m.snapshot();
    const counter = snap.metrics.find(s => s.name === 'mns.backup_snapshots_created_total');
    expect(counter).toBeDefined();
    expect(counter!.value).toBe(2);
  });

  it('recordBackupCreated also records snapshot size distribution', () => {
    const m = new StoreMetrics('test-backup-size');
    m.recordBackupCreated(1000);
    m.recordBackupCreated(2000);

    const snap = m.snapshot();
    const hist = snap.metrics.find(s => s.name === 'mns.backup_snapshot_size_bytes');
    expect(hist).toBeDefined();
    // HistogramSnapshot has a count field
    expect((hist!.value as { count: number }).count).toBe(2);
  });

  it('recordBackupDeleted increments mns_backup_snapshots_deleted_total', () => {
    const m = new StoreMetrics('test-backup-del');
    m.recordBackupDeleted();

    const snap = m.snapshot();
    const counter = snap.metrics.find(s => s.name === 'mns.backup_snapshots_deleted_total');
    expect(counter).toBeDefined();
    expect(counter!.value).toBe(1);
  });

  it('recordBackupRetentionPruned increments prune counter', () => {
    const m = new StoreMetrics('test-backup-prune');
    m.recordBackupRetentionPruned(3);

    const snap = m.snapshot();
    const counter = snap.metrics.find(s => s.name === 'mns.backup_retention_pruned_total');
    expect(counter).toBeDefined();
    expect(counter!.value).toBe(3);
  });

  it('recordBackupReplicationPush tracks successes and failures separately', () => {
    const m = new StoreMetrics('test-backup-push');
    m.recordBackupReplicationPush(true);
    m.recordBackupReplicationPush(true);
    m.recordBackupReplicationPush(false);

    const snap = m.snapshot();
    const pushTotal = snap.metrics.find(s => s.name === 'mns.backup_replication_push_total');
    const pushFailed = snap.metrics.find(s => s.name === 'mns.backup_replication_push_failed_total');

    expect(pushTotal?.value).toBe(3);
    expect(pushFailed?.value).toBe(1);
  });
});

// ─── Test 6: cardinality cap ──────────────────────────────────────────────────

describe('table_name label cardinality cap', () => {
  it('resolveCardinalityLimit returns the default when env is not set', () => {
    delete process.env['METRICS_TABLE_CARDINALITY_LIMIT'];
    expect(resolveCardinalityLimit()).toBe(1000);
  });

  it('over-limit table names collapse to the sentinel label', () => {
    // Use a tiny limit so we don't need to register 1000+ tables
    process.env['METRICS_TABLE_CARDINALITY_LIMIT'] = '3';
    try {
      const m = new StoreMetrics('test-cardinality');

      // Register exactly 3 tables (at the limit)
      m.setTableItemCount('table-1', 10);
      m.setTableItemCount('table-2', 20);
      m.setTableItemCount('table-3', 30);
      // 4th table is over the limit
      m.setTableItemCount('table-4', 40);

      const snap = m.snapshot();
      const overLabel = snap.metrics.find(
        s => s.name === 'mns.table_item_count' &&
          (s.labels as Record<string, string>)['table'] === OVER_CARDINALITY_LABEL,
      );
      expect(overLabel).toBeDefined();
    } finally {
      delete process.env['METRICS_TABLE_CARDINALITY_LIMIT'];
    }
  });

  it('simulates 1001 tables: over-cardinality label appears', () => {
    process.env['METRICS_TABLE_CARDINALITY_LIMIT'] = '1000';
    try {
      const m = new StoreMetrics('test-1001');
      // Register 1001 tables
      for (let i = 1; i <= 1001; i++) {
        m.setTableItemCount(`tbl-${i}`, i);
      }

      const snap = m.snapshot();
      const overLabel = snap.metrics.find(
        s => s.name === 'mns.table_item_count' &&
          (s.labels as Record<string, string>)['table'] === OVER_CARDINALITY_LABEL,
      );
      expect(overLabel).toBeDefined();
    } finally {
      delete process.env['METRICS_TABLE_CARDINALITY_LIMIT'];
    }
  });

  it('tables within the limit each get their own label', () => {
    process.env['METRICS_TABLE_CARDINALITY_LIMIT'] = '5';
    try {
      const m = new StoreMetrics('test-within-limit');
      m.setTableItemCount('alpha', 1);
      m.setTableItemCount('beta', 2);

      const snap = m.snapshot();
      const alphaGauge = snap.metrics.find(
        s => s.name === 'mns.table_item_count' &&
          (s.labels as Record<string, string>)['table'] === 'alpha',
      );
      const betaGauge = snap.metrics.find(
        s => s.name === 'mns.table_item_count' &&
          (s.labels as Record<string, string>)['table'] === 'beta',
      );
      expect(alphaGauge?.value).toBe(1);
      expect(betaGauge?.value).toBe(2);
    } finally {
      delete process.env['METRICS_TABLE_CARDINALITY_LIMIT'];
    }
  });
});

// ─── TTL + membership + snapshot install ────────────────────────────────────

describe('TTL metrics', () => {
  it('recordTtlSweepCycle increments cycle counter and eviction counter', () => {
    const m = new StoreMetrics('test-ttl');
    m.recordTtlSweepCycle(10);
    m.recordTtlSweepCycle(0);  // sweep that found nothing

    const snap = m.snapshot();
    const cycles = snap.metrics.find(s => s.name === 'mns.ttl_sweep_cycles_total');
    const evictions = snap.metrics.find(s => s.name === 'mns.ttl_items_evicted_total');

    expect(cycles?.value).toBe(2);
    expect(evictions?.value).toBe(10);
  });
});

describe('membership metrics', () => {
  it('recordMembershipAdd tracks success/failure', () => {
    const m = new StoreMetrics('test-membership');
    m.recordMembershipAdd(true);
    m.recordMembershipAdd(true);
    m.recordMembershipAdd(false);

    const snap = m.snapshot();
    const addTotal = snap.metrics.find(s => s.name === 'mns.membership_add_total');
    const addFailed = snap.metrics.find(s => s.name === 'mns.membership_add_failed_total');

    expect(addTotal?.value).toBe(2);
    expect(addFailed?.value).toBe(1);
  });

  it('recordMembershipRemove tracks success/failure', () => {
    const m = new StoreMetrics('test-membership-rm');
    m.recordMembershipRemove(true);
    m.recordMembershipRemove(false);
    m.recordMembershipRemove(false);

    const snap = m.snapshot();
    const rmTotal = snap.metrics.find(s => s.name === 'mns.membership_remove_total');
    const rmFailed = snap.metrics.find(s => s.name === 'mns.membership_remove_failed_total');

    expect(rmTotal?.value).toBe(1);
    expect(rmFailed?.value).toBe(2);
  });
});

describe('snapshot install metrics', () => {
  it('recordSnapshotInstall increments total and histogram', () => {
    const m = new StoreMetrics('test-snapshot');
    m.recordSnapshotInstall(150);
    m.recordSnapshotInstall(300);

    const snap = m.snapshot();
    const installs = snap.metrics.find(s => s.name === 'mns.raft_snapshot_installs_total');
    const hist = snap.metrics.find(s => s.name === 'mns.raft_snapshot_install_duration_ms');

    expect(installs?.value).toBe(2);
    expect((hist!.value as { count: number }).count).toBe(2);
  });
});

// ─── HTTP response tracking ───────────────────────────────────────────────────

describe('HTTP response status-class tracking', () => {
  it('recordHttpResponse buckets by status class', () => {
    const m = new StoreMetrics('test-http');
    m.recordHttpResponse(200);
    m.recordHttpResponse(201);
    m.recordHttpResponse(400);
    m.recordHttpResponse(500);

    const snap = m.snapshot();
    const twoxx = snap.metrics.find(
      s => s.name === 'mns.http_responses_total' &&
        (s.labels as Record<string, string>)['status_class'] === '2xx',
    );
    const fourxx = snap.metrics.find(
      s => s.name === 'mns.http_responses_total' &&
        (s.labels as Record<string, string>)['status_class'] === '4xx',
    );
    const fivexx = snap.metrics.find(
      s => s.name === 'mns.http_responses_total' &&
        (s.labels as Record<string, string>)['status_class'] === '5xx',
    );

    expect(twoxx?.value).toBe(2);
    expect(fourxx?.value).toBe(1);
    expect(fivexx?.value).toBe(1);
  });
});
