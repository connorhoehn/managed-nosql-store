#!/usr/bin/env node
/**
 * Entry point for managed-nosql-store.
 *
 * Modes:
 *   - Standalone (default): single-node, in-memory ItemStore.
 *   - Clustered: set NODE_ID + CLUSTER_NODES env vars to enable Raft consensus.
 *
 * Env vars for clustered mode:
 *   NODE_ID         — unique node identifier (enables clustered mode)
 *   CLUSTER_NODES   — comma-separated peer node IDs
 *   CLUSTER_PORT    — TCP port for Raft/gossip (default: 9000)
 *   CLUSTER_SEEDS   — comma-separated seed addresses (host:port)
 *   ANNOUNCE_ADDRESS — address advertised to peers (default: 127.0.0.1)
 *   DATA_DIR        — Raft log/snapshot directory (default: ./data/raft)
 *   MNS_ADMIN_TOKEN — shared admin/replication secret; required, start fails without it
 *   CLUSTER_TLS_CERT / CLUSTER_TLS_KEY / CLUSTER_TLS_CA — Raft mutual TLS; required
 *                     when the node has peers or seeds, unless
 *   INSECURE_DEV_MODE=true (with NODE_ENV set, not 'production') — plaintext Raft
 *                     for a dev cluster on a trusted network. The retired
 *                     MNS_INSECURE_CLUSTER now refuses to start.
 *   PORT            — HTTP API port (default: 8000)

 *   MNS_DATA_TOKEN  — shared secret for the data API (header `x-mns-token`, or
 *                     `Authorization: Bearer`); required on a non-loopback HOST
 *   MNS_ENCRYPTION_KEY — required for clustered or non-loopback runs
 *   INSECURE_DEV_MODE=true — the one flag that opens security defaults (plain
 *                     Raft, no tokens/key on an exposed bind); read only here.
 *   HOST            — HTTP bind address (default: 127.0.0.1). Containers set
 *                     0.0.0.0 and control exposure where the port is published.
 */

import { HttpServer } from './server/HttpServer';
import { initTracing } from './observability/tracing';
import { announceInsecureDevMode, assertRetiredInsecureClusterUnset, isLoopbackHost } from './config/insecureDevMode';
import { safeCompare } from './cluster/raft/safeCompare';
import { createEncryptionProvider, parseEnvNumber } from 'distributed-core';
import type { EncryptionProvider } from 'distributed-core';

// ─── Process-level resilience guards ──────────────────────────────────────
//
// Raft transport errors (peer disconnect → ECONNREFUSED) escape the
// transport layer as unhandled promise rejections / uncaught exceptions.
// Without these handlers, ONE peer going down crashes EVERY surviving
// node — completely defeating Raft's quorum guarantee.
//
// The handlers log to stderr (so operators see the failure) but don't
// exit. The Raft transport will retry the connection on the next
// heartbeat tick; transient peer outages just look like temporary
// followers-out-of-sync, which is exactly what Raft is designed to
// handle. Discovered via the 3-node Colima stress test.
//
// Exception: synchronous startup errors still crash via the `main().catch`
// at the bottom — those represent misconfiguration the operator must fix.

const PROCESS_GUARD_PREFIX = '[ProcessGuard]';

process.on('unhandledRejection', (reason: unknown) => {
  const detail = reason instanceof Error ? (reason.stack ?? reason.message) : String(reason);
  process.stderr.write(`${PROCESS_GUARD_PREFIX} unhandledRejection: ${detail}\n`);
});

process.on('uncaughtException', (err: Error) => {
  process.stderr.write(
    `${PROCESS_GUARD_PREFIX} uncaughtException: ${err.stack ?? err.message}\n`,
  );
  // Specifically tolerate ECONNREFUSED / ECONNRESET from Raft peers and
  // similar transient-network errors — those are what Raft is designed
  // to recover from. Any other uncaught exception still gets logged but
  // we still keep the process alive: a Raft cluster benefits more from a
  // wounded-but-up node (eventual reconvergence after the bad code path
  // unblocks) than from a hard exit that takes the node out of quorum.
});

const port = parseEnvNumber('PORT', 8000);
const host = process.env['HOST'] ?? '127.0.0.1';
const nodeId = process.env['NODE_ID'];

function headerValue(v: string | string[] | undefined): string {
  return Array.isArray(v) ? (v[0] ?? '') : (v ?? '');
}

async function main() {
  // Initialise OTEL tracing before binding any sockets. Opt-in via
  // OTEL_TRACING_ENABLED=1 — defaults to no-op so prod deployments that
  // haven't set up a collector yet are unaffected.
  initTracing();

  // The one place the dev flag is read. Everything below receives plain
  // options (`insecure`, `insecureTransport`); the library never reads it.
  assertRetiredInsecureClusterUnset();
  const insecure = announceInsecureDevMode();
  const adminToken = process.env['MNS_ADMIN_TOKEN'] || undefined;
  const dataToken = process.env['MNS_DATA_TOKEN'] || undefined;
  const exposed = !isLoopbackHost(host);
  if (nodeId && !adminToken) {
    throw new Error(
      'MNS_ADMIN_TOKEN is required in cluster mode (NODE_ID is set). Set it to a long random shared secret.',
    );
  }

  // ─── Encryption-at-rest ────────────────────────────────────────────────
  // MNS_ENCRYPTION_KEY set → AES-256-GCM encrypted snapshots/backups.
  // Unset → legacy plain-gzip behaviour (no encryption).
  // All crypto lives in distributed-core; this module only calls the interface.
  const encryptionKey = process.env['MNS_ENCRYPTION_KEY'];
  let encryptionProvider: EncryptionProvider | null = null;
  if (encryptionKey) {
    encryptionProvider = createEncryptionProvider({ key: encryptionKey, keyId: 'mns-v1' });
  } else {
    if ((exposed || nodeId) && !insecure) {
      throw new Error(
        'MNS_ENCRYPTION_KEY is required for a clustered or network-exposed node ' +
        '(or set INSECURE_DEV_MODE=true with NODE_ENV not production for local development).',
      );
    }
    process.stderr.write(
      'WARN: MNS_ENCRYPTION_KEY is not set — snapshots and backups are stored unencrypted. ' +
      'Set MNS_ENCRYPTION_KEY to enable encryption-at-rest.\n',
    );
  }

  if (nodeId) {
    // ─── Clustered mode: Raft consensus ───────────────────────────────────
    const { RaftClusterServer } = await import('./cluster/raft/RaftClusterServer.js');
    const { SnapshotManager } = await import('./backup/SnapshotManager.js');
    const { BackupsRegistry } = await import('./backup/BackupsRegistry.js');

    const peersRaw = process.env['CLUSTER_NODES'] ?? '';
    const peers = peersRaw.split(',').map(s => s.trim()).filter(Boolean);
    const clusterPort = parseEnvNumber('CLUSTER_PORT', 9000);
    const seedsRaw = process.env['CLUSTER_SEEDS'] ?? '';
    const seedNodes = seedsRaw.split(',').map(s => s.trim()).filter(Boolean);
    const dataDir = process.env['DATA_DIR'] ?? './data/raft';
    const announceAddress = process.env['ANNOUNCE_ADDRESS'] ?? '127.0.0.1';
    const backupDir = process.env['BACKUP_DIR'] ?? `${dataDir}/backups`;

    const server = new RaftClusterServer({
      httpPort: port,
      httpHost: host,
      raft: {
        nodeId,
        peers,
        clusterPort,
        seedNodes,
        dataDir,
        announceAddress,
        insecureTransport: insecure,
      },
    });

    // The state machine/store is created during start, not construction.
    await server.start();

    // Wire BackupsRegistry with encryption provider so snapshot files on disk
    // are encrypted when MNS_ENCRYPTION_KEY is set. All crypto goes through
    // distributed-core's EncryptionProvider — no node:crypto calls here.
    const snapMgr = new SnapshotManager({ backupDir }, encryptionProvider);
    const backupsReg = new BackupsRegistry(server.getRaftNode().getStore(), snapMgr);
    server.attachBackupsRegistry(backupsReg);
    // Expose for replication endpoint (mirrors test-harness _snapMgr pattern).
    (server as any)._snapMgr = snapMgr;

    process.stdout.write(
      `managed-nosql-store (clustered) listening on ${host}:${port} ` +
      `[node=${nodeId}, peers=${peers.join(',')}]\n`
    );

    const gracefulShutdown = () => {
      process.stdout.write('Graceful shutdown initiated\n');
      server.drain(10_000).then(() => process.exit(0));
    };
    process.on('SIGTERM', gracefulShutdown);
    process.on('SIGINT', gracefulShutdown);
  } else {
    // ─── Standalone mode: single-node, no replication ─────────────────────
    const { SnapshotManager } = await import('./backup/SnapshotManager.js');
    const { BackupsRegistry } = await import('./backup/BackupsRegistry.js');

    const server = new HttpServer(undefined, {
      port,
      host,
      adminToken,
      insecure,
      authorize: dataToken
        ? (req) =>
            safeCompare(headerValue(req.headers['x-mns-token']), dataToken) ||
            safeCompare(headerValue(req.headers['authorization']), `Bearer ${dataToken}`)
        : undefined,
    });

    // Wire BackupsRegistry for standalone mode with encryption provider.
    const backupDir = process.env['BACKUP_DIR'] ?? './data/backups';
    const snapMgr = new SnapshotManager({ backupDir }, encryptionProvider);
    const store = server.itemStore;
    const backupsReg = new BackupsRegistry(store, snapMgr);
    (server as any).backupsRegistry = backupsReg;

    await server.start();
    process.stdout.write(`managed-nosql-store listening on ${host}:${port}\n`);

    const gracefulShutdown = () => {
      process.stdout.write('Graceful shutdown initiated\n');
      server.drain(10_000).then(() => process.exit(0));
    };
    process.on('SIGTERM', gracefulShutdown);
    process.on('SIGINT', gracefulShutdown);
  }
}

main().catch(err => {
  process.stderr.write(`Failed to start: ${err}\n`);
  process.exit(1);
});
