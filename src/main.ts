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
 *   PORT            — HTTP API port (default: 8000)
 *   HOST            — HTTP bind address (default: 0.0.0.0)
 */

import { HttpServer } from './server/HttpServer';
import { initTracing } from './observability/tracing';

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

const port = parseInt(process.env['PORT'] ?? '8000', 10);
const host = process.env['HOST'] ?? '0.0.0.0';
const nodeId = process.env['NODE_ID'];

// L-4: surface when we're binding publicly. The default is 0.0.0.0 because
// containers need to be reachable from outside — but in dev, an operator
// running `npm start` on a laptop probably doesn't want that.
if (host === '0.0.0.0') {
  process.stdout.write(
    `WARN: HTTP API binding on 0.0.0.0 (all interfaces) without authentication. ` +
    `Set HOST=127.0.0.1 for local-only access.\n`
  );
}

async function main() {
  // Initialise OTEL tracing before binding any sockets. Opt-in via
  // OTEL_TRACING_ENABLED=1 — defaults to no-op so prod deployments that
  // haven't set up a collector yet are unaffected.
  initTracing();

  if (nodeId) {
    // ─── Clustered mode: Raft consensus ───────────────────────────────────
    const { RaftClusterServer } = await import('./cluster/raft/RaftClusterServer');

    const peersRaw = process.env['CLUSTER_NODES'] ?? '';
    const peers = peersRaw.split(',').map(s => s.trim()).filter(Boolean);
    const clusterPort = parseInt(process.env['CLUSTER_PORT'] ?? '9000', 10);
    const seedsRaw = process.env['CLUSTER_SEEDS'] ?? '';
    const seedNodes = seedsRaw.split(',').map(s => s.trim()).filter(Boolean);
    const dataDir = process.env['DATA_DIR'] ?? './data/raft';
    const announceAddress = process.env['ANNOUNCE_ADDRESS'] ?? '127.0.0.1';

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
      },
    });

    await server.start();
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
    const server = new HttpServer(undefined, { port, host });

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
