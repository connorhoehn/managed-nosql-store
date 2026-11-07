/**
 * RaftNetworkTransport — production TCP transport configuration for multi-process
 * Raft deployments.
 *
 * This module provides helper functions to configure the distributed-core
 * TCPAdapter-based transport for real multi-node deployments where each Raft
 * node runs in a separate process (or container).
 *
 * The transport layer handles:
 *   - TCP connection establishment between peers
 *   - Message framing and serialization for Raft RPCs
 *   - Connection retry and reconnection on failure
 *   - Health checking via the cluster's FailureDetector
 *
 * Usage in a production deployment (e.g., 3-node cluster):
 *
 * Node 0 (10.0.0.1:9000):
 *   NODE_ID=node-0
 *   CLUSTER_NODES=node-1,node-2
 *   CLUSTER_SEEDS=10.0.0.2:9000,10.0.0.3:9000
 *   CLUSTER_PORT=9000
 *   ANNOUNCE_ADDRESS=10.0.0.1
 *
 * Node 1 (10.0.0.2:9000):
 *   NODE_ID=node-1
 *   CLUSTER_NODES=node-0,node-2
 *   CLUSTER_SEEDS=10.0.0.1:9000,10.0.0.3:9000
 *   CLUSTER_PORT=9000
 *   ANNOUNCE_ADDRESS=10.0.0.2
 *
 * Node 2 (10.0.0.3:9000):
 *   NODE_ID=node-2
 *   CLUSTER_NODES=node-0,node-1
 *   CLUSTER_SEEDS=10.0.0.1:9000,10.0.0.2:9000
 *   CLUSTER_PORT=9000
 *   ANNOUNCE_ADDRESS=10.0.0.3
 *
 * Every node also sets the same MNS_ADMIN_TOKEN and its own
 * CLUSTER_TLS_CERT / CLUSTER_TLS_KEY plus the shared CLUSTER_TLS_CA. A dev
 * cluster on a trusted network can set MNS_INSECURE_CLUSTER=true instead
 * of the TLS variables.
 */

import { readFileSync } from 'fs';
import type { ClusterTransportConfig } from 'distributed-core';

/**
 * TLS / mTLS material for the cluster gossip + Raft transport. Forwarded to
 * `ClusterTransportConfig.tls` (added in distributed-core post-v0.14.2),
 * which the underlying TCP/WebSocket/HTTP adapters wire into their listener
 * and dialer `tls.createSecureContext` paths.
 */
export interface ClusterTlsOptions {
  /** PEM-encoded server/client certificate. */
  cert: string | Buffer;
  /** PEM-encoded private key. */
  key: string | Buffer;
  /** PEM-encoded CA bundle for peer verification (mTLS). */
  ca?: string | Buffer | Array<string | Buffer>;
  /**
   * Reject peers presenting no/invalid certs. Default: true. Map env var
   * `CLUSTER_TLS_REQUIRE_CLIENT_AUTH=false` here to allow non-mTLS peers
   * during incremental rollout (only accepted with MNS_INSECURE_CLUSTER=true).
   */
  rejectUnauthorized?: boolean;
}

export interface NetworkTransportOptions {
  /** TCP port to listen on for cluster communication. */
  port: number;
  /**
   * Local bind address. Default: '0.0.0.0' when there are peers to talk to,
   * '127.0.0.1' for a single voter with no seeds (nothing needs to reach it).
   */
  bindAddress?: string;
  /** Address advertised to peers (routable IP/hostname). */
  announceAddress: string;
  /** Seed node addresses for initial cluster formation. Format: host:port */
  seedNodes: string[];
  /**
   * TLS material for Raft and gossip traffic. Required whenever `seedNodes`
   * is non-empty, with a `ca` so each side verifies the other's certificate
   * (mutual TLS is how a node proves it belongs to the cluster), unless
   * `insecure` is set.
   */
  tls?: ClusterTlsOptions;
  /**
   * Allow plaintext, unauthenticated Raft traffic between nodes. For dev
   * clusters on a trusted network only. Maps from `MNS_INSECURE_CLUSTER=true`.
   */
  insecure?: boolean;
}

/** Error text shared by main.ts startup and the tests. */
export const INSECURE_CLUSTER_HINT =
  'Set CLUSTER_TLS_CERT, CLUSTER_TLS_KEY and CLUSTER_TLS_CA (PEM paths; every node\'s ' +
  'certificate signed by that CA, with the node\'s announce address in its SAN), or set ' +
  'MNS_INSECURE_CLUSTER=true for a plaintext dev cluster on a trusted network.';

/** True when `MNS_INSECURE_CLUSTER` opts into plaintext Raft traffic. */
export function insecureClusterFromEnv(env: NodeJS.ProcessEnv = process.env): boolean {
  const v = (env.MNS_INSECURE_CLUSTER ?? '').trim().toLowerCase();
  return v === 'true' || v === '1';
}

/**
 * Build a TCP transport configuration for the distributed-core Cluster facade.
 *
 * This is the production transport — it establishes real TCP connections between
 * nodes for Raft RPCs (AppendEntries, RequestVote, InstallSnapshot) and cluster
 * membership gossip (JOIN, PING, PONG, FAILURE_DETECTION).
 *
 * Secure by default: with any seed nodes it throws unless `opts.tls` carries
 * a CA and peer verification is on, or `opts.insecure` is set. A node with
 * no seeds (a single voter) binds loopback and needs no TLS.
 *
 * distributed-core's Cluster facade has no hook for a shared token on Raft
 * frames, so peer authentication is the mutual-TLS certificate check.
 */
export function buildTcpTransportConfig(opts: NetworkTransportOptions): ClusterTransportConfig {
  const networked = opts.seedNodes.length > 0;
  if (networked && !opts.insecure) {
    if (!opts.tls) {
      throw new Error(`Raft traffic between nodes must use TLS. ${INSECURE_CLUSTER_HINT}`);
    }
    if (!opts.tls.ca) {
      throw new Error(
        `Raft TLS needs a CA bundle so nodes can verify each other (CLUSTER_TLS_CA). ${INSECURE_CLUSTER_HINT}`,
      );
    }
    if (opts.tls.rejectUnauthorized === false) {
      throw new Error(
        'CLUSTER_TLS_REQUIRE_CLIENT_AUTH=false turns off peer verification, which leaves Raft ' +
        'traffic unauthenticated; it is only allowed together with MNS_INSECURE_CLUSTER=true.',
      );
    }
  }
  const cfg: ClusterTransportConfig = {
    type: 'tcp',
    port: opts.port,
    address: opts.bindAddress ?? (networked ? '0.0.0.0' : '127.0.0.1'),
    announceAddress: opts.announceAddress,
    seedNodes: opts.seedNodes,
  };
  if (opts.tls) cfg.tls = opts.tls;
  return cfg;
}

/**
 * Build a `ClusterTlsOptions` from the `CLUSTER_TLS_*` environment variables.
 * Returns `undefined` when no TLS env vars are set; `buildTcpTransportConfig`
 * then refuses a multi-node cluster unless MNS_INSECURE_CLUSTER=true.
 *
 * Recognized env vars:
 *   - `CLUSTER_TLS_CERT` — path to server/client cert (PEM)
 *   - `CLUSTER_TLS_KEY`  — path to private key (PEM)
 *   - `CLUSTER_TLS_CA`   — optional path to CA bundle (PEM); enables mTLS
 *   - `CLUSTER_TLS_REQUIRE_CLIENT_AUTH` — 'true'|'false' (default 'true');
 *     mapped to `rejectUnauthorized` in distributed-core's `TlsConfig`.
 *
 * Throws if `CERT` is set without `KEY` (or vice versa) — partial config
 * is almost always a deploy bug we want surfaced loudly at startup.
 */
export function loadTlsOptionsFromEnv(env: NodeJS.ProcessEnv = process.env): ClusterTlsOptions | undefined {
  const certPath = env.CLUSTER_TLS_CERT;
  const keyPath = env.CLUSTER_TLS_KEY;
  if (!certPath && !keyPath) return undefined;
  if (!certPath || !keyPath) {
    throw new Error(
      'CLUSTER_TLS_CERT and CLUSTER_TLS_KEY must both be set (or both unset). ' +
        `Got CERT=${certPath ? 'set' : 'unset'}, KEY=${keyPath ? 'set' : 'unset'}.`,
    );
  }
  const tls: ClusterTlsOptions = {
    cert: readFileSync(certPath),
    key: readFileSync(keyPath),
  };
  if (env.CLUSTER_TLS_CA) tls.ca = readFileSync(env.CLUSTER_TLS_CA);
  if (env.CLUSTER_TLS_REQUIRE_CLIENT_AUTH !== undefined) {
    tls.rejectUnauthorized = env.CLUSTER_TLS_REQUIRE_CLIENT_AUTH !== 'false';
  }
  return tls;
}

/**
 * Build an in-memory transport configuration for testing.
 * Uses distributed-core's InMemoryAdapter for deterministic, fast testing.
 */
export function buildInMemoryTransportConfig(peerNodeIds: string[]): ClusterTransportConfig {
  return {
    type: 'in-memory',
    seedNodes: peerNodeIds,
  };
}

/**
 * Parse CLUSTER_SEEDS environment variable into seed node addresses.
 * Accepts comma-separated host:port pairs.
 *
 * Example: "10.0.0.1:9000,10.0.0.2:9000,10.0.0.3:9000"
 */
export function parseSeedNodes(seedsEnv: string): string[] {
  return seedsEnv
    .split(',')
    .map(s => s.trim())
    .filter(Boolean);
}

/**
 * Validate that a seed address is well-formed (host:port).
 */
export function validateSeedAddress(address: string): boolean {
  const parts = address.split(':');
  if (parts.length !== 2) return false;
  const port = parseInt(parts[1], 10);
  return !isNaN(port) && port > 0 && port < 65536 && parts[0].length > 0;
}

/**
 * Configuration helper for Kubernetes/Docker deployments.
 * Resolves peer addresses from environment or DNS.
 *
 * In Kubernetes, peers can be discovered via headless service DNS:
 *   - node-0.nosql-store.default.svc.cluster.local:9000
 *   - node-1.nosql-store.default.svc.cluster.local:9000
 *   - node-2.nosql-store.default.svc.cluster.local:9000
 */
export function buildK8sTransportConfig(opts: {
  port: number;
  podName: string;
  serviceName: string;
  namespace?: string;
  replicaCount: number;
}): NetworkTransportOptions {
  const namespace = opts.namespace ?? 'default';
  const domain = `${opts.serviceName}.${namespace}.svc.cluster.local`;

  const seedNodes: string[] = [];
  for (let i = 0; i < opts.replicaCount; i++) {
    const peerName = `${opts.serviceName}-${i}`;
    if (peerName !== opts.podName) {
      seedNodes.push(`${peerName}.${domain}:${opts.port}`);
    }
  }

  return {
    port: opts.port,
    announceAddress: `${opts.podName}.${domain}`,
    seedNodes,
  };
}
