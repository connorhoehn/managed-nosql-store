/**
 * Replication configuration for the managed-nosql-store cluster layer.
 *
 * Supports two modes:
 *   - "raft"   — Strong consistency via Raft consensus (default). All writes
 *                go through leader proposal; linearizable reads use readIndex.
 *   - "quorum" — Eventual consistency via Dynamo-style quorum protocol.
 *                Writes fan out to N replicas, wait for W acks. Failures are
 *                handled via hinted handoff with replay on recovery.
 *
 * The mode is selected at node startup and cannot be changed at runtime
 * (mixed-mode clusters are not supported).
 */

export type ReplicationMode = 'raft' | 'quorum';

export interface QuorumReplicationOptions {
  /**
   * Replication factor — total number of replicas (including the coordinator).
   * Default: 3.
   */
  replicationFactor: number;

  /**
   * Write quorum — minimum acks required for a write to succeed.
   * Must satisfy: W + R > RF for strong consistency guarantee.
   * Default: 2.
   */
  writeQuorum: number;

  /**
   * Read quorum — minimum acks required for a read to succeed.
   * Default: 1 (eventual consistency; set to 2 for strong reads).
   */
  readQuorum: number;

  /**
   * Per-replica RPC timeout in milliseconds.
   * Default: 5000.
   */
  replicaTimeoutMs: number;

  /**
   * Hinted handoff TTL — how long hints are retained for unavailable replicas.
   * Default: 4 hours (14400000 ms).
   */
  hintRetentionMs: number;

  /**
   * Maximum hints queued per unavailable target.
   * Default: 10000.
   */
  maxHintsPerTarget: number;
}

export interface ReplicationConfig {
  /**
   * Replication mode. Default: "raft".
   */
  mode: ReplicationMode;

  /**
   * Quorum-specific options. Only used when mode === "quorum".
   */
  quorum: QuorumReplicationOptions;
}

/**
 * Default replication configuration.
 */
export const DEFAULT_REPLICATION_CONFIG: ReplicationConfig = {
  mode: 'raft',
  quorum: {
    replicationFactor: 3,
    writeQuorum: 2,
    readQuorum: 1,
    replicaTimeoutMs: 5000,
    hintRetentionMs: 4 * 60 * 60 * 1000, // 4 hours
    maxHintsPerTarget: 10_000,
  },
};

/**
 * Merge user-supplied partial config with defaults.
 */
export function resolveReplicationConfig(
  partial?: Partial<ReplicationConfig> & { quorum?: Partial<QuorumReplicationOptions> }
): ReplicationConfig {
  const mode = partial?.mode ?? DEFAULT_REPLICATION_CONFIG.mode;
  const quorum: QuorumReplicationOptions = {
    ...DEFAULT_REPLICATION_CONFIG.quorum,
    ...(partial?.quorum ?? {}),
  };
  return { mode, quorum };
}

/**
 * Library-helper to build a `ReplicationConfig` from environment variables.
 *
 * **Important:** this is a programmatic helper for callers constructing a
 * `QuorumReplicationLayer` manually (see `QuorumIntegration.ts`). It is NOT
 * wired into `main.ts` / `HttpServer` / `RaftClusterServer` — the runtime
 * server entry points always start in Raft mode. Setting `REPLICATION_MODE=quorum`
 * via env var does not change the running server's behavior.
 *
 * If quorum mode is ever surfaced as an operator-facing deployment mode,
 * `main.ts` will need a branch to instantiate `QuorumReplicationLayer` and
 * route HTTP through it — at that point this loader becomes load-bearing.
 *
 * Env vars consulted:
 *   REPLICATION_MODE          — "raft" | "quorum" (default: "raft")
 *   QUORUM_RF                 — replication factor (default: 3)
 *   QUORUM_W                  — write quorum (default: 2)
 *   QUORUM_R                  — read quorum (default: 1)
 *   QUORUM_TIMEOUT_MS         — per-replica timeout (default: 5000)
 *   QUORUM_HINT_RETENTION_MS  — hint TTL (default: 14400000)
 *   QUORUM_MAX_HINTS          — max hints per target (default: 10000)
 */
export function replicationConfigFromEnv(): ReplicationConfig {
  const mode = (process.env['REPLICATION_MODE'] ?? 'raft') as ReplicationMode;
  if (mode !== 'raft' && mode !== 'quorum') {
    throw new Error(`Invalid REPLICATION_MODE: "${mode}". Must be "raft" or "quorum".`);
  }
  return resolveReplicationConfig({
    mode,
    quorum: {
      replicationFactor: parseInt(process.env['QUORUM_RF'] ?? '3', 10),
      writeQuorum: parseInt(process.env['QUORUM_W'] ?? '2', 10),
      readQuorum: parseInt(process.env['QUORUM_R'] ?? '1', 10),
      replicaTimeoutMs: parseInt(process.env['QUORUM_TIMEOUT_MS'] ?? '5000', 10),
      hintRetentionMs: parseInt(process.env['QUORUM_HINT_RETENTION_MS'] ?? '14400000', 10),
      maxHintsPerTarget: parseInt(process.env['QUORUM_MAX_HINTS'] ?? '10000', 10),
    },
  });
}
