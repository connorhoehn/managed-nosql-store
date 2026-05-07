/**
 * MetadataConfig — configuration for the metadata service layer.
 *
 * Supports two modes:
 *   - "in-process" (default): All metadata is stored in-memory within the same
 *     process. No network hops. Backward-compatible with the pre-metadata-
 *     service architecture.
 *   - "remote": Metadata is served by a standalone MetadataServer process.
 *     Storage nodes act as HTTP clients.
 *
 * Configuration is loaded from environment variables for production
 * deployments, with a programmatic config option for tests.
 */

export type MetadataMode = 'in-process' | 'remote';

export interface MetadataConfig {
  /** Metadata service mode. Default: 'in-process'. */
  mode: MetadataMode;
  /** Local node identifier. Required. */
  nodeId: string;
  /** Local node address (host:port) for registration. */
  nodeAddress: string;
  /** Remote metadata server URL. Required when mode='remote'. */
  url?: string;
  /** Request timeout for remote mode (ms). Default: 5000. */
  timeoutMs?: number;
  /** Max retries for remote mode. Default: 3. */
  maxRetries?: number;
  /** Circuit breaker failure threshold. Default: 5. */
  circuitBreakerThreshold?: number;
  /** Circuit breaker reset time (ms). Default: 30000. */
  circuitBreakerResetMs?: number;
  /** Heartbeat interval (ms). Default: 10000. */
  heartbeatIntervalMs?: number;
  /** Virtual nodes for consistent hashing (in-process mode). Default: 150. */
  virtualNodes?: number;
}

/**
 * Load metadata configuration from environment variables.
 *
 * Env vars:
 *   METADATA_MODE       — 'in-process' | 'remote' (default: 'in-process')
 *   METADATA_URL        — Remote metadata server URL (required for remote mode)
 *   METADATA_TIMEOUT_MS — Request timeout (default: 5000)
 *   METADATA_MAX_RETRIES — Max retries (default: 3)
 *   METADATA_CB_THRESHOLD — Circuit breaker threshold (default: 5)
 *   METADATA_CB_RESET_MS — Circuit breaker reset time (default: 30000)
 *   METADATA_HEARTBEAT_MS — Heartbeat interval (default: 10000)
 *   NODE_ID             — Local node identifier
 *   NODE_ADDRESS        — Local node address (host:port)
 */
export function loadMetadataConfigFromEnv(): MetadataConfig {
  const mode = (process.env['METADATA_MODE'] ?? 'in-process') as MetadataMode;
  const nodeId = process.env['NODE_ID'] ?? `node-${process.pid}`;
  const nodeAddress = process.env['NODE_ADDRESS'] ?? '127.0.0.1:8000';

  const config: MetadataConfig = {
    mode,
    nodeId,
    nodeAddress,
  };

  if (mode === 'remote') {
    const url = process.env['METADATA_URL'];
    if (!url) {
      throw new Error(
        'METADATA_URL environment variable is required when METADATA_MODE=remote',
      );
    }
    config.url = url;
  }

  const timeoutMs = process.env['METADATA_TIMEOUT_MS'];
  if (timeoutMs) config.timeoutMs = parseInt(timeoutMs, 10);

  const maxRetries = process.env['METADATA_MAX_RETRIES'];
  if (maxRetries) config.maxRetries = parseInt(maxRetries, 10);

  const cbThreshold = process.env['METADATA_CB_THRESHOLD'];
  if (cbThreshold) config.circuitBreakerThreshold = parseInt(cbThreshold, 10);

  const cbReset = process.env['METADATA_CB_RESET_MS'];
  if (cbReset) config.circuitBreakerResetMs = parseInt(cbReset, 10);

  const heartbeat = process.env['METADATA_HEARTBEAT_MS'];
  if (heartbeat) config.heartbeatIntervalMs = parseInt(heartbeat, 10);

  return config;
}
