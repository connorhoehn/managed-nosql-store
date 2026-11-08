/**
 * HTTP-based ReplicationTransport for cross-region Global Tables.
 *
 * Sends replication events as POST requests to the peer region's
 * `/replication/inbound` endpoint. JSON body matches the `ReplicationEvent`
 * shape from `src/cluster/GlobalTables.ts`.
 *
 * Failure handling: on transport error the call rejects; the upstream
 * `CrossDCReplicator` retries based on its own cursor bookkeeping, so we
 * don't add a layer of retries here. The peer can also be down or
 * unreachable; mutations remain queued in the local change feed until
 * delivery succeeds.
 *
 * Tests can opt out of HTTP via an in-process `TransportFactory` (see
 * GlobalTablesRegistry constructor).
 */
import * as http from 'http';
import * as https from 'https';
import { URL } from 'url';
import type { ReplicationEvent, ReplicationTransport } from '../cluster/GlobalTables';

/**
 * Build a `ReplicationTransport` that POSTs to `${endpoint}/replication/inbound`.
 * The returned function captures the endpoint; the registry creates one per
 * (regionId, endpoint) pair.
 */
export function makeHttpReplicationTransport(
  _regionId: string,
  endpoint: string,
  options?: {
    timeoutMs?: number;
    /**
     * Shared token sent as `Authorization: Bearer <token>`. The receiving
     * cluster checks it on /replication/inbound. The host passes its
     * admin token; this module never reads the environment. Every region in
     * a global table must share that value.
     */
    authToken?: string;
  },
): ReplicationTransport {
  const timeoutMs = options?.timeoutMs ?? 10_000;
  const authToken = options?.authToken ?? '';
  return async function send(_target: string, event: ReplicationEvent): Promise<void> {
    if (!endpoint) {
      // Endpoint not configured (e.g., a test or partially-wired replica).
      // Drop silently rather than failing the upstream replicator.
      return;
    }
    const url = new URL('/replication/inbound', endpoint);
    const payload = JSON.stringify(event);
    const client = url.protocol === 'https:' ? https : http;
    await new Promise<void>((resolve, reject) => {
      const req = client.request(
        {
          method: 'POST',
          hostname: url.hostname,
          port: url.port || (url.protocol === 'https:' ? 443 : 80),
          path: url.pathname,
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
            ...(authToken ? { Authorization: `Bearer ${authToken}` } : {}),
          },
          timeout: timeoutMs,
        },
        (res) => {
          res.resume(); // discard body — replication is fire-and-await-ack
          if (res.statusCode && res.statusCode >= 200 && res.statusCode < 300) {
            resolve();
          } else {
            reject(new Error(`Replication endpoint returned ${res.statusCode}`));
          }
        },
      );
      req.on('error', reject);
      req.on('timeout', () => req.destroy(new Error('Replication request timeout')));
      req.write(payload);
      req.end();
    });
  };
}
