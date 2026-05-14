/**
 * Builds an `AntiEntropyTransportFactory` backed by
 * distributed-core's `HttpMerkleTransport`. Because the upstream client
 * has one (subtreePath, valuesPath) pair per instance, but our wire
 * format dispatches by table inside the URL (`/antientropy/{table}/...`),
 * we construct a fresh transport per (table, peer) and cache it.
 *
 * Peer endpoints are the bare base URL of the peer's
 * `HttpAntiEntropyServer` (e.g., `http://node-b:4501`). The factory
 * appends the per-table subpath itself.
 */
import { HttpMerkleTransport } from 'distributed-core/dist/cluster/antientropy/HttpMerkleTransport';
import type { MerkleTransport } from 'distributed-core/dist/cluster/antientropy/MerkleTransport';
import type { Item } from '../../types';
import type { AntiEntropyTransportFactory } from './AntiEntropySweeper';

export interface HttpMerkleTransportFactoryConfig {
  /** Map of peerNodeId → base URL (no trailing slash, no path suffix). */
  peerEndpoints: Readonly<Record<string, string>> | ReadonlyMap<string, string>;
  /** Optional headers attached to every request (e.g. `Authorization`). */
  headers?: Record<string, string>;
  /** Per-call timeout in ms. Omit for no timeout. */
  timeoutMs?: number;
  /** Pluggable fetch (mainly for tests). Defaults to global fetch. */
  fetchImpl?: typeof fetch;
  /** URL path prefix; default `/antientropy`. Must match the server. */
  pathPrefix?: string;
}

const DEFAULT_PATH_PREFIX = '/antientropy';

function endpointFor(
  peers: Readonly<Record<string, string>> | ReadonlyMap<string, string>,
  peerId: string,
): string | undefined {
  if (peers instanceof Map) return peers.get(peerId);
  return (peers as Record<string, string>)[peerId];
}

/**
 * Returns a factory closure suitable for `AntiEntropySweeperOptions.transportFactory`.
 * Returning `null` for a peer with no endpoint configured falls back to
 * the in-process callback path (so partially-rolled-out HTTP clusters
 * still converge).
 */
export function createHttpMerkleTransportFactory(
  config: HttpMerkleTransportFactoryConfig,
): AntiEntropyTransportFactory {
  const prefix = (config.pathPrefix ?? DEFAULT_PATH_PREFIX).replace(/\/$/, '');
  const cache = new Map<string, MerkleTransport<string, Item>>();
  return ({ tableName, peerNodeId }) => {
    const baseUrl = endpointFor(config.peerEndpoints, peerNodeId);
    if (!baseUrl) return null;
    const cacheKey = `${peerNodeId}::${tableName}`;
    const hit = cache.get(cacheKey);
    if (hit) return hit;
    const encoded = encodeURIComponent(tableName);
    const transport = new HttpMerkleTransport<string, Item>({
      peerEndpoints: { [peerNodeId]: baseUrl.replace(/\/$/, '') },
      headers: config.headers,
      timeoutMs: config.timeoutMs,
      fetchImpl: config.fetchImpl,
      subtreePath: `${prefix}/${encoded}/subtree`,
      valuesPath: `${prefix}/${encoded}/values`,
    });
    cache.set(cacheKey, transport);
    return transport;
  };
}

/**
 * Parse the `ANTIENTROPY_PEERS` env value into a plain
 * `{ nodeId: url }` record. Format: comma-separated `nodeId=url` pairs.
 * Empty / whitespace-only entries are skipped. Invalid entries throw —
 * silent acceptance would leave a misconfigured cluster believing it's
 * fully wired.
 */
export function parsePeersEnv(raw: string | undefined): Record<string, string> {
  if (!raw) return {};
  const out: Record<string, string> = {};
  for (const part of raw.split(',')) {
    const trimmed = part.trim();
    if (trimmed.length === 0) continue;
    const eq = trimmed.indexOf('=');
    if (eq <= 0 || eq === trimmed.length - 1) {
      throw new Error(
        `Invalid ANTIENTROPY_PEERS entry "${trimmed}" — expected "nodeId=url"`,
      );
    }
    const id = trimmed.slice(0, eq).trim();
    const url = trimmed.slice(eq + 1).trim();
    out[id] = url;
  }
  return out;
}
