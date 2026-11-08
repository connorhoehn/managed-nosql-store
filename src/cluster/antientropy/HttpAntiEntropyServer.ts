/**
 * HTTP server adapter that mounts distributed-core's `HttpMerkleServer`
 * for every table on an `ItemStore`, routed by URL path so a single port
 * can serve any number of tables.
 *
 * Wire format (per table):
 *   POST /antientropy/{tableName}/subtree  body: { range }  → 200 MerkleSubtree
 *   POST /antientropy/{tableName}/values   body: { keys }   → 200 KVEntry[]
 *
 * Two integration shapes:
 *   - Standalone listener: `server.listen(port)` spins up a dedicated
 *     `http.Server` (default in `MultiNodeCluster` when env-driven HTTP
 *     anti-entropy is enabled). Distinct from the DDB API port — the
 *     anti-entropy traffic is internal east-west.
 *   - Mounted: call `server.handle(req, res)` from an existing HTTP
 *     framework (Express/Fastify/etc) for callers that already run an
 *     internal-control HTTP server.
 *
 * The server intentionally does not implement auth — wrap it behind mTLS
 * or check a bearer header in your framework before delegating to
 * `handle()`. The matching client (`HttpMerkleTransport`) sends the
 * caller-supplied `headers` on every request, so a shared bearer token is
 * the simplest scheme.
 */
import {
  HttpMerkleServer,
  type HttpMerkleServerConfig,
} from 'distributed-core/cluster';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'http';
import type { ItemStore } from '../../store/ItemStore';
import { isLoopbackHost } from '../../config/insecureDevMode';
import type { Item } from '../../types';
import { ItemStoreKVAdapter } from './ItemStoreKVAdapter';

/**
 * Default URL prefix. Per-table paths are
 *   `${PREFIX}/${tableName}/subtree`
 *   `${PREFIX}/${tableName}/values`
 * Override via {@link HttpAntiEntropyServerConfig.pathPrefix}.
 */
const DEFAULT_PATH_PREFIX = '/antientropy';

export interface HttpAntiEntropyServerConfig {
  /** ItemStore to expose. All current and future tables on it are routable. */
  store: ItemStore;
  /** Optional per-table HttpMerkleServer config overrides (sans `localStore`/`compare`). */
  merkleServerOptions?: Omit<
    HttpMerkleServerConfig<string, Item>,
    'localStore' | 'compare' | 'subtreePath' | 'valuesPath'
  >;
  /** URL prefix; default `/antientropy`. */
  pathPrefix?: string;
  /**
   * Optional auth check. If provided and returns false, the request is
   * rejected with 401 before any per-table dispatch. Use for shared
   * bearer-token auth or to bridge a sidecar's mTLS check.
   */
  authorize?: (req: IncomingMessage) => boolean;
  /**
   * Allow `listen()` on a non-loopback host without `authorize` (dev only).
   * Default: false. The host sets it from INSECURE_DEV_MODE=true.
   */
  insecure?: boolean;
}

const compareString = (a: string, b: string) =>
  a < b ? -1 : a > b ? 1 : 0;

export class HttpAntiEntropyServer {
  private readonly store: ItemStore;
  private readonly pathPrefix: string;
  private readonly merkleOptions: Omit<
    HttpMerkleServerConfig<string, Item>,
    'localStore' | 'compare' | 'subtreePath' | 'valuesPath'
  >;
  private readonly authorize?: (req: IncomingMessage) => boolean;
  private readonly insecure: boolean;
  private readonly perTable = new Map<string, HttpMerkleServer<string, Item>>();
  private httpServer: Server | null = null;
  private listeningPort: number | null = null;

  constructor(config: HttpAntiEntropyServerConfig) {
    this.store = config.store;
    this.pathPrefix = (config.pathPrefix ?? DEFAULT_PATH_PREFIX).replace(/\/$/, '');
    this.merkleOptions = config.merkleServerOptions ?? {};
    this.authorize = config.authorize;
    this.insecure = config.insecure ?? false;
  }

  /**
   * Start a standalone listener on the given port. Resolves once
   * `server.listen` fires its 'listening' event.
   */
  async listen(port: number, host = '127.0.0.1'): Promise<number> {
    if (!this.authorize && !this.insecure && !isLoopbackHost(host)) {
      throw new Error(
        `HttpAntiEntropyServer refuses to listen on ${host} without an authorize hook. ` +
        'Pass `authorize`, listen on 127.0.0.1, or pass `insecure: true` (the host sets it from INSECURE_DEV_MODE=true).',
      );
    }
    if (this.httpServer) {
      throw new Error('HttpAntiEntropyServer already listening');
    }
    const srv = createServer((req, res) => this.handle(req, res));
    await new Promise<void>((resolve, reject) => {
      srv.once('error', reject);
      srv.listen(port, host, () => {
        srv.removeListener('error', reject);
        resolve();
      });
    });
    this.httpServer = srv;
    const addr = srv.address();
    this.listeningPort =
      addr && typeof addr === 'object' ? addr.port : port;
    return this.listeningPort;
  }

  /** Stop a previously-started standalone listener. */
  async close(): Promise<void> {
    if (!this.httpServer) return;
    const srv = this.httpServer;
    this.httpServer = null;
    this.listeningPort = null;
    await new Promise<void>((resolve, reject) => {
      srv.close((err) => (err ? reject(err) : resolve()));
    });
  }

  /** The port the listener is bound to (or null if not started). */
  port(): number | null {
    return this.listeningPort;
  }

  /**
   * Direct request handler. Use this when mounting inside an existing
   * HTTP framework — pass the framework's raw req/res through.
   */
  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    if (this.authorize && !this.authorize(req)) {
      this.respond(res, 401, { error: 'unauthorized' });
      return;
    }
    const url = (req.url ?? '').split('?')[0];
    if (!url.startsWith(this.pathPrefix + '/')) {
      this.respond(res, 404, { error: 'not found' });
      return;
    }
    const remainder = url.slice(this.pathPrefix.length + 1);
    // Expect `${tableName}/(subtree|values)` — tableName cannot contain '/'.
    const slashIdx = remainder.lastIndexOf('/');
    if (slashIdx <= 0) {
      this.respond(res, 404, { error: 'not found' });
      return;
    }
    const tableName = decodeURIComponent(remainder.slice(0, slashIdx));
    const op = remainder.slice(slashIdx + 1);
    if (op !== 'subtree' && op !== 'values') {
      this.respond(res, 404, { error: 'not found' });
      return;
    }
    let inner: HttpMerkleServer<string, Item>;
    try {
      inner = this.serverFor(tableName);
    } catch {
      this.respond(res, 404, { error: `unknown table: ${tableName}` });
      return;
    }
    // Delegate to the inner server's listener. We need to rewrite the URL
    // so the inner server sees its own paths, since it routes by exact
    // match against `subtreePath`/`valuesPath` (defaults).
    const innerPath =
      op === 'subtree' ? '/antientropy/subtree' : '/antientropy/values';
    const originalUrl = req.url;
    req.url = innerPath + (originalUrl?.includes('?')
      ? originalUrl.slice(originalUrl.indexOf('?'))
      : '');
    try {
      inner.requestListener()(req, res);
    } finally {
      req.url = originalUrl;
    }
  }

  private serverFor(tableName: string): HttpMerkleServer<string, Item> {
    let s = this.perTable.get(tableName);
    if (s) return s;
    // Will throw if the table doesn't exist on this store.
    this.store.describeTable(tableName);
    const adapter = new ItemStoreKVAdapter(this.store, tableName);
    s = new HttpMerkleServer<string, Item>({
      ...this.merkleOptions,
      localStore: adapter,
      compare: compareString,
    });
    this.perTable.set(tableName, s);
    return s;
  }

  private respond(res: ServerResponse, status: number, body: unknown): void {
    if (res.headersSent) return;
    res.statusCode = status;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(body));
  }
}
