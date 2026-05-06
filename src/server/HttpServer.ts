import http from 'http';
import fs from 'fs';
import path from 'path';
import { ItemStore } from '../store/ItemStore';
import { dispatch } from './handlers';
import { StoreMetrics, OperationName } from '../metrics/StoreMetrics';
import {
  RequestThrottle,
  RequestThrottleConfig,
  loadThrottleConfigFromEnv,
  buildThrottleErrorBody,
} from './RequestThrottle';
import {
  RequestBodyLimits,
  loadBodyLimitsFromEnv,
  readBoundedBody,
  buildBodyTooLargeBody,
  buildReadTimeoutBody,
  BODY_TOO_LARGE_STATUS,
  READ_TIMEOUT_STATUS,
} from './RequestBodyReader';

export interface HttpServerOptions {
  port?: number;
  host?: string;
  /** TTL sweep interval in seconds (default 300). Set to 0 to disable. */
  ttlSweepIntervalSeconds?: number;
  /**
   * Override request throttle / backpressure settings. Defaults are read
   * from env vars (BACKPRESSURE_*). Pass `{ enabled: false }` to disable.
   */
  throttle?: Partial<RequestThrottleConfig>;
  /**
   * Override request body-size + read-timeout limits. Defaults are read from
   * env vars (MAX_REQUEST_BODY_BYTES, REQUEST_READ_TIMEOUT_MS).
   */
  bodyLimits?: Partial<RequestBodyLimits>;
}

// Map X-Amz-Target action names to OperationName enum values
const TARGET_TO_OP: Record<string, OperationName> = {
  'DynamoDB_20120810.PutItem': 'PutItem',
  'DynamoDB_20120810.GetItem': 'GetItem',
  'DynamoDB_20120810.UpdateItem': 'UpdateItem',
  'DynamoDB_20120810.DeleteItem': 'DeleteItem',
  'DynamoDB_20120810.Query': 'Query',
  'DynamoDB_20120810.Scan': 'Scan',
  'DynamoDB_20120810.BatchGetItem': 'BatchGetItem',
  'DynamoDB_20120810.BatchWriteItem': 'BatchWriteItem',
  'DynamoDB_20120810.TransactWriteItems': 'TransactWriteItems',
  'DynamoDB_20120810.TransactGetItems': 'TransactGetItems',
  'DynamoDB_20120810.CreateTable': 'CreateTable',
  'DynamoDB_20120810.DeleteTable': 'DeleteTable',
  'DynamoDB_20120810.DescribeTable': 'DescribeTable',
  'DynamoDB_20120810.ListTables': 'ListTables',
  'DynamoDB_20120810.UpdateTimeToLive': 'UpdateTimeToLive',
  'DynamoDB_20120810.ListStreams': 'ListStreams',
  'DynamoDB_20120810.DescribeStream': 'DescribeStream',
  'DynamoDB_20120810.GetShardIterator': 'GetShardIterator',
  'DynamoDB_20120810.GetRecords': 'GetRecords',
};

export class HttpServer {
  private server: http.Server;
  private store: ItemStore;
  private sweepTimer: ReturnType<typeof setInterval> | undefined;
  readonly metrics: StoreMetrics;
  private readonly throttle: RequestThrottle;
  private readonly bodyLimits: RequestBodyLimits;

  constructor(store?: ItemStore, private options: HttpServerOptions = {}) {
    this.store = store ?? new ItemStore();
    this.metrics = new StoreMetrics();
    const envCfg = loadThrottleConfigFromEnv();
    const cfg: RequestThrottleConfig = { ...envCfg, ...(options.throttle ?? {}) };
    this.throttle = new RequestThrottle(cfg);
    const envLimits = loadBodyLimitsFromEnv();
    this.bodyLimits = { ...envLimits, ...(options.bodyLimits ?? {}) };
    this.metrics.setBackpressureProvider(() => this.throttle.stats());
    this.server = http.createServer((req, res) => this.handleRequest(req, res));
  }

  get itemStore(): ItemStore { return this.store; }
  /** Exposed for tests + diagnostics. */
  get requestThrottle(): RequestThrottle { return this.throttle; }

  start(): Promise<void> {
    const port = this.options.port ?? 8000;
    const host = this.options.host ?? '127.0.0.1';
    const sweepInterval = (this.options.ttlSweepIntervalSeconds ?? 300) * 1000;
    if (sweepInterval > 0) {
      this.sweepTimer = setInterval(() => this.store.sweepExpired(), sweepInterval);
      if (this.sweepTimer.unref) this.sweepTimer.unref();
    }
    return new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(port, host, () => resolve());
    });
  }

  stop(): Promise<void> {
    if (this.sweepTimer) { clearInterval(this.sweepTimer); this.sweepTimer = undefined; }
    return new Promise((resolve, reject) => this.server.close(err => err ? reject(err) : resolve()));
  }

  private handleRequest(req: http.IncomingMessage, res: http.ServerResponse): void {
    // Dashboard routes (GET only)
    if (req.method === 'GET') {
      if (req.url === '/dashboard' || req.url === '/dashboard/') {
        return this.serveDashboard(res);
      }
      if (req.url === '/dashboard/metrics') {
        return this.serveMetrics(res);
      }
      res.writeHead(404, { 'Content-Type': 'text/plain' });
      res.end('Not Found');
      return;
    }

    if (req.method !== 'POST') {
      res.writeHead(405, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'MethodNotAllowedException', message: 'Only POST is supported' }));
      return;
    }

    const target = req.headers['x-amz-target'] as string | undefined;
    if (!target) {
      res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'MissingAction', message: 'X-Amz-Target header required' }));
      return;
    }

    // Body-size pre-check via Content-Length, BEFORE admission control. This
    // shields the throttle from oversized requests that would otherwise burn
    // an admission slot just to be rejected after the body is read.
    // We deliberately do NOT destroy the socket here — that would race the
    // response write and surface as a "socket hang up" on the client. We
    // simply send the 413 and ignore further body bytes; Node's HTTP server
    // closes the connection automatically once the response is finished and
    // there's an unread body.
    const declaredLen = parseContentLength(req.headers['content-length']);
    if (declaredLen !== null && declaredLen > this.bodyLimits.maxBodyBytes) {
      res.writeHead(BODY_TOO_LARGE_STATUS, {
        'Content-Type': 'application/x-amz-json-1.0',
        'Connection': 'close',
      });
      res.end(JSON.stringify(buildBodyTooLargeBody(declaredLen, this.bodyLimits.maxBodyBytes)));
      // Discard incoming body bytes so the socket doesn't fill the kernel buffer.
      req.on('data', () => { /* drain */ });
      req.on('error', () => { /* swallow */ });
      return;
    }

    // Admission control. Reject before reading the body when overloaded so
    // we don't burn memory buffering payloads we'll throw away. A retryable
    // ProvisionedThroughputExceededException matches DDB's data-plane
    // throttling shape and is recognized by the AWS SDK retry middleware.
    if (!this.throttle.tryAcquire()) {
      this.metrics.recordThrottled();
      const op = TARGET_TO_OP[target];
      if (op) this.metrics.record(op, 0, true);
      res.writeHead(429, {
        'Content-Type': 'application/x-amz-json-1.0',
        'Retry-After': '1',
      });
      res.end(JSON.stringify(buildThrottleErrorBody()));
      // Drain the request body in the background so the socket can be reused.
      req.resume();
      return;
    }

    let released = false;
    const release = () => { if (!released) { released = true; this.throttle.release(); } };
    res.on('close', release);

    readBoundedBody(req, this.bodyLimits).then(result => {
      if (result.kind === 'too-large') {
        release();
        if (!res.headersSent) {
          res.writeHead(BODY_TOO_LARGE_STATUS, {
            'Content-Type': 'application/x-amz-json-1.0',
            'Connection': 'close',
          });
          res.end(JSON.stringify(buildBodyTooLargeBody(result.received, result.limit)));
        }
        return;
      }
      if (result.kind === 'timeout') {
        release();
        if (!res.headersSent) {
          res.writeHead(READ_TIMEOUT_STATUS, {
            'Content-Type': 'application/x-amz-json-1.0',
            'Connection': 'close',
          });
          res.end(JSON.stringify(buildReadTimeoutBody(this.bodyLimits.readTimeoutMs)));
        }
        // Force the socket closed so a slow-drip client can't continue dripping.
        req.socket?.destroy();
        return;
      }
      if (result.kind === 'aborted') {
        release();
        return;
      }

      const raw = result.body;
      let body: Record<string, unknown>;
      try {
        body = raw ? JSON.parse(raw) : {};
      } catch {
        release();
        res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
        res.end(JSON.stringify({ __type: 'SerializationException', message: 'Invalid JSON body' }));
        return;
      }

      const t0 = Date.now();
      let dispatched;
      try {
        dispatched = dispatch(this.store, target, body);
      } finally {
        release();
      }
      const latencyMs = Date.now() - t0;

      const op = TARGET_TO_OP[target];
      if (op) {
        const isError = dispatched.status >= 400;
        this.metrics.record(op, latencyMs, isError);

        // Refresh per-table stats after write operations
        if (['PutItem', 'UpdateItem', 'DeleteItem', 'BatchWriteItem', 'TransactWriteItems', 'CreateTable', 'DeleteTable'].includes(op)) {
          this.refreshTableStats();
        }
      }

      res.writeHead(dispatched.status, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify(dispatched.body));
    }).catch(() => {
      release();
    });
  }

  private refreshTableStats(): void {
    const tableNames = this.store.listTables();
    for (const name of tableNames) {
      const items = this.store.scan(name);
      const bytes = JSON.stringify(items).length;
      this.metrics.setTableStats(name, items.length, bytes);
    }
  }

  private serveDashboard(res: http.ServerResponse): void {
    // Try ops/ relative to project root, then fall back to dist/
    const candidates = [
      path.join(__dirname, '../../ops/dashboard.html'),
      path.join(__dirname, '../../../ops/dashboard.html'),
    ];
    for (const p of candidates) {
      if (fs.existsSync(p)) {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(fs.readFileSync(p, 'utf8'));
        return;
      }
    }
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Dashboard HTML not found. Run from project root.');
  }

  private serveMetrics(res: http.ServerResponse): void {
    const snap = this.metrics.dashboardSnapshot();
    res.writeHead(200, {
      'Content-Type': 'application/json',
      'Access-Control-Allow-Origin': '*',
    });
    res.end(JSON.stringify(snap));
  }
}

/** Parse a Content-Length header value; returns null when absent/invalid. */
function parseContentLength(header: string | string[] | undefined): number | null {
  if (header === undefined) return null;
  const raw = Array.isArray(header) ? header[0] : header;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n >= 0 ? n : null;
}
