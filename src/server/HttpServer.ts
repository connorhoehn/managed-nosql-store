import http from 'http';
import fs from 'fs';
import path from 'path';
import { ItemStore } from '../store/ItemStore';
import { dispatch } from './handlers';
import { LocalMetrics, OperationName } from '../metrics/LocalMetrics';

export interface HttpServerOptions {
  port?: number;
  host?: string;
  /** TTL sweep interval in seconds (default 300). Set to 0 to disable. */
  ttlSweepIntervalSeconds?: number;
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
  readonly metrics: LocalMetrics;

  constructor(store?: ItemStore, private options: HttpServerOptions = {}) {
    this.store = store ?? new ItemStore();
    this.metrics = new LocalMetrics();
    this.server = http.createServer((req, res) => this.handleRequest(req, res));
  }

  get itemStore(): ItemStore { return this.store; }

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

    let raw = '';
    req.on('data', chunk => { raw += chunk; });
    req.on('end', () => {
      let body: Record<string, unknown>;
      try {
        body = raw ? JSON.parse(raw) : {};
      } catch {
        res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
        res.end(JSON.stringify({ __type: 'SerializationException', message: 'Invalid JSON body' }));
        return;
      }

      const t0 = Date.now();
      const result = dispatch(this.store, target, body);
      const latencyMs = Date.now() - t0;

      const op = TARGET_TO_OP[target];
      if (op) {
        const isError = result.status >= 400;
        this.metrics.record(op, latencyMs, isError);

        // Refresh per-table stats after write operations
        if (['PutItem', 'UpdateItem', 'DeleteItem', 'BatchWriteItem', 'TransactWriteItems', 'CreateTable', 'DeleteTable'].includes(op)) {
          this.refreshTableStats();
        }
      }

      res.writeHead(result.status, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify(result.body));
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
    const snap = this.metrics.snapshot();
    res.writeHead(200, {
      'Content-Type': 'application/json',
      'Access-Control-Allow-Origin': '*',
    });
    res.end(JSON.stringify(snap));
  }
}
