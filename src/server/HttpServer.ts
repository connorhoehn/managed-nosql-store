import http from 'http';
import { ItemStore } from '../store/ItemStore';
import { dispatch } from './handlers';

export interface HttpServerOptions {
  port?: number;
  host?: string;
  /** TTL sweep interval in seconds (default 300). Set to 0 to disable. */
  ttlSweepIntervalSeconds?: number;
}

export class HttpServer {
  private server: http.Server;
  private store: ItemStore;
  private sweepTimer: ReturnType<typeof setInterval> | undefined;

  constructor(store?: ItemStore, private options: HttpServerOptions = {}) {
    this.store = store ?? new ItemStore();
    this.server = http.createServer((req, res) => this.handleRequest(req, res));
  }

  get itemStore(): ItemStore { return this.store; }

  start(): Promise<void> {
    const port = this.options.port ?? 8000;
    const host = this.options.host ?? '127.0.0.1';
    const sweepInterval = (this.options.ttlSweepIntervalSeconds ?? 300) * 1000;
    if (sweepInterval > 0) {
      this.sweepTimer = setInterval(() => this.store.sweepExpired(), sweepInterval);
      if (this.sweepTimer.unref) this.sweepTimer.unref(); // don't keep process alive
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

      const result = dispatch(this.store, target, body);
      res.writeHead(result.status, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify(result.body));
    });
  }
}
