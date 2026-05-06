import http from 'http';
import fs from 'fs';
import path from 'path';

/**
 * Simple HTTP server that serves the operational dashboard
 */
export class DashboardServer {
  private server: http.Server | null = null;
  private port: number;

  constructor(port = 8080) {
    this.port = port;
  }

  start(): Promise<void> {
    return new Promise((resolve) => {
      const dashboardPath = path.join(__dirname, '../../ops/dashboard.html');

      this.server = http.createServer((req, res) => {
        if (req.url === '/' || req.url === '/dashboard') {
          res.writeHead(200, { 'Content-Type': 'text/html' });
          const html = fs.readFileSync(dashboardPath, 'utf8');
          res.end(html);
        } else {
          res.writeHead(404);
          res.end('Not Found');
        }
      });

      this.server.listen(this.port, () => {
        console.log(`[Dashboard] Server listening on http://localhost:${this.port}`);
        resolve();
      });
    });
  }

  stop(): Promise<void> {
    return new Promise((resolve) => {
      if (this.server) {
        this.server.close(() => {
          this.server = null;
          resolve();
        });
      } else {
        resolve();
      }
    });
  }
}
