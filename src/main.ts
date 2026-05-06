#!/usr/bin/env node
import { HttpServer } from './server/HttpServer';

const port = parseInt(process.env['PORT'] ?? '8000', 10);
const host = process.env['HOST'] ?? '0.0.0.0';

const server = new HttpServer(undefined, { port, host });

server.start().then(() => {
  process.stdout.write(`managed-nosql-store listening on ${host}:${port}\n`);
}).catch(err => {
  process.stderr.write(`Failed to start: ${err}\n`);
  process.exit(1);
});

process.on('SIGTERM', () => server.stop().then(() => process.exit(0)));
process.on('SIGINT', () => server.stop().then(() => process.exit(0)));
