/**
 * Trace context propagation — wire-level assertions.
 *
 * The server is a cooperative participant in someone else's distributed
 * trace: it does NOT generate trace ids, but it does echo whatever
 * X-Amzn-Trace-Id / traceparent / tracestate the caller sent so clients
 * can correlate.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import { extractTraceContext } from '../src/server/trace';

let server: HttpServer;
let baseUrl: string;

function ddbPost(
  target: string,
  body: object,
  extraHeaders: Record<string, string> = {},
): Promise<{ status: number; data: any; headers: http.IncomingHttpHeaders }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const req = http.request({
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
        ...extraHeaders,
      },
    }, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data, headers: res.headers });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => { await server.stop(); });

describe('extractTraceContext — unit', () => {
  it('returns empty context when no trace headers are present', () => {
    const ctx = extractTraceContext({});
    expect(Object.keys(ctx.headers)).toHaveLength(0);
    expect(Object.keys(ctx.meta)).toHaveLength(0);
  });

  it('echoes X-Amzn-Trace-Id with canonical casing', () => {
    const ctx = extractTraceContext({ 'x-amzn-trace-id': 'Root=1-abc-def;Parent=xxx' });
    expect(ctx.headers['X-Amzn-Trace-Id']).toBe('Root=1-abc-def;Parent=xxx');
  });

  it('echoes W3C traceparent and tracestate with lowercase canonical names', () => {
    const ctx = extractTraceContext({
      traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
      tracestate: 'rojo=00f067aa0ba902b7',
    });
    expect(ctx.headers.traceparent).toBe('00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01');
    expect(ctx.headers.tracestate).toBe('rojo=00f067aa0ba902b7');
  });

  it('coerces array-form duplicate header to the first value', () => {
    const ctx = extractTraceContext({ traceparent: ['first', 'second'] as any });
    expect(ctx.headers.traceparent).toBe('first');
  });

  it('ignores empty-string trace headers', () => {
    const ctx = extractTraceContext({ traceparent: '' });
    expect(Object.keys(ctx.headers)).toHaveLength(0);
  });
});

describe('HttpServer — trace echo on success path', () => {
  it('echoes X-Amzn-Trace-Id on a successful ListTables response', async () => {
    const traceId = 'Root=1-aabbccdd-1234567890abcdef;Parent=cafef00d';
    const res = await ddbPost('ListTables', {}, { 'X-Amzn-Trace-Id': traceId });
    expect(res.status).toBe(200);
    expect(res.headers['x-amzn-trace-id']).toBe(traceId);
  });

  it('echoes W3C traceparent + tracestate on success', async () => {
    const traceparent = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';
    const tracestate = 'congo=t61rcWkgMzE';
    const res = await ddbPost('ListTables', {}, { traceparent, tracestate });
    expect(res.status).toBe(200);
    expect(res.headers.traceparent).toBe(traceparent);
    expect(res.headers.tracestate).toBe(tracestate);
  });

  it('sends no trace headers when the caller sent none', async () => {
    const res = await ddbPost('ListTables', {});
    expect(res.status).toBe(200);
    expect(res.headers['x-amzn-trace-id']).toBeUndefined();
    expect(res.headers.traceparent).toBeUndefined();
  });

  it('echoes trace headers on a 429 throttled response', async () => {
    // Saturate the unknown bucket so ListTables 429s. ListTables is table-less
    // → routes to the "unknown" bucket. Use the small default of 64 from env;
    // we can't easily flip server config here, so use the per-table backpressure
    // getter to saturate it directly.
    const t = (server as any).perTableThrottle;
    const acquired: Array<{ release: () => void }> = [];
    for (let i = 0; i < 64; i++) {
      const a = t.tryAcquire(null);
      if (a.admitted) acquired.push(a);
    }
    try {
      const traceId = 'Root=1-deadbeef-1';
      const res = await ddbPost('ListTables', {}, { 'X-Amzn-Trace-Id': traceId });
      expect(res.status).toBe(429);
      expect(res.headers['x-amzn-trace-id']).toBe(traceId);
    } finally {
      for (const a of acquired) a.release();
    }
  });
});
