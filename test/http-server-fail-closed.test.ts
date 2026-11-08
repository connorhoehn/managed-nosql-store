/**
 * HttpServer fails closed: admin token on /replication/inbound and
 * /audit/tail, a refusal to bind an exposed host without credentials, a data
 * API auth hook, and no wildcard CORS on the dashboard routes.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { HttpServer } from '../src/server/HttpServer';

const TOKEN = 'fail-closed-admin-token';
const servers: HttpServer[] = [];

afterEach(async () => {
  for (const s of servers.splice(0)) await s.stop().catch(() => undefined);
});

async function start(opts: ConstructorParameters<typeof HttpServer>[1] = {}): Promise<{ server: HttpServer; base: string }> {
  const server = new HttpServer(undefined, { port: 0, ttlSweepIntervalSeconds: 0, dataDir: '', ...opts });
  servers.push(server);
  await server.start();
  const addr = server.server.address();
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return { server, base: `http://127.0.0.1:${addr.port}` };
}

describe('admin token routes', () => {
  it('with no admin token configured, /replication/inbound and /audit/tail answer 401 (not 400/404)', async () => {
    const { base } = await start();
    const inbound = await fetch(`${base}/replication/inbound`, { method: 'POST', body: '{}' });
    expect(inbound.status).toBe(401);
    const tail = await fetch(`${base}/audit/tail`);
    expect(tail.status).toBe(401);
    // A bearer of the empty string must not match an unset token.
    const empty = await fetch(`${base}/audit/tail`, { headers: { Authorization: 'Bearer ' } });
    expect(empty.status).toBe(401);
  });

  it('wrong token is 401; the right token passes the gate', async () => {
    const { base } = await start({ adminToken: TOKEN });
    const wrong = await fetch(`${base}/audit/tail`, { headers: { Authorization: 'Bearer nope' } });
    expect(wrong.status).toBe(401);
    const ok = await fetch(`${base}/audit/tail`, { headers: { Authorization: `Bearer ${TOKEN}` } });
    expect(ok.status).not.toBe(401);
    const inbound = await fetch(`${base}/replication/inbound`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${TOKEN}` },
      body: '{}',
    });
    expect(inbound.status).toBe(404); // no global tables registry, but past auth
  });

  it('the library ignores MNS_ADMIN_TOKEN in the environment', async () => {
    const saved = process.env['MNS_ADMIN_TOKEN'];
    process.env['MNS_ADMIN_TOKEN'] = TOKEN;
    try {
      const { base } = await start();
      const res = await fetch(`${base}/audit/tail`, { headers: { Authorization: `Bearer ${TOKEN}` } });
      expect(res.status).toBe(401);
    } finally {
      if (saved === undefined) delete process.env['MNS_ADMIN_TOKEN']; else process.env['MNS_ADMIN_TOKEN'] = saved;
    }
  });
});

describe('exposed bind refusal', () => {
  it('refuses a non-loopback host with no admin token', () => {
    expect(() => new HttpServer(undefined, { port: 0, host: '0.0.0.0' })).toThrow(/without an adminToken/);
  });

  it('refuses a non-loopback host with a token but no data API hook', () => {
    expect(() => new HttpServer(undefined, { port: 0, host: '0.0.0.0', adminToken: TOKEN })).toThrow(/authorize/);
  });

  it('accepts a non-loopback host with token and hook, or with insecure: true', async () => {
    const ok = new HttpServer(undefined, { port: 0, host: '0.0.0.0', adminToken: TOKEN, authorize: () => true, dataDir: '' });
    await ok.stop().catch(() => undefined);
    const dev = new HttpServer(undefined, { port: 0, host: '0.0.0.0', insecure: true, dataDir: '' });
    await dev.stop().catch(() => undefined);
  });

  it('loopback with nothing set constructs and starts', async () => {
    const { base } = await start();
    const res = await fetch(`${base}/dashboard/metrics`);
    expect(res.status).toBe(200);
  });
});

describe('data API authorize hook', () => {
  it('answers 401 when the hook says no, and reaches the handler when it says yes', async () => {
    const { base } = await start({ authorize: (req) => req.headers['x-mns-token'] === 'data-secret' });
    const headers = { 'Content-Type': 'application/x-amz-json-1.0', 'X-Amz-Target': 'DynamoDB_20120810.ListTables' };
    const denied = await fetch(base, { method: 'POST', headers, body: '{}' });
    expect(denied.status).toBe(401);
    const allowed = await fetch(base, { method: 'POST', headers: { ...headers, 'x-mns-token': 'data-secret' }, body: '{}' });
    expect(allowed.status).toBe(200);
  });
});

describe('dashboard CORS', () => {
  it('does not send Access-Control-Allow-Origin: * on dashboard routes', async () => {
    const { base } = await start({ adminToken: TOKEN });
    const metrics = await fetch(`${base}/dashboard/metrics`);
    expect(metrics.status).toBe(200);
    expect(metrics.headers.get('access-control-allow-origin')).toBeNull();
    const tail = await fetch(`${base}/audit/tail`, { headers: { Authorization: `Bearer ${TOKEN}` } });
    expect(tail.headers.get('access-control-allow-origin')).toBeNull();
  });
});
