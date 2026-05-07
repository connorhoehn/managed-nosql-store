/**
 * Backpressure / request-throttle tests.
 *
 * Validates:
 *   1. Synthetic overload (>maxInFlight concurrent) → ProvisionedThroughputExceededException
 *   2. Happy path with default config is unchanged.
 *   3. Throttle counters surface in `/dashboard/metrics`.
 *   4. RequestThrottle in-flight accounting is correct (acquire/release).
 *   5. Disabling via `enabled: false` short-circuits to fast path.
 *   6. Env-var configuration is honored.
 */

import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import {
  RequestThrottle,
  loadThrottleConfigFromEnv,
  THROTTLE_ERROR_TYPE,
} from '../src/server/RequestThrottle';

function ddbPost(baseUrl: string, target: string, body: object): Promise<{ status: number; data: any; headers: http.IncomingHttpHeaders }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    };
    const req = http.request(options, res => {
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

function getJson(baseUrl: string, urlPath: string): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const url = new URL(baseUrl);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port),
      path: urlPath,
      method: 'GET',
    };
    const req = http.request(options, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        resolve({ status: res.statusCode ?? 0, data: raw ? JSON.parse(raw) : {} });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

describe('RequestThrottle (unit)', () => {
  it('admits up to maxInFlight, then rejects', () => {
    const t = new RequestThrottle({ maxInFlight: 3 });
    expect(t.tryAcquire()).toBe(true);
    expect(t.tryAcquire()).toBe(true);
    expect(t.tryAcquire()).toBe(true);
    expect(t.stats().inFlight).toBe(3);

    expect(t.tryAcquire()).toBe(false); // overloaded
    expect(t.tryAcquire()).toBe(false);

    const s = t.stats();
    expect(s.totalAccepted).toBe(3);
    expect(s.totalRejected).toBe(2);
  });

  it('release() frees a slot for re-admission', () => {
    const t = new RequestThrottle({ maxInFlight: 1 });
    expect(t.tryAcquire()).toBe(true);
    expect(t.tryAcquire()).toBe(false);
    t.release();
    expect(t.stats().inFlight).toBe(0);
    expect(t.tryAcquire()).toBe(true);
  });

  it('disabled throttle never rejects', () => {
    const t = new RequestThrottle({ maxInFlight: 1, enabled: false });
    for (let i = 0; i < 100; i++) expect(t.tryAcquire()).toBe(true);
    expect(t.stats().enabled).toBe(false);
    expect(t.stats().totalRejected).toBe(0);
  });

  it('isOverloaded reflects in-flight ceiling', () => {
    const t = new RequestThrottle({ maxInFlight: 2 });
    expect(t.isOverloaded()).toBe(false);
    t.tryAcquire();
    t.tryAcquire();
    expect(t.isOverloaded()).toBe(true);
    t.release();
    expect(t.isOverloaded()).toBe(false);
  });
});

describe('loadThrottleConfigFromEnv', () => {
  const original = { ...process.env };
  beforeEach(() => {
    delete process.env.BACKPRESSURE_ENABLED;
    delete process.env.BACKPRESSURE_MAX_INFLIGHT;
    delete process.env.BACKPRESSURE_MAX_QUEUE;
  });
  afterAll(() => { process.env = original; });

  it('uses sensible defaults', () => {
    const cfg = loadThrottleConfigFromEnv();
    expect(cfg.enabled).toBe(true);
    expect(cfg.maxInFlight).toBe(1024);
    expect(cfg.maxQueueSize).toBe(1024);
  });

  it('honors BACKPRESSURE_MAX_INFLIGHT', () => {
    process.env.BACKPRESSURE_MAX_INFLIGHT = '42';
    const cfg = loadThrottleConfigFromEnv();
    expect(cfg.maxInFlight).toBe(42);
    expect(cfg.maxQueueSize).toBe(42);
  });

  it('honors BACKPRESSURE_MAX_QUEUE separately from in-flight', () => {
    process.env.BACKPRESSURE_MAX_INFLIGHT = '10';
    process.env.BACKPRESSURE_MAX_QUEUE = '20';
    const cfg = loadThrottleConfigFromEnv();
    expect(cfg.maxInFlight).toBe(10);
    expect(cfg.maxQueueSize).toBe(20);
  });

  it('disables on BACKPRESSURE_ENABLED=false', () => {
    process.env.BACKPRESSURE_ENABLED = 'false';
    expect(loadThrottleConfigFromEnv().enabled).toBe(false);
    process.env.BACKPRESSURE_ENABLED = '0';
    expect(loadThrottleConfigFromEnv().enabled).toBe(false);
  });

  it('falls back to defaults on garbage values', () => {
    process.env.BACKPRESSURE_MAX_INFLIGHT = 'not-a-number';
    process.env.BACKPRESSURE_MAX_QUEUE = '-5';
    const cfg = loadThrottleConfigFromEnv();
    expect(cfg.maxInFlight).toBe(1024);
    expect(cfg.maxQueueSize).toBe(1024);
  });
});

describe('HttpServer + backpressure (e2e)', () => {
  let server: HttpServer;
  let baseUrl: string;

  beforeAll(async () => {
    // Use a tiny ceiling so we can saturate trivially.
    server = new HttpServer(undefined, {
      port: 0,
      throttle: { enabled: true, maxInFlight: 2, maxQueueSize: 2 },
    });
    await server.start();
    const addr = (server as any).server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
    await ddbPost(baseUrl, 'CreateTable', {
      TableName: 'bp_table',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
  });

  afterAll(async () => { await server.stop(); });

  it('happy path: a single PutItem succeeds', async () => {
    const res = await ddbPost(baseUrl, 'PutItem', {
      TableName: 'bp_table',
      Item: { pk: { S: 'happy' } },
    });
    expect(res.status).toBe(200);
  });

  it('synthetic overload: drives some requests into ProvisionedThroughputExceededException', async () => {
    // Pre-saturate the in-flight counter to force any concurrent HTTP request to reject.
    const throttle = server.requestThrottle;
    throttle.tryAcquire();
    throttle.tryAcquire();
    expect(throttle.stats().inFlight).toBe(2);

    try {
      const res = await ddbPost(baseUrl, 'PutItem', {
        TableName: 'bp_table',
        Item: { pk: { S: 'rejected' } },
      });
      expect(res.status).toBe(429);
      expect(res.data.__type).toBe(THROTTLE_ERROR_TYPE);
      expect(res.data.__type).toBe('ProvisionedThroughputExceededException');
      expect(res.headers['retry-after']).toBeDefined();
    } finally {
      throttle.release();
      throttle.release();
    }

    expect(server.requestThrottle.stats().totalRejected).toBeGreaterThanOrEqual(1);
  });

  it('throttle counters surface in /dashboard/metrics', async () => {
    const res = await getJson(baseUrl, '/dashboard/metrics');
    expect(res.status).toBe(200);
    expect(res.data.backpressure).toBeDefined();
    expect(res.data.backpressure.enabled).toBe(true);
    expect(res.data.backpressure.maxInFlight).toBe(2);
    expect(res.data.backpressure.totalAccepted).toBeGreaterThan(0);
    expect(res.data.throttled).toBeGreaterThanOrEqual(1);
  });

  it('after rejection, slots release and the next request succeeds', async () => {
    // Throttle should be drained at this point.
    expect(server.requestThrottle.stats().inFlight).toBe(0);
    const res = await ddbPost(baseUrl, 'PutItem', {
      TableName: 'bp_table',
      Item: { pk: { S: 'after-throttle' } },
    });
    expect(res.status).toBe(200);
  });
});

describe('HttpServer with backpressure disabled (e2e)', () => {
  let server: HttpServer;
  let baseUrl: string;

  beforeAll(async () => {
    server = new HttpServer(undefined, {
      port: 0,
      throttle: { enabled: false, maxInFlight: 1 },
    });
    await server.start();
    const addr = (server as any).server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
    await ddbPost(baseUrl, 'CreateTable', {
      TableName: 'no_bp',
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
      BillingMode: 'PAY_PER_REQUEST',
    });
  });

  afterAll(async () => { await server.stop(); });

  it('does not reject even when in-flight counter is artificially saturated', async () => {
    const throttle = server.requestThrottle;
    // Hammer acquire — disabled throttle treats it as a no-op.
    for (let i = 0; i < 20; i++) throttle.tryAcquire();

    const res = await ddbPost(baseUrl, 'PutItem', {
      TableName: 'no_bp',
      Item: { pk: { S: 'unthrottled' } },
    });
    expect(res.status).toBe(200);
    expect(throttle.stats().enabled).toBe(false);
  });
});
