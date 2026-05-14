/**
 * error-envelope.test.ts — validates the 5 DDB wire-envelope divergence fixes:
 *
 *   1. AccessDeniedException → HTTP 400 (not 401)
 *   2. TransactionCanceledException.cancellationReasons forwarded correctly
 *   3. ThrottledError → __type: 'ProvisionedThroughputExceededException'
 *   4. Missing error class branches (TableAlreadyExistsException, etc.)
 *   5. ConditionalCheckFailedException.Item forwarded when present
 *
 * Tests 2–6 are unit tests against `ddbErrorEnvelope` directly (fast, no ports).
 * Test 1 is an integration test against a live HttpServer.
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { ThrottledError } from 'distributed-core';
import { ddbErrorEnvelope } from '../src/server/glue';
import {
  ConditionalCheckFailedException,
  TransactionCanceledException,
  TableAlreadyExistsException,
  TableNotFoundException,
  ColdStorageUnavailableException,
  ItemCollectionSizeLimitExceededException,
} from '../src/errors';
import { HttpServer } from '../src/server/HttpServer';

// ─── helpers ─────────────────────────────────────────────────────────────────

function getRequest(
  baseUrl: string,
  urlPath: string,
  headers?: Record<string, string>,
): Promise<{ status: number; data: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    const url = new URL(baseUrl);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port, 10),
      path: urlPath,
      method: 'GET',
      headers: headers ?? {},
    };
    const req = http.request(options, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: Record<string, unknown> = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

// ─── unit tests for ddbErrorEnvelope ─────────────────────────────────────────

describe('ddbErrorEnvelope unit tests', () => {
  // Bug 3: ThrottledError envelope should have __type, not just { error }
  it('ThrottledError → 429 with __type: ProvisionedThroughputExceededException', () => {
    const err = new ThrottledError('queue full');
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(429);
    expect(result.body).toMatchObject({
      __type: 'ProvisionedThroughputExceededException',
    });
    expect((result.body as Record<string, unknown>)['error']).toBeUndefined();
  });

  // Bug 2: TransactionCanceledException.cancellationReasons correctly forwarded
  it('TransactionCanceledException → CancellationReasons array populated', () => {
    const reasons = [
      { Code: 'ConditionalCheckFailed', Message: 'condition failed' },
      { Code: 'None', Message: '' },
    ];
    const err = new TransactionCanceledException(reasons);
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    const body = result.body as Record<string, unknown>;
    expect(body['__type']).toBe('TransactionCanceledException');
    expect(body['CancellationReasons']).toEqual(reasons);
    // The old bug: .reasons was undefined → array was absent
    expect(body['CancellationReasons']).not.toBeUndefined();
  });

  // Bug 5: ConditionalCheckFailedException.Item forwarded when present
  it('ConditionalCheckFailedException with Item → body includes Item', () => {
    const item = { pk: { S: 'key1' }, val: { N: '42' } };
    const err = new ConditionalCheckFailedException(item);
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    const body = result.body as Record<string, unknown>;
    expect(body['__type']).toBe('ConditionalCheckFailedException');
    expect(body['Item']).toEqual(item);
  });

  it('ConditionalCheckFailedException without Item → no Item field in body', () => {
    const err = new ConditionalCheckFailedException();
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    const body = result.body as Record<string, unknown>;
    expect(body['__type']).toBe('ConditionalCheckFailedException');
    expect('Item' in body).toBe(false);
  });

  // Bug 4: TableAlreadyExistsException missing branch
  it('TableAlreadyExistsException → 400 with correct __type', () => {
    const err = new TableAlreadyExistsException('my-table');
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    expect(result.body).toMatchObject({ __type: 'TableAlreadyExistsException' });
  });

  // Bug 4: ItemCollectionSizeLimitExceededException missing branch
  it('ItemCollectionSizeLimitExceededException → 400 with correct __type', () => {
    const err = new ItemCollectionSizeLimitExceededException();
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    expect(result.body).toMatchObject({ __type: 'ItemCollectionSizeLimitExceededException' });
  });

  // Bug 4: TableNotFoundException missing branch
  it('TableNotFoundException → 400 with correct __type', () => {
    const err = new TableNotFoundException('missing-table');
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(400);
    expect(result.body).toMatchObject({ __type: 'TableNotFoundException' });
  });

  // Bug 4: ColdStorageUnavailableException missing branch (503, not 500)
  it('ColdStorageUnavailableException → 503 with correct __type', () => {
    const err = new ColdStorageUnavailableException('t1', 'disk full');
    const result = ddbErrorEnvelope(err);
    expect(result.status).toBe(503);
    expect(result.body).toMatchObject({ __type: 'ColdStorageUnavailableException' });
  });
});

// ─── integration test: auth gate returns 400 (Bug 1) ─────────────────────────

describe('HttpServer auth gate (integration)', () => {
  let server: HttpServer;
  let baseUrl: string;
  const originalToken = process.env['MNS_ADMIN_TOKEN'];

  beforeAll(async () => {
    process.env['MNS_ADMIN_TOKEN'] = 'test-secret';
    server = new HttpServer(undefined, { port: 0 });
    await server.start();
    const addr = (server as unknown as { server: { address(): { port: number } } }).server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterAll(async () => {
    await server.stop();
    if (originalToken === undefined) {
      delete process.env['MNS_ADMIN_TOKEN'];
    } else {
      process.env['MNS_ADMIN_TOKEN'] = originalToken;
    }
  });

  // Bug 1: audit/tail without token must return 400 (not 401)
  it('GET /audit/tail without token → HTTP 400, __type: AccessDeniedException', async () => {
    const res = await getRequest(baseUrl, '/audit/tail');
    expect(res.status).toBe(400);
    expect(res.data['__type']).toBe('AccessDeniedException');
  });

  it('GET /audit/tail with wrong token → HTTP 400, __type: AccessDeniedException', async () => {
    const res = await getRequest(baseUrl, '/audit/tail', { Authorization: 'Bearer wrong-token' });
    expect(res.status).toBe(400);
    expect(res.data['__type']).toBe('AccessDeniedException');
  });
});
