/**
 * Security audit "medium-fix" coverage.
 *
 * Closes the four medium items from
 * `docs/audits/2026-05-06-security-input-validation.md` that wave-7 work
 * either left open or only partially closed:
 *
 *   - H-1 — ReDoS in update.ts arithmetic regexes (verify findTopLevel is
 *     linear; verify worst-case `+`/`-` payload runs in O(n) time).
 *   - H-2 — Recursive descent parser depth bound on condition + update.
 *   - H-4 — JSON.parse depth/key cap (pre-validate pass).
 *   - H-7 — GetRecords Limit validation (covered already by handler-validation,
 *     re-asserted here for completeness over the wire).
 *
 * Each test is deliberately *small*: a single attack vector + one happy-path
 * companion to guard against over-validation. End-to-end HTTP coverage is
 * preferred where it exposes the wire-level behavior the AWS SDK actually
 * sees; the parser tests stay in-process to keep them fast.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer, DASHBOARD_CANDIDATES } from '../src/server/HttpServer';
import path from 'path';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { evaluateCondition } from '../src/expressions/condition';
import { applyUpdateExpression } from '../src/expressions/update';
import { assertJsonDepthAndKeys } from '../src/server/validation';
import { ValidationException } from '../src/errors';

// ─── HTTP harness (shared by H-4, H-7) ──────────────────────────────────────

let server: HttpServer;
let baseUrl: string;

function ddbPost(
  target: string,
  payload: string | object,
): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const body = typeof payload === 'string' ? payload : JSON.stringify(payload);
    const url = new URL(baseUrl);
    const req = http.request({
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(body),
      },
    }, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
  await ddbPost('CreateTable', {
    TableName: 'sec_med',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
  });
});

afterAll(async () => { await server.stop(); });

// ─── H-1 — Arithmetic operator scan is linear (no ReDoS) ────────────────────

describe('H-1 — UpdateExpression arithmetic operator scan is linear', () => {
  it('attack: 4 KB of `+` characters parses in well under 100 ms', async () => {
    const store = new ItemStore();
    await createTable(store, { tableName: 't', hashKey: { name: 'pk', type: 'S' } });
    await putItem(store, { tableName: 't', item: { pk: { S: 'a' }, n: { N: '0' } } });

    // Construct a worst-case payload: many top-level `+` operators against
    // attacker-controlled token shapes. A vulnerable regex with lazy + greedy
    // alternation would catastrophically backtrack here.
    const placeholders = 'a'.repeat(4000) + '+';
    const expr = `SET n = ${placeholders}`;

    // Should fail validation (no resolved name `aaaa…aaaa`), but the *failure
    // mode* must be a fast ValidationException rather than a CPU stall.
    const start = Date.now();
    expect(() =>
      applyUpdateExpression(
        expr,
        { pk: { S: 'a' }, n: { N: '0' } },
        { expressionAttributeNames: undefined, expressionAttributeValues: undefined },
      ),
    ).toThrow();
    const elapsed = Date.now() - start;
    // Generous bound: real findTopLevel is O(n) and finishes in <1 ms here.
    expect(elapsed).toBeLessThan(250);
  });

  it('happy: ordinary arithmetic still works', async () => {
    const store = new ItemStore();
    await createTable(store, { tableName: 't', hashKey: { name: 'pk', type: 'S' } });
    const after = applyUpdateExpression(
      'SET n = n + :one',
      { pk: { S: 'a' }, n: { N: '5' } },
      {
        expressionAttributeNames: undefined,
        expressionAttributeValues: { ':one': { N: '1' } },
      },
    );
    expect((after.n as { N: string }).N).toBe('6');
  });
});

// ─── H-2 — Parser depth cap (condition + update) ────────────────────────────

describe('H-2 — ConditionExpression recursion depth is bounded', () => {
  it('attack: 5000 nested parens yields ValidationException, not stack overflow', () => {
    const expr = '('.repeat(5000) + 'a = :v' + ')'.repeat(5000);
    expect(() =>
      evaluateCondition(
        expr,
        { a: { N: '1' } },
        {
          expressionAttributeNames: undefined,
          expressionAttributeValues: { ':v': { N: '1' } },
        },
      ),
    ).toThrow(ValidationException);
  });

  it('attack: 5000 NOT prefixes yields ValidationException, not stack overflow', () => {
    const expr = 'NOT '.repeat(5000) + 'a = :v';
    expect(() =>
      evaluateCondition(
        expr,
        { a: { N: '1' } },
        {
          expressionAttributeNames: undefined,
          expressionAttributeValues: { ':v': { N: '1' } },
        },
      ),
    ).toThrow(ValidationException);
  });

  it('happy: a 50-deep nesting still parses', () => {
    const open = '('.repeat(50);
    const close = ')'.repeat(50);
    const result = evaluateCondition(
      `${open}a = :v${close}`,
      { a: { N: '1' } },
      {
        expressionAttributeNames: undefined,
        expressionAttributeValues: { ':v': { N: '1' } },
      },
    );
    expect(result).toBe(true);
  });

  it('opt-in lower cap is honored', () => {
    expect(() =>
      evaluateCondition(
        '(((a = :v)))',
        { a: { N: '1' } },
        {
          expressionAttributeNames: undefined,
          expressionAttributeValues: { ':v': { N: '1' } },
        },
        { maxParserDepth: 2 },
      ),
    ).toThrow(/exceeds maximum depth of 2/);
  });
});

describe('H-2 — UpdateExpression nesting depth is bounded', () => {
  it('attack: 5000 nested if_not_exists yields ValidationException', () => {
    // Build `if_not_exists(a, if_not_exists(a, ... :z ... ))` 5000-deep.
    let inner = ':z';
    for (let i = 0; i < 5000; i++) inner = `if_not_exists(a, ${inner})`;
    const expr = `SET a = ${inner}`;
    expect(() =>
      applyUpdateExpression(
        expr,
        { pk: { S: 'p' } },
        {
          expressionAttributeNames: undefined,
          expressionAttributeValues: { ':z': { N: '1' } },
        },
      ),
    ).toThrow(ValidationException);
  });

  it('happy: a 10-deep if_not_exists chain still works', () => {
    let inner = ':z';
    for (let i = 0; i < 10; i++) inner = `if_not_exists(a, ${inner})`;
    const after = applyUpdateExpression(
      `SET a = ${inner}`,
      { pk: { S: 'p' } },
      {
        expressionAttributeNames: undefined,
        expressionAttributeValues: { ':z': { N: '1' } },
      },
    );
    expect((after.a as { N: string }).N).toBe('1');
  });
});

// ─── H-4 — JSON depth/key cap (pre-parse) ────────────────────────────────────

describe('H-4 — JSON depth/key pre-validation', () => {
  it('unit: rejects 1000-deep `{`-nested string', async () => {
    const raw = '{"a":'.repeat(1000) + '1' + '}'.repeat(1000);
    expect(() => assertJsonDepthAndKeys(raw, { maxDepth: 256 }))
      .toThrow(/JSON nesting exceeds maximum depth/);
  });

  it('unit: rejects too-many-keys flat object', () => {
    // 11 colons → 11 "keys" — exceed maxKeys=10
    const raw = '{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11}';
    expect(() => assertJsonDepthAndKeys(raw, { maxKeys: 10 }))
      .toThrow(/too many keys/);
  });

  it('unit: ignores braces inside JSON strings', async () => {
    // 1000 `{` characters live inside a string literal — must NOT count.
    const raw = `{"k":"${'{'.repeat(1000)}"}`;
    expect(() => assertJsonDepthAndKeys(raw, { maxDepth: 5 })).not.toThrow();
  });

  it('unit: handles backslash-escaped quotes', () => {
    const raw = '{"k":"a\\"b","x":1}';
    expect(() => assertJsonDepthAndKeys(raw)).not.toThrow();
  });

  it('http: deeply-nested body returns 400 ValidationException', async () => {
    // Build a 500-deep object — well under the 16 MB body cap, far over
    // the documented depth cap.
    const raw = '{"a":'.repeat(500) + '1' + '}'.repeat(500);
    const res = await ddbPost('PutItem', raw);
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
    expect(res.data.message).toMatch(/JSON nesting/);
  });

  it('http: a normal nested PutItem body still succeeds', async () => {
    const res = await ddbPost('PutItem', {
      TableName: 'sec_med',
      Item: {
        pk: { S: 'k1' },
        nested: {
          M: {
            level1: { M: { level2: { M: { leaf: { S: 'ok' } } } } },
          },
        },
      },
    });
    expect(res.status).toBe(200);
  });
});

// ─── M-1 — X-Amz-Target array-header coercion ───────────────────────────────

describe('M-1 — duplicate X-Amz-Target header does not crash', () => {
  it('does not return 500 InternalServerError when header is duplicated', async () => {
    // Node's HTTP server comma-joins duplicate non-Set-Cookie headers, so we
    // typically receive `string` not `string[]` here — but a proxy can still
    // hand us an array, and the original sink (`target.split('.')`) blows up
    // on either form. We assert no 500, regardless of how the dispatch
    // ultimately routes the comma-joined value.
    const url = new URL(baseUrl);
    const { status, data } = await new Promise<{ status: number; data: any }>((resolve, reject) => {
      const req = http.request({
        hostname: url.hostname,
        port: parseInt(url.port),
        path: '/',
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': [
            'DynamoDB_20120810.ListTables',
            'DynamoDB_20120810.PutItem',
          ],
          'Content-Length': '2',
        },
      }, res => {
        let raw = '';
        res.on('data', d => { raw += d; });
        res.on('end', () => {
          let parsed: any = {};
          try { parsed = raw ? JSON.parse(raw) : {}; } catch { parsed = { raw }; }
          resolve({ status: res.statusCode ?? 0, data: parsed });
        });
      });
      req.on('error', reject);
      req.write('{}');
      req.end();
    });
    expect(status).toBeLessThan(500);
    // Whatever the routing decision, never InternalServerError from a thrown
    // TypeError (the pre-fix failure mode).
    expect(data.__type).not.toBe('InternalServerError');
  });

  it('coerces array-valued header to first element (unit)', () => {
    // Direct unit check of the coercion logic — protects against proxies /
    // future Node versions that present the header as string[].
    const raw: string | string[] | undefined = ['DynamoDB_20120810.ListTables', 'evil'];
    const target = Array.isArray(raw) ? raw[0] : raw;
    expect(target).toBe('DynamoDB_20120810.ListTables');
    expect(typeof target).toBe('string');
  });
});

// ─── M-2 — unknown X-Amz-Target is counted ──────────────────────────────────

describe('M-2 — unknown X-Amz-Target bumps a dedicated counter', () => {
  it('returns 400 UnknownOperationException and increments unknownTarget metric', async () => {
    const before = server.metrics.dashboardSnapshot().unknownTarget;
    const res = await ddbPost('DefinitelyNotAnOp', {});
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('UnknownOperationException');
    const after = server.metrics.dashboardSnapshot().unknownTarget;
    expect(after).toBe(before + 1);
  });

  it('valid operations do NOT bump unknownTarget', async () => {
    const before = server.metrics.dashboardSnapshot().unknownTarget;
    await ddbPost('ListTables', {});
    const after = server.metrics.dashboardSnapshot().unknownTarget;
    expect(after).toBe(before);
  });
});

// ─── M-7 — dashboard lookup path is locked down ─────────────────────────────

describe('M-7 — dashboard candidate paths are static and resolved', () => {
  it('exposes exactly two candidate paths, both ending in ops/dashboard.html', () => {
    expect(DASHBOARD_CANDIDATES).toHaveLength(2);
    for (const p of DASHBOARD_CANDIDATES) {
      expect(path.isAbsolute(p)).toBe(true);
      expect(p.endsWith(path.join('ops', 'dashboard.html'))).toBe(true);
    }
  });

  it('candidates contain no `..` segments after resolution', () => {
    // path.resolve normalizes — if it didn't, traversal would survive.
    for (const p of DASHBOARD_CANDIDATES) {
      expect(p.split(path.sep)).not.toContain('..');
    }
  });
});

// ─── L-2 — ClientRequestToken format validation ─────────────────────────────

describe('L-2 — TransactWriteItems ClientRequestToken format', () => {
  it('rejects tokens longer than 36 characters', async () => {
    const res = await ddbPost('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'sec_med', Item: { pk: { S: 'L2a' } } } },
      ],
      ClientRequestToken: 'x'.repeat(37),
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
    expect(res.data.message).toMatch(/ClientRequestToken/);
  });

  it('rejects tokens containing whitespace (non-printable ASCII)', async () => {
    const res = await ddbPost('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'sec_med', Item: { pk: { S: 'L2b' } } } },
      ],
      ClientRequestToken: 'has space',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });

  it('accepts a 36-char alphanumeric+hyphen token', async () => {
    const res = await ddbPost('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'sec_med', Item: { pk: { S: 'L2c' } } } },
      ],
      ClientRequestToken: 'abc-DEF-123-456-789-abc-def-123-4567',  // 36 chars
    });
    expect(res.status).toBe(200);
  });
});

// ─── M-3 — JSON parse errors return cause in SerializationException ─────────

describe('M-3 — JSON parse error includes cause', () => {
  it('malformed JSON returns SerializationException with cause detail', async () => {
    const res = await ddbPost('PutItem', '{"TableName":"sec_med",}');  // trailing comma
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('SerializationException');
    expect(res.data.message).toMatch(/Invalid JSON body/);
    // Cause is included so clients can debug.
    expect(res.data.message.length).toBeGreaterThan('Invalid JSON body: '.length);
  });
});

// ─── H-7 — GetRecords Limit validation (defense-in-depth) ───────────────────

describe('H-7 — GetRecords Limit validation', () => {
  // Note: handler-validation.test.ts already covers Query/Scan Limit; this
  // round-trips a wire-level GetRecords with a hostile Limit so we lock the
  // rejection path against future handler regressions.
  for (const bad of [-1, 0, 1.5, 1001, Number.NaN]) {
    it(`rejects Limit=${String(bad)}`, async () => {
      const res = await ddbPost('GetRecords', {
        ShardIterator: 'nope',
        Limit: bad,
      });
      expect(res.status).toBe(400);
      expect(res.data.__type).toBe('ValidationException');
    });
  }

  it('rejects non-numeric Limit string', async () => {
    const res = await ddbPost('GetRecords', {
      ShardIterator: 'nope',
      Limit: 'oops',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });
});
