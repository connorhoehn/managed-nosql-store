import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import path from 'path';
import { parseCaptureFile, validateCapture, CaptureFile } from './TrafficCapture';
import { ReplayRunner } from './ReplayRunner';
import { DivergenceReporter } from './DivergenceReporter';
import { HttpServer } from '../../src/server/HttpServer';

let server: HttpServer;
let baseUrl: string;

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

afterAll(async () => {
  await server.stop();
});

describe('TrafficCapture - parseCaptureFile', () => {
  it('parses the sample capture file correctly', async () => {
    const filePath = path.join(__dirname, 'sample-capture.jsonl');
    const capture = await parseCaptureFile(filePath);

    expect(capture.metadata.capturedAt).toBe('2026-05-01T12:00:00.000Z');
    expect(capture.metadata.source).toBe('integration-test-suite');
    expect(capture.metadata.operationCount).toBe(27);
    expect(capture.requests).toHaveLength(27);
  });

  it('parses request fields correctly', async () => {
    const filePath = path.join(__dirname, 'sample-capture.jsonl');
    const capture = await parseCaptureFile(filePath);

    const firstReq = capture.requests[0];
    expect(firstReq.operation).toBe('CreateTable');
    expect(firstReq.timestamp).toBe(1000);
    expect(firstReq.request).toHaveProperty('TableName', 'replay-test');
    expect(firstReq.expectedResponse).toBeDefined();
    expect(firstReq.expectedResponse!.status).toBe(200);
  });

  it('throws on empty file', async () => {
    // Create a temporary empty capture content
    const { writeFileSync, unlinkSync } = await import('fs');
    const tmpPath = path.join(__dirname, '_tmp_empty.jsonl');
    writeFileSync(tmpPath, '');
    try {
      await expect(parseCaptureFile(tmpPath)).rejects.toThrow('Capture file is empty');
    } finally {
      unlinkSync(tmpPath);
    }
  });
});

describe('TrafficCapture - validateCapture', () => {
  it('returns no errors for valid capture', async () => {
    const filePath = path.join(__dirname, 'sample-capture.jsonl');
    const capture = await parseCaptureFile(filePath);
    const errors = validateCapture(capture);
    expect(errors).toHaveLength(0);
  });

  it('reports missing metadata fields', () => {
    const capture: CaptureFile = {
      metadata: { capturedAt: '', source: '', operationCount: 0 },
      requests: [],
    };
    const errors = validateCapture(capture);
    expect(errors).toContain('metadata.capturedAt is required');
    expect(errors).toContain('metadata.source is required');
  });

  it('reports operationCount mismatch', () => {
    const capture: CaptureFile = {
      metadata: { capturedAt: '2026-01-01', source: 'test', operationCount: 5 },
      requests: [
        { timestamp: 1, operation: 'PutItem', request: { TableName: 'x' } },
      ],
    };
    const errors = validateCapture(capture);
    expect(errors.some((e) => e.includes('does not match'))).toBe(true);
  });

  it('reports invalid request fields', () => {
    const capture: CaptureFile = {
      metadata: { capturedAt: '2026-01-01', source: 'test', operationCount: 1 },
      requests: [
        { timestamp: 'bad' as any, operation: '', request: null as any },
      ],
    };
    const errors = validateCapture(capture);
    expect(errors.some((e) => e.includes('timestamp must be a number'))).toBe(true);
    expect(errors.some((e) => e.includes('operation is required'))).toBe(true);
    expect(errors.some((e) => e.includes('request is required'))).toBe(true);
  });
});

describe('ReplayRunner', () => {
  it('replays sample capture against a live HttpServer', async () => {
    const filePath = path.join(__dirname, 'sample-capture.jsonl');
    const capture = await parseCaptureFile(filePath);
    const logPath = path.join(__dirname, '_tmp_replay_divergences.jsonl');

    const reporter = new DivergenceReporter(logPath);
    const runner = new ReplayRunner({
      primaryEndpoint: baseUrl,
      captureFile: capture,
      speed: 0, // max throughput
      divergenceReporter: reporter,
    });

    const report = await runner.run();

    expect(report.totalOps).toBe(27);
    expect(report.successes).toBeGreaterThan(0);
    expect(report.durationMs).toBeGreaterThanOrEqual(0);
    expect(report.opsPerSec).toBeGreaterThan(0);

    // Clean up
    const { unlinkSync, existsSync } = await import('fs');
    if (existsSync(logPath)) unlinkSync(logPath);
  });

  it('detects divergences when expected response does not match', async () => {
    // Create a capture with a deliberately wrong expected response
    const capture: CaptureFile = {
      metadata: { capturedAt: '2026-01-01', source: 'divergence-test', operationCount: 2 },
      requests: [
        {
          timestamp: 1000,
          operation: 'CreateTable',
          request: {
            TableName: 'divergence-detect-test',
            KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
            AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
            BillingMode: 'PAY_PER_REQUEST',
          },
          expectedResponse: { status: 200, body: { TableDescription: { TableName: 'divergence-detect-test', TableStatus: 'CREATING' } } },
        },
        {
          timestamp: 1100,
          operation: 'GetItem',
          request: {
            TableName: 'divergence-detect-test',
            Key: { pk: { S: 'nonexistent' } },
          },
          // Deliberately wrong: expecting an item that doesn't exist
          expectedResponse: { status: 200, body: { Item: { pk: { S: 'nonexistent' }, name: { S: 'Ghost' } } } },
        },
      ],
    };

    const logPath = path.join(__dirname, '_tmp_divergence_test.jsonl');
    const reporter = new DivergenceReporter(logPath);
    const runner = new ReplayRunner({
      primaryEndpoint: baseUrl,
      captureFile: capture,
      speed: 0,
      divergenceReporter: reporter,
    });

    const report = await runner.run();

    // The GetItem should diverge because we expect an item but get nothing
    expect(report.divergences).toBeGreaterThanOrEqual(1);
    expect(report.totalOps).toBe(2);

    // Verify the reporter captured it
    const summary = reporter.getSummary();
    expect(summary.divergenceCount).toBeGreaterThanOrEqual(1);

    // Clean up
    const { unlinkSync, existsSync } = await import('fs');
    if (existsSync(logPath)) unlinkSync(logPath);
  });

  it('reports zero divergences when expected matches actual', async () => {
    // Create a capture that should match perfectly
    const capture: CaptureFile = {
      metadata: { capturedAt: '2026-01-01', source: 'match-test', operationCount: 2 },
      requests: [
        {
          timestamp: 1000,
          operation: 'CreateTable',
          request: {
            TableName: 'match-test-table',
            KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
            AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
            BillingMode: 'PAY_PER_REQUEST',
          },
          // Don't include expectedResponse — no comparison needed
        },
        {
          timestamp: 1100,
          operation: 'PutItem',
          request: {
            TableName: 'match-test-table',
            Item: { pk: { S: 'item1' }, val: { S: 'hello' } },
          },
          expectedResponse: { status: 200, body: {} },
        },
      ],
    };

    const logPath = path.join(__dirname, '_tmp_match_test.jsonl');
    const reporter = new DivergenceReporter(logPath);
    const runner = new ReplayRunner({
      primaryEndpoint: baseUrl,
      captureFile: capture,
      speed: 0,
      divergenceReporter: reporter,
    });

    const report = await runner.run();

    expect(report.divergences).toBe(0);
    expect(report.successes).toBe(2);

    // Clean up
    const { unlinkSync, existsSync } = await import('fs');
    if (existsSync(logPath)) unlinkSync(logPath);
  });

  it('respects speed control with speed > 0', async () => {
    const capture: CaptureFile = {
      metadata: { capturedAt: '2026-01-01', source: 'speed-test', operationCount: 2 },
      requests: [
        {
          timestamp: 1000,
          operation: 'ListTables',
          request: {},
        },
        {
          timestamp: 1200, // 200ms gap
          operation: 'ListTables',
          request: {},
        },
      ],
    };

    const logPath = path.join(__dirname, '_tmp_speed_test.jsonl');
    const reporter = new DivergenceReporter(logPath);

    // speed=2 means 200ms gap becomes 100ms delay
    const runner = new ReplayRunner({
      primaryEndpoint: baseUrl,
      captureFile: capture,
      speed: 2,
      divergenceReporter: reporter,
    });

    const start = Date.now();
    await runner.run();
    const elapsed = Date.now() - start;

    // Should take at least ~100ms due to speed delay (200ms / 2x speed)
    // Allow some slack for request overhead
    expect(elapsed).toBeGreaterThanOrEqual(80);

    // Clean up
    const { unlinkSync, existsSync } = await import('fs');
    if (existsSync(logPath)) unlinkSync(logPath);
  });
});
