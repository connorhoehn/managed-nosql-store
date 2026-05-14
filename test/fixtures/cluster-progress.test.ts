/**
 * Unit tests for the progress() and startHeartbeat() helpers exported from
 * cluster.ts. These run without STRESS_TEST=1 and have no Docker dependency.
 *
 * Coverage:
 *   - progress() writes a valid JSON line with expected fields to the status file
 *   - Multiple tests' lines coexist in the same JSONL file
 *   - elapsedMs is relative to the first call per test name
 *   - startHeartbeat() ticks at the configured interval
 *   - cancel() stops the interval so no more ticks arrive
 */
import { describe, it, expect, beforeEach } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { progress, startHeartbeat } from './cluster';

// Use a per-run temp file so parallel test runs don't collide and so we start
// from a blank slate every test.
const STATUS_FILE = path.join(os.tmpdir(), `mns-stress-status-test-${process.pid}.jsonl`);

/** Override the module-level STATUS_FILE path by writing to the same file the
 * helpers write to. We can't monkey-patch the const inside the module, so
 * instead we simply read back /tmp/mns-stress-status.jsonl which is always
 * the path the helpers use, and cross-check the last lines written there. */
const LIVE_STATUS_FILE = '/tmp/mns-stress-status.jsonl';

/**
 * Read the last N lines of a file as parsed JSON objects.
 * Ignores empty lines.
 */
function readLastJsonLines(filePath: string, n: number): Record<string, unknown>[] {
  let content = '';
  try {
    content = fs.readFileSync(filePath, 'utf8');
  } catch {
    return [];
  }
  const lines = content
    .split('\n')
    .map(l => l.trim())
    .filter(Boolean);
  const tail = lines.slice(-n);
  return tail.map(l => JSON.parse(l) as Record<string, unknown>);
}

describe('progress() helper', () => {
  // Record the byte-offset before each test so we can isolate lines written
  // during this test only.
  let bytesBefore = 0;
  beforeEach(() => {
    try {
      bytesBefore = fs.statSync(LIVE_STATUS_FILE).size;
    } catch {
      bytesBefore = 0;
    }
  });

  /** Read only the lines appended after bytesBefore. */
  function newLines(): Record<string, unknown>[] {
    let content = '';
    try {
      content = fs.readFileSync(LIVE_STATUS_FILE, 'utf8');
    } catch {
      return [];
    }
    // Slice bytes, then parse lines.
    const chunk = content.slice(bytesBefore);
    return chunk
      .split('\n')
      .map(l => l.trim())
      .filter(Boolean)
      .map(l => JSON.parse(l) as Record<string, unknown>);
  }

  it('writes a JSONL line with t, test, phase, elapsedMs fields', () => {
    const before = Date.now();
    progress('test-progress-fields', 'phase-alpha');
    const after = Date.now();

    const lines = newLines();
    expect(lines.length).toBeGreaterThanOrEqual(1);
    const last = lines[lines.length - 1];

    expect(typeof last['t']).toBe('number');
    expect(last['t'] as number).toBeGreaterThanOrEqual(before);
    expect(last['t'] as number).toBeLessThanOrEqual(after);
    expect(last['test']).toBe('test-progress-fields');
    expect(last['phase']).toBe('phase-alpha');
    expect(typeof last['elapsedMs']).toBe('number');
    expect(last['elapsedMs'] as number).toBeGreaterThanOrEqual(0);
  });

  it('spreads extra data fields into the JSONL line', () => {
    progress('test-progress-data', 'phase-beta', { count: 42, nodeId: 'ddb-0' });
    const lines = newLines();
    const last = lines[lines.length - 1];

    expect(last['count']).toBe(42);
    expect(last['nodeId']).toBe('ddb-0');
  });

  it('elapsedMs is relative to first call for the same test', async () => {
    const testName = `test-elapsed-${Date.now()}`;
    progress(testName, 'start');
    // Wait a brief real interval (vitest is fast; 20ms is safe headroom).
    await new Promise(r => setTimeout(r, 20));
    progress(testName, 'end');

    const lines = newLines().filter(l => l['test'] === testName);
    expect(lines.length).toBe(2);
    const startMs = lines[0]['elapsedMs'] as number;
    const endMs = lines[1]['elapsedMs'] as number;
    // start should be 0 or very close.
    expect(startMs).toBeGreaterThanOrEqual(0);
    expect(startMs).toBeLessThan(10);
    // end should be > start by at least the sleep duration minus jitter.
    expect(endMs).toBeGreaterThan(startMs);
  });

  it('multiple tests coexist in the same file', () => {
    const t1 = `coexist-a-${Date.now()}`;
    const t2 = `coexist-b-${Date.now()}`;
    progress(t1, 'phase-1');
    progress(t2, 'phase-1');
    progress(t1, 'phase-2');

    const lines = newLines();
    const t1Lines = lines.filter(l => l['test'] === t1);
    const t2Lines = lines.filter(l => l['test'] === t2);

    expect(t1Lines.length).toBe(2);
    expect(t2Lines.length).toBe(1);
    expect(t1Lines[0]['phase']).toBe('phase-1');
    expect(t1Lines[1]['phase']).toBe('phase-2');
    expect(t2Lines[0]['phase']).toBe('phase-1');
  });
});

describe('startHeartbeat() helper', () => {
  let bytesBefore = 0;
  beforeEach(() => {
    try {
      bytesBefore = fs.statSync(LIVE_STATUS_FILE).size;
    } catch {
      bytesBefore = 0;
    }
  });

  function newLines(): Record<string, unknown>[] {
    let content = '';
    try {
      content = fs.readFileSync(LIVE_STATUS_FILE, 'utf8');
    } catch {
      return [];
    }
    const chunk = content.slice(bytesBefore);
    return chunk
      .split('\n')
      .map(l => l.trim())
      .filter(Boolean)
      .map(l => JSON.parse(l) as Record<string, unknown>);
  }

  it('emits heartbeat lines at the given interval', async () => {
    const testName = `hb-tick-${Date.now()}`;
    const INTERVAL = 30; // short interval for test speed
    const cancel = startHeartbeat(testName, 'test-wait', INTERVAL);

    // Wait for at least 2 ticks.
    await new Promise(r => setTimeout(r, INTERVAL * 2.5));
    cancel();

    const hbLines = newLines().filter(
      l => l['test'] === testName && l['phase'] === 'heartbeat',
    );
    // We should have received at least 2 heartbeats in 2.5 × interval.
    expect(hbLines.length).toBeGreaterThanOrEqual(2);
    for (const line of hbLines) {
      expect(line['reason']).toBe('test-wait');
    }
  }, 5000);

  it('cancel() stops further ticks', async () => {
    const testName = `hb-cancel-${Date.now()}`;
    const INTERVAL = 25;
    const cancel = startHeartbeat(testName, 'will-cancel', INTERVAL);

    // Wait for exactly one tick to fire, then cancel.
    await new Promise(r => setTimeout(r, INTERVAL * 1.5));
    cancel();

    // Count lines so far.
    const countAfterCancel = newLines().filter(
      l => l['test'] === testName && l['phase'] === 'heartbeat',
    ).length;

    // Wait another full interval — no new lines should appear.
    await new Promise(r => setTimeout(r, INTERVAL * 2));
    const countAfterWait = newLines().filter(
      l => l['test'] === testName && l['phase'] === 'heartbeat',
    ).length;

    expect(countAfterWait).toBe(countAfterCancel);
  }, 5000);
});
