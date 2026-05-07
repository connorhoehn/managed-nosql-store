/**
 * Regression test for the ShadowWriter test-harness ordering fix.
 *
 * Background: the harness used to fire shadow.send() concurrently and not
 * await the previous shadow replay before dispatching the next one. With
 * any per-op latency jitter on the shadow endpoint, that meant two ops
 * touching the same key (Put then Update, Put then Query, two Puts to the
 * same conditional key) could land on the shadow in arbitrary order,
 * producing spurious "divergences" that looked like managed-nosql-store
 * bugs but were actually harness artifacts.
 *
 * The fix serializes shadow replays in dispatch order. These tests
 * confirm all three documented patterns are now ordered correctly even
 * when shadow latency would otherwise reorder them.
 *
 * Patterns covered (all observed in wave-4 shadow sweep reports):
 *   - PATTERN 1: Put then Update on same key  (e.g. reactionCount races)
 *   - PATTERN 2: Put then Query on same partition  (Items length 1 vs 0)
 *   - PATTERN 3: Two Puts to the same key with different attrs
 *                (GSI1PK STATUS#LIVE vs STATUS#ENDED)
 */
import { describe, it, expect } from 'vitest';
import { ShadowWriter } from './shadow/ShadowWriter';
import { DivergenceReporter } from './shadow/DivergenceReporter';
import { mkdtempSync, rmSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

class PutCommand { constructor(public input: any) {} }
class UpdateCommand { constructor(public input: any) {} }
class QueryCommand { constructor(public input: any) {} }

/**
 * Fake DDB client that processes Put/Update/Query against an in-memory map,
 * with a configurable per-op delay to simulate network jitter.
 */
class FakeClient {
  private items: Map<string, any> = new Map();
  public log: string[] = [];

  constructor(private readonly latencyMs: () => number) {}

  async send(cmd: any): Promise<any> {
    const ms = this.latencyMs();
    if (ms > 0) await new Promise((r) => setTimeout(r, ms));

    const name = cmd.constructor.name;
    if (name === 'PutCommand') {
      const k = cmd.input.key;
      this.items.set(k, { ...cmd.input.item, key: k });
      this.log.push(`PUT ${k}=${JSON.stringify(cmd.input.item)}`);
      return {};
    }
    if (name === 'UpdateCommand') {
      const k = cmd.input.key;
      const cur = this.items.get(k) ?? { key: k, count: 0 };
      cur.count = (cur.count ?? 0) + (cmd.input.add ?? 0);
      this.items.set(k, cur);
      this.log.push(`UPD ${k}=+${cmd.input.add}`);
      return {};
    }
    if (name === 'QueryCommand') {
      const out = [...this.items.values()].filter((v) => v.partition === cmd.input.partition);
      this.log.push(`QRY ${cmd.input.partition} -> ${out.length} items`);
      return { Items: out, Count: out.length };
    }
    throw new Error(`unknown ${name}`);
  }
}

function makeJitteredShadow(): FakeClient {
  // Earlier ops slow, later ops fast — would reorder without serialization.
  let opIdx = 0;
  return new FakeClient(() => {
    const idx = opIdx++;
    return idx === 0 ? 30 : 5;
  });
}

function makeWriter(primary: FakeClient, shadow: FakeClient) {
  const tmp = mkdtempSync(join(tmpdir(), 'shadow-race-'));
  const reporter = new DivergenceReporter(join(tmp, 'log.jsonl'));
  const writer = new ShadowWriter(primary as any, shadow as any, reporter);
  return { writer, reporter, cleanup: () => rmSync(tmp, { recursive: true, force: true }) };
}

describe('ShadowWriter dispatch-order serialization (residual-divergence fix)', () => {
  it('PATTERN 1: Put then Update on same key — shadow honors dispatch order', async () => {
    const primary = new FakeClient(() => 0);
    const shadow = makeJitteredShadow();
    const { writer, reporter, cleanup } = makeWriter(primary, shadow);

    await writer.send(new PutCommand({ key: 'k1', item: { count: 0 } }));
    await writer.send(new UpdateCommand({ key: 'k1', add: 1 }));
    await writer.drain();

    expect(primary.log).toEqual(['PUT k1={"count":0}', 'UPD k1=+1']);
    expect(shadow.log).toEqual(['PUT k1={"count":0}', 'UPD k1=+1']);
    expect(reporter.getSummary().divergenceCount).toBe(0);
    cleanup();
  });

  it('PATTERN 2: Put then Query on same partition — shadow Query sees the Put', async () => {
    const primary = new FakeClient(() => 0);
    const shadow = makeJitteredShadow();
    const { writer, reporter, cleanup } = makeWriter(primary, shadow);

    await writer.send(new PutCommand({ key: 'k1', item: { partition: 'P', val: 'v' } }));
    const primaryQuery = await writer.send(new QueryCommand({ partition: 'P' }));
    await writer.drain();

    expect(primaryQuery.Count).toBe(1);
    const shadowQueryLine = shadow.log.find((l) => l.startsWith('QRY'))!;
    expect(shadowQueryLine).toBe('QRY P -> 1 items');
    expect(reporter.getSummary().divergenceCount).toBe(0);
    cleanup();
  });

  it('PATTERN 3: two Puts to the same key — shadow applies them in dispatch order', async () => {
    const primary = new FakeClient(() => 0);
    const shadow = makeJitteredShadow();
    const { writer, cleanup } = makeWriter(primary, shadow);

    await writer.send(new PutCommand({ key: 'session-7', item: { status: 'LIVE' } }));
    await writer.send(new PutCommand({ key: 'session-7', item: { status: 'ENDED' } }));
    await writer.drain();

    const expected = [
      'PUT session-7={"status":"LIVE"}',
      'PUT session-7={"status":"ENDED"}',
    ];
    expect(primary.log).toEqual(expected);
    expect(shadow.log).toEqual(expected);
    cleanup();
  });

  it('shadow errors do not break the chain for later replays', async () => {
    const primary = new FakeClient(() => 0);
    let calls = 0;
    const shadow = {
      async send(cmd: any) {
        calls++;
        if (calls === 1) throw new Error('shadow boom');
        // Fall through to a real fake for subsequent calls.
        return { ok: true, name: cmd.constructor.name };
      },
    };
    const { writer, cleanup } = makeWriter(primary, shadow as any);

    await writer.send(new PutCommand({ key: 'k1', item: { x: 1 } }));
    await writer.send(new PutCommand({ key: 'k2', item: { x: 2 } }));
    await writer.drain();

    // Both shadow calls were dispatched (the second wasn't blocked by the first failing).
    expect(calls).toBe(2);
    cleanup();
  });
});
