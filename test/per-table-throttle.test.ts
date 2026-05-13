/**
 * PerTableThrottle unit tests.
 *
 * Covers admission accounting, per-table isolation (the headline property —
 * one hot table doesn't starve another), multi-table acquire all-or-nothing
 * semantics, explicit quota overrides, and the env loader.
 */
import { describe, it, expect } from 'vitest';
import {
  PerTableThrottle,
  loadPerTableThrottleConfigFromEnv,
} from '../src/server/PerTableThrottle';

describe('PerTableThrottle — basic acquire/release', () => {
  it('admits up to the default ceiling per table', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 3,
      unknownTableMaxInFlight: 1,
    });
    const a = t.tryAcquire('users');
    const b = t.tryAcquire('users');
    const c = t.tryAcquire('users');
    expect([a.admitted, b.admitted, c.admitted]).toEqual([true, true, true]);
    // Fourth must be rejected.
    const d = t.tryAcquire('users');
    expect(d.admitted).toBe(false);
    a.release();
    // After release, a new acquire succeeds.
    const e = t.tryAcquire('users');
    expect(e.admitted).toBe(true);
  });

  it('release is idempotent', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 1,
      unknownTableMaxInFlight: 1,
    });
    const a = t.tryAcquire('t1');
    a.release();
    a.release(); // double-release no-ops
    const b = t.tryAcquire('t1');
    expect(b.admitted).toBe(true); // not double-decremented below 0
  });

  it('rejected acquire returns a noop release safe to call', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 1,
      unknownTableMaxInFlight: 1,
    });
    t.tryAcquire('t1');
    const rejected = t.tryAcquire('t1');
    expect(rejected.admitted).toBe(false);
    expect(() => rejected.release()).not.toThrow();
  });
});

describe('PerTableThrottle — per-table isolation (no noisy-neighbor starvation)', () => {
  it('saturating one table does not block another', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 2,
      unknownTableMaxInFlight: 4,
    });
    // Fill `hot` to its ceiling.
    const a = t.tryAcquire('hot');
    const b = t.tryAcquire('hot');
    const c = t.tryAcquire('hot');
    expect([a.admitted, b.admitted, c.admitted]).toEqual([true, true, false]);
    // `cold` must still admit freely.
    const x = t.tryAcquire('cold');
    const y = t.tryAcquire('cold');
    expect([x.admitted, y.admitted]).toEqual([true, true]);
  });

  it('unknown bucket isolates from named-table buckets', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 4,
      unknownTableMaxInFlight: 1,
    });
    const u1 = t.tryAcquire(null);
    const u2 = t.tryAcquire(null);
    expect([u1.admitted, u2.admitted]).toEqual([true, false]);
    // Named tables unaffected.
    const n = t.tryAcquire('users');
    expect(n.admitted).toBe(true);
  });
});

describe('PerTableThrottle — multi-table acquire (Batch/Transact)', () => {
  it('admits when every named table has headroom', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 2,
      unknownTableMaxInFlight: 4,
    });
    const r = t.tryAcquireMulti(['a', 'b', 'c']);
    expect(r.admitted).toBe(true);
    // Each table should have inFlight=1.
    const snap = t.stats();
    for (const k of ['a', 'b', 'c']) {
      expect(snap.perTable[k].inFlight).toBe(1);
    }
    r.release();
    const after = t.stats();
    for (const k of ['a', 'b', 'c']) {
      expect(after.perTable[k].inFlight).toBe(0);
    }
  });

  it('rolls back all per-table slots when one table is over quota', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 1,
      unknownTableMaxInFlight: 4,
    });
    // Saturate `b` first.
    t.tryAcquire('b');
    // Multi-acquire across [a, b, c]: a admitted, b rejected → should roll back a.
    const r = t.tryAcquireMulti(['a', 'b', 'c']);
    expect(r.admitted).toBe(false);
    const snap = t.stats();
    expect(snap.perTable.a.inFlight).toBe(0); // rolled back
    expect(snap.perTable.b.inFlight).toBe(1); // pre-existing
    // c was never reached.
    expect(snap.perTable.c).toBeUndefined();
  });
});

describe('PerTableThrottle — explicit quotas', () => {
  it('setQuota overrides default for the named table', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 2,
      unknownTableMaxInFlight: 4,
    });
    t.setQuota('vip', 5);
    for (let i = 0; i < 5; i++) {
      expect(t.tryAcquire('vip').admitted).toBe(true);
    }
    expect(t.tryAcquire('vip').admitted).toBe(false);
  });

  it('removeQuota reverts to default ceiling', () => {
    const t = new PerTableThrottle({
      enabled: true,
      defaultMaxInFlight: 1,
      unknownTableMaxInFlight: 4,
    });
    t.setQuota('special', 3);
    t.removeQuota('special');
    const a = t.tryAcquire('special');
    const b = t.tryAcquire('special');
    expect([a.admitted, b.admitted]).toEqual([true, false]); // default=1 enforced
  });
});

describe('PerTableThrottle — disabled mode', () => {
  it('always admits when disabled', () => {
    const t = new PerTableThrottle({
      enabled: false,
      defaultMaxInFlight: 1,
      unknownTableMaxInFlight: 1,
    });
    for (let i = 0; i < 100; i++) {
      expect(t.tryAcquire('any').admitted).toBe(true);
    }
  });
});

describe('PerTableThrottle — env loader', () => {
  it('parses defaults when env is empty', () => {
    const cfg = loadPerTableThrottleConfigFromEnv({});
    expect(cfg.enabled).toBe(true);
    expect(cfg.defaultMaxInFlight).toBe(256);
    expect(cfg.unknownTableMaxInFlight).toBe(64);
    expect(cfg.perTable?.size).toBe(0);
  });

  it('honors BACKPRESSURE_PER_TABLE_ENABLED=false', () => {
    const cfg = loadPerTableThrottleConfigFromEnv({
      BACKPRESSURE_PER_TABLE_ENABLED: 'false',
    });
    expect(cfg.enabled).toBe(false);
  });

  it('parses BACKPRESSURE_TABLE_<NAME> overrides', () => {
    const cfg = loadPerTableThrottleConfigFromEnv({
      BACKPRESSURE_TABLE_users: '128',
      BACKPRESSURE_TABLE_orders: '512',
      BACKPRESSURE_TABLE_DEFAULT: '32',
      BACKPRESSURE_TABLE_UNKNOWN: '8',
    });
    expect(cfg.defaultMaxInFlight).toBe(32);
    expect(cfg.unknownTableMaxInFlight).toBe(8);
    expect(cfg.perTable?.get('users')).toBe(128);
    expect(cfg.perTable?.get('orders')).toBe(512);
    // DEFAULT/UNKNOWN must NOT appear as table overrides.
    expect(cfg.perTable?.has('DEFAULT')).toBe(false);
    expect(cfg.perTable?.has('UNKNOWN')).toBe(false);
  });

  it('ignores non-positive or unparseable values', () => {
    const cfg = loadPerTableThrottleConfigFromEnv({
      BACKPRESSURE_TABLE_bad: 'not-a-number',
      BACKPRESSURE_TABLE_neg: '-5',
      BACKPRESSURE_TABLE_zero: '0',
    });
    expect(cfg.perTable?.size).toBe(0);
  });
});
