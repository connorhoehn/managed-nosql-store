import { describe, it, expect } from 'vitest';
import { StoreMetrics } from '../src/metrics/StoreMetrics';

describe('StoreMetrics — distributed-core integration', () => {
  it('records operation counters and reads them back', () => {
    const m = new StoreMetrics('test-node');
    m.recordPutItem(1.5);
    m.recordPutItem(2.0);
    m.recordGetItem(0.8);
    m.recordQuery(3.2);

    const snap = m.snapshot();
    expect(snap).toBeDefined();
    expect(snap.metrics).toBeDefined();
  });

  it('records per-table gauges', () => {
    const m = new StoreMetrics('test-node');
    m.setTableItemCount('users', 1000);
    m.setTableSizeBytes('users', 1024 * 512);
    m.setGSILag(0);
    const snap = m.snapshot();
    expect(snap.metrics).toBeDefined();
  });

  it('records errors', () => {
    const m = new StoreMetrics('test-node');
    m.recordError();
    m.recordError();
    const snap = m.snapshot();
    expect(snap.metrics).toBeDefined();
  });

  it('exposes MetricsRegistry for Prometheus export', () => {
    const m = new StoreMetrics('test-node');
    m.recordPutItem(0.5);
    const registry = m.getRegistry();
    expect(registry).toBeDefined();
    expect(typeof registry.counter).toBe('function');
    expect(typeof registry.gauge).toBe('function');
    expect(typeof registry.histogram).toBe('function');
  });

  it('dashboardSnapshot exposes min/max/mean/sum alongside percentiles', () => {
    const m = new StoreMetrics('test-node');
    // Record a distribution with a clear outlier so max != p99 ≈ p50.
    for (let i = 0; i < 99; i++) m.recordGetItem(1);
    m.recordGetItem(100);  // outlier

    const snap = m.dashboardSnapshot();
    const get = snap.latency.GetItem;
    expect(get).toBeDefined();
    expect(get.count).toBe(100);
    expect(get.min).toBe(1);
    expect(get.max).toBe(100);
    expect(get.mean).toBeCloseTo(1.99, 2);
    expect(get.sum).toBe(199);
    expect(get.p50).toBeGreaterThan(0);
    expect(get.p99).toBeGreaterThan(0);
  });

  it('all operation record methods work without error', () => {
    const m = new StoreMetrics('test-node');
    expect(() => {
      m.recordPutItem(1);
      m.recordGetItem(1);
      m.recordUpdateItem(1);
      m.recordDeleteItem(1);
      m.recordQuery(1);
      m.recordScan(1);
      m.recordBatchGet();
      m.recordBatchWrite();
      m.recordTransactWrite();
      m.recordTransactGet();
    }).not.toThrow();
  });
});
