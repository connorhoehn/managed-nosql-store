/**
 * QoL polish: DescribeEndpoints + DescribeLimits return real values.
 *
 * Locks down:
 *   - DescribeEndpoints uses the real bound port from HttpServer (not the
 *     localhost:8000 fallback) once the server is started.
 *   - DescribeLimits surfaces the CapacityManager's configured account/table
 *     limits, not the hardcoded AWS defaults.
 *   - Fallback path: when handlers are called via `dispatch()` without any
 *     CapacityManager / serverEndpoint, the AWS defaults are returned —
 *     keeping the no-config developer path working.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { HttpServer } from '../src/server/HttpServer';
import { CapacityManager } from '../src/capacity/CapacityManager';
import { ItemStore } from '../src/store/ItemStore';
import { dispatch } from '../src/server/handlers';

describe('QoL: DescribeEndpoints reports actual bound address', () => {
  let server: HttpServer;
  let port: number;

  beforeAll(async () => {
    server = new HttpServer(undefined, { port: 0 });
    await server.start();
    const addr = server.server.address();
    if (!addr || typeof addr !== 'object') throw new Error('no addr');
    port = addr.port;
  });

  afterAll(async () => { await server.stop(); });

  it('returns the OS-assigned port, not the localhost:8000 fallback', async () => {
    const res = await dispatch(new ItemStore(), 'DescribeEndpoints', {}, {
      serverEndpoint: { address: '127.0.0.1', port },
    });
    expect(res.status).toBe(200);
    const body = res.body as { Endpoints: Array<{ Address: string; CachePeriodInMinutes: number }> };
    expect(body.Endpoints).toHaveLength(1);
    expect(body.Endpoints[0].Address).toBe(`127.0.0.1:${port}`);
    expect(body.Endpoints[0].CachePeriodInMinutes).toBe(1440);
  });
});

describe('QoL: DescribeEndpoints fallback', () => {
  it('falls back to localhost:8000 when no endpoint is wired', async () => {
    const res = await dispatch(new ItemStore(), 'DescribeEndpoints', {});
    expect(res.status).toBe(200);
    const body = res.body as { Endpoints: Array<{ Address: string }> };
    expect(body.Endpoints[0].Address).toBe('localhost:8000');
  });
});

describe('QoL: DescribeLimits reads from CapacityManager', () => {
  it('returns the configured account/table limits', async () => {
    const cap = new CapacityManager({ accountLimit: 10_000, tableLimit: 5_000 });
    const res = await dispatch(new ItemStore(), 'DescribeLimits', {}, { capacityManager: cap });
    expect(res.status).toBe(200);
    const body = res.body as {
      AccountMaxReadCapacityUnits: number;
      AccountMaxWriteCapacityUnits: number;
      TableMaxReadCapacityUnits: number;
      TableMaxWriteCapacityUnits: number;
    };
    expect(body.AccountMaxReadCapacityUnits).toBe(10_000);
    expect(body.AccountMaxWriteCapacityUnits).toBe(10_000);
    expect(body.TableMaxReadCapacityUnits).toBe(5_000);
    expect(body.TableMaxWriteCapacityUnits).toBe(5_000);
  });

  it('falls back to AWS defaults when no CapacityManager is wired', async () => {
    const res = await dispatch(new ItemStore(), 'DescribeLimits', {});
    expect(res.status).toBe(200);
    const body = res.body as { AccountMaxReadCapacityUnits: number; TableMaxReadCapacityUnits: number };
    expect(body.AccountMaxReadCapacityUnits).toBe(80_000);
    expect(body.TableMaxReadCapacityUnits).toBe(40_000);
  });

  it('default CapacityManager (no override) still returns AWS defaults', async () => {
    const cap = new CapacityManager();
    expect(cap.getAccountLimit()).toBe(80_000);
    expect(cap.getTableLimit()).toBe(40_000);
  });
});
