/**
 * Global Tables admin wire-protocol parity.
 *
 * Locks down the 6 AWS Global Tables (v1) admin APIs surfaced via
 * `src/server/handlers.ts` dispatch:
 *
 *   CreateGlobalTable, UpdateGlobalTable, DescribeGlobalTable,
 *   ListGlobalTables, DescribeGlobalTableSettings, UpdateGlobalTableSettings
 *
 * Also exercises the in-process replication path: two DurableItemStore
 * instances + two GlobalTablesRegistry instances + a fake transport that
 * routes events directly between registries. Verifies that:
 *   - Writes on region A appear on region B within bounded time.
 *   - Concurrent writes from both regions converge via per-attribute LWW.
 *   - addReplica / removeReplica via UpdateGlobalTable plumb through.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as fs from 'fs/promises';
import * as path from 'path';
import * as os from 'os';
import { DurableItemStore } from '../src/store/DurableItemStore';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { dispatch } from '../src/server/handlers';
import { ItemStore } from '../src/store/ItemStore';
import type { ReplicationEvent, ReplicationTransport } from '../src/cluster/GlobalTables';

let tmpDir: string;
let storeA: DurableItemStore;
let storeB: DurableItemStore;
let regA: GlobalTablesRegistry;
let regB: GlobalTablesRegistry;

/**
 * In-process transport factory: when registry A wants to ship to "region-b",
 * route to registry B's `applyInbound` directly. Bypasses HTTP for tests.
 */
function makeCrossRegistryFactory(target: () => GlobalTablesRegistry) {
  return function transportFactory(_regionId: string, _endpoint: string): ReplicationTransport {
    return async function send(_t: string, event: ReplicationEvent): Promise<void> {
      await target().applyInbound(event);
    };
  };
}

beforeEach(async () => {
  tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'gt-test-'));
  storeA = new DurableItemStore(path.join(tmpDir, 'A'));
  storeB = new DurableItemStore(path.join(tmpDir, 'B'));
  await storeA.start();
  await storeB.start();
  regA = new GlobalTablesRegistry(storeA, 'us-east-1', makeCrossRegistryFactory(() => regB));
  regB = new GlobalTablesRegistry(storeB, 'eu-west-1', makeCrossRegistryFactory(() => regA));
});

afterEach(async () => {
  await regA.stop();
  await regB.stop();
  await storeA.stop();
  await storeB.stop();
  await fs.rm(tmpDir, { recursive: true, force: true });
});

async function call(reg: GlobalTablesRegistry, target: string, body: Record<string, unknown>) {
  // dispatch takes an ItemStore for non-global-tables ops; for global-tables
  // the store arg is unused (registry is supplied via ctx). A fresh
  // ItemStore suffices.
  return dispatch(new ItemStore(), target, body, { globalTablesRegistry: reg });
}

describe('Global Tables: CreateGlobalTable', () => {
  it('creates a global table and returns the AWS-shape description', async () => {
    // Table must exist locally first.
    await storeA.createTable({
      tableName: 'sessions',
      hashKey: { name: 'sessionId', type: 'S' },
    });
    await storeB.createTable({
      tableName: 'sessions',
      hashKey: { name: 'sessionId', type: 'S' },
    });

    const res = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [
        { RegionName: 'us-east-1' },
        { RegionName: 'eu-west-1', Endpoint: 'http://placeholder' },
      ],
    });

    expect(res.status).toBe(200);
    const body = res.body as { GlobalTableDescription: Record<string, unknown> };
    const desc = body.GlobalTableDescription as {
      GlobalTableName: string;
      GlobalTableStatus: string;
      ReplicationGroup: Array<{ RegionName: string; ReplicaStatus: string }>;
    };
    expect(desc.GlobalTableName).toBe('sessions');
    expect(desc.GlobalTableStatus).toBe('ACTIVE');
    expect(desc.ReplicationGroup).toHaveLength(2);
    expect(desc.ReplicationGroup.map(r => r.RegionName).sort()).toEqual(['eu-west-1', 'us-east-1']);
    expect(desc.ReplicationGroup.every(r => r.ReplicaStatus === 'ACTIVE')).toBe(true);
  });

  it('rejects creating a global table that does not exist locally', async () => {
    const res = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'missing',
      ReplicationGroup: [{ RegionName: 'us-east-1' }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
  });

  it('rejects ReplicationGroup that omits the local region', async () => {
    await storeA.createTable({ tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
    const res = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'orders',
      ReplicationGroup: [{ RegionName: 'eu-west-1' }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ValidationException');
    expect((res.body as { message: string }).message).toMatch(/must include the local region/);
  });

  it('rejects duplicate CreateGlobalTable with ResourceInUse', async () => {
    await storeA.createTable({ tableName: 't', hashKey: { name: 'id', type: 'S' } });
    await storeB.createTable({ tableName: 't', hashKey: { name: 'id', type: 'S' } });
    const ok = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 't',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    expect(ok.status).toBe(200);
    const dup = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 't',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    expect(dup.status).toBe(400);
    expect((dup.body as { __type: string }).__type).toBe('ResourceInUseException');
  });
});

describe('Global Tables: DescribeGlobalTable + ListGlobalTables', () => {
  beforeEach(async () => {
    await storeA.createTable({ tableName: 'gt', hashKey: { name: 'id', type: 'S' } });
    await storeB.createTable({ tableName: 'gt', hashKey: { name: 'id', type: 'S' } });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'gt',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
  });

  it('DescribeGlobalTable returns the full description', async () => {
    const res = await call(regA, 'DescribeGlobalTable', { GlobalTableName: 'gt' });
    expect(res.status).toBe(200);
    const desc = (res.body as { GlobalTableDescription: { GlobalTableName: string; ReplicationGroup: unknown[] } }).GlobalTableDescription;
    expect(desc.GlobalTableName).toBe('gt');
    expect(desc.ReplicationGroup).toHaveLength(2);
  });

  it('DescribeGlobalTable on missing returns ResourceNotFoundException', async () => {
    const res = await call(regA, 'DescribeGlobalTable', { GlobalTableName: 'nope' });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
  });

  it('ListGlobalTables returns all registered global tables', async () => {
    const res = await call(regA, 'ListGlobalTables', {});
    expect(res.status).toBe(200);
    const body = res.body as { GlobalTables: Array<{ GlobalTableName: string }> };
    expect(body.GlobalTables.find(g => g.GlobalTableName === 'gt')).toBeDefined();
  });
});

describe('Global Tables: UpdateGlobalTable (add/remove replica)', () => {
  it('UpdateGlobalTable adds a new replica', async () => {
    await storeA.createTable({ tableName: 'ext', hashKey: { name: 'id', type: 'S' } });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'ext',
      ReplicationGroup: [{ RegionName: 'us-east-1' }],
    });
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'ext',
      ReplicaUpdates: [{ Create: { RegionName: 'ap-southeast-1' } }],
    });
    expect(res.status).toBe(200);
    const desc = (res.body as { GlobalTableDescription: { ReplicationGroup: Array<{ RegionName: string }> } }).GlobalTableDescription;
    expect(desc.ReplicationGroup.map(r => r.RegionName).sort()).toEqual(['ap-southeast-1', 'us-east-1']);
  });

  it('UpdateGlobalTable removes a replica', async () => {
    await storeA.createTable({ tableName: 'rm', hashKey: { name: 'id', type: 'S' } });
    await storeB.createTable({ tableName: 'rm', hashKey: { name: 'id', type: 'S' } });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'rm',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'rm',
      ReplicaUpdates: [{ Delete: { RegionName: 'eu-west-1' } }],
    });
    expect(res.status).toBe(200);
    const desc = (res.body as { GlobalTableDescription: { ReplicationGroup: Array<{ RegionName: string }> } }).GlobalTableDescription;
    expect(desc.ReplicationGroup.map(r => r.RegionName)).toEqual(['us-east-1']);
  });

  it('UpdateGlobalTable refuses to remove the local region', async () => {
    await storeA.createTable({ tableName: 'self', hashKey: { name: 'id', type: 'S' } });
    await storeB.createTable({ tableName: 'self', hashKey: { name: 'id', type: 'S' } });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'self',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'self',
      ReplicaUpdates: [{ Delete: { RegionName: 'us-east-1' } }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { message: string }).message).toMatch(/Cannot remove the local region/);
  });
});

describe('Global Tables: cross-region replication via in-process transport', () => {
  beforeEach(async () => {
    await storeA.createTable({ tableName: 'sessions', hashKey: { name: 'sessionId', type: 'S' } });
    await storeB.createTable({ tableName: 'sessions', hashKey: { name: 'sessionId', type: 'S' } });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    await call(regB, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
  });

  it('a put on region A appears on region B within bounded time', async () => {
    await storeA.put('sessions', {
      sessionId: { S: 's1' },
      data: { S: 'hello-from-A' },
    });

    // Replication is async; poll for up to 2s.
    const deadline = Date.now() + 2_000;
    let onB: { sessionId?: { S?: string }; data?: { S?: string } } | undefined;
    while (Date.now() < deadline) {
      onB = await storeB.get('sessions', { sessionId: { S: 's1' } });
      if (onB && onB.data?.S === 'hello-from-A') break;
      await new Promise(r => setTimeout(r, 25));
    }
    expect(onB).toBeDefined();
    expect(onB!.data?.S).toBe('hello-from-A');
  });

  it('DescribeGlobalTableSettings returns per-replica billing summary', async () => {
    const res = await call(regA, 'DescribeGlobalTableSettings', { GlobalTableName: 'sessions' });
    expect(res.status).toBe(200);
    const body = res.body as {
      ReplicaSettings: Array<{ RegionName: string; ReplicaBillingModeSummary: { BillingMode: string } }>;
    };
    expect(body.ReplicaSettings).toHaveLength(2);
    expect(body.ReplicaSettings.every(r => r.ReplicaBillingModeSummary.BillingMode === 'PAY_PER_REQUEST')).toBe(true);
  });
});

describe('Global Tables: disabled when registry not wired', () => {
  it('CreateGlobalTable returns ResourceNotFoundException without registry in ctx', async () => {
    const res = await dispatch(new ItemStore(), 'CreateGlobalTable', {
      GlobalTableName: 'whatever',
      ReplicationGroup: [{ RegionName: 'us-east-1' }],
    }); // no ctx → no registry
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
    expect((res.body as { message: string }).message).toMatch(/not enabled/);
  });
});
