/**
 * Global Tables admin wire-protocol parity + stream replication.
 *
 * Locks down:
 *   - 6 admin APIs via dispatch (CreateGlobalTable, UpdateGlobalTable,
 *     DescribeGlobalTable, ListGlobalTables, DescribeGlobalTableSettings,
 *     UpdateGlobalTableSettings).
 *   - Per-attribute LWW conflict resolution via ItemLWWState.
 *   - **Cross-region stream replication**: a PutItem on region A causes
 *     an INSERT stream record to appear on region B's user-facing stream.
 *     The loop-prevention path (inbound writes don't re-ship) is verified
 *     by asserting region B does NOT issue an outbound transport call
 *     for the replicated apply.
 *   - Registry-not-wired guard returns the AWS-shape error.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { deleteItem } from '../src/operations/delete-item';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import { dispatch } from '../src/server/handlers';
import { listStreams, describeStream, getShardIterator, getRecords } from '../src/operations/streams';
import type { ReplicationEvent, ReplicationTransport } from '../src/cluster/GlobalTables';

let storeA: ItemStore;
let storeB: ItemStore;
let regA: GlobalTablesRegistry;
let regB: GlobalTablesRegistry;
let outboundFromB = 0;

function makeCrossRegistryFactory(target: () => GlobalTablesRegistry, isFromB = false) {
  return function transportFactory(_regionId: string, _endpoint: string): ReplicationTransport {
    return async function send(_t: string, event: ReplicationEvent): Promise<void> {
      if (isFromB) outboundFromB++;
      await target().applyInbound(event);
    };
  };
}

beforeEach(async () => {
  outboundFromB = 0;
  storeA = new ItemStore();
  storeB = new ItemStore();
  // Single-shard streams so test assertions can drain a single iterator.
  // Multi-shard semantics are covered in test/streams-multishard.test.ts.
  storeA.streams.defaultInitialShards = 1;
  storeB.streams.defaultInitialShards = 1;
  regA = new GlobalTablesRegistry(storeA, 'us-east-1', makeCrossRegistryFactory(() => regB));
  regB = new GlobalTablesRegistry(storeB, 'eu-west-1', makeCrossRegistryFactory(() => regA, true));
});

afterEach(async () => {
  await regA?.stop();
  await regB?.stop();
});

async function call(reg: GlobalTablesRegistry, target: string, body: Record<string, unknown>) {
  return dispatch(new ItemStore(), target, body, { globalTablesRegistry: reg });
}

describe('Global Tables: CreateGlobalTable', () => {
  it('creates a global table and returns the AWS-shape description', async () => {
    await createTable(storeA, { tableName: 'sessions', hashKey: { name: 'sessionId', type: 'S' } });
    await createTable(storeB, { tableName: 'sessions', hashKey: { name: 'sessionId', type: 'S' } });

    const res = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [
        { RegionName: 'us-east-1' },
        { RegionName: 'eu-west-1', Endpoint: 'http://placeholder' },
      ],
    });

    expect(res.status).toBe(200);
    const body = res.body as { GlobalTableDescription: { GlobalTableName: string; GlobalTableStatus: string; ReplicationGroup: Array<{ RegionName: string; ReplicaStatus: string }> } };
    expect(body.GlobalTableDescription.GlobalTableName).toBe('sessions');
    expect(body.GlobalTableDescription.GlobalTableStatus).toBe('ACTIVE');
    expect(body.GlobalTableDescription.ReplicationGroup).toHaveLength(2);
    expect(body.GlobalTableDescription.ReplicationGroup.every(r => r.ReplicaStatus === 'ACTIVE')).toBe(true);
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
    await createTable(storeA, { tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
    const res = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'orders',
      ReplicationGroup: [{ RegionName: 'eu-west-1' }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { message: string }).message).toMatch(/must include the local region/);
  });

  it('rejects duplicate CreateGlobalTable with ResourceInUse', async () => {
    await createTable(storeA, { tableName: 'dup', hashKey: { name: 'id', type: 'S' } });
    await createTable(storeB, { tableName: 'dup', hashKey: { name: 'id', type: 'S' } });
    const ok = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'dup',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    expect(ok.status).toBe(200);
    const dup = await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'dup',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    expect(dup.status).toBe(400);
    expect((dup.body as { __type: string }).__type).toBe('ResourceInUseException');
  });
});

describe('Global Tables: describe + list + update', () => {
  beforeEach(async () => {
    await createTable(storeA, { tableName: 'gt', hashKey: { name: 'id', type: 'S' } });
    await createTable(storeB, { tableName: 'gt', hashKey: { name: 'id', type: 'S' } });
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

  it('ListGlobalTables enumerates registered global tables', async () => {
    const res = await call(regA, 'ListGlobalTables', {});
    expect(res.status).toBe(200);
    const body = res.body as { GlobalTables: Array<{ GlobalTableName: string }> };
    expect(body.GlobalTables.find(g => g.GlobalTableName === 'gt')).toBeDefined();
  });

  it('UpdateGlobalTable adds a new replica', async () => {
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'gt',
      ReplicaUpdates: [{ Create: { RegionName: 'ap-southeast-1' } }],
    });
    expect(res.status).toBe(200);
    const desc = (res.body as { GlobalTableDescription: { ReplicationGroup: Array<{ RegionName: string }> } }).GlobalTableDescription;
    expect(desc.ReplicationGroup.map(r => r.RegionName).sort()).toEqual(['ap-southeast-1', 'eu-west-1', 'us-east-1']);
  });

  it('UpdateGlobalTable removes a replica', async () => {
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'gt',
      ReplicaUpdates: [{ Delete: { RegionName: 'eu-west-1' } }],
    });
    expect(res.status).toBe(200);
    const desc = (res.body as { GlobalTableDescription: { ReplicationGroup: Array<{ RegionName: string }> } }).GlobalTableDescription;
    expect(desc.ReplicationGroup.map(r => r.RegionName)).toEqual(['us-east-1']);
  });

  it('UpdateGlobalTable refuses to remove the local region', async () => {
    const res = await call(regA, 'UpdateGlobalTable', {
      GlobalTableName: 'gt',
      ReplicaUpdates: [{ Delete: { RegionName: 'us-east-1' } }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { message: string }).message).toMatch(/Cannot remove the local region/);
  });

  it('DescribeGlobalTableSettings + UpdateGlobalTableSettings round-trip', async () => {
    const a = await call(regA, 'DescribeGlobalTableSettings', { GlobalTableName: 'gt' });
    expect(a.status).toBe(200);
    const aBody = a.body as { ReplicaSettings: Array<{ RegionName: string; ReplicaBillingModeSummary: { BillingMode: string } }> };
    expect(aBody.ReplicaSettings).toHaveLength(2);
    expect(aBody.ReplicaSettings.every(r => r.ReplicaBillingModeSummary.BillingMode === 'PAY_PER_REQUEST')).toBe(true);

    const b = await call(regA, 'UpdateGlobalTableSettings', { GlobalTableName: 'gt' });
    expect(b.status).toBe(200);
  });
});

describe('Global Tables: cross-region data + stream replication', () => {
  beforeEach(async () => {
    await createTable(storeA, {
      tableName: 'sessions',
      hashKey: { name: 'sessionId', type: 'S' },
      streamEnabled: true,
      streamViewType: 'NEW_AND_OLD_IMAGES',
    });
    await createTable(storeB, {
      tableName: 'sessions',
      hashKey: { name: 'sessionId', type: 'S' },
      streamEnabled: true,
      streamViewType: 'NEW_AND_OLD_IMAGES',
    });
    await call(regA, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
    await call(regB, 'CreateGlobalTable', {
      GlobalTableName: 'sessions',
      ReplicationGroup: [{ RegionName: 'us-east-1' }, { RegionName: 'eu-west-1' }],
    });
  });

  async function drainStream(store: ItemStore, table: string) {
    const ls = listStreams(store, {}) as { Streams: Array<{ StreamArn: string; TableName: string }> };
    const target = ls.Streams.find(s => s.TableName === table)!;
    const ds = describeStream(store, { StreamArn: target.StreamArn }) as {
      StreamDescription: { Shards: Array<{ ShardId: string }> };
    };
    const iter = getShardIterator(store, {
      StreamArn: target.StreamArn,
      ShardId: ds.StreamDescription.Shards[0].ShardId,
      ShardIteratorType: 'TRIM_HORIZON',
    }) as { ShardIterator: string };
    const result = getRecords(store, { ShardIterator: iter.ShardIterator, Limit: 100 }) as {
      Records: Array<{ eventName: string; dynamodb: { Keys: Record<string, { S?: string }>; NewImage?: Record<string, { S?: string }> } }>;
    };
    return result.Records;
  }

  it('a put on region A appears on region B via real ItemStore.put (data + stream)', async () => {
    await putItem(storeA, {
      tableName: 'sessions',
      item: { sessionId: { S: 's1' }, data: { S: 'from-A' } },
    });

    // Replication is async — wait a tick for the observer to fire.
    await new Promise(r => setTimeout(r, 10));

    // (1) Data plane: region B now has the item.
    const onB = storeB.get('sessions', { sessionId: { S: 's1' } });
    expect(onB).toBeDefined();
    expect(onB?.data?.S).toBe('from-A');

    // (2) Stream plane: region B's user-facing stream fires for the
    //     replicated put. This is the "Fix 4 follow-up" — replicated
    //     writes flow through ItemStore.put which emits stream records.
    const records = await drainStream(storeB, 'sessions');
    const inserts = records.filter(r => r.eventName === 'INSERT');
    expect(inserts.length).toBe(1);
    expect(inserts[0].dynamodb.NewImage?.data?.S).toBe('from-A');
  });

  it('loop prevention: inbound replicated put does NOT cause region B to re-ship', async () => {
    await putItem(storeA, {
      tableName: 'sessions',
      item: { sessionId: { S: 's2' }, data: { S: 'loop-check' } },
    });
    await new Promise(r => setTimeout(r, 10));
    // The observer on B fires when applyInbound calls storeB.put — but
    // because the apply path passes originRegion='us-east-1', the
    // observer skips re-shipping. Without the loop guard, outboundFromB
    // would be incremented (B → A → B → A …); with it, B never ships
    // when the write originated elsewhere.
    expect(outboundFromB).toBe(0);
  });

  it('delete from region A propagates to region B (data + stream REMOVE record)', async () => {
    await putItem(storeA, {
      tableName: 'sessions',
      item: { sessionId: { S: 's3' }, data: { S: 'doomed' } },
    });
    await new Promise(r => setTimeout(r, 10));
    await deleteItem(storeA, {
      tableName: 'sessions',
      key: { sessionId: { S: 's3' } },
    });
    await new Promise(r => setTimeout(r, 10));

    expect(storeB.get('sessions', { sessionId: { S: 's3' } })).toBeUndefined();

    const records = await drainStream(storeB, 'sessions');
    const removes = records.filter(r => r.eventName === 'REMOVE');
    expect(removes.length).toBe(1);
  });

  it('concurrent writes from both regions converge via per-attribute LWW', async () => {
    // Write the same item from both regions in quick succession. Region
    // tie-break ensures both regions agree on the final state.
    await putItem(storeA, {
      tableName: 'sessions',
      item: { sessionId: { S: 'concur' }, data: { S: 'from-A' }, attrA: { S: 'A' } },
    });
    await putItem(storeB, {
      tableName: 'sessions',
      item: { sessionId: { S: 'concur' }, data: { S: 'from-B' }, attrB: { S: 'B' } },
    });

    await new Promise(r => setTimeout(r, 50));

    const aFinal = storeA.get('sessions', { sessionId: { S: 'concur' } });
    const bFinal = storeB.get('sessions', { sessionId: { S: 'concur' } });
    expect(aFinal).toBeDefined();
    expect(bFinal).toBeDefined();
    // Both regions converge on the same `data` value (whichever has the
    // higher (HLC, region) tuple) — the exact winner depends on HLC
    // timing, but they MUST agree.
    expect(aFinal?.data?.S).toBe(bFinal?.data?.S);
  });
});

describe('Global Tables: disabled when registry not wired', () => {
  it('CreateGlobalTable returns ResourceNotFoundException without registry in ctx', async () => {
    const res = await dispatch(new ItemStore(), 'CreateGlobalTable', {
      GlobalTableName: 'whatever',
      ReplicationGroup: [{ RegionName: 'us-east-1' }],
    });
    expect(res.status).toBe(400);
    expect((res.body as { __type: string }).__type).toBe('ResourceNotFoundException');
    expect((res.body as { message: string }).message).toMatch(/not enabled/);
  });
});
